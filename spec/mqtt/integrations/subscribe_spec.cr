require "../spec_helper"

class LavinMQ::MQTT::Exchange
  # Counts walks over every subscription in the vhost
  class_property bindings_details_calls = 0

  def bindings_details : Array(SubscriptionDetails)
    @@bindings_details_calls += 1
    previous_def
  end
end

module MqttSpecs
  extend MqttHelpers
  extend MqttMatchers
  describe "subscribe" do
    it "pub/sub" do
      with_server do |server|
        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "sub")

          topic_filters = mk_topic_filters({"test", 0})
          subscribe(sub_io, topic_filters: topic_filters)

          with_client_io(server) do |pub_io|
            connect(pub_io, client_id: "pub")

            payload = Bytes[1, 254, 200, 197, 123, 4, 87]
            packet_id = next_packet_id
            ack = publish(pub_io,
              topic: "test",
              payload: payload,
              qos: 0u8,
              packet_id: packet_id
            )
            ack.should be_nil

            msg = read_packet(sub_io)
            msg.should be_a(MQTT::Protocol::Publish)
            msg = msg.as(MQTT::Protocol::Publish)
            msg.payload.should eq payload
            msg.packet_id.should be_nil # QoS=0
          end
        end
      end
    end

    it "bits 3,2,1,0 must be set to 0,0,1,0 [MQTT-3.8.1-1]" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)

          temp_io = IO::Memory.new
          topic_filters = mk_topic_filters({"a/b", 0})
          subscribe(MQTT::Protocol::IO.new(temp_io), topic_filters: topic_filters, expect_response: false)
          temp_io.rewind
          subscribe_pkt = temp_io.to_slice
          # This will overwrite the protocol level byte
          subscribe_pkt[0] |= 0b0000_1010u8
          io.write_bytes_raw subscribe_pkt

          # Verify that connection is closed
          io.should be_closed
        end
      end
    end

    it "must contain at least one topic filter [MQTT-3.8.3-3]" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)

          topic_filters = mk_topic_filters({"a/b", 0})
          temp_io = IO::Memory.new
          subscribe(MQTT::Protocol::IO.new(temp_io), topic_filters: topic_filters, expect_response: false)
          temp_io.rewind
          sub_pkt = temp_io.to_slice
          sub_pkt[1] = 2u8 # Override remaning length
          io.write_bytes_raw sub_pkt

          # Verify that connection is closed
          io.should be_closed
        end
      end
    end

    it "should not allow any payload reserved bits to be set [MQTT-3-8.3-4]" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)

          topic_filters = mk_topic_filters({"a/b", 0})
          temp_io = IO::Memory.new
          subscribe(MQTT::Protocol::IO.new(temp_io), topic_filters: topic_filters, expect_response: false)
          temp_io.rewind
          sub_pkt = temp_io.to_slice
          sub_pkt[sub_pkt.size - 1] |= 0b1010_0100u8
          io.write_bytes_raw sub_pkt

          # Verify that connection is closed
          io.should be_closed
        end
      end
    end

    it "should replace old subscription with new [MQTT-3.8.4-3]" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)

          topic_filters = mk_topic_filters({"a/b", 0})
          suback = subscribe(io, topic_filters: topic_filters)
          suback.should be_a(MQTT::Protocol::SubAck)
          suback = suback.as(MQTT::Protocol::SubAck)
          # Verify that we subscribed as qos0
          suback.return_codes.first.should eq(MQTT::Protocol::SubAck::ReturnCode::QoS0)

          # Publish something to the topic we're subscribed to...
          publish(io, topic: "a/b", payload: "a".to_slice, qos: 1u8, expect_response: false)
          # ... consume it...
          packet = read_delivery_and_puback(io)
          # ... and verify it be qos0 (i.e. our subscribe is correct)
          packet.qos.should eq(0u8)

          # Now do a second subscribe with another qos and do the same verification
          topic_filters = mk_topic_filters({"a/b", 1})
          suback = subscribe(io, topic_filters: topic_filters)
          suback.should be_a(MQTT::Protocol::SubAck)
          suback = suback.as(MQTT::Protocol::SubAck)
          # Verify that we subscribed as qos1
          suback.return_codes.should eq([MQTT::Protocol::SubAck::ReturnCode::QoS1])

          # Publish something to the topic we're subscribed to...
          publish(io, topic: "a/b", payload: "a".to_slice, qos: 1u8, expect_response: false)
          # ... consume it...
          packet = read_delivery_and_puback(io)
          # ... and verify it be qos1 (i.e. our second subscribe is correct)
          packet.qos.should eq(1u8)

          io.should be_drained
        end
      end
    end

    it "grants qos2 for a qos2 subscription" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)

          topic_filters = mk_topic_filters({"a/b", 2})
          suback = subscribe(io, topic_filters: topic_filters)
          suback.should be_a(MQTT::Protocol::SubAck)
          suback = suback.as(MQTT::Protocol::SubAck)
          suback.return_codes.should eq([MQTT::Protocol::SubAck::ReturnCode::QoS2])

          with_client_io(server) do |pub_io|
            connect(pub_io, client_id: "publisher")
            publish(pub_io, topic: "a/b", payload: "a".to_slice, qos: 2u8, packet_id: 1u16)
            pubrel(pub_io, 1u16)
            read_packet(pub_io).should be_a(MQTT::Protocol::PubComp)
            disconnect(pub_io)
          end

          packet = read_publish(io)
          packet.qos.should eq(2u8)
          id = packet.packet_id.should_not be_nil

          pubrec(io, id)
          read_packet(io).should be_a(MQTT::Protocol::PubRel)
          pubcomp(io, id)

          io.should be_drained
        end
      end
    end

    it "keeps the subscription if interrupted after the first frame of a QoS change [MQTT-3.8.4-3]" do
      with_server(clean_dir: false) do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "sub")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1}))
          path = File.join(server.vhosts["/"].data_dir, "definitions.amqp")
          offset = File.size(path)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2}))
          disconnect(io)
          File.open(path, "r+") do |file|
            file.pos = offset
            stream = AMQ::Protocol::Stream.new(file, format: IO::ByteFormat::SystemEndian)
            stream.next_frame
            file.truncate(file.pos)
          end
        end
      end
      with_server do |server|
        server.vhosts["/"].session("mqtt.sub").@subscriptions.transform_values(&.qos).should eq({"a/b" => 2u8})
      end
    end

    it "recovers a partial QoS replacement and can still persist the next subscription" do
      with_server(clean_dir: false) do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "sub")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1}))
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2}))
          disconnect(io)
        end
        path = File.join(server.vhosts["/"].data_dir, "definitions.amqp")
        File.open(path, "r+") { |f| f.truncate(f.size - 1) }
      end
      with_server(clean_dir: false) do |server|
        server.vhosts["/"].session("mqtt.sub").@subscriptions.transform_values(&.qos).should eq({"a/b" => 1u8})
        with_client_io(server) do |io|
          connect(io, client_id: "sub")
          subscribe(io, topic_filters: mk_topic_filters({"c/d", 2}))
          disconnect(io)
        end
      end
      with_server do |server|
        server.vhosts["/"].session("mqtt.sub").@subscriptions.transform_values(&.qos).should eq({"a/b" => 1u8, "c/d" => 2u8})
      end
    end

    it "keeps an unsubscribe across restart even if an older broker supplied a different QoS" do
      with_server(clean_dir: false) do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "sub")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2}))
          disconnect(io)
        end
        server.vhosts["/"].unbind_queue("mqtt.sub", LavinMQ::MQTT::EXCHANGE, "a/b", LavinMQ::MQTT::QOS1_ARGUMENTS)
      end
      with_server do |server|
        server.vhosts["/"].session("mqtt.sub").@subscriptions.should be_empty
      end
    end

    it "rebinds when a resubscribe changes the granted qos" do
      with_server do |server|
        exchange = server.vhosts["/"].exchange(LavinMQ::MQTT::EXCHANGE).as(LavinMQ::MQTT::Exchange)
        with_client_io(server) do |io|
          connect(io, client_id: "sub")
          session = client_session(server, "sub")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1}, {"c/#", 1}))
          session.@subscriptions.transform_values(&.qos).should eq({"a/b" => 1u8, "c/#" => 1u8})
          exchange.bindings_details.find!(&.binding_key.routing_key.==("a/b")).binding_key.options.qos.should eq 1u8

          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2}))
          exchange.bindings_details.size.should eq 2
          exchange.bindings_details.find!(&.binding_key.routing_key.==("a/b")).binding_key.options.qos.should eq 2u8
          session.@subscriptions.transform_values(&.qos).should eq({"a/b" => 2u8, "c/#" => 1u8})
          session.bindings.compact_map(&.as?(LavinMQ::MQTT::SubscriptionDetails)).map { |b| {b.routing_key, LavinMQ::MQTT.qos(b.arguments)} }
            .sort!.should eq [{"a/b", 2u8}, {"c/#", 1u8}]
          exchange.binding_count.should eq 2

          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1}))
          exchange.bindings_details.size.should eq 2
          exchange.bindings_details.find!(&.binding_key.routing_key.==("a/b")).binding_key.options.qos.should eq 1u8

          unsubscribe(io, topics: ["c/#"])
          session.@subscriptions.transform_values(&.qos).should eq({"a/b" => 1u8})
          disconnect(io)
        end
      end
    end

    it "keeps the new qos when a resubscribe triggers definitions compaction" do
      orig = LavinMQ::Config.instance.max_deleted_definitions
      LavinMQ::Config.instance.max_deleted_definitions = 1
      with_server(clean_dir: false) do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1}))
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2}))
          disconnect(io)
        end
      end
      with_server do |server|
        server.vhosts["/"].session("mqtt.sub").@subscriptions.transform_values(&.qos).should eq({"a/b" => 2u8})
      end
    ensure
      LavinMQ::Config.instance.max_deleted_definitions = orig if orig
    end

    it "stores unbinds that remove a replaced QoS on a version without QoS 2" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1}))
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2}))
          unsubscribe(io, topics: ["a/b"])
          disconnect(io)
        end
        bindings = Array(LavinMQ::AMQP::Frame::Queue::Bind).new
        File.open(File.join(server.vhosts["/"].data_dir, "definitions.amqp")) do |file|
          LavinMQ::SchemaVersion.verify(file, :definition)
          stream = AMQ::Protocol::Stream.new(file, format: IO::ByteFormat::SystemEndian)
          until file.peek.empty?
            case frame = stream.next_frame
            when LavinMQ::AMQP::Frame::Queue::Bind
              bindings << frame
            when LavinMQ::AMQP::Frame::Queue::Unbind
              bindings.reject! { |b| b.routing_key == frame.routing_key && b.arguments == frame.arguments }
            end
          end
        end
        bindings.map(&.routing_key).should_not contain "a/b"
      end
    end

    it "binds a qos2 subscription as qos2" do
      with_server do |server|
        exchange = server.vhosts["/"].exchange(LavinMQ::MQTT::EXCHANGE).as(LavinMQ::MQTT::Exchange)
        with_client_io(server) do |io|
          connect(io)
          suback = subscribe(io, topic_filters: mk_topic_filters({"a/b", 2})).as(MQTT::Protocol::SubAck)
          suback.return_codes.should eq [MQTT::Protocol::SubAck::ReturnCode::QoS2]

          binding = exchange.bindings_details.first
          binding.binding_key.options.qos.should eq 2u8
          binding.arguments.should eq LavinMQ::MQTT::QOS2_ARGUMENTS

          # A follow up subscribe with the qos we granted is the same
          # subscription, so it must not add a second binding
          suback = subscribe(io, topic_filters: mk_topic_filters({"a/b", 2})).as(MQTT::Protocol::SubAck)
          suback.return_codes.should eq [MQTT::Protocol::SubAck::ReturnCode::QoS2]
          exchange.bindings_details.size.should eq 1
          exchange.binding_count.should eq 1

          disconnect(io)
        end
      end
    end

    it "grants Failure and keeps the connection when the session store cannot be created" do
      with_server do |server|
        vhost = server.vhosts["/"]
        File.write(File.join(vhost.data_dir, Digest::SHA1.hexdigest("mqtt.sub")), "")
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          ack = subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8})).as(MQTT::Protocol::SubAck)
          ack.return_codes.should eq [MQTT::Protocol::SubAck::ReturnCode::Failure]
          pingpong(io).should be_a(MQTT::Protocol::PingResp)
          disconnect(io)
        end
      end
    end

    it "grants Failure for a subscription whose session was deleted" do
      with_server do |server|
        vhost = server.vhosts["/"]
        vhost.declare_queue("mqtt.gone", true, false, LavinMQ::MQTT::Session::ARGUMENTS)
        session = vhost.session("mqtt.gone")
        session.delete
        vhost.session?("mqtt.gone").should be_nil

        broker = server.mqtt_server.broker("/")
        [0u8, 1u8, 2u8].each do |qos|
          broker.grant(session, subtopic("a/b", qos))
            .should eq MQTT::Protocol::SubAck::ReturnCode::Failure
        end
        vhost.mqtt_exchange.binding_count.should eq 0
      end
    end

    it "keeps the subscriptions of a persistent session after a restart" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          subscribe(io, topic_filters: [subtopic("a/b", 0u8)])
          disconnect(io)
        end

        restart_server(server)

        vhost = server.vhosts["/"]
        vhost.session?("mqtt.sub").should_not be_nil
        exchange = vhost.exchange(LavinMQ::MQTT::EXCHANGE).as(LavinMQ::MQTT::Exchange)
        exchange.bindings_details.map(&.binding_key.routing_key).should eq ["a/b"]
      end
    end

    it "does not restore an unsubscribed topic after a restart" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          subscribe(io, topic_filters: [subtopic("a/b", 0u8)])
          unsubscribe(io, ["a/b"])
          disconnect(io)
        end

        restart_server(server)

        server.vhosts["/"].mqtt_exchange.bindings_details.should be_empty
      end
    end

    it "grants Failure for a topic filter longer than 255 bytes" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          suback = subscribe(io, topic_filters: [subtopic("a/#{"x" * 300}"), subtopic("a/b")])
          suback.should be_a(MQTT::Protocol::SubAck)
          suback.as(MQTT::Protocol::SubAck).return_codes.should eq [
            MQTT::Protocol::SubAck::ReturnCode::Failure,
            MQTT::Protocol::SubAck::ReturnCode::QoS0,
          ]
          pingpong(io).should be_a(MQTT::Protocol::PingResp)
          disconnect(io)
        end
        server.vhosts["/"].mqtt_exchange.bindings_details.map(&.binding_key.routing_key).should eq ["a/b"]
      end
    end

    it "doesn't walk every subscription in the vhost on SUBSCRIBE, UNSUBSCRIBE or a clean disconnect" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "walker", clean_session: true)
          LavinMQ::MQTT::Exchange.bindings_details_calls = 0
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 0u8}))
          # Changes the QoS of an existing subscription
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
          subscribe(io, topic_filters: mk_topic_filters({"c/d", 0u8}))
          unsubscribe(io, topics: ["c/d"])
          disconnect(io)
        end
        # The clean session is deleted, unbinding what it still holds
        wait_for { server.vhosts["/"].session?("mqtt.walker").nil? }
        LavinMQ::MQTT::Exchange.bindings_details_calls.should eq 0
        server.vhosts["/"].mqtt_subscription_tree.empty?.should be_true
      end
    end

    it "lists a session's current subscriptions as its bindings" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "lister")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 0u8}))
          subscribe(io, topic_filters: mk_topic_filters({"c/d", 1u8}))
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
          unsubscribe(io, topics: ["c/d"])
          session = server.vhosts["/"].session("mqtt.lister")
          subscriptions = session.bindings.compact_map do |b|
            next if b.source.empty? # the default exchange binding
            {b.binding_key.routing_key, LavinMQ::MQTT.qos(b.binding_key.arguments)}
          end
          subscriptions.should eq [{"a/b", 1u8}]
          disconnect(io)
        end
      end
    end

    it "grants SUBSCRIBE to a clean session that reconnects while its previous session is being deleted" do
      with_server do |server|
        vhost = server.vhosts["/"]
        with_client_io(server) do |prev_io|
          connect(prev_io, client_id: "reconnect", clean_session: true)
          subscribe(prev_io, topic_filters: mk_topic_filters({"r/a", 0u8}))
          previous = vhost.session("mqtt.reconnect")
          with_client_io(server) do |io|
            # Holding the definitions lock stalls the previous session's delete
            # after it has closed but before it leaves the vhost, as another
            # client's session declare holding the lock does
            vhost.synchronize_definitions do
              disconnect(prev_io)
              wait_for { previous.closed? }
              connect(io, client_id: "reconnect", clean_session: true, expect_response: false)
              subscribe(io, topic_filters: mk_topic_filters({"r/b", 0u8}), expect_response: false)
              sleep 0.1.seconds # lets the CONNECT and SUBSCRIBE reach the broker
            end
            read_packet(io).should be_a(MQTT::Protocol::Connack)
            suback = read_packet(io).as(MQTT::Protocol::SubAck)
            suback.return_codes.should eq [MQTT::Protocol::SubAck::ReturnCode::QoS0]
            session = vhost.session("mqtt.reconnect")
            session.should_not be previous
            session.bindings.map(&.binding_key.routing_key).should contain "r/b"
            disconnect(io)
          end
        end
      end
    end

    it "closes a client that sends a SUBSCRIBE with packet id 0 [MQTT-2.3.1-1]" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          subscribe(io, topic_filters: [subtopic("a/b")], packet_id: 0u16, expect_response: false)
          io.should be_closed
        end
        server.vhosts["/"].mqtt_exchange.bindings_details.should be_empty
      end
    end
  end
end
