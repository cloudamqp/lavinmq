require "../spec_helper"

module MqttSpecs
  extend MqttHelpers
  extend MqttMatchers

  describe "MQTT session limit" do
    it "leaves no session behind when its definition cannot be written" do
      with_server do |server|
        vhost = server.vhosts["/"]
        definitions = vhost.@definitions.should_not be_nil
        with_client_io(server) do |io|
          connect(io, client_id: "a", clean_session: false)
          # As a full disk would
          definitions.@definitions_file.close
          subscribe(io, expect_response: false, topic_filters: mk_topic_filters({"a/b", 0u8}))
          io.should be_closed
        end
        wait_for { server.mqtt_server.broker("/").@clients.lock(&.empty?) }
        vhost.session?("mqtt.a").should be_nil
      end
    end

    it "never deletes a queue, or its files, that only shares a session's name" do
      with_server do |server|
        vhost = server.vhosts["/"]
        with_client_io(server) do |io|
          # Persistent, so its session's directory is the queue's
          connect(io, client_id: "x", clean_session: false)
          # As a definitions import could, while the client has no session queue
          vhost.declare_queue("mqtt.x", true, false)
          # Its session cannot become a queue now
          ack = subscribe(io, topic_filters: mk_topic_filters({"a/b", 0u8})).as(MQTT::Protocol::SubAck)
          ack.return_codes.should eq [MQTT::Protocol::SubAck::ReturnCode::Failure]
          disconnect(io)
        end
        wait_for { server.mqtt_server.broker("/").@clients.lock(&.empty?) }
        vhost.queue?("mqtt.x").should be_truthy
        # Nor its files, which share the session's directory
        Dir.exists?(File.join(vhost.data_dir, Digest::SHA1.hexdigest("mqtt.x"))).should be_true
      end
    end

    it "closes a durable QoS 2 publisher whose session cannot become a queue" do
      with_server do |server|
        vhost = server.vhosts["/"]
        vhost.declare_queue("q", false, false)
        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "sub")
          subscribe(sub_io, topic_filters: mk_topic_filters({"a/b", 0u8}))
          vhost.max_queues = 2

          with_client_io(server) do |io|
            will = MQTT::Protocol::Will.new(topic: "a/b", payload: "will".to_slice, qos: 0u8, retain: false)
            connect(io, client_id: "pub", clean_session: false, will: will)
            # 3.1.1 cannot refuse one PUBLISH, so the connection is closed [MQTT-3.3.5-2]
            publish(io, topic: "a/b", payload: "msg".to_slice, qos: 2u8, packet_id: 1u16, expect_response: false)
            io.should be_closed
          end
          # The Will, as for any close without DISCONNECT [MQTT-3.1.2-8], and not the message
          String.new(read_publish(sub_io).payload).should eq "will"
          expect_no_packet(sub_io)
        end
        vhost.session?("mqtt.pub").should be_nil
      end
    end

    it "refuses a subscribe that would exceed max-queues" do
      with_server do |server|
        vhost = server.vhosts["/"]
        vhost.max_queues = 1

        with_client_io(server) do |io|
          connect(io, client_id: "a")
          ack = subscribe(io, topic_filters: mk_topic_filters({"a/b", 0}))
            .should be_a(MQTT::Protocol::SubAck)
          ack.return_codes.should eq [MQTT::Protocol::SubAck::ReturnCode::QoS0]
        end

        with_client_io(server) do |io|
          connect(io, client_id: "b")
          ack = subscribe(io, topic_filters: mk_topic_filters({"c/d", 0}, {"e/f", 1}))
            .should be_a(MQTT::Protocol::SubAck)
          # One return code per topic filter [MQTT-3.8.4-5]
          ack.return_codes.should eq [MQTT::Protocol::SubAck::ReturnCode::Failure,
                                      MQTT::Protocol::SubAck::ReturnCode::Failure]
        end

        vhost.sessions_size.should eq 1
        vhost.session?("mqtt.b").should be_nil
      end
    end

    it "allows subscribing on an existing session when the limit is reached" do
      with_server do |server|
        vhost = server.vhosts["/"]

        with_client_io(server) do |io|
          connect(io, client_id: "a", clean_session: false)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 0}))

          vhost.max_queues = 1
          ack = subscribe(io, topic_filters: mk_topic_filters({"c/d", 1}))
            .should be_a(MQTT::Protocol::SubAck)
          ack.return_codes.should eq [MQTT::Protocol::SubAck::ReturnCode::QoS1]
          disconnect(io)
        end

        # A reconnecting persistent client reuses its session, so it must not be
        # locked out while the vhost is at the limit
        with_client_io(server) do |io|
          connect(io, client_id: "a", clean_session: false)
          ack = subscribe(io, topic_filters: mk_topic_filters({"e/f", 0}))
            .should be_a(MQTT::Protocol::SubAck)
          ack.return_codes.should eq [MQTT::Protocol::SubAck::ReturnCode::QoS0]
        end
      end
    end

    it "counts AMQP queues and MQTT sessions against the same limit" do
      with_server do |server|
        vhost = server.vhosts["/"]
        vhost.declare_queue("q", false, false)
        vhost.max_queues = 1

        with_client_io(server) do |io|
          connect(io, client_id: "a")
          ack = subscribe(io, topic_filters: mk_topic_filters({"a/b", 0}))
            .should be_a(MQTT::Protocol::SubAck)
          ack.return_codes.should eq [MQTT::Protocol::SubAck::ReturnCode::Failure]
        end

        vhost.sessions_size.should eq 0
      end
    end

    it "allows a new session once one is freed" do
      with_server do |server|
        vhost = server.vhosts["/"]
        vhost.max_queues = 1

        with_client_io(server) do |io|
          connect(io, client_id: "a", clean_session: true)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 0}))
          disconnect(io)
        end
        wait_for { vhost.sessions_size.zero? }

        with_client_io(server) do |io|
          connect(io, client_id: "b", clean_session: true)
          ack = subscribe(io, topic_filters: mk_topic_filters({"a/b", 0}))
            .should be_a(MQTT::Protocol::SubAck)
          ack.return_codes.should eq [MQTT::Protocol::SubAck::ReturnCode::QoS0]
        end
      end
    end

    it "survives unsubscribe and puback from a client that was refused a session" do
      with_server do |server|
        vhost = server.vhosts["/"]
        vhost.declare_queue("q", false, false)
        vhost.max_queues = 1

        with_client_io(server) do |io|
          connect(io, client_id: "a")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 0}))

          unsubscribe(io, ["a/b"]).should be_a(MQTT::Protocol::UnsubAck)
          ping(io) # answered unless the connection is closed
          io.should_not be_closed

          # Acking something we never delivered is a protocol violation
          puback(io, 1u16)
          io.should be_closed
        end

        with_client_io(server) do |io|
          connect(io, client_id: "b")
          pingpong(io).should be_a(MQTT::Protocol::PingResp)
        end
      end
    end
  end
end
