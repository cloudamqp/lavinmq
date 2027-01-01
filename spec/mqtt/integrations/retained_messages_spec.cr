require "../spec_helper.cr"

module MqttSpecs
  extend MqttHelpers
  extend MqttMatchers

  private class RetainedDeliveryGate
    include LavinMQ::MQTT::Subscriber
    getter waiting = Channel(Nil).new
    getter resume = Channel(Nil).new

    def deliver(msg : LavinMQ::Message, filter : String, ctx : LavinMQ::MQTT::PublishContext) : Bool
      @waiting.close
      @resume.receive?
      true
    end
  end

  describe "retained messages" do
    {0u8, 1u8, 2u8}.each do |published|
      it "caps retained QoS #{published} at every subscription level after restart [MQTT-3.8.4-6]" do
        with_server(clean_dir: false) do |server|
          with_client_io(server) do |io|
            connect(io, client_id: "pub", clean_session: true)
            if published == 2
              publish_qos2(io, 7u16, topic: "a/b", retain: true)
            else
              publish(io, topic: "a/b", qos: published, retain: true)
            end
            pingpong(io)
          end
        end
        with_server do |server|
          levels = {0u8, 1u8, 2u8}.map do |granted|
            with_client_io(server) do |io|
              connect(io, client_id: "sub-#{granted}", clean_session: true)
              subscribe(io, topic_filters: mk_topic_filters({"a/#", granted}), expect_response: false)
              # A retained PUBLISH can arrive before SUBACK.
              packets = {read_packet(io), read_packet(io)}
              packets.count(&.is_a?(MQTT::Protocol::SubAck)).should eq 1
              msg = packets.find!(&.is_a?(MQTT::Protocol::Publish)).as(MQTT::Protocol::Publish)
              msg.retain?.should be_true
              msg.payload.should eq "data".to_slice
              msg.qos
            end
          end
          levels.should eq({0u8, Math.min(1u8, published), published})
        end
      end
    end

    it "does not deliver an earlier live publish to a wildcard added during fan-out" do
      with_server do |server|
        with_client_io(server) do |pub|
          connect(pub, client_id: "pub")
          gate = RetainedDeliveryGate.new
          server.vhosts["/"].mqtt_subscription_tree.subscribe("a/b", gate, LavinMQ::MQTT::SubscriptionOptions.new(0u8))
          with_client_io(server) do |sub|
            connect(sub, client_id: "sub")
            publish(pub, topic: "a/b", qos: 0u8, payload: "early".to_slice)
            begin
              wait_for { gate.waiting.closed? }
              subscribe(sub, topic_filters: mk_topic_filters({"a/#", 0u8}))
            ensure
              gate.resume.close
            end
            publish(pub, topic: "a/c", qos: 0u8, payload: "later".to_slice)
            read_publish(sub).payload.should eq "later".to_slice
          end
        end
      end
    end

    it "replays a replacement only once to a subscription added during live delivery" do
      with_server do |server|
        with_client_io(server) do |pub|
          connect(pub, client_id: "pub")
          publish(pub, topic: "a/b", qos: 1u8, retain: true, payload: "old".to_slice)
          gate = RetainedDeliveryGate.new
          server.vhosts["/"].mqtt_subscription_tree.subscribe("a/b", gate, LavinMQ::MQTT::SubscriptionOptions.new(1u8))
          with_client_io(server) do |sub|
            connect(sub, client_id: "sub")
            publish(pub, topic: "a/b", qos: 2u8, packet_id: 7u16, retain: true,
              payload: "new".to_slice, expect_response: false)
            begin
              wait_for { gate.waiting.closed? }
              subscribe(sub, topic_filters: mk_topic_filters({"a/#", 1u8}), expect_response: false)
              packets = {read_packet(sub), read_packet(sub)}
              packets.count(&.is_a?(MQTT::Protocol::SubAck)).should eq 1
              msg = packets.find!(&.is_a?(MQTT::Protocol::Publish)).as(MQTT::Protocol::Publish)
              msg.retain?.should be_true
              msg.payload.should eq "new".to_slice
              msg.qos.should eq 1u8
              puback(sub, msg.packet_id)
            ensure
              gate.resume.close
            end
            read_packet(pub).should be_a(MQTT::Protocol::PubRec)
            pubrel(pub, 7u16)
            read_packet(pub).should be_a(MQTT::Protocol::PubComp)
            expect_no_packet(sub)
          end
        end
      end
    end

    it "does not block retained publishes while a subscribe waits on the definitions lock" do
      with_server do |server|
        vhost = server.vhosts["/"]
        broker = server.mqtt_server.broker("/")
        with_client_io(server) do |sub|
          connect(sub, client_id: "sub", clean_session: false)
          subscribe(sub, topic_filters: mk_topic_filters({"init", 1u8}))
          session = vhost.session("mqtt.sub")
          with_client_io(server) do |pub|
            connect(pub, client_id: "pub", clean_session: true)
            sub_started = Channel(Nil).new
            sub_done = Channel(MQTT::Protocol::SubAck::ReturnCode).new
            vhost.synchronize_definitions do
              spawn do
                sub_started.close
                sub_done.send(broker.grant(session, subtopic("a/#", 1u8)))
              end
              sub_started.receive?
              5.times { Fiber.yield }

              pub_done = Channel(Nil).new
              spawn do
                publish(pub, topic: "a/b", qos: 1u8, retain: true, payload: "v1".to_slice)
                pub_done.close
              end
              select
              when pub_done.receive?
              when timeout(2.seconds)
                fail "retained publish blocked on subscribe waiting for definitions lock"
              end
            end
            sub_done.receive.should eq MQTT::Protocol::SubAck::ReturnCode::QoS1
            msg = read_publish(sub)
            msg.retain?.should be_true
            msg.payload.should eq "v1".to_slice
            puback(sub, msg.packet_id)
            expect_no_packet(sub)
          end
        end
      end
    end

    it "replays retained messages concurrently across subscribers without holding the definitions lock" do
      with_server do |server|
        vhost = server.vhosts["/"]
        broker = server.mqtt_server.broker("/")
        with_client_io(server) do |pub|
          connect(pub, client_id: "pub", clean_session: true)
          publish(pub, topic: "a/b", qos: 1u8, retain: true, payload: "old".to_slice)

          with_client_io(server) do |sub1|
            connect(sub1, client_id: "sub1", clean_session: false)
            subscribe(sub1, topic_filters: mk_topic_filters({"a/b", 1u8}), expect_response: false)
            packets = {read_packet(sub1), read_packet(sub1)}
            first = packets.find!(&.is_a?(MQTT::Protocol::Publish)).as(MQTT::Protocol::Publish)
            puback(sub1, first.packet_id)
            session1 = vhost.session("mqtt.sub1")

            with_client_io(server) do |sub2|
              connect(sub2, client_id: "sub2", clean_session: false)
              sub1_started = Channel(Nil).new
              sub1_done = Channel(MQTT::Protocol::SubAck::ReturnCode).new
              pub_done = Channel(Nil).new

              session1.@msg_store_lock.synchronize do
                spawn do
                  sub1_started.close
                  sub1_done.send(broker.grant(session1, subtopic("a/b", 1u8)))
                end
                sub1_started.receive?
                5.times { Fiber.yield }

                # The definitions lock must be free during retained replay.
                vhost.synchronize_definitions { true }.should be_true

                # Another subscriber can replay retained messages concurrently.
                sub2_done = Channel(Nil).new
                spawn do
                  subscribe(sub2, topic_filters: mk_topic_filters({"a/b", 1u8}), expect_response: false)
                  sub2_packets = {read_packet(sub2), read_packet(sub2)}
                  sub2_packets.count(&.is_a?(MQTT::Protocol::SubAck)).should eq 1
                  msg2 = sub2_packets.find!(&.is_a?(MQTT::Protocol::Publish)).as(MQTT::Protocol::Publish)
                  msg2.retain?.should be_true
                  msg2.payload.should eq "old".to_slice
                  puback(sub2, msg2.packet_id)
                  sub2_done.close
                end
                select
                when sub2_done.receive?
                when timeout(2.seconds)
                  fail "concurrent subscribe blocked on another subscriber's retained replay"
                end

                # A retained replacement waits for replay so it arrives after the old value.
                spawn do
                  publish(pub, topic: "a/b", qos: 1u8, retain: true, payload: "new".to_slice)
                  pub_done.close
                end
                5.times { Fiber.yield }
              end

              sub1_done.receive.should eq MQTT::Protocol::SubAck::ReturnCode::QoS1
              pub_done.receive?
              replayed = read_publish(sub1)
              replayed.retain?.should be_true
              replayed.payload.should eq "old".to_slice
              puback(sub1, replayed.packet_id)
              live = read_publish(sub1)
              live.retain?.should be_false
              live.payload.should eq "new".to_slice
              puback(sub1, live.packet_id)
              expect_no_packet(sub1)
            end
          end
        end
      end
    end

    it "retained messages are received on subscribe" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "publisher")
          publish(io, topic: "a/b", qos: 1u8, retain: true)
          disconnect(io)
        end

        with_client_io(server) do |io|
          connect(io, client_id: "subscriber")
          subscribe(io, topic_filters: [subtopic("a/b")])
          pub = read_packet(io).as(MQTT::Protocol::Publish)
          pub.topic.should eq("a/b")
          pub.retain?.should be_true
          disconnect(io)
        end
      end
    end

    it "retain flag is 0 if there is an established subscription [MQTT-3.3.1-9]" do
      with_server do |server|
        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "sub")
          topic_filters = mk_topic_filters({"test", 0})
          subscribe(sub_io, topic_filters: topic_filters)

          with_client_io(server) do |pub_io|
            connect(pub_io, client_id: "pub")
            publish(pub_io, topic: "test", qos: 0u8, retain: true)
          end

          msg = read_packet(sub_io).as(MQTT::Protocol::Publish)
          msg.retain?.should be_false
        end
      end
    end

    it "retained messages are redelivered for subscriptions with qos1" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "publisher")
          publish(io, topic: "a/b", qos: 1u8, retain: true)
          disconnect(io)
        end

        with_client_io(server) do |io|
          connect(io, client_id: "subscriber")
          subscribe(io, topic_filters: [subtopic("a/b", 1u8)])
          # Dont ack
          pub = read_packet(io).as(MQTT::Protocol::Publish)
          pub.qos.should eq(1u8)
          pub.topic.should eq("a/b")
          pub.retain?.should be_true
          pub.dup?.should be_false
        end

        with_client_io(server) do |io|
          connect(io, client_id: "subscriber")
          pub = read_packet(io).as(MQTT::Protocol::Publish)
          pub.qos.should eq(1u8)
          pub.topic.should eq("a/b")
          pub.retain?.should be_true
          pub.dup?.should be_true
          puback(io, pub.packet_id)
        end
      end
    end

    it "does not retain a message with a topic longer than 255 bytes" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "publisher")
          expect_raises(IO::Error) do
            publish(io, topic: "a/#{"x" * 300}", qos: 1u8, retain: true)
          end
        end

        with_client_io(server) do |io|
          connect(io, client_id: "publisher")
          publish(io, topic: "a/b", qos: 1u8, retain: true).should be_a(MQTT::Protocol::PubAck)
          disconnect(io)
        end

        with_client_io(server) do |io|
          connect(io, client_id: "subscriber")
          suback = subscribe(io, topic_filters: [subtopic("#")])
          suback.as(MQTT::Protocol::SubAck).return_codes.should eq [MQTT::Protocol::SubAck::ReturnCode::QoS0]
          read_publish(io).topic.should eq "a/b"
          disconnect(io)
        end
      end
    end
  end
end
