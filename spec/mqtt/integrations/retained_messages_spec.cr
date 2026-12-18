require "../spec_helper.cr"

module MqttSpecs
  extend MqttHelpers
  extend MqttMatchers

  # Pause after matching, before a retained publication changes the store.
  class RetainedCheck
    include LavinMQ::MQTT::Subscriber
    getter waiting = Channel(Nil).new
    getter resume = Channel(Nil).new

    def check_publish(msg : LavinMQ::Message, qos : UInt8, filter : String, ctx : LavinMQ::MQTT::PublishContext) : Nil
      @waiting.close
      @resume.receive?
    end

    def deliver(msg : LavinMQ::Message, filter : String, ctx : LavinMQ::MQTT::PublishContext) : Bool
      true
    end
  end

  describe "retained messages" do
    it "replays the replacement once to a subscriber joining during the retained publish check" do
      with_server do |server|
        with_client_io(server) do |pub|
          connect(pub, client_id: "pub")
          publish(pub, topic: "a/b", qos: 1u8, retain: true, payload: "old".to_slice)
          gate = RetainedCheck.new
          server.vhosts["/"].mqtt_subscription_tree.subscribe("a/#", gate, 1u8)
          with_client_io(server) do |sub|
            connect(sub, client_id: "sub")
            publish(pub, topic: "a/b", qos: 2u8, packet_id: 7u16, retain: true,
              payload: "new".to_slice, expect_response: false)
            begin
              wait_for { gate.waiting.closed? }
              subscribe(sub, topic_filters: mk_topic_filters({"a/b", 1u8}), expect_response: false)
              socket = sub.io.as(TCPSocket)
              socket.read_timeout = 150.milliseconds
              first = read_packet(sub)
              socket.read_timeout = 2.seconds
            ensure
              gate.resume.close
            end
            read_packet(pub).should be_a(MQTT::Protocol::PubRec)
            (first || read_packet(sub)).should be_a(MQTT::Protocol::SubAck)
            packet = read_publish(sub)
            packet.retain?.should be_true
            packet.payload.should eq "new".to_slice
            packet.qos.should eq 1
            expect_no_packet(sub)
          end
        end
      end
    end

    {0u8, 1u8, 2u8}.each do |qos|
      it "preserves retained QoS #{qos} on a QoS 2 subscription after restart" do
        with_server(clean_dir: false) do |server|
          with_client_io(server) do |pub|
            connect(pub, client_id: "pub")
            if qos == 2
              publish_qos2(pub, 7u16, topic: "a/b", retain: true)
            else
              publish(pub, topic: "a/b", qos: qos, retain: true)
            end
            pingpong(pub)
          end
        end
        with_server do |server|
          with_client_io(server) do |sub|
            connect(sub, client_id: "sub")
            subscribe(sub, topic_filters: mk_topic_filters({"a/#", 2u8}))
            msg = read_packet(sub).as(MQTT::Protocol::Publish)
            msg.retain?.should be_true
            msg.qos.should eq qos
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
