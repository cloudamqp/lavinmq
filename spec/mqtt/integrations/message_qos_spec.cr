require "../spec_helper.cr"

# Runs right after a packet is written, before #send returns to its caller, as
# when the client's fiber, on another thread, reads the reply to it first
class LavinMQ::MQTT::Client
  class_property after_send_hook : Proc(LavinMQ::MQTT::Client, MQTT::Protocol::Packet, Nil)? = nil

  def send(packet, flush = true)
    result = previous_def
    @@after_send_hook.try &.call(self, packet)
    result
  end
end

module MqttSpecs
  extend MqttHelpers
  extend MqttMatchers
  describe "message qos" do
    # The deliver loop must record a QoS 1 delivery as in flight before its
    # send returns, otherwise a PUBACK read in between finds nothing to ack
    # and the client is disconnected
    it "accepts a PUBACK read before the send of its PUBLISH has returned" do
      LavinMQ::MQTT::Client.after_send_hook = ->(client : LavinMQ::MQTT::Client, packet : MQTT::Protocol::Packet) do
        if packet.is_a?(MQTT::Protocol::Publish) && (id = packet.packet_id)
          client.receive_puback(MQTT::Protocol::PubAck.new(id))
        end
        nil
      end
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))

          with_client_io(server) do |publisher_io|
            connect(publisher_io, client_id: "publisher")
            publish(publisher_io, topic: "a/b", qos: 1u8)
            disconnect(publisher_io)
          end

          read_publish(io).qos.should eq 1u8
          io.should be_drained # still connected
          session = server.vhosts["/"].session("mqtt.client_id")
          should_eventually(eq 0) { session.unacked_count }
          session.message_count.should eq 0
          disconnect(io)
        end
      end
    ensure
      LavinMQ::MQTT::Client.after_send_hook = nil
    end

    it "both qos bits can't be set [MQTT-3.3.1-4]" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          temp_io = IO::Memory.new
          publish(MQTT::Protocol::IO.new(temp_io), topic: "a/b", qos: 1u8, expect_response: false)
          pub_pkt = temp_io.to_slice
          pub_pkt[0] |= 0b0000_0110u8
          io.write pub_pkt

          io.should be_closed
        end
      end
    end

    it "delivers at the lower of the publish and the subscription qos [MQTT-3.8.4-6]" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          topic_filters = mk_topic_filters({"a/b", 0u8})
          subscribe(io, topic_filters: topic_filters)

          with_client_io(server) do |publisher_io|
            connect(publisher_io, client_id: "publisher")
            publish(publisher_io, topic: "a/b", qos: 0u8)
            publish(publisher_io, topic: "a/b", qos: 1u8)
            disconnect(publisher_io)
          end

          pub1 = MQTT::Protocol::Packet.from_io(io).as(MQTT::Protocol::Publish)
          pub1.qos.should eq(0u8)
          pub1.dup?.should be_false
          pub2 = MQTT::Protocol::Packet.from_io(io).as(MQTT::Protocol::Publish)
          pub2.qos.should eq(0u8)
          pub2.dup?.should be_false

          disconnect(io)
        end
      end
    end

    it "does not raise a qos 0 publish to the subscription's qos [MQTT-3.8.4-6]" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))

          with_client_io(server) do |publisher_io|
            connect(publisher_io, client_id: "publisher")
            publish(publisher_io, topic: "a/b", qos: 0u8)
            disconnect(publisher_io)
          end

          pub = read_publish(io)
          pub.qos.should eq 0u8

          disconnect(io)
        end
      end
    end

    it "qos1 messages are stored for offline sessions [MQTT-3.1.2-5]" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          topic_filters = mk_topic_filters({"a/b", 1u8})
          subscribe(io, topic_filters: topic_filters)
          disconnect(io)
        end

        with_client_io(server) do |publisher_io|
          connect(publisher_io, client_id: "publisher")
          100.times do
            publish(publisher_io, topic: "a/b", qos: 1u8)
          end
          disconnect(publisher_io)
        end

        with_client_io(server) do |io|
          connect(io)
          100.times do
            pkt = read_packet(io)
            pkt.should be_a(MQTT::Protocol::Publish)
            if pub = pkt.as?(MQTT::Protocol::Publish)
              puback(io, pub.packet_id)
            end
          end
          disconnect(io)
        end
      end
    end

    it "acked qos1 message won't be sent again" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          topic_filters = mk_topic_filters({"a/b", 1u8})
          subscribe(io, topic_filters: topic_filters)

          with_client_io(server) do |publisher_io|
            connect(publisher_io, client_id: "publisher")
            publish(publisher_io, topic: "a/b", payload: "1".to_slice, qos: 1u8)
            publish(publisher_io, topic: "a/b", payload: "2".to_slice, qos: 1u8)
            pingpong(publisher_io)
            disconnect(publisher_io)
          end

          pkt = read_packet(io)
          if pub = pkt.as?(MQTT::Protocol::Publish)
            pub.payload.should eq("1".to_slice)
            puback(io, pub.packet_id)
          else
            fail "Expected a publish packet"
          end
          pingpong(io)
          disconnect(io)
        end

        with_client_io(server) do |io|
          connect(io)
          pkt = read_packet(io)
          if pub = pkt.as?(MQTT::Protocol::Publish)
            pub.payload.should eq("2".to_slice)
            puback(io, pub.packet_id)
          else
            fail "Expected a publish packet"
          end
          disconnect(io)
        end
      end
    end

    it "acks must not be ordered" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          topic_filters = mk_topic_filters({"a/b", 1u8})
          subscribe(io, topic_filters: topic_filters)

          with_client_io(server) do |publisher_io|
            connect(publisher_io, client_id: "publisher")
            10.times do |i|
              publish(publisher_io, topic: "a/b", payload: "#{i}".to_slice, qos: 1u8)
            end
            pingpong(publisher_io)
            disconnect(publisher_io)
          end

          pubs = Array(MQTT::Protocol::Publish).new(9) do
            read_packet(io).as(MQTT::Protocol::Publish)
          end
          pubs.shuffle!
          pubs.each { |packet| puback(io, packet.packet_id) }
          pingpong(io)
          disconnect(io)
        end

        with_client_io(server) do |io|
          connect(io)
          pub = read_packet(io).as(MQTT::Protocol::Publish)
          pub.dup?.should be_true
          pub.payload.should eq("9".to_slice)
          pingpong(io)
          disconnect(io)
        end
      end
    end

    it "cannot ack invalid packet id" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          # we need to subscribe in order to have a session
          topic_filters = mk_topic_filters({"a/b", 1u8})
          subscribe(io, topic_filters: topic_filters)
          puback(io, 123u16)

          expect_raises(IO::Error) do
            read_packet(io)
          end
        end
      end
    end

    it "cannot ack a message twice" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          topic_filters = mk_topic_filters({"a/b", 1u8})
          subscribe(io, topic_filters: topic_filters)

          with_client_io(server) do |publisher_io|
            connect(publisher_io, client_id: "publisher")
            publish(publisher_io, topic: "a/b", qos: 1u8)
            disconnect(publisher_io)
          end

          pub = read_packet(io).as(MQTT::Protocol::Publish)

          puback(io, pub.packet_id)

          # Sending the second ack make the server close the connection
          puback(io, pub.packet_id)

          io.should be_closed
        end
      end
    end

    it "qos1 unacked messages re-sent in the initial order [MQTT-4.6.0-1]" do
      max_inflight_messages = 10
      # We'll only ACK odd packet ids, and the first id is 1, so if we don't
      # do -1 the last packet (id=20) won't be sent because we've reached max
      # inflight with all odd ids.
      number_of_messages = (max_inflight_messages * 2 - 1).to_u16
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "subscriber")
          topic_filters = mk_topic_filters({"a/b", 1u8})
          subscribe(io, topic_filters: topic_filters)

          with_client_io(server) do |publisher_io|
            connect(publisher_io, client_id: "publisher")
            number_of_messages.times do |i|
              data = Bytes.new(sizeof(UInt16))
              IO::ByteFormat::SystemEndian.encode(i, data)
              publish(publisher_io, topic: "a/b", payload: data, qos: 1u8)
            end
            disconnect(publisher_io)
          end

          # Read all messages, but only ack every second
          # sync = Spectator::Synchronizer.new
          sync = Channel(Bool).new(1)
          spawn(name: "read msgs") do
            number_of_messages.times do |i|
              pkt = read_packet(io)
              pub = pkt.should be_a(MQTT::Protocol::Publish)
              # We only ack odd packet ids
              puback(io, pub.packet_id) if (i % 2) > 0
            end
            sync.send true
            # sync.done
          end
          select
          when sync.receive
          when timeout(3.seconds)
            fail "Timeout first read"
          end
          # sync.synchronize(timeout: 3.second, msg: "Timeout first read")
          disconnect(io)
        end

        # We should now get the 50 messages we didn't ack previously, and in order
        with_client_io(server) do |io|
          connect(io, client_id: "subscriber")
          # sync = Spectator::Synchronizer.new
          sync = Channel(Bool).new(1)
          spawn(name: "read msgs") do
            (number_of_messages // 2).times do |i|
              pkt = read_packet(io)
              pkt.should be_a(MQTT::Protocol::Publish)
              pub = pkt.as(MQTT::Protocol::Publish)
              puback(io, pub.packet_id)
              data = IO::ByteFormat::SystemEndian.decode(UInt16, pub.payload)
              data.should eq(i * 2)
            end
            sync.send true
            # sync.done
          end
          select
          when sync.receive
          when timeout(3.seconds)
            puts "Timeout second read"
          end
          # sync.synchronize(timeout: 3.second, msg: "Timeout second read")
          disconnect(io)
        end
      end
    end

    describe "max inflight messages" do
      it "delivery halts at the inflight limit" do
        LavinMQ::Config.instance.max_inflight_messages = 3u16
        with_server do |server|
          with_client_io(server) do |io|
            connect(io, client_id: "subscriber")
            subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))

            with_client_io(server) do |pub_io|
              connect(pub_io, client_id: "publisher")
              4.times { |i| publish(pub_io, topic: "a/b", payload: "#{i}".to_slice, qos: 1u8) }
              disconnect(pub_io)
            end

            3.times { read_packet(io).should be_a(MQTT::Protocol::Publish) }
            expect_no_packet(io)

            disconnect(io)
          end
        end
      ensure
        LavinMQ::Config.instance.max_inflight_messages = UInt16::MAX
      end

      it "delivery resumes after acking", tags: "slow" do
        LavinMQ::Config.instance.max_inflight_messages = 3u16
        with_server do |server|
          with_client_io(server) do |io|
            connect(io, client_id: "subscriber")
            subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))

            with_client_io(server) do |pub_io|
              connect(pub_io, client_id: "publisher")
              4.times { |i| publish(pub_io, topic: "a/b", payload: "#{i}".to_slice, qos: 1u8) }
              disconnect(pub_io)
            end

            first = read_packet(io).as(MQTT::Protocol::Publish)
            2.times { read_packet(io).should be_a(MQTT::Protocol::Publish) }
            expect_no_packet(io)

            puback(io, first.packet_id)
            read_packet(io).should be_a(MQTT::Protocol::Publish)

            disconnect(io)
          end
        end
      ensure
        LavinMQ::Config.instance.max_inflight_messages = UInt16::MAX
      end

      it "never exceeds a limit that was lowered while messages were in flight" do
        LavinMQ::Config.instance.max_inflight_messages = 3u16
        with_server do |server|
          with_client_io(server) do |io|
            connect(io, client_id: "subscriber")
            subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))

            with_client_io(server) do |pub_io|
              connect(pub_io, client_id: "publisher")
              5.times { |i| publish(pub_io, topic: "a/b", payload: "#{i}".to_slice, qos: 1u8) }
              disconnect(pub_io)
            end

            first = read_publish(io)
            second = read_publish(io)
            third = read_publish(io)
            expect_no_packet(io)

            LavinMQ::Config.instance.max_inflight_messages = 1u16

            # Acking frees a slot, but two are still in flight against a limit of
            # one, so nothing may be sent.
            puback(io, first.packet_id)
            expect_no_packet(io)

            # Draining the rest brings the window back under the limit and
            # resumes delivery; a gate left closed on a stale reading would stall
            # here, with no ack left to re-open it.
            puback(io, second.packet_id)
            expect_no_packet(io)
            puback(io, third.packet_id)
            read_publish(io) # the fourth message, at last

            disconnect(io)
          end
        end
      ensure
        LavinMQ::Config.instance.max_inflight_messages = UInt16::MAX
      end
    end

    it "should not enqueue messages with QoS 0 if no client is connected to the session" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          topic_filters = mk_topic_filters({"a/b", 0u8})
          subscribe(io, topic_filters: topic_filters)
          disconnect(io)
        end

        with_client_io(server) do |publisher_io|
          connect(publisher_io, client_id: "publisher")
          publish(publisher_io, topic: "a/b", qos: 0u8)
          # Publishes are routed in order, so once this is acked the QoS 0 one has been routed
          publish(publisher_io, topic: "sync", qos: 1u8)
          disconnect(publisher_io)
        end

        with_client_io(server) do |io|
          connect(io)
          # Answered once the session is attached, so QoS 0 publishes from now on are delivered
          ping(io)
          read_packet(io).should be_a(MQTT::Protocol::PingResp)
          with_client_io(server) do |publisher_io|
            connect(publisher_io, client_id: "publisher")
            publish(publisher_io, topic: "a/b", payload: "marker".to_slice, qos: 0u8)
            disconnect(publisher_io)
          end
          read_publish(io).payload.should eq("marker".to_slice)
          disconnect(io)
        end
      end
    end

    it "does not send packet id 0 after the packet id counter wraps [MQTT-2.3.1-1]" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "subscriber")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
          session = server.vhosts["/"].session("mqtt.subscriber")
          # As after handing out 65535 ids
          ids = session.@packet_ids
          pointerof(ids.@last_id).value = UInt16::MAX

          with_client_io(server) do |pub_io|
            connect(pub_io, client_id: "publisher")
            publish(pub_io, topic: "a/b", payload: "a".to_slice, qos: 1u8)
            disconnect(pub_io)
          end

          read_publish(io).packet_id.should eq 1u16
          disconnect(io)
        end
      end
    end

    it "hands out the last packet id when it is the only one free" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "subscriber")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
          session = server.vhosts["/"].session("mqtt.subscriber")
          # Reserve directly so a failed allocation cannot stall the delivery loop.
          ids = session.@packet_ids
          free = 100u16
          pointerof(ids.@last_id).value = free
          (1u16..UInt16::MAX).each { |id| ids.unknown_pubrec(id) unless id == free }
          sp = LavinMQ::SegmentPosition.new(1u32, 4u32, 10u32)
          ids.reserve(sp, 1u8, UInt16::MAX).should eq({free, false})
          # Nothing to requeue for the planted ids on disconnect
          ids.clear
          ids.delete(free)
          disconnect(io)
        end
      end
    end

    it "closes a publisher that sends a QoS 1 PUBLISH with packet id 0 [MQTT-2.3.1-1]" do
      with_server do |server|
        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "subscriber")
          subscribe(sub_io, topic_filters: mk_topic_filters({"a/b", 0u8}, {"will/t", 0u8}))

          with_client_io(server) do |io|
            will = MQTT::Protocol::Will.new(
              topic: "will/t", payload: "dead".to_slice, qos: 0u8, retain: false)
            connect(io, client_id: "publisher", will: will)
            publish(io, topic: "a/b", payload: "1".to_slice, qos: 1u8,
              packet_id: 0u16, expect_response: false)
            io.should be_closed
          end

          # The Will, and not the publish with packet id 0
          pub = read_packet(sub_io).should be_a(MQTT::Protocol::Publish)
          pub.topic.should eq "will/t"
          pub.payload.should eq "dead".to_slice
          sub_io.should be_drained
          disconnect(sub_io)
        end
      end
    end
  end
end
