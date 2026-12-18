require "../spec_helper.cr"

class LavinMQ::MQTT::Session
  # Called directly, as a delivery through a `next_id` that wrongly returns
  # nil spins the deliver loop and hangs the spec instead of failing it
  def next_id_for_spec
    @packet_ids.next_id
  end
end

module MqttSpecs
  extend MqttHelpers
  extend MqttMatchers
  describe "message qos" do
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
          # A qos 0 subscription pins every delivery to qos 0, whatever it was
          # published at.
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

          # `read_publish` is what gives this teeth: it asserts the packet id is
          # absent at qos 0 and present above it, so an upgrade to qos 1 fails
          # here rather than silently delivering an acknowledgeable message the
          # publisher never asked to have acknowledged.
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
            # QoS 1: delivery is at the lower of the publish and subscription QoS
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
              # QoS 1: delivery is at the lower of the publish and subscription QoS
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
          pointerof(session.@packet_ids.@count).value = UInt16::MAX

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
          # Every id but the last one handed out is held, one short of the
          # default window of 65535
          free = 100u16
          pointerof(session.@packet_ids.@count).value = free
          held = LavinMQ::SegmentPosition.new(0u32, 0u32, 0u32)
          (1u16..UInt16::MAX).each { |id| session.@packet_ids.book(id, held, 1u8) unless id == free }

          session.next_id_for_spec.should eq free
          # Nothing to requeue for the planted ids on disconnect
          session.@packet_ids.@entries.clear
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

describe MQTT::Protocol::Packet do
  it "uses zero flags on PUBCOMP and rejects malformed acknowledgements" do
    bytes = Bytes[0x70, 2, 0x12, 0x34]
    MQTT::Protocol::PubComp.new(0x1234u16).to_slice.should eq bytes
    MQTT::Protocol::Packet.from_io(IO::Memory.new(bytes)).as(MQTT::Protocol::PubComp).packet_id.should eq 0x1234
    {0x40, 0x50, 0x62, 0x70}.each do |header|
      {Bytes[header ^ 2, 2, 0, 1], Bytes[header, 1, 0, 1], Bytes[header, 3, 0, 1, 0]}.each do |frame|
        expect_raises(MQTT::Protocol::Error::PacketDecode) { MQTT::Protocol::Packet.from_io(IO::Memory.new(frame)) }
      end
    end
  end
end

module MqttSpecs
  extend MqttHelpers
  extend MqttMatchers

  # Publishes two QoS 2 messages through the full receiver-side handshake from a
  # throwaway connection, so the client under test is only ever the subscriber.
  def self.publish_two_qos2(server, topic)
    with_client_io(server) do |pub_io|
      connect(pub_io, client_id: "publisher")
      2.times do |i|
        id = (i + 1).to_u16
        publish(pub_io, topic: topic, payload: i.to_s.to_slice, qos: 2u8, packet_id: id)
        pubrel(pub_io, id)
        read_packet(pub_io).should be_a(MQTT::Protocol::PubComp)
      end
      disconnect(pub_io)
    end
  end

  describe "qos2 as receiver" do
    {
      "PUBREL flags 0"     => Bytes[0x60, 2, 0, 7],
      "PUBREC flags 2"     => Bytes[0x52, 2, 0, 7],
      "PUBCOMP flags 2"    => Bytes[0x72, 2, 0, 7],
      "PUBREC length 3"    => Bytes[0x50, 3, 0, 7, 0],
      "PUBCOMP length 3"   => Bytes[0x70, 3, 0, 7, 0],
      "PUBREL length 3"    => Bytes[0x62, 3, 0, 7, 0],
      "PUBREL packet id 0" => Bytes[0x62, 2, 0, 0],
      "PUBREC packet id 0" => Bytes[0x50, 2, 0, 0],
    }.each do |name, frame|
      it "closes the connection on #{name}" do
        with_server do |server|
          with_client_io(server) do |io|
            connect(io, client_id: "c", clean_session: false)
            publish(io, topic: "a/b", qos: 2u8, packet_id: 7u16)
            io.write frame
            io.flush
            io.should be_closed
          end
        end
      end
    end

    it "keeps clean publisher receipts in memory" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "c", clean_session: true)
          subscribe(io, topic_filters: mk_topic_filters({"other", 1u8}))
          publish(io, topic: "a/b", qos: 2u8, packet_id: 7u16)
          session = client_session(server, "c")
          File.exists?(session.@journal_path).should be_false
          pubrel(io, 7u16)
          read_packet(io).should be_a(MQTT::Protocol::PubComp)
          File.exists?(session.@journal_path).should be_false
        end
      end
    end

    {0u8, 1u8, 2u8}.each do |qos|
      it "reports Session Present #{qos == 2} after a publish-only session at QoS #{qos}" do
        with_server do |server|
          with_client_io(server) do |io|
            connect(io, client_id: "c", clean_session: false)
            case qos
            when 0 then publish(io, topic: "a/b", qos: 0u8)
            when 1 then publish(io, topic: "a/b", qos: 1u8, packet_id: 7u16)
            when 2 then publish_qos2(io, 7u16, topic: "a/b")
            end
            pingpong(io)
            disconnect(io)
          end
          with_client_io(server) do |io|
            ack = connect(io, client_id: "c", clean_session: false).as(MQTT::Protocol::Connack)
            ack.session_present?.should eq(qos == 2)
          end
        end
      end
    end

    {"PUBLISH", "SUBSCRIBE", "UNSUBSCRIBE"}.each do |kind|
      it "closes on a #{kind} reusing a held inbound id and still accepts a QoS 2 retransmission" do
        with_server do |server|
          with_client_io(server) do |io|
            connect(io, client_id: "c")
            publish(io, topic: "a/b", qos: 2u8, packet_id: 7u16)
            case kind
            when "PUBLISH"     then publish(io, topic: "a/b", qos: 1u8, packet_id: 7u16, expect_response: false)
            when "SUBSCRIBE"   then subscribe(io, topic_filters: mk_topic_filters({"a", 1u8}), packet_id: 7u16, expect_response: false)
            when "UNSUBSCRIBE" then unsubscribe(io, ["a"], packet_id: 7u16, expect_response: false)
            end
            io.should be_closed
          end
          with_client_io(server) do |io|
            connect(io, client_id: "c")
            publish_qos2(io, 7u16, topic: "a/b", dup: true)
          end
        end
      end
    end

    it "delivers a re-sent QoS 2 publish only once [MQTT-4.3.3-2]" do
      with_server do |server|
        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "subscriber")
          # QoS 0 subscription, so the outbound handshake plays no part here.
          subscribe(sub_io, topic_filters: mk_topic_filters({"a/b", 0u8}))

          with_client_io(server) do |io|
            connect(io, client_id: "publisher")
            # Same id twice, never released: both get a PUBREC, one is routed.
            publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16)
            publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16, dup: true)
            disconnect(io)
          end

          String.new(read_publish(sub_io).payload).should eq "1"
          expect_no_packet(sub_io)

          disconnect(sub_io)
        end
      end
    end

    it "treats a repeat of a released packet id as a new message" do
      with_server do |server|
        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "subscriber")
          subscribe(sub_io, topic_filters: mk_topic_filters({"a/b", 0u8}))

          with_client_io(server) do |io|
            connect(io, client_id: "publisher")
            publish_qos2(io, 7u16, topic: "a/b", payload: "1".to_slice)
            # The PUBREL above released id 7, so it is free to name a second
            # message rather than being deduped against the first.
            publish_qos2(io, 7u16, topic: "a/b", payload: "2".to_slice)
            disconnect(io)
          end

          String.new(read_publish(sub_io).payload).should eq "1"
          String.new(read_publish(sub_io).payload).should eq "2"

          disconnect(sub_io)
        end
      end
    end

    it "answers PUBCOMP to a PUBREL for an unknown packet id" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "publisher")

          pubrel(io, 99u16)
          read_packet(io).should be_a(MQTT::Protocol::PubComp)
          # The client can keep using the connection after an unknown PUBREL.
          io.should be_drained

          disconnect(io)
        end
      end
    end

    it "closes a publisher that sends packet id 0 [MQTT-2.3.1-1]" do
      with_server do |server|
        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "subscriber")
          subscribe(sub_io, topic_filters: mk_topic_filters({"a/b", 0u8}))

          {1u8, 2u8}.each do |qos|
            with_client_io(server) do |io|
              connect(io, client_id: "publisher")
              publish(io, topic: "a/b", payload: "1".to_slice, qos: qos,
                packet_id: 0u16, expect_response: false)
              io.should be_closed
            end
          end

          # Neither was routed.
          expect_no_packet(sub_io)

          disconnect(sub_io)
        end
      end
    end

    it "closes a client that acknowledges with packet id 0 [MQTT-2.3.1-1]" do
      with_server do |server|
        {:pubrel, :pubrec, :pubcomp}.each do |type|
          with_client_io(server) do |io|
            connect(io, client_id: "client")
            case type
            when :pubrel then pubrel(io, 0u16)
            when :pubrec then pubrec(io, 0u16)
            else              pubcomp(io, 0u16)
            end
            io.should be_closed
          end
        end
      end
    end

    it "lets a publisher pipeline more QoS 2 publishes than the outbound window" do
      # `max_inflight_messages` is the server's outbound window and says nothing
      # about how many ids a publisher may hold.
      LavinMQ::Config.instance.max_inflight_messages = 1u16
      with_server do |server|
        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "subscriber")
          subscribe(sub_io, topic_filters: mk_topic_filters({"a/b", 0u8}))

          with_client_io(server) do |io|
            connect(io, client_id: "publisher")
            # Three unreleased ids at once, three times the window.
            3.times do |i|
              publish(io, topic: "a/b", payload: i.to_s.to_slice, qos: 2u8,
                packet_id: (i + 1).to_u16, expect_response: false)
            end
            3.times { read_packet(io).should be_a(MQTT::Protocol::PubRec) }
            3.times { |i| pubrel(io, (i + 1).to_u16) }
            3.times { read_packet(io).should be_a(MQTT::Protocol::PubComp) }
            disconnect(io)
          end

          3.times { |i| String.new(read_publish(sub_io).payload).should eq i.to_s }

          disconnect(sub_io)
        end
      end
    ensure
      LavinMQ::Config.instance.max_inflight_messages = UInt16::MAX
    end

    it "keeps inbound QoS 2 state across a persistent reconnect [MQTT-4.4.0-1]" do
      with_server do |server|
        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "subscriber")
          subscribe(sub_io, topic_filters: mk_topic_filters({"a/b", 0u8}))

          # Publish-only: the session comes from CONNECT, not from a SUBSCRIBE.
          with_client_io(server) do |io|
            connect(io, client_id: "publisher", clean_session: false)
            publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16)
            # Gone without releasing the id.
          end

          with_client_io(server) do |io|
            connect(io, client_id: "publisher", clean_session: false)
            publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16, dup: true)
            pubrel(io, 7u16)
            read_packet(io).should be_a(MQTT::Protocol::PubComp)
            disconnect(io)
          end

          String.new(read_publish(sub_io).payload).should eq "1"
          expect_no_packet(sub_io)

          disconnect(sub_io)
        end
      end
    end

    it "routes a re-send of a QoS 2 publish refused during the disk alarm" do
      with_server do |server|
        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "subscriber")
          subscribe(sub_io, topic_filters: mk_topic_filters({"a/b", 0u8}))

          # Keeps the stats loop from starting flow again
          LavinMQ::Config.instance.free_disk_min = Int64::MAX
          server.flow(false)
          with_client_io(server) do |io|
            connect(io, client_id: "publisher", clean_session: false)
            publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16, expect_response: false)
            io.should be_closed
          end
          LavinMQ::Config.instance.free_disk_min = 0
          server.flow(true)

          # Had the refused publish kept id 7, this would be deduped and lost
          with_client_io(server) do |io|
            connect(io, client_id: "publisher", clean_session: false)
            publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16, dup: true)
            pubrel(io, 7u16)
            read_packet(io).should be_a(MQTT::Protocol::PubComp)
            disconnect(io)
          end

          String.new(read_publish(sub_io).payload).should eq "1"
          expect_no_packet(sub_io)

          disconnect(sub_io)
        end
      end
    ensure
      LavinMQ::Config.instance.free_disk_min = 0
    end

    it "drops inbound QoS 2 state on a clean session [MQTT-3.1.2-6]" do
      with_server do |server|
        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "subscriber")
          subscribe(sub_io, topic_filters: mk_topic_filters({"a/b", 0u8}))

          with_client_io(server) do |io|
            connect(io, client_id: "publisher", clean_session: false)
            publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16)
          end

          # A clean CONNECT discards the held id, so the re-send is routed
          # again. The mirror of the spec above.
          with_client_io(server) do |io|
            connect(io, client_id: "publisher", clean_session: true)
            publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16, dup: true)
            pubrel(io, 7u16)
            read_packet(io).should be_a(MQTT::Protocol::PubComp)
            disconnect(io)
          end

          String.new(read_publish(sub_io).payload).should eq "1"
          String.new(read_publish(sub_io).payload).should eq "1"

          disconnect(sub_io)
        end
      end
    end

    it "accepts a re-send at max_awaiting_pubrel but closes on a new packet id" do
      LavinMQ::Config.instance.max_awaiting_pubrel = 1u16
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "publisher")
          publish(io, topic: "a/b", qos: 2u8, packet_id: 1u16)
          # A held id is not a new one, so its re-send is answered with PUBREC
          publish(io, topic: "a/b", qos: 2u8, packet_id: 1u16, dup: true)
          publish(io, topic: "a/b", qos: 2u8, packet_id: 2u16, expect_response: false)
          io.should be_closed
        end
      end
    ensure
      LavinMQ::Config.instance.max_awaiting_pubrel = UInt16::MAX
    end

    it "routes once to earlier subscribers when a later one closes mid fan-out" do
      with_server do |server|
        with_client_io(server) do |early|
          # Subscribed first, so the fan-out reaches it before the closing one
          connect(early, client_id: "early", clean_session: false)
          subscribe(early, topic_filters: mk_topic_filters({"a/b", 2u8}))
          with_client_io(server) do |closing_io|
            connect(closing_io, client_id: "closing", clean_session: false)
            subscribe(closing_io, topic_filters: mk_topic_filters({"a/b", 2u8}))
            closing = server.vhosts["/"].session("mqtt.closing")
            lock = closing.@msg_store_lock
            with_client_io(server) do |pub|
              connect(pub, client_id: "pub", clean_session: false)
              id = lock.synchronize do
                publish(pub, topic: "a/b", qos: 2u8, packet_id: 1u16, expect_response: false)
                # The first delivery proves fan-out started while the second store was locked.
                first = read_publish(early)
                closing.client = nil
                first.packet_id.should_not be_nil
              end
              closing.close
              pubrec(early, id)
              read_packet(early).should be_a(MQTT::Protocol::PubRel)
              pubcomp(early, id)
              # A failed fan-out would close the publisher, whose re-send is
              # then routed again
              read_packet(pub).should be_a(MQTT::Protocol::PubRec)
              pubrel(pub, 1u16)
              read_packet(pub).should be_a(MQTT::Protocol::PubComp)
            end
          end
          expect_no_packet(early)
        end
      end
    end
  end
end

module MqttSpecs
  describe "qos2 as sender" do
    it "counts each settled delivery once despite repeated and unknown PUBREC and PUBCOMP" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "s")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2u8}))
          with_client_io(server) do |pub|
            connect(pub, client_id: "pub")
            publish_qos2(pub, 1u16, topic: "a/b")
            publish(pub, topic: "a/b", qos: 1u8, packet_id: 2u16)
          end
          id = read_publish(io).packet_id.should_not be_nil
          other = read_publish(io).packet_id.should_not be_nil
          {id, id, 42u16}.each do |packet_id|
            pubrec(io, packet_id)
            read_packet(io).as(MQTT::Protocol::PubRel).packet_id.should eq packet_id
          end
          {id, id, 42u16, 43u16}.each { |packet_id| pubcomp(io, packet_id) }
          pingpong(io)
          session = client_session(server, "s")
          session.ack_count.should eq 1
          server.vhosts["/"].ack_count.should eq 1
          puback(io, other)
          pingpong(io)
          session.ack_count.should eq 2
          server.vhosts["/"].ack_count.should eq 2
          serve_metrics(server) do |http|
            metric = http.get("/metrics").body.lines.find!(&.starts_with?("lavinmq_global_messages_acknowledged_total "))
            metric.split.last.to_f.should eq 2
          end
          expect_no_packet(io)
        end
      end
    end

    it "holds the packet id against the inflight limit until PUBCOMP" do
      LavinMQ::Config.instance.max_inflight_messages = 1u16
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "subscriber")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2u8}))

          with_client_io(server) do |pub_io|
            connect(pub_io, client_id: "publisher")
            2.times do |i|
              publish(pub_io, topic: "a/b", payload: i.to_s.to_slice, qos: 2u8,
                packet_id: (i + 1).to_u16)
              pubrel(pub_io, (i + 1).to_u16)
              read_packet(pub_io).should be_a(MQTT::Protocol::PubComp)
            end
            disconnect(pub_io)
          end

          first = read_publish(io)
          String.new(first.payload).should eq "0"
          id = first.packet_id.should_not be_nil

          pubrec(io, id)
          read_packet(io).should be_a(MQTT::Protocol::PubRel)
          # The window is still full: the id is owed even though the message is
          # gone, so the second message must not be delivered yet.
          expect_no_packet(io)

          pubcomp(io, id)
          String.new(read_publish(io).payload).should eq "1"

          disconnect(io)
        end
      end
    ensure
      LavinMQ::Config.instance.max_inflight_messages = UInt16::MAX
    end

    it "parks delivery when every packet id is owed to a requeued message" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "subscriber")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
          session = server.vhosts["/"].session("mqtt.subscriber")
          # Owed to messages that are not in the store, so none of them is sent
          (1u16..UInt16::MAX).each do |id|
            session.@packet_ids.restore(id, LavinMQ::SegmentPosition.new(99u32, id.to_u32, 1u32))
          end

          with_client_io(server) do |pub_io|
            connect(pub_io, client_id: "publisher")
            publish(pub_io, topic: "a/b", payload: "a".to_slice, qos: 1u8)
            disconnect(pub_io)
          end

          # The window has room but no id is free: nothing is sent, and the
          # broker still answers
          wait_for { !session.@has_capacity.value }
          ping(io)
          read_packet(io).should be_a(MQTT::Protocol::PingResp)
          disconnect(io)
        end
      end
    end

    it "encodes PUBCOMP with the reserved flags at 0 [MQTT-3.7.1]" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "publisher")
          publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16)
          pubrel(io, 7u16)

          # Read as bytes, not as a packet: only PUBREL, SUBSCRIBE and
          # UNSUBSCRIBE carry 0b0010. [MQTT-2.2.2-2] requires a receiver to
          # close on bad reserved bits, though mosquitto does not enforce it.
          io.read_byte.should eq 0x70u8
          io.read_byte.should eq 2u8
          io.read_int.should eq 7u16

          disconnect(io)
        end
      end
    end

    it "accepts a conformant PUBCOMP" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "subscriber")
          pub = deliver_qos2(server, io)
          id = pub.packet_id.should_not be_nil

          pub.qos.should eq 2u8

          pubrec(io, id)
          read_packet(io).as(MQTT::Protocol::PubRel).packet_id.should eq id

          # Hand-built, not via `pubcomp`: this must assert on the bytes a real
          # client sends, not on whatever the shard encodes.
          io.write_bytes_raw(Bytes[0x70u8, 0x02u8, (id >> 8).to_u8, (id & 0xff).to_u8])
          io.should be_drained

          session = server.vhosts["/"].session("mqtt.subscriber")
          wait_for { session.@packet_ids.in_window.zero? }

          disconnect(io)
        end
      end
    end

    it "closes a subscriber that acknowledges a QoS 2 delivery with PUBACK, publishing its will [MQTT-4.8.0-1] [MQTT-3.1.2-8]" do
      # A QoS 2 delivery is settled by PUBREC [MQTT-4.3.3-1], so a PUBACK is a
      # protocol violation. 3.1.2.5 lists a close on a protocol error among the
      # situations in which the Will is published.
      with_server do |server|
        with_client_io(server) do |watcher|
          connect(watcher, client_id: "will-watcher")
          subscribe(watcher, topic_filters: mk_topic_filters({"w/t", 0u8}))

          with_client_io(server) do |io|
            will = MQTT::Protocol::Will.new(
              topic: "w/t", payload: "dead".to_slice, qos: 0u8, retain: false)
            connect(io, client_id: "subscriber", will: will)
            pub = deliver_qos2(server, io)
            puback(io, pub.packet_id.should_not be_nil)
            io.should be_closed
          end

          read_publish(watcher).payload.should eq "dead".to_slice

          disconnect(watcher)
        end
      end
    end

    it "retries a failed PUBREC deletion on resume and reopens the window at PUBCOMP" do
      previous_limit = LavinMQ::Config.instance.max_inflight_messages
      LavinMQ::Config.instance.max_inflight_messages = 1u16
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          packet_id = deliver_qos2(server, io).packet_id.should_not be_nil
          session = server.vhosts["/"].session("mqtt.sub")
          store = session.@msg_store.should_not be_nil
          store.raise_store_error_on_delete = true
          pubrec(io, packet_id)
          # A PUBREL would let the client release the id while the message is
          # still stored, to be re-sent under it after a restart
          expect_no_packet(io)
          pingpong(io)
          session.state.should eq LavinMQ::QueueState::Paused
          session.resume!
          session.state.paused?.should be_true
          session.unacked_count.should eq 1
          session.ack_count.should eq 0
          with_client_io(server) do |pub|
            connect(pub, client_id: "pub")
            publish_qos2(pub, 1u16, topic: "a/b", payload: "next".to_slice)
          end
          store.raise_store_error_on_delete = false
          with_drain_held do |gate|
            session.resume!
            session.state.running?.should be_true
            expect_no_packet(io)
            release_drain(gate)
            read_packet(io).as(MQTT::Protocol::PubRel).packet_id.should eq packet_id
          end
          session.ack_count.should eq 1
          server.vhosts["/"].ack_count.should eq 1
          session.unacked_count.should eq 0
          session.message_count.should eq 1
          pubcomp(io, packet_id)
          read_publish(io).payload.should eq "next".to_slice
          disconnect(io)
        end
      end
    ensure
      LavinMQ::Config.instance.max_inflight_messages = previous_limit if previous_limit
    end

    it "requeues a failed PUBREC on disconnect without retrying it on the next connection" do
      with_server do |server|
        id = 0u16
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          id = deliver_qos2(server, io).packet_id.should_not be_nil
          session = server.vhosts["/"].session("mqtt.sub")
          session.@msg_store.should_not(be_nil).raise_store_error_on_delete = true
          pubrec(io, id)
          wait_for { session.state.paused? }
          disconnect(io)
        end
        session = server.vhosts["/"].session("mqtt.sub")
        wait_for { session.client.nil? }
        session.@msg_store.should_not(be_nil).raise_store_error_on_delete = false
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          session.resume!
          resent = read_publish(io)
          resent.packet_id.should eq id
          resent.dup?.should be_true
          pubrec(io, id)
          read_packet(io).as(MQTT::Protocol::PubRel).packet_id.should eq id
          pubcomp(io, id)
          disconnect(io)
        end
      end
    end

    it "redelivers the original message and id after a failed purge" do
      with_server do |server|
        packet_id = 0u16
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          packet_id = deliver_qos2(server, io).packet_id.should_not be_nil
          disconnect(io)
        end
        session = server.vhosts["/"].session("mqtt.sub")
        wait_for { session.client.nil? }
        store = session.@msg_store.should_not be_nil
        # Requeued on detach, owing a re-send under its original id
        session.@packet_ids[packet_id].should_not(be_nil).as(LavinMQ::MQTT::PacketIds::Delivery).queued.should be_true
        store.raise_store_error_on_delete = true
        bytes = store.bytesize
        expect_raises(LavinMQ::MessageStore::Error) { session.purge }
        store.raise_store_error_on_delete = false
        session.message_count.should eq 1
        store.bytesize.should eq bytes
        session.@packet_ids.in_window.should eq 0
        session.@packet_ids[packet_id].should_not(be_nil).as(LavinMQ::MQTT::PacketIds::Delivery).queued.should be_true
        session.resume!
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          resent = read_publish(io)
          resent.packet_id.should eq packet_id
          resent.dup?.should be_true
          pubrec(io, packet_id)
          read_packet(io).as(MQTT::Protocol::PubRel).packet_id.should eq packet_id
          pubcomp(io, packet_id)
          expect_no_packet(io)
        end
      end
    end

    it "keeps the first delivery unmarked after a failed purge" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "sub")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2u8}))
          session = server.vhosts["/"].session("mqtt.sub")
          session.pause!
          publish_two_qos2(server, "a/b")
          store = session.@msg_store.should_not be_nil
          store.raise_store_error_on_delete = true
          expect_raises(LavinMQ::MessageStore::Error) { session.purge }
          store.raise_store_error_on_delete = false
          session.resume!
          first = read_publish(io)
          first.payload.should eq "0".to_slice
          first.dup?.should be_false
          read_publish(io).payload.should eq "1".to_slice
        end
      end
    end

    {"max-length", "max-length-bytes"}.each do |limit|
      it "retries a failed #{limit} drop and sends PUBREL only after the delete is durable" do
        with_server do |server|
          id = 0u16
          with_client_io(server) do |io|
            connect(io, client_id: "sub", clean_session: false)
            id = deliver_qos2(server, io).packet_id.should_not be_nil
            disconnect(io)
          end
          vhost = server.vhosts["/"]
          session = vhost.session("mqtt.sub")
          wait_for { session.client.nil? }
          store = session.@msg_store.should_not be_nil
          store.raise_store_error_on_delete = true
          vhost.add_policy("ml", "^mqtt[.]sub$", "queues", {limit => JSON::Any.new(0_i64)}, 0i8)
          wait_for { session.state.paused? }
          session.message_count.should eq 1
          with_client_io(server) do |io|
            connect(io, client_id: "sub", clean_session: false)
            pingpong(io)
            store.raise_store_error_on_delete = false
            with_drain_held do |gate|
              session.resume!
              session.message_count.should eq 0
              expect_no_packet(io)
              release_drain(gate)
              read_packet(io).as(MQTT::Protocol::PubRel).packet_id.should eq id
            end
            pubcomp(io, id)
            pingpong(io)
            session.@packet_ids.in_window.should eq 0
          end
        end
      end
    end

    it "closes a subscriber that answers a QoS 1 delivery with PUBREC [MQTT-4.8.0-1]" do
      # The mirror of the PUBACK case: a QoS 1 delivery is settled by PUBACK.
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "subscriber")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))

          with_client_io(server) do |pub_io|
            connect(pub_io, client_id: "publisher")
            publish(pub_io, topic: "a/b", payload: "1".to_slice, qos: 1u8, packet_id: 1u16)
            disconnect(pub_io)
          end

          pubrec(io, read_publish(io).packet_id.should_not be_nil)
          io.should be_closed
        end
      end
    end

    it "closes a subscriber that sends PUBCOMP before PUBREC [MQTT-4.8.0-1]" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "subscriber")
          pub = deliver_qos2(server, io)

          # The broker must receive PUBREC before PUBCOMP.
          pubcomp(io, pub.packet_id.should_not be_nil)
          io.should be_closed
        end
      end
    end

    it "does not close on an acknowledgement for an id it never issued" do
      # The window does not survive a broker restart, so a resuming client
      # legitimately arrives with ids we have never seen. Unlike the wrong-type
      # case above, that is our limitation rather than the client's error.
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "subscriber")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2u8}))

          # PUBREL is the only answer that lets the client release the id, as
          # PUBCOMP is for an unknown PUBREL.
          pubrec(io, 4242u16)
          read_packet(io).as(MQTT::Protocol::PubRel).packet_id.should eq 4242u16
          pubcomp(io, 4243u16)
          io.should be_drained

          disconnect(io)
        end
      end
    end

    it "replays an unanswered PUBREL for an unknown PUBREC on persistent reconnect" do
      with_server do |server|
        with_client_io(server) do |sub|
          connect(sub, client_id: "sub")
          subscribe(sub, topic_filters: mk_topic_filters({"a/b", 2u8}))
          pubrec(sub, 1u16)
          read_packet(sub).as(MQTT::Protocol::PubRel).packet_id.should eq 1u16
          disconnect(sub)
        end
        session = client_session(server, "sub")
        wait_for { session.client.nil? }
        with_client_io(server) do |pub|
          connect(pub, client_id: "pub")
          publish_qos2(pub, 7u16, topic: "a/b")
        end
        with_client_io(server) do |sub|
          connect(sub, client_id: "sub")
          replay = read_packet(sub).should be_a(MQTT::Protocol::PubRel)
          replay.packet_id.should eq 1u16
          pubcomp(sub, 1u16)
          read_publish(sub).packet_id.should_not eq 1u16
          pingpong(sub)
          session.@msg_store_lock.synchronize { session.@packet_ids[1u16].should be_nil }
        end
      end
    end

    it "does not reuse an unknown PUBREC's id before the client's PUBCOMP" do
      # A new session starts its ids at 1, the ones a client from before a
      # restart still holds. Our PUBREL waits for a drain, and arriving after
      # a new PUBLISH under the same id it would release that one instead.
      # Clean, so the PUBLISH itself does not wait for the drain.
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "subscriber", clean_session: true)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2u8}))
          new_id = 0u16
          with_drain_held do |gate|
            pubrec(io, 1u16)
            with_client_io(server) do |pub_io|
              connect(pub_io, client_id: "publisher")
              publish(pub_io, topic: "a/b", payload: "1".to_slice, qos: 2u8,
                packet_id: 1u16, expect_response: false)
              new_id = read_publish(io).packet_id.should_not be_nil
              new_id.should_not eq 1u16
              release_drain(gate)
              read_packet(pub_io).should be_a(MQTT::Protocol::PubRec)
            end
            read_packet(io).as(MQTT::Protocol::PubRel).packet_id.should eq 1u16
            pubcomp(io, 1u16)
            pubrec(io, new_id)
            read_packet(io).as(MQTT::Protocol::PubRel).packet_id.should eq new_id
            pubcomp(io, new_id)
            io.should be_drained
          end
          disconnect(io)
        end
      end
    end

    it "does not count an unknown PUBREC's id against max_inflight_messages" do
      # A client that never answers our PUBREL must not stall its deliveries.
      LavinMQ::Config.instance.max_inflight_messages = 1u16
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "subscriber")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
          pubrec(io, 1u16)
          read_packet(io).as(MQTT::Protocol::PubRel).packet_id.should eq 1u16
          with_client_io(server) do |pub_io|
            connect(pub_io, client_id: "publisher")
            publish(pub_io, topic: "a/b", payload: "1".to_slice, qos: 1u8, packet_id: 1u16)
            disconnect(pub_io)
          end
          pub = read_publish(io)
          pub.packet_id.should_not eq 1u16
          puback(io, pub.packet_id)
          pubcomp(io, 1u16)
          disconnect(io)
        end
      end
    ensure
      LavinMQ::Config.instance.max_inflight_messages = UInt16::MAX
    end
  end

  describe "qos2 across a reconnect" do
    it "re-sends PUBREL with the original packet id on a persistent reconnect [MQTT-4.4.0-1]" do
      with_server do |server|
        owed = 0u16
        with_client_io(server) do |io|
          connect(io, client_id: "resumer", clean_session: false)
          pub = deliver_qos2(server, io)
          owed = pub.packet_id.should_not be_nil
          pubrec(io, owed)
          read_packet(io).should be_a(MQTT::Protocol::PubRel)
          # Gone without a PUBCOMP, so the exchange is still open.
          disconnect(io)
        end

        with_client_io(server) do |io|
          connect(io, client_id: "resumer", clean_session: false)
          rel = read_packet(io).should be_a(MQTT::Protocol::PubRel)
          rel.packet_id.should eq owed
          # The message went at PUBREC, so a PUBLISH must not follow.
          expect_no_packet(io)

          pubcomp(io, owed)
          disconnect(io)
        end
      end
    end

    it "does not answer a PUBREC for an id owed to a requeued message" do
      # The id is not in flight, but the requeued message will be re-sent under
      # it [MQTT-4.4.0-1]. A PUBREL now would release the id at the client,
      # which would then take that re-send for a new message.
      LavinMQ::Config.instance.max_inflight_messages = 2u16
      with_server do |server|
        rel_id = owed = 0u16
        with_client_io(server) do |io|
          connect(io, client_id: "resumer", clean_session: false)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2u8}))
          publish_two_qos2(server, "a/b")
          rel_id = read_publish(io).packet_id.should_not be_nil
          owed = read_publish(io).packet_id.should_not be_nil
          pubrec(io, rel_id)
          read_packet(io).should be_a(MQTT::Protocol::PubRel)
          disconnect(io)
        end

        # The id awaiting PUBCOMP fills the window on reconnect, so the
        # requeued message waits under its remembered id.
        LavinMQ::Config.instance.max_inflight_messages = 1u16
        with_client_io(server) do |io|
          connect(io, client_id: "resumer", clean_session: false)
          read_packet(io).as(MQTT::Protocol::PubRel).packet_id.should eq rel_id
          expect_no_packet(io)

          pubrec(io, owed)
          expect_no_packet(io)

          pubcomp(io, rel_id)
          pub = read_publish(io)
          pub.packet_id.should eq owed
          pub.dup?.should be_true
          pubrec(io, owed)
          read_packet(io).as(MQTT::Protocol::PubRel).packet_id.should eq owed
          pubcomp(io, owed)
          disconnect(io)
        end
      end
    ensure
      LavinMQ::Config.instance.max_inflight_messages = UInt16::MAX
    end

    it "keeps owing a PUBREL while the session is offline" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "resumer", clean_session: false)
          pub = deliver_qos2(server, io)
          pubrec(io, pub.packet_id.should_not be_nil)
          read_packet(io).should be_a(MQTT::Protocol::PubRel)
          disconnect(io)
        end

        session = server.vhosts["/"].session("mqtt.resumer")
        wait_for { session.client.nil? }

        # PUBREC releases the message. The id still counts towards the window until PUBCOMP.
        session.ack_count.should eq 1
        session.@packet_ids.in_window.should eq 1
        session.@packet_ids.@entries.values.first.as(LavinMQ::MQTT::PacketIds::Release).owed?.should be_true
        session.unacked_count.should eq 0
        session.message_count.should eq 0
      end
    end

    it "sends PUBREL for the original packet id of a requeued message dropped by overflow" do
      with_server do |server|
        owed = 0u16
        with_client_io(server) do |io|
          connect(io, client_id: "resumer", clean_session: false)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2u8}))
          publish_two_qos2(server, "a/b")
          owed = read_publish(io).packet_id.as(UInt16)
          read_publish(io)
          disconnect(io)
        end
        session = server.vhosts["/"].session("mqtt.resumer")
        wait_for { session.client.nil? }
        # Both requeued with their original ids; drop the oldest.
        server.vhosts["/"].add_policy("ml", "^mqtt\\.resumer$", "queues", {"max-length" => JSON::Any.new(1)}, 0i8)
        wait_for { session.message_count == 1 }

        with_client_io(server) do |io|
          connect(io, client_id: "resumer", clean_session: false)
          packets = {read_packet(io), read_packet(io)} # either order
          packets.find(&.is_a?(MQTT::Protocol::PubRel)).as(MQTT::Protocol::PubRel).packet_id.should eq owed
          session.ack_count.should eq 0
          server.vhosts["/"].ack_count.should eq 0
          String.new(packets.find(&.is_a?(MQTT::Protocol::Publish)).as(MQTT::Protocol::Publish).payload).should eq "1"
          disconnect(io)
        end
      end
    end
  end
end

module MqttSpecs
  it "negotiates each overlapping grant separately for all nine QoS pairs" do
    with_server do |server|
      with_client_io(server) do |io|
        connect(io, client_id: "sub")
        subscribe(io, topic_filters: mk_topic_filters({"a/b", 0}, {"a/+", 1}, {"a/#", 2}))
        with_client_io(server) do |pub|
          connect(pub, client_id: "pub")
          {0u8, 1u8, 2u8}.each do |qos|
            if qos == 2
              publish_qos2(pub, 3u16, topic: "a/b")
            else
              publish(pub, qos: qos, topic: "a/b")
            end
            packets = Array.new(3) { read_publish(io) }
            packets.map(&.qos).sort!.should eq [0, Math.min(1, qos), qos]
            packets.each do |packet|
              case packet.qos
              when 0 then packet.packet_id.should be_nil
              when 1 then puback(io, packet.packet_id)
              when 2
                id = packet.packet_id.should_not(be_nil)
                2.times do
                  pubrec(io, id)
                  read_packet(io).as(MQTT::Protocol::PubRel).packet_id.should eq id
                end
                pubcomp(io, id)
              end
            end
            pingpong(io)
          end
        end
      end
    end
  end

  it "reserves an unknown PUBREC received before the first subscription" do
    with_server do |server|
      with_client_io(server) do |io|
        connect(io, client_id: "sub", clean_session: true)
        pubrec(io, 1u16)
        read_packet(io).as(MQTT::Protocol::PubRel).packet_id.should eq 1
        packet = deliver_qos2(server, io)
        packet.packet_id.should_not eq 1
        pubcomp(io, 1u16)
        pingpong(io)
      end
    end
  end

  it "replays pending PUBREL before newer data, including after a takeover" do
    with_server do |server|
      with_client_io(server) do |io|
        connect(io, client_id: "sub")
        packet = deliver_qos2(server, io)
        id = packet.packet_id.should_not(be_nil)
        pubrec(io, id)
        read_packet(io).as(MQTT::Protocol::PubRel).packet_id.should eq id
        publish_two_qos2(server, "a/b")
        read_publish(io)
        with_client_io(server) do |next_io|
          connect(next_io, client_id: "sub").as(MQTT::Protocol::Connack).session_present?.should be_true
          read_packet(next_io).as(MQTT::Protocol::PubRel).packet_id.should eq id
          pubcomp(next_io, id)
          read_publish(next_io).payload.should eq "0".to_slice
          read_publish(next_io).payload.should eq "1".to_slice
        end
      end
    end
  end
end

module MqttSpecs
  describe "QoS 2 acknowledgement ordering" do
    # PUBRELs go out in PUBREC order [MQTT-4.6.0-3], also when an
    # earlier PUBREC's delete is waiting for a retry.
    it "keeps PUBREL order when a later PUBREC arrives while a delete waits for retry" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "sub")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2u8}))
          with_client_io(server) do |pub|
            connect(pub, client_id: "pub")
            publish_qos2(pub, 1u16, topic: "a/b", payload: "a".to_slice)
            publish_qos2(pub, 2u16, topic: "a/b", payload: "b".to_slice)
            disconnect(pub)
          end
          a = read_publish(io).packet_id.should_not be_nil
          b = read_publish(io).packet_id.should_not be_nil
          session = client_session(server, "sub")
          store = session.@msg_store.should_not be_nil
          store.raise_store_error_on_delete = true
          pubrec(io, a)
          pingpong(io)
          expect_no_packet(io)
          store.raise_store_error_on_delete = false
          pubrec(io, b)
          expect_no_packet(io)
          session.resume!
          read_packet(io).as(MQTT::Protocol::PubRel).packet_id.should eq a
          read_packet(io).as(MQTT::Protocol::PubRel).packet_id.should eq b
        end
      end
    end

    # A lost Complete must not let an id be reused by a later delivery,
    # so the next delivery after PUBCOMP waits for a drain, even at QoS 1.
    it "drains a completion before the next delivery" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "sub")
          id = deliver_qos2(server, io).packet_id.should_not be_nil
          pubrec(io, id)
          read_packet(io).as(MQTT::Protocol::PubRel).packet_id.should eq id
          session = client_session(server, "sub")
          with_drain_held do |gate|
            pubcomp(io, id)
            wait_for { session.@msg_store_lock.synchronize { session.@packet_ids[id].nil? } }
            with_client_io(server) do |pub|
              connect(pub, client_id: "pub", expect_response: false)
              read_packet(pub).should be_a(MQTT::Protocol::Connack)
              publish(pub, topic: "a/b", payload: "q1".to_slice, qos: 1u8, expect_response: false)
              wait_for { session.message_count > 0 || session.unacked_count > 0 }
              expect_no_packet(io)
              release_drain(gate)
              read_publish(io).payload.should eq "q1".to_slice
            end
          end
        end
      end
    end
  end
end
