require "../spec_helper.cr"

module MqttSpecs
  extend MqttHelpers
  extend MqttMatchers
  describe "message qos" do
    it "routes a QoS 2 publish only once until PUBREL, then accepts the id again [MQTT-4.3.3-2]" do
      with_server do |server|
        with_client_io(server) do |sub|
          connect(sub, client_id: "sub")
          subscribe(sub, topic_filters: mk_topic_filters({"a/b", 0}))
          with_client_io(server) do |io|
            connect(io)
            {false, true}.each do |dup|
              publish(io, topic: "a/b", qos: 2u8, packet_id: 7u16, dup: dup, expect_response: false)
              read_packet(io).should(be_a(MQTT::Protocol::PubRec)).packet_id.should eq 7
            end
            2.times do
              MQTT::Protocol::PubRel.new(7u16).to_io(io)
              io.read_byte.should eq 0x70 # PUBCOMP has no flags
              io.read_remaining_length.should eq 2
              io.read_int.should eq 7
            end
            publish(io, topic: "a/b", qos: 2u8, packet_id: 7u16, payload: "next".to_slice, expect_response: false)
            read_packet(io).should(be_a(MQTT::Protocol::PubRec)).packet_id.should eq 7
            read_publish(sub).payload.should eq "data".to_slice
            read_publish(sub).payload.should eq "next".to_slice
          end
        end
      end
    end

    it "limits unfinished inbound QoS 2 exchanges without rejecting retransmissions" do
      LavinMQ::Config.instance.max_awaiting_pubrel = 1u16
      with_server do |server|
        {true, false}.each do |clean|
          with_client_io(server) do |io|
            connect(io, clean_session: clean, client_id: "pub-#{clean}")
            {false, true}.each do |dup|
              publish(io, false, topic: "a/b", qos: 2u8, packet_id: 1u16, dup: dup)
              read_packet(io).should(be_a(MQTT::Protocol::PubRec)).packet_id.should eq 1
            end
            publish(io, false, topic: "a/b", qos: 2u8, packet_id: 2u16)
            io.should be_closed
          end
        end
      end
    ensure
      LavinMQ::Config.instance.max_awaiting_pubrel = UInt16::MAX
    end

    it "keeps publish order and flags when QoS 0 interrupts a durable batch" do
      with_server do |server|
        with_client_io(server) do |sub|
          connect(sub, client_id: "sink")
          subscribe(sub, topic_filters: mk_topic_filters({"a/b", 2}))
          session = server.vhosts["/"].session("mqtt.sink")
          session.pause!
          levels = [2u8, 1u8, 0u8, 2u8, 0u8]
          with_client_io(server) do |pub|
            connect(pub, client_id: "source")
            levels.each_with_index do |qos, i|
              publish(pub, topic: "a/b", qos: qos, payload: i.to_s.to_slice)
            end
            pingpong(pub)
          end
          session.resume!
          levels.each_with_index do |qos, i|
            packet = read_publish(sub)
            String.new(packet.payload).should eq i.to_s
            packet.qos.should eq qos
            packet.dup?.should be_false
            packet.packet_id.nil?.should eq qos.zero?
          end
          session.message_count.should eq 0
          session.unacked_count.should eq 3
        end
      end
    end

    it "holds a QoS 2 delivery through repeated PUBREC until PUBCOMP" do
      LavinMQ::Config.instance.max_inflight_messages = 1u16
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2}))
          with_client_io(server) do |pub|
            connect(pub, client_id: "publisher")
            2.times { publish(pub, topic: "a/b", qos: 2u8) }
          end
          first = read_publish(io)
          first.qos.should eq 2
          id = first.packet_id.should_not be_nil
          2.times do
            MQTT::Protocol::PubRec.new(id).to_io(io)
            read_packet(io).should(be_a(MQTT::Protocol::PubRel)).packet_id.should eq id
          end
          expect_no_packet(io)
          MQTT::Protocol::PubComp.new(id).to_io(io)
          read_publish(io).packet_id.should_not eq id
        end
      end
    ensure
      LavinMQ::Config.instance.max_inflight_messages = UInt16::MAX
    end

    it "never settles QoS 2 with the wrong acknowledgement or an invalid frame" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2}))
          with_client_io(server) do |pub|
            connect(pub, client_id: "publisher")
            publish(pub, topic: "a/b", qos: 2u8)
          end
          packet = read_publish(io)
          puback(io, packet.packet_id)
          io.should be_closed
        end
        with_client_io(server) do |io|
          connect(io)
          id = read_publish(io).packet_id.should_not be_nil
          MQTT::Protocol::PubComp.new(id).to_io(io)
          io.should be_closed
        end
        with_client_io(server) do |io|
          connect(io)
          packet = read_publish(io)
          packet.dup?.should be_true
          id = packet.packet_id.should_not be_nil
          io.write Bytes[0x50, 1] # PUBREC must have a two-byte id
          io.write_int(id)
          io.should be_closed
        end
        with_client_io(server) do |io|
          connect(io)
          id = read_publish(io).packet_id.should_not be_nil
          MQTT::Protocol::PubRec.new(id).to_io(io)
          read_packet(io).should be_a(MQTT::Protocol::PubRel)
          io.write Bytes[0x72, 2] # PUBCOMP has no flags
          io.write_int(id)
          ping(io)
          io.should be_closed
        end
        with_client_io(server) do |io|
          connect(io)
          read_packet(io).should be_a(MQTT::Protocol::PubRel)
        end
      end
    end

    it "keeps a QoS 1 delivery on a QoS 2 subscription after a malformed PUBACK" do
      with_server do |server|
        original = with_client_io(server) do |sub|
          connect(sub)
          subscribe(sub, topic_filters: mk_topic_filters({"a/b", 2}))
          with_client_io(server) do |pub|
            connect(pub, client_id: "source")
            publish(pub, topic: "a/b", qos: 1u8)
          end
          id = read_publish(sub).packet_id.should_not be_nil
          # A short length must not consume the next byte as part of the ID.
          sub.write Bytes[0x40, 1, (id >> 8).to_u8, id.to_u8!, 0xc0, 0]
          sub.should be_closed
          id
        end
        with_client_io(server) do |sub|
          connect(sub)
          replay = read_publish(sub)
          replay.packet_id.should eq original
          replay.dup?.should be_true
        end
      end
    end

    it "rejects a PUBREL with the wrong remaining length before replying" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, clean_session: true)
          io.write Bytes[0x62, 3, 0, 1, 0]
          io.should be_closed
        end
      end
    end

    it "closes the connection on a zero QoS 2 packet id" do
      with_server do |server|
        {MQTT::Protocol::PubRec.new(0u16), MQTT::Protocol::PubRel.new(0u16),
         MQTT::Protocol::PubComp.new(0u16)}.each do |packet|
          with_client_io(server) do |io|
            connect(io)
            packet.to_io(io)
            io.should be_closed
          end
        end
      end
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

    it "a QoS 0 subscription caps delivery at QoS 0" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          # Subscribe with qos=0 means downgrade messages to qos=0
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
            # qos doesnt matter here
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
              # qos doesnt matter here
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
          pointerof(session.@ids.@last_id).value = UInt16::MAX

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
      ids = LavinMQ::MQTT::PacketIds.new(nil, nil, nil)
      # Fill the namespace and free a single ID for the other QoS level.
      free = UInt16::MAX
      (1u16..UInt16::MAX).each do |id|
        sp = LavinMQ::SegmentPosition.new(1u32, id.to_u32, 1u32)
        ids.reserve(sp, 1u8).should eq({id, false})
      end
      ids.acknowledge(free, 1u8) { }
      ids.reserve(LavinMQ::SegmentPosition.new(2u32, 0u32, 1u32), 2u8).should eq({free, false})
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
