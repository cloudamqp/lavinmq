require "../spec_helper.cr"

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
    it "delivers a re-sent QoS 2 publish only once [MQTT-4.3.3-10]" do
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

    it "keeps inbound QoS 2 state across a persistent reconnect [MQTT-4.3.3-10]" do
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

    it "disconnects a v5 publisher over the cap with Receive Maximum exceeded (0x93)" do
      LavinMQ::Config.instance.max_awaiting_pubrel = 2u16
      with_server do |server|
        with_client_socket(server) do |socket|
          io = MQTT::Protocol::IO.v5(socket)
          connect(io, client_id: "publisher", version: MQTT::Protocol::Version::V5)
          2.times { |i| publish(io, topic: "a/b", qos: 2u8, packet_id: (i + 1).to_u16) }
          publish(io, topic: "a/b", qos: 2u8, packet_id: 3u16, expect_response: false)
          pkt = read_packet(io)
          pkt.should be_a(MQTT::Protocol::Disconnect)
          pkt.as(MQTT::Protocol::Disconnect).reason_code
            .should eq(MQTT::Protocol::Disconnect::ReasonCode::ReceiveMaximumExceeded)
        end
      end
    ensure
      LavinMQ::Config.instance.max_awaiting_pubrel = UInt16::MAX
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
              lock.lock
              publish(pub, topic: "a/b", qos: 2u8, packet_id: 1u16, expect_response: false)
              sleep 100.milliseconds # the publisher is parked on the store lock
              # As a clean disconnect does: detach under the lock, release it,
              # then close without yielding
              closing.client = nil
              lock.unlock
              closing.close
              id = read_publish(early).packet_id.should_not be_nil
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

  describe "qos2 as sender" do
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

    it "ends the delivery without a PUBREL on a PUBREC with a failure reason code [MQTT-4.3.3-4]" do
      LavinMQ::Config.instance.max_inflight_messages = 1u16
      with_server do |server|
        with_client_socket(server) do |socket|
          io = MQTT::Protocol::IO.v5(socket)
          connect(io, client_id: "subscriber", version: MQTT::Protocol::Version::V5)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2u8}))
          publish_two_qos2(server, "a/b")
          session = server.vhosts["/"].session("mqtt.subscriber")

          first = read_publish(io)
          String.new(first.payload).should eq "0"
          first_id = first.packet_id.should_not be_nil
          MQTT::Protocol::PubRec.new(first_id,
            MQTT::Protocol::PubRec::ReasonCode::UnspecifiedError).to_io(io)

          # The refusal frees the only slot in the window, so the next packet
          # is the second message, not a PUBREL.
          second = read_publish(io)
          String.new(second.payload).should eq "1"
          session.ack_count.should eq 1
          session.@packet_ids.@entries.keys.should eq [second.packet_id.should_not be_nil]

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

    it "owes no PUBREL when a re-send under its original packet id is refused [MQTT-4.3.3-4]" do
      with_server do |server|
        with_client_socket(server) do |socket|
          io = MQTT::Protocol::IO.v5(socket)
          connect(io, client_id: "subscriber", version: MQTT::Protocol::Version::V5)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2u8}))
          publish_two_qos2(server, "a/b")
          session = server.vhosts["/"].session("mqtt.subscriber")

          first = read_publish(io)
          read_publish(io)
          id = first.packet_id.should_not be_nil

          MQTT::Protocol::PubRec.new(id,
            MQTT::Protocol::PubRec::ReasonCode::UnspecifiedError).to_io(io)
          # Nothing is owed, so the next packet answers the ping, not a PUBREL
          ping(io)
          read_packet(io).should be_a(MQTT::Protocol::PingResp)

          session.@packet_ids[id].should be_nil

          disconnect(io)
        end
      end
    end

    it "encodes PUBCOMP with the reserved flags at 0 [MQTT-2.1.3-1]" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "publisher")
          publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16)
          pubrel(io, 7u16)

          # Read as bytes, not as a packet: only PUBREL, SUBSCRIBE and
          # UNSUBSCRIBE carry 0b0010. §2.1.3 requires a receiver to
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

    it "closes a subscriber that acknowledges a QoS 2 delivery with PUBACK, publishing its will [MQTT-4.13.1-1] [MQTT-3.1.2-8]" do
      # A QoS 2 delivery is settled by PUBREC [MQTT-4.3.3-3], so a PUBACK is a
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

    it "does not retry a delete that already appended its ack before segment cleanup failed" do
      segment_size = LavinMQ::Config.instance.segment_size
      LavinMQ::Config.instance.segment_size = 64
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2u8}))
          publish_two_qos2(server, "a/b")
          first = read_publish(io)
          read_publish(io)
          session = server.vhosts["/"].session("mqtt.sub")
          # Fail the unlink of the first segment's metadata after the ack write.
          path = File.join(session.@data_dir, "meta.0000000001")
          File.delete(path)
          Dir.mkdir(path)
          pubrec(io, first.packet_id.should_not be_nil)
          wait_for { session.closed? || session.state.paused? }
          session.closed?.should be_true
          io.should be_closed
        end
      end
    ensure
      LavinMQ::Config.instance.segment_size = segment_size if segment_size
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
        session.@packet_ids[packet_id].should_not(be_nil).state.resend_qos2?.should be_true
        store.raise_store_error_on_delete = true
        bytes = store.bytesize
        expect_raises(LavinMQ::MessageStore::Error) { session.purge }
        store.raise_store_error_on_delete = false
        session.message_count.should eq 1
        store.bytesize.should eq bytes
        session.@packet_ids.in_window.should eq 0
        session.@packet_ids[packet_id].should_not(be_nil).state.resend_qos2?.should be_true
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

    it "closes a subscriber that sends PUBCOMP before PUBREC [MQTT-4.13.1-1]" do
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

    it "answers a v5 PUBREC for an unknown packet id with PUBREL 0x92" do
      with_server do |server|
        with_client_socket(server) do |socket|
          io = MQTT::Protocol::IO.v5(socket)
          connect(io, client_id: "subscriber", version: MQTT::Protocol::Version::V5)
          pubrec(io, 4242u16)
          pubrel = read_packet(io).as(MQTT::Protocol::PubRel)
          pubrel.packet_id.should eq 4242u16
          pubrel.reason_code.should eq MQTT::Protocol::PubRel::ReasonCode::PacketIdentifierNotFound
          pubcomp(io, 4242u16)
          disconnect(io)
        end
      end
    end

    it "does not answer a refused v5 PUBREC for an unknown packet id [MQTT-4.3.3-4]" do
      with_server do |server|
        with_client_socket(server) do |socket|
          io = MQTT::Protocol::IO.v5(socket)
          connect(io, client_id: "subscriber", version: MQTT::Protocol::Version::V5)
          session = client_session(server, "subscriber")
          MQTT::Protocol::PubRec.new(4242u16,
            MQTT::Protocol::PubRec::ReasonCode::UnspecifiedError).to_io(io)
          ping(io)
          read_packet(io).should be_a(MQTT::Protocol::PingResp)
          session.@packet_ids[4242u16].should be_nil
          disconnect(io)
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
        session.@packet_ids.@entries.values.first.state.awaiting_pub_comp?.should be_true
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
          String.new(packets.find(&.is_a?(MQTT::Protocol::Publish)).as(MQTT::Protocol::Publish).payload).should eq "1"
          disconnect(io)
        end
      end
    end
  end
end
