require "../spec_helper.cr"
require "log/spec"

# A connection replaced mid-delivery: its send swaps the session over to the
# replacement, as a takeover does, then fails like the replaced socket.
private class ReplacedClient < LavinMQ::MQTT::Client
  getter closed_reason : String?
  @owner : LavinMQ::MQTT::Session
  @replacement : LavinMQ::MQTT::Client

  def initialize(@owner, @replacement, broker, user)
    addr = Socket::IPAddress.new("127.0.0.1", 1)
    super(MQTT::Protocol::IO.new(IO::Memory.new), LavinMQ::ConnectionInfo.new(addr, addr), user, broker, "swap",
      LavinMQ::MQTT::ProtocolVersion::V3_1_1)
  end

  def send(packet, flush = true)
    @owner.client = @replacement
    raise IO::Error.new("Closed stream")
  end

  def close(reason = "")
    @closed_reason = reason
  end
end

class LavinMQ::MQTT::SessionMessageStore
  class_property? fail_next_delete = false

  # As a delete whose write to the ack file fails
  def delete(sp) : Nil
    if LavinMQ::MQTT::SessionMessageStore.fail_next_delete?
      LavinMQ::MQTT::SessionMessageStore.fail_next_delete = false
      raise Error.new(@wfile)
    end
    previous_def
  end
end

module SessionResumeHelpers
  include MqttHelpers

  # Publishes each payload to `topic` over a throwaway connection, so the client
  # under test is only ever the subscriber.
  def publish_from(server, topic : String, payloads : Enumerable(String), qos = 1u8)
    with_client_io(server) do |io|
      connect(io, client_id: "publisher")
      payloads.each { |payload| publish(io, topic: topic, payload: payload.to_slice, qos: qos) }
      disconnect(io)
    end
  end

  # Owed messages are requeued once a ping is answered, so a new message first means none were owed
  def expect_nothing_owed(server, io, topic = "a/b")
    ping(io)
    read_packet(io).should be_a(MQTT::Protocol::PingResp)
    publish_from(server, topic, ["new"])
    String.new(read_publish(io).payload).should eq "new"
  end

  def read_publishes(io, count : Int) : Array(MQTT::Protocol::Publish)
    Array(MQTT::Protocol::Publish).new(count) { read_publish(io) }
  end

  # Subscribes `client_id` at QoS 1, takes delivery of every payload without
  # acking any, then disconnects - leaving the session offline still owing them.
  # Returns the PUBLISH packets as they were delivered.
  def deliver_unacked(server, payloads : Enumerable(String),
                      topic = "a/b", client_id = "resumer") : Array(MQTT::Protocol::Publish)
    with_client_io(server) do |io|
      connect(io, client_id: client_id)
      subscribe(io, topic_filters: mk_topic_filters({topic, 1u8}))
      publish_from(server, topic, payloads)
      delivered = read_publishes(io, payloads.size)
      disconnect(io)
      delivered
    end
  end

  # The subscriber owes a PUBCOMP and a PUBREC. The publisher owes a PUBREL.
  def leave_qos2_in_flight(server, &)
    with_client_io(server) do |io|
      connect(io, client_id: "sub")
      subscribe(io, topic_filters: mk_topic_filters({"a/b", 2}))
      with_client_io(server) do |pub|
        connect(pub, client_id: "pub")
        publish(pub, topic: "a/b", qos: 2u8)
        publish(pub, topic: "a/b", qos: 2u8, packet_id: 17u16, expect_response: false)
        read_packet(pub).should be_a(MQTT::Protocol::PubRec)
        disconnect(pub)
      end
      first, second = read_publishes(io, 2)
      id = first.packet_id.should_not be_nil
      MQTT::Protocol::PubRec.new(id).to_io(io)
      read_packet(io).should(be_a(MQTT::Protocol::PubRel)).packet_id.should eq id
      yield
      disconnect(io)
      {id, second.packet_id}
    end
  end

  def expect_qos2_resume(server, ids)
    with_client_io(server) do |io|
      connect(io, client_id: "sub")
      packets = {read_packet(io), read_packet(io)}
      rel = packets.find(&.is_a?(MQTT::Protocol::PubRel)).should be_a(MQTT::Protocol::PubRel)
      rel.packet_id.should eq ids[0]
      MQTT::Protocol::PubComp.new(ids[0]).to_io(io)
      second = packets.find(&.is_a?(MQTT::Protocol::Publish)).should be_a(MQTT::Protocol::Publish)
      second.dup?.should be_true
      second.packet_id.should eq ids[1]
      with_client_io(server) do |pub|
        ack = connect(pub, client_id: "pub").should be_a(MQTT::Protocol::Connack)
        ack.session_present?.should be_true
        publish(pub, topic: "a/b", qos: 2u8, packet_id: 17u16, dup: true)
        publish(pub, topic: "a/b", qos: 2u8, packet_id: 17u16, payload: "new".to_slice)
      end
      read_publish(io).payload.should eq "new".to_slice
    end
  end
end

module MqttSpecs
  extend MqttHelpers
  extend MqttMatchers
  extend SessionResumeHelpers

  describe "session resume" do
    it "keeps the replacing client when a send to the replaced one fails" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "swap", clean_session: false)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 0u8}))
          vhost = server.vhosts["/"]
          session = vhost.session("mqtt.swap")
          replacement = session.client.should be_a(LavinMQ::MQTT::Client)
          replaced = ReplacedClient.new(session, replacement, vhost.mqtt_broker, server.users["guest"])
          session.client = replaced

          publish_from(server, "a/b", ["first"])
          wait_for { replaced.closed_reason }
          session.client.should be(replacement)

          publish_from(server, "a/b", ["second"])
          read_publishes(io, 2).map { |p| String.new(p.payload) }.should eq ["first", "second"]
          disconnect(io)
        end
      end
    end

    it "resumes mixed QoS deliveries with the same IDs and DUP after restart [MQTT-4.4.0-1]" do
      ids = with_server(clean_dir: false) do |server|
        with_client_io(server) do |sub|
          connect(sub, client_id: "mixed")
          subscribe(sub, topic_filters: mk_topic_filters({"a/b", 2}))
          publish_from(server, "a/b", ["acked", "first"])
          acknowledged, first = read_publishes(sub, 2)
          puback(sub, acknowledged.packet_id)
          pingpong(sub)
          publish_from(server, "a/b", ["second"], qos: 2u8)
          second = read_publish(sub)
          disconnect(sub)
          [first.packet_id, second.packet_id]
        end
      end

      with_server(clean_dir: false) do |server|
        with_client_io(server) do |sub|
          connect(sub, client_id: "mixed").should(be_a(MQTT::Protocol::Connack)).session_present?.should be_true
          packets = read_publishes(sub, 2)
          packets.map(&.packet_id).should eq ids
          packets.all?(&.dup?).should be_true
          packets.map(&.qos).should eq [1, 2]
          packets.map { |p| String.new(p.payload) }.should eq ["first", "second"]
          puback(sub, ids.first)
          id = ids.last.should_not be_nil
          MQTT::Protocol::PubRec.new(id).to_io(sub)
          read_packet(sub).should(be_a(MQTT::Protocol::PubRel)).packet_id.should eq id
          MQTT::Protocol::PubComp.new(id).to_io(sub)
          pingpong(sub)
          disconnect(sub)
        end
      end

      with_server do |server|
        with_client_io(server) do |sub|
          connect(sub, client_id: "mixed")
          expect_nothing_owed(server, sub)
        end
      end
    end

    it "refuses to resume an unknown journal format without modifying it or blocking other sessions" do
      path = with_server(clean_dir: false) do |server|
        deliver_unacked(server, ["owed"])
        File.join(server.vhosts["/"].session("mqtt.resumer").@msg_store.@msg_dir, "qos2")
      end
      future = "MQP9future format"
      File.write(path, future)
      with_server do |server|
        with_client_io(server) do |io|
          ack = connect(io, client_id: "resumer").should be_a(MQTT::Protocol::Connack)
          ack.return_code.value.should eq 3
          ack.session_present?.should be_false
        end
        File.read(path).should eq future
        publish_from(server, "other", ["test"], qos: 2u8)
        with_client_io(server) do |io|
          ack = connect(io, client_id: "resumer", clean_session: true).should be_a(MQTT::Protocol::Connack)
          ack.return_code.should eq MQTT::Protocol::Connack::ReturnCode::Accepted
          ack.session_present?.should be_false
        end
      end
    end

    it "keeps a dropped delivery's id reserved until PUBCOMP across a restart" do
      old_id = with_server(clean_dir: false) do |server|
        vhost = server.vhosts["/"]
        id = with_client_io(server) do |io|
          connect(io, client_id: "sink")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2}))
          publish_from(server, "a/b", ["old"], qos: 2u8)
          packet = read_publish(io)
          disconnect(io) # subscriber kept the id but its PUBREC was lost
          packet.packet_id.should_not be_nil
        end
        queue = vhost.session("mqtt.sink")
        wait_for { queue.client.nil? }
        queue.purge.should eq 1
        publish_from(server, "a/b", ["new"], qos: 2u8)
        id
      end

      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "sink")
          packets = {read_packet(io), read_packet(io)}
          fresh = packets.find(&.is_a?(MQTT::Protocol::Publish)).should be_a(MQTT::Protocol::Publish)
          fresh.payload.should eq "new".to_slice
          fresh.packet_id.should_not eq old_id
          rel = packets.find(&.is_a?(MQTT::Protocol::PubRel)).should be_a(MQTT::Protocol::PubRel)
          rel.packet_id.should eq old_id
          2.times { MQTT::Protocol::PubComp.new(old_id).to_io(io) }
          pingpong(io).should be_a(MQTT::Protocol::PingResp)
        end
      end
    end

    it "restores a pending QoS 2 delivery if a purge fails before writing its ack" do
      with_server do |server|
        id = with_client_io(server) do |io|
          connect(io, client_id: "sink")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2}))
          publish_from(server, "a/b", ["pending"], qos: 2u8)
          packet = read_publish(io)
          disconnect(io)
          packet.packet_id.should_not be_nil
        end
        session = server.vhosts["/"].session("mqtt.sink")
        wait_for { session.client.nil? }
        LavinMQ::MQTT::SessionMessageStore.fail_next_delete = true
        expect_raises(LavinMQ::MessageStore::Error) { session.purge }
        session.message_count.should eq 1
        session.resume!
        with_client_io(server) do |io|
          connect(io, client_id: "sink")
          packet = read_publish(io)
          packet.packet_id.should eq id
          packet.dup?.should be_true
        end
      end
    ensure
      LavinMQ::MQTT::SessionMessageStore.fail_next_delete = false
    end

    it "retries a failed packet ID write without routing a second copy [MQTT-4.3.3-2]" do
      with_server do |server|
        with_client_io(server) do |sub|
          connect(sub, client_id: "sink")
          subscribe(sub, topic_filters: mk_topic_filters({"a/b", 0}))
          with_client_io(server) do |pub|
            connect(pub, client_id: "source")
            subscribe(pub, topic_filters: mk_topic_filters({"unrelated", 0}))
            session = server.vhosts["/"].session("mqtt.source")
            # Force the next record to compact into an unwritable path.
            path = session.@msg_store_lock.synchronize do
              ids = session.@ids
              log = ids.@log.should_not be_nil
              # Each release of an unknown ID is a no-op on replay.
              action = LavinMQ::MQTT::PacketIdLog::Action::Release
              log.append(ids, action, 42u16)
              file = log.@file.should_not be_nil
              while file.size + LavinMQ::MQTT::PacketIdLog::RECORD_SIZE <= file.capacity
                log.append(ids, action, 42u16)
              end
              "#{file.path}.tmp"
            end
            Dir.mkdir(path)
            begin
              publish(pub, false, topic: "a/b", qos: 2u8, packet_id: 7u16)
              pub.should be_closed
              read_publish(sub).payload.should eq "data".to_slice
            ensure
              Dir.delete(path)
            end
          end
          with_client_io(server) do |pub|
            connect(pub, client_id: "source").should(be_a(MQTT::Protocol::Connack)).session_present?.should be_true
            publish(pub, topic: "a/b", qos: 2u8, packet_id: 7u16, dup: true)
            publish(pub, topic: "a/b", qos: 2u8, packet_id: 7u16, payload: "next".to_slice)
          end
          read_publish(sub).payload.should eq "next".to_slice
        end
      end
    end

    it "trusts provisional receipts only on the same known boot and keeps confirmed exchanges on every boot" do
      file = File.tempfile("mqtt-qos2")
      file.close
      ids = LavinMQ::MQTT::PacketIds.new(nil, nil, nil)
      log = LavinMQ::MQTT::PacketIdLog.new(file.path, nil, nil, boot_id: 123u64)
      log.append(ids, LavinMQ::MQTT::PacketIdLog::Action::Routed, 7u16)
      log.append(ids, LavinMQ::MQTT::PacketIdLog::Action::Routed, 8u16)
      log.append(ids, LavinMQ::MQTT::PacketIdLog::Action::Receive, 8u16)
      log.append(ids, LavinMQ::MQTT::PacketIdLog::Action::PublishQoS2, 7u16, LavinMQ::SegmentPosition.new(1u32, 4u32, 0u32))
      log.close
      original = File.read(file.path)
      {123u64, 456u64, 0u64}.each do |boot|
        File.write(file.path, original)
        restored = LavinMQ::MQTT::PacketIds.new(nil, nil, nil)
        LavinMQ::MQTT::PacketIdLog.new(file.path, nil, nil, boot_id: boot).load(restored)
        restored.received?(7u16).should eq(boot == 123)
        restored.received?(8u16).should be_true
        restored.outgoing?(7u16).should_not(be_nil).position.position.should eq 4
      end
    ensure
      file.try &.delete
    end

    it "upgrades headerless and MQP1 journals without losing a live exchange" do
      file = File.tempfile("mqtt-qos2")
      file.close
      ids = LavinMQ::MQTT::PacketIds.new(nil, nil, nil)
      log = LavinMQ::MQTT::PacketIdLog.new(file.path, nil, nil)
      log.append(ids, LavinMQ::MQTT::PacketIdLog::Action::Receive, 12u16)
      log.close
      record = File.read(file.path).byte_slice(LavinMQ::MQTT::PacketIdLog::HEADER.bytesize)
      {"", "MQP1"}.each do |header|
        File.write(file.path, header + record)
        restored = LavinMQ::MQTT::PacketIds.new(file.path, nil, nil)
        restored.received?(12u16).should be_true
        restored.close
        File.read(file.path).starts_with?(LavinMQ::MQTT::PacketIdLog::HEADER).should be_true
      end
    ensure
      file.try &.delete
    end

    it "preserves a corrupt journal instead of freeing the last live packet ID" do
      file = File.tempfile("mqtt-qos2")
      file.close
      ids = LavinMQ::MQTT::PacketIds.new(file.path, nil, nil)
      ids.reserve_publish(7u16)
      ids.routed(7u16)
      ids.record_receipt(7u16)
      ids.reserve_publish(8u16)
      ids.routed(8u16)
      ids.record_receipt(8u16)
      ids.close
      # Both records are complete. A damaged ID is not a torn append.
      data = File.read(file.path).to_slice.dup
      data[data.size - 4] ^= 1u8
      File.write(file.path, data)
      expect_raises(IO::Error, /Corrupt packet ID journal/) do
        LavinMQ::MQTT::PacketIds.new(file.path, nil, nil)
      end
      File.read(file.path).to_slice.should eq data
    ensure
      file.try &.delete
    end

    it "keeps independent QoS 2 packet ids through compaction and a torn tail" do
      file = File.tempfile("mqtt-qos2")
      file.close
      state = LavinMQ::MQTT::PacketIds.new(file.path, nil, nil)
      state.reserve_publish(1u16)
      state.routed(1u16)
      state.record_receipt(1u16)
      state.reserve(LavinMQ::SegmentPosition.new(1u32, 4u32, 100u32), 2u8)
      state.acknowledge(1u16, 2u8) { }
      # More than one journal's worth of completed transactions.
      6_000.times do
        state.reserve_publish(2u16)
        state.routed(2u16)
        state.record_receipt(2u16)
        state.release(2u16)
      end
      state.close
      # The last byte of a release record did not reach disk. It must
      # not cancel a valid incoming publish with the same id.
      File.open(file.path, "a") do |tail|
        tail.write_bytes(0u64)
        tail.write_bytes(1u16)
        tail.write_bytes(2u16)
      end
      restored = LavinMQ::MQTT::PacketIds.new(file.path, nil, nil)
      restored.received?(1u16).should be_true
      restored.received?(2u16).should be_false
      restored.restore_deliveries { |_| false }
      restored.outgoing?(1u16).should_not(be_nil).released?.should be_true
      restored.release(1u16)
      restored.close
      reopened = LavinMQ::MQTT::PacketIds.new(file.path, nil, nil)
      reopened.received?(1u16).should be_false
      reopened.outgoing?(1u16).should_not(be_nil).position.position.should eq 4
    ensure
      reopened.try &.close
      file.try &.delete
    end

    it "resumes both directions of QoS 2 across a restart [MQTT-4.4.0-1]" do
      ids = with_server(clean_dir: false) { |server| leave_qos2_in_flight(server) { } }
      with_server { |server| expect_qos2_resume(server, ids) }
    end

    it "resumes both directions of QoS 2 on a promoted follower", tags: "slow" do
      with_clustering do |cluster|
        ids = with_server(config: cluster.config, replicator: cluster.replicator) do |server|
          wait_for { cluster.replicator.followers.first?.try &.synced? }
          # Stop replication on PUBREL, before the subscriber disconnects.
          leave_qos2_in_flight(server) { cluster.stop }
        end
        with_server(config: cluster.follower_config) { |server| expect_qos2_resume(server, ids) }
      end
    end

    it "resends an unacked qos1 publish with its original packet id [MQTT-4.4.0-1]" do
      with_server do |server|
        sent = deliver_unacked(server, ["1"]).first
        sent.dup?.should be_false

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")

          resent = read_publish(io)
          resent.packet_id.should eq sent.packet_id
          resent.dup?.should be_true
          resent.qos.should eq 1u8
          String.new(resent.payload).should eq "1"

          disconnect(io)
        end
      end
    end

    it "resends unacked publishes in their original order [MQTT-4.6.0-6]" do
      with_server do |server|
        sent = deliver_unacked(server, ["0", "1", "2"])

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")

          resent = read_publishes(io, 3)
          resent.each &.dup?.should be_true
          resent.map(&.packet_id).should eq sent.map(&.packet_id)
          resent.map { |p| String.new(p.payload) }.should eq ["0", "1", "2"]

          disconnect(io)
        end
      end
    end

    it "resends the owed window before delivering anything new" do
      with_server do |server|
        sent = deliver_unacked(server, ["old"]).first
        # Must be offline first: published to a session that has not detached
        # yet, "new" would go to the dying connection and join the window.
        wait_for { server.vhosts["/"].session("mqtt.resumer").client.nil? }
        publish_from(server, "a/b", ["new"])

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")

          resent = read_publish(io)
          resent.packet_id.should eq sent.packet_id
          resent.dup?.should be_true
          String.new(resent.payload).should eq "old"

          fresh = read_publish(io)
          fresh.dup?.should be_false
          String.new(fresh.payload).should eq "new"

          disconnect(io)
        end
      end
    end

    it "resends only the publishes left unacked" do
      with_server do |server|
        second = nil

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
          publish_from(server, "a/b", ["0", "1"])

          first, second = read_publishes(io, 2)
          puback(io, first.packet_id)
          pingpong(io) # the PUBACK lands before the session detaches
          disconnect(io)
        end

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")

          resent = read_publish(io)
          resent.packet_id.should eq second.try &.packet_id
          String.new(resent.payload).should eq "1"
          # Anything else owed was requeued with it, so before a new message
          publish_from(server, "a/b", ["new"])
          String.new(read_publish(io).payload).should eq "new"

          disconnect(io)
        end
      end
    end

    it "resends nothing once the resent publish is acked" do
      with_server do |server|
        deliver_unacked(server, ["1"])

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")
          puback(io, read_publish(io).packet_id)
          pingpong(io)
          disconnect(io)
        end

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")
          expect_nothing_owed(server, io)
          disconnect(io)
        end
      end
    end

    it "keeps the original ids across a second reconnect" do
      with_server do |server|
        sent = deliver_unacked(server, ["0", "1"])

        # Take delivery of the resend but ack none of it, so the window is
        # remembered, delivered and remembered again.
        with_client_io(server) do |io|
          connect(io, client_id: "resumer")
          read_publishes(io, 2)
          disconnect(io)
        end

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")

          resent = read_publishes(io, 2)
          resent.each &.dup?.should be_true
          resent.map(&.packet_id).should eq sent.map(&.packet_id)
          resent.map { |p| String.new(p.payload) }.should eq ["0", "1"]

          disconnect(io)
        end
      end
    end

    it "drops a clean session on disconnect, leaving nothing to resend [MQTT-3.1.2-6]" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "cleaner", clean_session: true)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
          publish_from(server, "a/b", ["1"])

          read_publish(io) # read, never acked: a message is in flight
          server.vhosts["/"].session("mqtt.cleaner").unacked_count.should eq 1
          disconnect(io)
        end

        # The session goes with the connection, in-flight window and all.
        wait_for { !server.vhosts["/"].session_exists?("mqtt.cleaner") }

        with_client_io(server) do |io|
          connect(io, client_id: "cleaner", clean_session: true)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
          expect_nothing_owed(server, io)
          disconnect(io)
        end
      end
    end

    it "keeps owing the window while the session is offline" do
      with_server do |server|
        deliver_unacked(server, ["1"])

        session = server.vhosts["/"].session("mqtt.resumer")
        wait_for { session.client.nil? }

        # Requeued on detach, so still ready and still counted - only the packet
        # id is held aside for the resend.
        session.message_count.should eq 1
        session.unacked_count.should eq 0
        session.redeliver_count.should eq 0
        session.in_use?.should be_true

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")
          read_publish(io)
          # Counted after the yielding send, so the client can have the packet
          # before the session has counted it.
          wait_for { session.redeliver_count == 1 }
          disconnect(io)
        end
      end
    end

    # The two paths that can drop a message the session still owes, taking the
    # remembered packet id with it.
    it "forgets an owed id when the session is purged" do
      with_server do |server|
        deliver_unacked(server, ["1"])

        session = server.vhosts["/"].session("mqtt.resumer")
        wait_for { session.client.nil? }

        session.purge.should eq 1
        session.@ids.@resends.should be_empty

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")
          expect_nothing_owed(server, io)
          disconnect(io)
        end
      end
    end

    it "delivers nothing from a session with a message that can't be read, until it's deleted" do
      with_server do |server|
        deliver_unacked(server, ["1"])

        session = server.vhosts["/"].session("mqtt.resumer")
        wait_for { session.client.nil? }
        store = session.@msg_store
        sp = store.packet_ids.@resends.keys.first
        # The body size of the owed message, which is the last thing before its body
        File.open(store.@segments[sp.segment].path, "r+") do |f|
          f.seek(sp.position + sp.bytesize - "1".bytesize - sizeof(UInt64))
          f.write_bytes(UInt64::MAX)
        end

        # The client isn't disconnected, it would only reconnect to the same message
        with_client_io(server) do |io|
          connect(io, client_id: "resumer")
          wait_for { session.@paused.value }
          # A limit can't drop the message either
          defs = {"max-length" => JSON::Any.new(1_i64)} of String => JSON::Any
          server.vhosts["/"].add_policy("ml", "^mqtt\\.", "queues", defs, 10_i8, apply: false)
          server.vhosts["/"].apply_policies
          # Not stored, it would be lost with the rest when the session is deleted
          count = session.message_count
          publish_from(server, "a/b", ["2"])
          expect_no_packet(io)
          session.client.should_not be_nil
          session.closed?.should be_false
          session.message_count.should eq count
          # Shown as paused, so it doesn't look like a running session that is stuck
          session.state.should eq LavinMQ::QueueState::Failed
          session.state_match?([LavinMQ::QueueState::Failed]).should be_true
          session.state.should eq LavinMQ::QueueState::Failed
          # Resuming is refused, the message still can't be read
          expect_raises(LavinMQ::Error::PreconditionFailed, /can't be resumed/) { session.resume! }
          session.state.should eq LavinMQ::QueueState::Failed
          expect_no_packet(io)

          expect_raises(LavinMQ::Error::PreconditionFailed, /can't be read/) { session.purge }
          session.state.should eq LavinMQ::QueueState::Failed
          disconnect(io)
        end

        # Deleted, the client starts over with a new session
        session.delete
        with_client_io(server) do |io|
          connack = connect(io, client_id: "resumer")
          connack.as(MQTT::Protocol::Connack).session_present?.should be_false
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
          publish_from(server, "a/b", ["3"])
          read_publish(io).payload.should eq "3".to_slice
          disconnect(io)
        end
      end
    end

    it "stores a publish whose max-length drop is the first to reach a message that can't be read" do
      with_server do |server|
        deliver_unacked(server, ["1"])
        session = server.vhosts["/"].session("mqtt.resumer")
        wait_for { session.client.nil? }
        store = session.@msg_store
        sp = store.packet_ids.@resends.keys.first
        File.open(store.@segments[sp.segment].path, "r+") do |f|
          f.seek(sp.position + sp.bytesize - "1".bytesize - sizeof(UInt64))
          f.write_bytes(UInt64::MAX)
        end
        defs = {"max-length" => JSON::Any.new(1_i64)} of String => JSON::Any
        server.vhosts["/"].add_policy("ml", "^mqtt\\.", "queues", defs, 10_i8, apply: false)
        server.vhosts["/"].apply_policies

        # The publisher gets its PUBACK, and isn't disconnected
        publish_from(server, "a/b", ["2"])
        session.closed?.should be_false
        session.state.should eq LavinMQ::QueueState::Failed
        session.message_count.should be > 0
      end
    end

    it "ignores a PUBREC already in the reader when the session closes" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "resumer")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2}))
          publish_from(server, "a/b", ["1"], qos: 2u8)
          id = read_publish(io).packet_id.should_not be_nil
          session = server.vhosts["/"].session("mqtt.resumer")
          session.close
          session.pubrec(id)
          session.ack_count.should eq 0
          session.unacked_count.should eq 1
          io.should be_closed
        end
      end
    end

    it "stops a session if segment cleanup fails after a PUBREC writes its ack" do
      previous_size = LavinMQ::Config.instance.segment_size
      LavinMQ::Config.instance.segment_size = 64
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "resumer")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2}))
          session = server.vhosts["/"].session("mqtt.resumer")
          publish_from(server, "a/b", ["1", "2"], qos: 2u8)
          first, _ = read_publishes(io, 2)
          meta = File.join(session.@msg_store.@msg_dir, "meta.0000000001")
          File.delete(meta)
          Dir.mkdir(meta)
          MQTT::Protocol::PubRec.new(first.packet_id.should_not be_nil).to_io(io)
          wait_for { session.closed? || session.@msg_store.failed? }
          session.closed?.should be_true
          io.should be_closed
        end
      end
    ensure
      LavinMQ::Config.instance.segment_size = previous_size if previous_size
    end

    it "retries a failed PUBREC deletion before sending PUBREL" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "resumer")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2}))
          session = server.vhosts["/"].session("mqtt.resumer")
          publish_from(server, "a/b", ["1"], qos: 2u8)
          id = read_publish(io).packet_id.should_not be_nil
          LavinMQ::MQTT::SessionMessageStore.fail_next_delete = true
          MQTT::Protocol::PubRec.new(id).to_io(io)
          wait_for { session.state.paused? }
          session.unacked_count.should eq 1
          session.ack_count.should eq 0
          session.resume!
          session.ack_count.should eq 1
          read_packet(io).should(be_a(MQTT::Protocol::PubRel)).packet_id.should eq id
          MQTT::Protocol::PubComp.new(id).to_io(io)
          pingpong(io)
          session.unacked_count.should eq 0
          session.@ids.outgoing?(id).should be_nil
        end
      end
    ensure
      LavinMQ::MQTT::SessionMessageStore.fail_next_delete = false
    end

    it "pauses on a store error, without disconnecting the client, until it's resumed" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "resumer")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
          session = server.vhosts["/"].session("mqtt.resumer")
          publish_from(server, "a/b", ["1"])
          first = read_publish(io)
          LavinMQ::MQTT::SessionMessageStore.fail_next_delete = true
          puback(io, first.packet_id)
          wait_for { session.state.paused? }
          session.paused_reason.should eq "store_error"
          session.closed?.should be_false
          session.client.should_not be_nil

          publish_from(server, "a/b", ["2"])
          expect_no_packet(io)
          session.message_count.should eq 1

          session.resume!
          session.state.should eq LavinMQ::QueueState::Running
          second = read_publish(io)
          second.payload.should eq "2".to_slice
          puback(io, second.packet_id)
          wait_for { session.message_count == 0 && session.unacked_count == 0 }
          disconnect(io)
        end
      end
    ensure
      LavinMQ::MQTT::SessionMessageStore.fail_next_delete = false
    end

    it "pauses on an ack whose ack file can't be opened, without disconnecting the client" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "resumer")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
          session = server.vhosts["/"].session("mqtt.resumer")
          publish_from(server, "a/b", ["1"])
          first = read_publish(io)
          # As when the broker is out of file descriptors
          acks = File.join(session.@msg_store.@msg_dir, "acks.0000000001")
          Dir.mkdir(acks)
          puback(io, first.packet_id)
          wait_for { session.state.paused? }
          session.paused_reason.should eq "store_error"
          session.client.should_not be_nil
          Dir.delete(acks)
          session.resume!
          publish_from(server, "a/b", ["2"])
          read_publish(io).payload.should eq "2".to_slice
          disconnect(io)
        end
      end
    end

    it "logs one error, not one per ack, also while paused by an operator" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "resumer")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
          session = server.vhosts["/"].session("mqtt.resumer")
          publish_from(server, "a/b", ["1", "2", "3"])
          pubs = Array.new(3) { read_publish(io) }
          session.pause!
          Dir.mkdir(File.join(session.@msg_store.@msg_dir, "acks.0000000001"))
          Log.capture("lmq.mqtt.session", :error) do |logs|
            pubs.each { |pub| puback(io, pub.packet_id) }
            wait_for { session.unacked_count == 0 }
            session.state.paused?.should be_true
            logs.next(:error, /Paused due to a temporary message store error/).empty
          end
          disconnect(io)
        end
      end
    end

    it "enforces max-length before it resumes, and logs and stays paused if that fails again" do
      with_server do |server|
        deliver_unacked(server, [] of String)
        session = server.vhosts["/"].session("mqtt.resumer")
        publish_from(server, "a/b", ["1", "2", "3", "4"])
        LavinMQ::MQTT::SessionMessageStore.fail_next_delete = true
        defs = {"max-length" => JSON::Any.new(1_i64)} of String => JSON::Any
        server.vhosts["/"].add_policy("ml", "^mqtt\\.", "queues", defs, 10_i8, apply: false)
        server.vhosts["/"].apply_policies
        session.paused_reason.should eq "store_error"
        session.message_count.should be > 1

        # The limit fails again: still paused, nothing is delivered that it would drop
        LavinMQ::MQTT::SessionMessageStore.fail_next_delete = true
        Log.capture("lmq.mqtt.session", :error) do |logs|
          session.resume!
          logs.next(:error, /Paused due to a temporary message store error/).empty
        end
        session.paused_reason.should eq "store_error"
        session.message_count.should be > 1

        session.resume!
        session.state.should eq LavinMQ::QueueState::Running
        session.message_count.should eq 1
      end
    ensure
      LavinMQ::MQTT::SessionMessageStore.fail_next_delete = false
    end

    it "applies max-length while paused by an operator" do
      with_server do |server|
        deliver_unacked(server, [] of String)
        session = server.vhosts["/"].session("mqtt.resumer")
        session.pause!
        defs = {"max-length" => JSON::Any.new(1_i64)} of String => JSON::Any
        server.vhosts["/"].add_policy("ml", "^mqtt\\.", "queues", defs, 10_i8, apply: false)
        server.vhosts["/"].apply_policies
        publish_from(server, "a/b", ["1", "2", "3"])
        session.message_count.should eq 1
      end
    end

    it "stops signalling an attached client before closing its packet ID journal" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "source")
          publish(io, topic: "a/b", qos: 2u8)
          session = server.vhosts["/"].session("mqtt.source")
          file = session.@msg_store_lock.synchronize do
            log = session.@ids.@log.should_not be_nil
            log.@file.should_not be_nil
          end
          # Closing the journal can yield. A delivery fiber with no client
          # must block even if the close is still in progress.
          file.@mapping_lock.synchronize do
            disconnect(io)
            wait_for { session.client.nil? }
            session.consumer_count.should eq 0
          end
        end
      end
    end

    it "keeps a pause by an operator over a restart of the broker" do
      with_server(clean_dir: false) do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "resumer")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
          session = server.vhosts["/"].session("mqtt.resumer")
          session.pause!
          session.state.should eq LavinMQ::QueueState::Paused
          session.paused_reason.should eq "operator"
          publish_from(server, "a/b", ["1"])
          expect_no_packet(io)
          session.message_count.should eq 1
          disconnect(io)
        end
      end
      with_server do |server|
        session = server.vhosts["/"].session("mqtt.resumer")
        session.state.should eq LavinMQ::QueueState::Paused
        with_client_io(server) do |io|
          connect(io, client_id: "resumer")
          expect_no_packet(io)
          session.resume!
          session.state.should eq LavinMQ::QueueState::Running
          session.paused_reason.should be_nil
          File.exists?(session.@paused_file).should be_false
          read_publish(io).payload.should eq "1".to_slice
          disconnect(io)
        end
      end
    end

    it "forgets an owed id when a max-length policy drops its message" do
      with_server do |server|
        deliver_unacked(server, ["1"])

        vhost = server.vhosts["/"]
        session = vhost.session("mqtt.resumer")
        wait_for { session.client.nil? }
        session.message_count.should eq 1

        defs = {"max-length" => JSON::Any.new(0_i64)} of String => JSON::Any
        vhost.add_policy("ml", "^mqtt\\.", "queues", defs, 10_i8, apply: false)
        vhost.apply_policies

        session.message_count.should eq 0
        session.@ids.@resends.should be_empty
      end
    end

    it "does not resend under packet id 0 [MQTT-2.3.1-1]" do
      with_server do |server|
        deliver_unacked(server, ["1"])

        session = server.vhosts["/"].session("mqtt.resumer")
        wait_for { session.client.nil? }

        # Simulate a bad reverse index. Never send an ID that does not
        # belong to this delivery, even on a retransmission.
        sp = session.@ids.@resends.keys.first
        session.@ids.@resends[sp] = 0u16

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")

          resent = read_publish(io)
          resent.packet_id.should_not eq 0u16
          String.new(resent.payload).should eq "1"

          disconnect(io)
        end
      end
    end

    it "keeps the ids of the messages a partial purge left behind" do
      with_server do |server|
        sent = deliver_unacked(server, ["0", "1", "2"])

        session = server.vhosts["/"].session("mqtt.resumer")
        wait_for { session.client.nil? }
        # A purge takes the requeued messages first, in delivery order, so "0"
        # goes and the two the client still holds ids for stay.
        session.purge(1).should eq 1
        session.@ids.@resends.size.should eq 2

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")

          resent = read_publishes(io, 2)
          resent.map(&.packet_id).should eq sent[1..].map(&.packet_id)
          resent.map { |p| String.new(p.payload) }.should eq ["1", "2"]

          disconnect(io)
        end
      end
    end

    it "forgets the ids of every owed message a purge deletes" do
      with_server do |server|
        deliver_unacked(server, ["0", "1", "2"])

        session = server.vhosts["/"].session("mqtt.resumer")
        wait_for { session.client.nil? }
        publish_from(server, "a/b", ["3", "4"])
        wait_for { session.message_count == 5 }

        # The three owed messages are requeued, and a purge takes those first, so
        # this deletes every message an id is remembered for and leaves the two
        # that were published while the session was offline.
        session.purge(3).should eq 3
        session.message_count.should eq 2
        session.@ids.@resends.should be_empty
      end
    end

    # Two remembered sps mapped to one id, which the store cannot produce on its
    # own - `@requeued` is sp-sorted and drains before any new message.
    it "passes over a remembered id that is already in flight" do
      with_server do |server|
        sent = deliver_unacked(server, ["0", "1"])
        first_id = sent.first.packet_id.should_not be_nil

        session = server.vhosts["/"].session("mqtt.resumer")
        wait_for { session.client.nil? }

        # Point the second message at the first one's id. Resends go out in sp
        # order, so the first delivery books that id and the second one arrives
        # to find it taken.
        second_sp = session.@ids.@resends.keys.last
        session.@ids.@resends[second_sp] = first_id

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")

          resent = read_publishes(io, 2)
          resent.map { |p| String.new(p.payload) }.should eq ["0", "1"]
          resent.first.packet_id.should eq first_id
          # Both still booked, under different IDs.
          resent.last.packet_id.should_not eq first_id
          wait_for { session.unacked_count == 2 }

          disconnect(io)
        end
      end
    end

    it "counts the resent window against the inflight limit" do
      LavinMQ::Config.instance.max_inflight_messages = 3u16
      with_server do |server|
        sent = [] of UInt16?

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
          publish_from(server, "a/b", ["0", "1", "2", "3"])

          sent = read_publishes(io, 3).map &.packet_id
          expect_no_packet(io)
          disconnect(io)
        end

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")

          resent = read_publishes(io, 3)
          resent.each &.dup?.should be_true
          resent.map(&.packet_id).should eq sent
          # The window is still full, so the fourth message stays in the store.
          expect_no_packet(io)

          # Acking one frees a slot, and the fourth is delivered with a fresh id.
          puback(io, resent.first.packet_id)
          fourth = read_publish(io)
          String.new(fourth.payload).should eq "3"
          sent.should_not contain fourth.packet_id

          disconnect(io)
        end
      end
    ensure
      LavinMQ::Config.instance.max_inflight_messages = UInt16::MAX
    end
  end
end
