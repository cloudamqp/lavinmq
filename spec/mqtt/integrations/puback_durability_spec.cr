require "../spec_helper"

# A transport can fail while encoding an acknowledgment, before any
# socket operation raises IO::Error.
private class BrokenAckWriter < IO
  def initialize(@socket : UNIXSocket)
  end

  delegate read, close, to: @socket

  def write(slice : Bytes) : Nil
    raise ArgumentError.new("failed to encode acknowledgment")
  end
end

# Replay a copy as if the host had rebooted without a known boot ID.
private def recover_after_reboot(path : String)
  snapshot = File.tempname
  FileUtils.cp(path, snapshot)
  ids = LavinMQ::MQTT::PacketIds.new(nil, nil, nil)
  LavinMQ::MQTT::PacketIdLog.new(snapshot, nil, nil, boot_id: 0u64).load(ids)
  ids
ensure
  File.delete?(snapshot) if snapshot
end

module MqttSpecs
  extend MqttHelpers
  extend MqttMatchers

  describe "QoS 2 durability" do
    it "disconnects on an unexpected PUBREC write failure and lets the publisher resume" do
      with_server do |server|
        broker = server.mqtt_server.broker("/")
        client, socket = UNIXSocket.pair
        client.read_timeout = 2.seconds
        io = MQTT::Protocol::IO.new(BrokenAckWriter.new(socket))
        packet = MQTT::Protocol::Connect.new(client_id: "writer", clean_session: false, keepalive: 30u16,
          username: "guest", password: "guest".to_slice, will: nil)
        spawn { broker.run_client(io, LavinMQ::ConnectionInfo.local, server.users["guest"], packet) { } }
        publish(MQTT::Protocol::IO.new(client), false, topic: "a/b", qos: 2u8, packet_id: 7u16)
        client.read_byte.should be_nil
        with_client_io(server) do |retry_io|
          connect(retry_io, client_id: "writer").should(be_a(MQTT::Protocol::Connack)).session_present?.should be_true
          publish(retry_io, topic: "a/b", qos: 2u8, packet_id: 7u16, dup: true)
        end
      ensure
        client.try &.close
        socket.try &.close
      end
    end

    it "syncs routed data before trusting an ID across boots, then syncs the ID before PUBREC" do
      with_server do |server|
        with_client_io(server) do |sub|
          connect(sub, client_id: "sink")
          subscribe(sub, topic_filters: mk_topic_filters({"a/b", 2}))
          disconnect(sub)
        end
        vhost = server.vhosts["/"]
        wait_for { vhost.session("mqtt.sink").client.nil? }
        with_client_io(server) do |pub|
          connect(pub, client_id: "source")
          subscribe(pub, topic_filters: mk_topic_filters({"other", 0}))
          session = vhost.session("mqtt.source")
          path = File.join(session.@msg_store.@msg_dir, "qos2")
          with_drain_held do |gate|
            publish(pub, false, topic: "a/b", qos: 2u8, packet_id: 7u16)
            pingpong(pub)
            vhost.session("mqtt.sink").message_count.should eq 1
            # Simulate the worst ordering on power loss. The journal
            # reached disk and the routed message did not.
            recover_after_reboot(path).received?(7u16).should be_false
            gate.send(nil)
            wait_for { session.@msg_store_lock.synchronize { !session.@ids.pending_receipts? } }
            recover_after_reboot(path).received?(7u16).should be_true
            expect_no_packet(pub)

            # This drain confirms the first ID and syncs the second payload.
            # Only the first PUBREC may leave before the next drain.
            publish(pub, false, topic: "a/b", qos: 2u8, packet_id: 8u16)
            pingpong(pub)
            recover_after_reboot(path).received?(8u16).should be_false
            gate.send(nil)
            read_packet(pub).should(be_a(MQTT::Protocol::PubRec)).packet_id.should eq 7
            expect_no_packet(pub)
            release_drain(gate)
            read_packet(pub).should(be_a(MQTT::Protocol::PubRec)).packet_id.should eq 8
          end
        end
      end
    end

    it "keeps a routed ID across restart when the writer disconnects before the first sync" do
      with_server(clean_dir: false) do |server|
        with_client_io(server) do |sub|
          connect(sub, client_id: "sink")
          subscribe(sub, topic_filters: mk_topic_filters({"a/b", 2}))
          disconnect(sub)
        end
        vhost = server.vhosts["/"]
        wait_for { vhost.session("mqtt.sink").client.nil? }
        with_client_io(server) do |pub|
          connect(pub, client_id: "source")
          subscribe(pub, topic_filters: mk_topic_filters({"other", 0}))
          with_drain_held do
            publish(pub, false, topic: "a/b", qos: 2u8, packet_id: 7u16)
            pingpong(pub)
            disconnect(pub)
            pub.should be_closed
          end
          wait_for { vhost.session("mqtt.source").client.nil? }
        end
      end
      with_server do |server|
        with_client_io(server) do |pub|
          connect(pub, client_id: "source")
          publish(pub, topic: "a/b", qos: 2u8, packet_id: 7u16, dup: true)
          server.vhosts["/"].session("mqtt.sink").message_count.should eq 1
        end
      end
    end

    it "holds durable QoS 2 deliveries until their packet ids have synced" do
      with_server do |server|
        with_client_io(server) do |sub|
          connect(sub, client_id: "sink")
          subscribe(sub, topic_filters: mk_topic_filters({"a/b", 2}))
          with_client_io(server) do |pub|
            connect(pub, client_id: "source", clean_session: true)
            with_drain_held do |gate|
              3.times do |i|
                publish(pub, topic: "a/b", qos: 2u8, packet_id: (i + 1).to_u16,
                  payload: i.to_s.to_slice, expect_response: false)
              end
              pingpong(pub).should be_a(MQTT::Protocol::PingResp)
              expect_no_packet(sub)
              release_drain(gate)
              Array.new(3) { String.new(read_publish(sub).payload) }.should eq ["0", "1", "2"]
            end
          end
        end
      end
    end

    it "reserves a whole burst for every subscriber before a shared sync" do
      with_server do |server|
        count = 128
        subscribers = [] of MQTT::Protocol::IO
        begin
          # Keep more sessions waiting for sync than there are shared buffers.
          sessions = Array.new(33) do |i|
            io = with_client_io(server)
            subscribers << io
            connect(io, client_id: "sink-#{i}")
            subscribe(io, topic_filters: mk_topic_filters({"a/b", 1}))
            server.vhosts["/"].session("mqtt.sink-#{i}").tap(&.pause!)
          end
          with_client_io(server) do |pub|
            connect(pub, client_id: "source")
            count.times { |i| publish(pub, topic: "a/b", qos: 1u8, payload: i.to_s.to_slice) }
          end
          with_drain_held do
            sessions.each(&.resume!)
            wait_for { sessions.all? { |s| s.unacked_count == count } }
          end
          subscribers.each do |io|
            count.times { |i| read_publish(io).payload.should eq i.to_s.to_slice }
          end
        ensure
          subscribers.each(&.io.close)
        end
      end
    end

    it "replays the whole batch if the subscriber changes during a sync" do
      with_server do |server|
        with_client_io(server) do |sub|
          connect(sub, client_id: "sink")
          subscribe(sub, topic_filters: mk_topic_filters({"a/b", 2}))
          session = server.vhosts["/"].session("mqtt.sink")
          session.pause!
          count = 80
          with_client_io(server) do |pub|
            connect(pub, client_id: "source", clean_session: true)
            count.times do |i|
              publish(pub, topic: "a/b", qos: i.even? ? 1u8 : 2u8, payload: i.to_s.to_slice)
            end
          end
          with_drain_held do |gate|
            session.resume!
            wait_for { session.unacked_count == count }
            with_client_io(server) do |replacement|
              connect(replacement, client_id: "sink").as(MQTT::Protocol::Connack).session_present?.should be_true
              sub.should be_closed
              wait_for { session.unacked_count == count }
              expect_no_packet(replacement)
              release_drain(gate)
              count.times do |i|
                packet = read_publish(replacement)
                packet.dup?.should be_true
                packet.packet_id.should eq i + 1
                packet.qos.should eq(i.even? ? 1 : 2)
                packet.payload.should eq i.to_s.to_slice
              end
              expect_no_packet(replacement)
            end
          end
        end
      end
    end

    it "syncs publisher state before PUBREC and PUBCOMP without blocking the read loop" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          # Create the session before holding the drain.
          subscribe(io, topic_filters: mk_topic_filters({"other", 0}))
          with_drain_held do |gate|
            {3u16, 1u16, 2u16}.each do |id|
              publish(io, topic: "a/b", qos: 2u8, packet_id: id, expect_response: false)
            end
            ping(io)
            read_packet(io).should be_a(MQTT::Protocol::PingResp)
            expect_no_packet(io)
            release_drain(gate)
            ids = Array.new(3) { read_packet(io).should(be_a(MQTT::Protocol::PubRec)).packet_id }
            ids.should eq [3, 1, 2]
            server.persister.last_sync.should_not(be_nil).paths.any?(&.ends_with?("/qos2")).should be_true
          end
          with_drain_held do |gate|
            MQTT::Protocol::PubRel.new(1u16).to_io(io)
            ping(io)
            read_packet(io).should be_a(MQTT::Protocol::PingResp)
            expect_no_packet(io)
            release_drain(gate)
            read_packet(io).should(be_a(MQTT::Protocol::PubComp)).packet_id.should eq 1
          end
        end
      end
    end
  end

  describe "QoS 1 PUBACK durability" do
    it "sends the PUBACK once the publish is durable, without blocking the read loop" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          with_drain_held do |gate|
            publish(io, topic: "a/b", payload: "a".to_slice, qos: 1u8, expect_response: false)
            ping(io)
            read_packet(io).should be_a(MQTT::Protocol::PingResp)
            expect_no_packet(io) # no PUBACK while the drain is held
            release_drain(gate)
            read_packet(io).should be_a(MQTT::Protocol::PubAck)
          end
        end
      end
    end

    it "sends PUBACKs in publish order, also for publishes denied by topic permissions" do
      with_server do |server|
        server.users.create("alice", "alice")
        server.users.add_permission("alice", "/", /.*/, /.*/, /.*/)
        group = LavinMQ::MQTT::PermissionGroup.new(
          "allowed", "/", ["alice"],
          [LavinMQ::MQTT::PermissionGroup::Rule.new("allowed--", "allowed/#", read: true, write: true)]
        )
        server.vhosts["/"].mqtt_permission_service.delete("default")
        server.vhosts["/"].mqtt_permission_service.put(group)

        with_client_io(server) do |io|
          connect(io, client_id: "alice", username: "alice", password: "alice".to_slice)
          with_drain_held do |gate|
            publish(io, topic: "allowed/a", payload: "a".to_slice, qos: 1u8, packet_id: 1u16, expect_response: false)
            publish(io, topic: "denied/b", payload: "b".to_slice, qos: 1u8, packet_id: 2u16, expect_response: false)
            publish(io, topic: "allowed/c", payload: "c".to_slice, qos: 1u8, packet_id: 3u16, expect_response: false)
            pingpong(io)
            release_drain(gate)
            packet_ids = Array.new(3) { read_packet(io).as(MQTT::Protocol::PubAck).packet_id }
            packet_ids.should eq [1u16, 2u16, 3u16]
          end
        end
      end
    end

    it "syncs the session segment a QoS 1 publish is written to" do
      with_server do |server|
        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "sub")
          subscribe(sub_io, topic_filters: mk_topic_filters({"a/b", 1}))
          with_client_io(server) do |pub_io|
            connect(pub_io, client_id: "pub")
            before = server.persister.syncs.size
            publish(pub_io, topic: "a/b", payload: "a".to_slice, qos: 1u8)
            # A subscriber can have synced its packet ID by the time we read PUBACK.
            server.persister.syncs[before..].any? do |sync|
              sync.paths.any?(&.ends_with?("msgs.0000000001"))
            end.should be_true
          end
        end
      end
    end

    it "syncs the retain index and message file of a retained QoS 1 publish" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          publish(io, topic: "retained/a", payload: "a".to_slice, qos: 1u8, retain: true)
          store_dir = File.join(server.vhosts["/"].data_dir, "mqtt_retained_store")
          sync = server.persister.last_sync.should_not be_nil
          sync.paths.should contain File.join(store_dir, "index")
          Dir.children(store_dir).none?(&.ends_with?(".tmp")).should be_true
        end
      end
    end

    it "syncs a QoS 1 retained message's file and directory through the persister" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          publish(io, topic: "r/t", payload: "retained".to_slice, qos: 1u8, retain: true)
          dir = File.join(server.vhosts["/"].data_dir, "mqtt_retained_store")
          sync = server.persister.last_sync.should_not be_nil
          paths = sync.paths
          paths.should contain dir
          paths.any? { |p| File.dirname(p) == dir && p.ends_with?(LavinMQ::MQTT::RetainStore::MESSAGE_FILE_SUFFIX) }.should be_true
        end
      end
    end

    # A QoS 1 publisher that stops reading PUBACKs: the blocked PUBACK write
    # raises in the writer fiber, which must close the connection rather than
    # die silently and starve all later PUBACKs
    it "closes the connection when a PUBACK write fails" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          publish(io, topic: "a/b", qos: 1u8) # a PUBACK round trip, so the writer fiber is up
          conn = server.connections.first.as(LavinMQ::MQTT::Client)
          conn.@io.io.as(Socket).close_write # the next PUBACK write raises, like a send timeout
          publish(io, topic: "a/b", qos: 1u8, expect_response: false)
          wait_for(5.seconds) { server.connections.empty? }
        end
      end
    end
  end
end
