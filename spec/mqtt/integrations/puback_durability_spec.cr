require "../spec_helper"

private class WriteFailingIO < IO
  def initialize(@io : IO)
  end

  def read(slice : Bytes)
    @io.read(slice)
  end

  def write(slice : Bytes) : Nil
    raise IO::Error.new("write failed")
  end

  def close
    @io.close
  end

  def closed?
    @io.closed?
  end
end

private class FlushCountingIO < IO::Stapled
  getter flushes = Atomic(Int32).new(0)

  def flush : self
    @flushes.add(1)
    super
  end
end

private class LostLeadershipReplicator < NoOpReplicator
  getter lost = Atomic(Bool).new(false)

  def wait_for_followers : Nil
    raise LavinMQ::Clustering::Coordinator::StaleLeadership.new("lost leadership") if @lost.get
  end
end

private def log_size(log : LavinMQ::MQTT::PacketIdLog) : Int64
  log.@lock.synchronize { log.@mfile.try(&.size) || 0i64 }
end

module MqttSpecs
  extend MqttHelpers
  extend MqttMatchers

  describe "ack writer" do
    it "flushes ready replies together before waiting for a durable PUBREC" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "mixed", clean_session: false)
          client = wait_for { client_session(server, "mixed").client }
          with_drain_held do |gate|
            {1u8, 1u8, 2u8, 2u8}.each_with_index do |qos, i|
              publish(io, topic: "a/b", qos: qos, packet_id: (i + 1).to_u16, expect_response: false)
            end
            pingpong(io)
            socket = client.@io.io
            counter = FlushCountingIO.new(socket, socket, sync_close: true)
            pointerof(client.@io).value = MQTT::Protocol::IO.new(counter)
            step_drain(gate)
            2.times { |i| read_packet(io).as(MQTT::Protocol::PubAck).packet_id.should eq i + 1 }
            counter.flushes.get.should eq 1
            expect_no_packet(io)
            release_drain(gate)
            2.times { |i| read_packet(io).as(MQTT::Protocol::PubRec).packet_id.should eq i + 3 }
            counter.flushes.get.should eq 2
          end
        end
      end
    end

    it "orders concurrent producers by sequence and rejects new work after disconnect" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "both")
          client = wait_for { client_session(server, "both").client }
          with_drain_held do |gate|
            ready = Channel(Nil).new(2)
            WaitGroup.wait do |group|
              client.@pending_acks.lock do
                {1u16, 2u16}.each do |id|
                  group.spawn do
                    ready.send(nil)
                    client.queue_ack(LavinMQ::MQTT::Client::PendingAck::PacketType::PubRel, id)
                  end
                end
                2.times { ready.receive }
                client.@ack_mailbox.should be_nil
                client.@ack_seq.should eq 0
              end
            end
            pending = client.@pending_acks.lock(&.to_a)
            pending.map(&.seq).should eq [1u64, 2u64]
            pending.map(&.packet_id).sort!.should eq [1u16, 2u16]
            release_drain(gate)
            pending.each do |ack|
              read_packet(io).as(MQTT::Protocol::PubRel).packet_id.should eq ack.packet_id
            end
          end
          disconnect(io)
          client.@waitgroup.wait
          client.queue_ack(LavinMQ::MQTT::Client::PendingAck::PacketType::PubRel, 3u16)
          client.@pending_acks.lock(&.empty?).should be_true
          client.@ack_mailbox.should_not(be_nil).closed?.should be_true
        end
      end
    end

    it "closes the ack mailbox and clears pending acks when the vhost closes with a pending receipt" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          session = client_session(server, "pub")
          client = wait_for { session.client }
          with_drain_held do
            publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16, expect_response: false)
            pingpong(io)
            server.persister.close
            server.vhosts["/"].close
            client.@pending_acks.lock(&.empty?).should be_true
            client.@ack_mailbox.should_not(be_nil).closed?.should be_true
            session.@awaiting_pubrel.should eq({7u16 => 0u32})
          end
        end
      end
    end

    it "syncs again after recording pending QoS 2 receipts when the vhost closes" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          session = client_session(server, "pub")
          client = wait_for { session.client }
          log = session.@packet_id_log.should_not be_nil
          with_drain_held do |gate|
            publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16, expect_response: false)
            pingpong(io)
            syncs_before = server.persister.syncs.size
            close_done = Channel(Nil).new
            spawn do
              server.vhosts["/"].close
              close_done.close
            end
            wait_for { server.persister.@pending.lock { |b| !b.waiters.empty? } }
            client.@ack_mailbox.should_not(be_nil).closed?.should be_true
            step_drain(gate)
            wait_for { log_size(log) == 8 }
            wait_for { server.persister.@pending.lock { |b| !b.waiters.empty? } }
            close_done.closed?.should be_false
            release_drain(gate)
            close_done.receive?
            (server.persister.syncs.size - syncs_before).should eq 2
          end
        end
      end
    end

    it "syncs a receipt that the ack writer has logged but not synced when the vhost closes" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          session = client_session(server, "pub")
          log = session.@packet_id_log.should_not be_nil
          with_drain_held do |gate|
            publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16, expect_response: false)
            pingpong(io)
            step_drain(gate)
            wait_for { log_size(log) == 8 }
            close_done = Channel(Nil).new
            spawn do
              server.vhosts["/"].close
              close_done.close
            end
            wait_for { server.persister.@pending.lock { |b| !b.waiters.empty? } }
            release_drain(gate)
            close_done.receive?
          end
        end
      end
    end

    {1u8, 2u8}.each do |qos|
      it "stops the ack writer when leadership is lost before a QoS #{qos} publish is confirmed" do
        replicator = LostLeadershipReplicator.new
        with_server(replicator: replicator) do |server|
          with_client_io(server) do |io|
            connect(io, client_id: "pub", clean_session: false)
            client = wait_for { client_session(server, "pub").client }
            # Saves the session, which needs the followers too
            subscribe(io, topic_filters: mk_topic_filters({"c/d", 0}))
            replicator.lost.set(true)
            publish(io, topic: "a/b", qos: qos, packet_id: 7u16, expect_response: false)
            wait_for { client.@ack_mailbox.try(&.closed?) }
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

    it "closes the socket when an acknowledgement cannot be written" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "pub")
          session = client_session(server, "pub")
          wait_for { session.client }
          client = session.client.should_not be_nil
          pointerof(client.@io).value = MQTT::Protocol::IO.new(WriteFailingIO.new(client.@io.io))
          publish(io, topic: "a/b", payload: "a".to_slice, qos: 1u8, packet_id: 1u16, expect_response: false)
          io.should be_closed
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
            publish(pub_io, topic: "a/b", payload: "a".to_slice, qos: 1u8)
            sync = server.persister.last_sync.should_not be_nil
            sync.paths.any?(&.ends_with?("msgs.0000000001")).should be_true
          end
        end
      end
    end

    it "syncs a retained topic added at QoS 0 when a QoS 1 publish replaces it" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          publish(io, topic: "retained/a", payload: "a".to_slice, qos: 0u8, retain: true)
          publish(io, topic: "retained/a", payload: "b".to_slice, qos: 1u8, retain: true)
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

    it "syncs the directory entries and .metadata of a new durable session with the next confirm" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "client1", clean_session: false)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
          publish(io, topic: "c/d", payload: "a".to_slice, qos: 1u8)
          data_dir = server.vhosts["/"].data_dir
          session_dir = File.join(data_dir, Digest::SHA1.hexdigest("#{LavinMQ::MQTT::SESSION_PREFIX}client1"))
          sync = server.persister.last_sync.should_not be_nil
          sync.paths.should contain data_dir
          sync.paths.should contain session_dir
          sync.paths.should contain File.join(session_dir, ".metadata")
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

  describe "QoS 2 PUBREC durability" do
    it "sends the PUBREC once the publish is durable, without blocking the read loop" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          with_drain_held do |gate|
            publish(io, topic: "a/b", payload: "a".to_slice, qos: 2u8, packet_id: 1u16, expect_response: false)
            ping(io)
            read_packet(io).should be_a(MQTT::Protocol::PingResp)
            expect_no_packet(io)
            release_drain(gate)
            read_packet(io).as(MQTT::Protocol::PubRec).packet_id.should eq 1u16
          end
        end
      end
    end

    it "sends the PUBCOMP once the release is durable [MQTT-4.3.3-2]" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          publish(io, topic: "a/b", payload: "a".to_slice, qos: 2u8, packet_id: 1u16)
          with_drain_held do |gate|
            pubrel(io, 1u16)
            ping(io)
            read_packet(io).should be_a(MQTT::Protocol::PingResp)
            expect_no_packet(io)
            release_drain(gate)
            read_packet(io).as(MQTT::Protocol::PubComp).packet_id.should eq 1u16
          end
        end
      end
    end

    it "sends the PUBREL to a subscriber once the PUBREC is durable" do
      with_server do |server|
        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "sub")
          pub = deliver_qos2(server, sub_io)
          with_drain_held do |gate|
            pubrec(sub_io, pub.packet_id.as(UInt16))
            ping(sub_io)
            read_packet(sub_io).should be_a(MQTT::Protocol::PingResp)
            expect_no_packet(sub_io)
            release_drain(gate)
            read_packet(sub_io).as(MQTT::Protocol::PubRel).packet_id.should eq pub.packet_id
          end
        end
      end
    end

    it "answers a PUBLISH re-sent before the first copy is durable only once it is" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          with_drain_held do |gate|
            publish(io, topic: "a/b", payload: "a".to_slice, qos: 2u8, packet_id: 1u16, expect_response: false)
            publish(io, topic: "a/b", payload: "a".to_slice, qos: 2u8, packet_id: 1u16, dup: true, expect_response: false)
            pingpong(io)
            expect_no_packet(io)
            release_drain(gate)
            2.times { read_packet(io).as(MQTT::Protocol::PubRec).packet_id.should eq 1u16 }
          end
        end
      end
    end

    it "sends PUBACKs and PUBRECs in receive order, also for denied topics" do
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
            publish(io, topic: "allowed/b", payload: "b".to_slice, qos: 2u8, packet_id: 2u16, expect_response: false)
            publish(io, topic: "denied/c", payload: "c".to_slice, qos: 2u8, packet_id: 3u16, expect_response: false)
            publish(io, topic: "denied/d", payload: "d".to_slice, qos: 1u8, packet_id: 4u16, expect_response: false)
            publish(io, topic: "allowed/e", payload: "e".to_slice, qos: 1u8, packet_id: 5u16, expect_response: false)
            pingpong(io)
            release_drain(gate)
            acks = Array.new(5) do
              case packet = read_packet(io)
              when MQTT::Protocol::PubAck then {:puback, packet.packet_id}
              when MQTT::Protocol::PubRec then {:pubrec, packet.packet_id}
              else                             fail "unexpected #{packet.inspect}"
              end
            end
            acks.should eq [{:puback, 1u16}, {:pubrec, 2u16}, {:pubrec, 3u16}, {:puback, 4u16}, {:puback, 5u16}]
          end
        end
      end
    end

    it "syncs the session segment a QoS 2 publish is written to" do
      with_server do |server|
        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "sub")
          subscribe(sub_io, topic_filters: mk_topic_filters({"a/b", 2}))
          with_client_io(server) do |pub_io|
            connect(pub_io, client_id: "pub")
            with_drain_held do |gate|
              publish(pub_io, topic: "a/b", payload: "a".to_slice, qos: 2u8, packet_id: 1u16, expect_response: false)
              step_drain(gate)
              wait_for { server.persister.last_sync.try &.paths.any?(&.ends_with?("msgs.0000000001")) }
              release_drain(gate)
              read_packet(pub_io).should be_a(MQTT::Protocol::PubRec)
            end
          end
        end
      end
    end
  end
end
