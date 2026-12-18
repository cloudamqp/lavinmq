require "../spec_helper"

module MqttSpecs
  extend MqttHelpers
  extend MqttMatchers

  # Stop a drain after the persister has detached the current batch.
  class SlowConfirmReplica < NoOpReplicator
    getter waiting = Channel(Nil).new
    getter resume = Channel(Nil).new
    getter hold = Atomic(Bool).new(false)

    def wait_for_followers : Nil
      return unless @hold.swap(false)
      @waiting.close
      @resume.receive?
    end
  end

  describe "MQTT reply writer" do
    it "orders concurrent producers and stops accepting work at disconnect" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "both")
          pingpong(io)
          client = server.mqtt_server.broker("/").@clients.lock(&.["both"])
          with_drain_held do |gate|
            ready = Channel(Nil).new(2)
            WaitGroup.wait do |group|
              client.@pending_replies.lock do
                {1u16, 2u16}.each do |id|
                  group.spawn do
                    ready.send(nil)
                    client.enqueue_reply(LavinMQ::MQTT::Client::Reply::PubRel, id)
                  end
                end
                2.times { ready.receive }
              end
            end
            expected = client.@pending_replies.lock(&.map(&.id).to_a)
            expected.sort.should eq [1u16, 2u16]
            expect_no_packet(io)
            release_drain(gate)
            Array.new(2) { read_packet(io).as(MQTT::Protocol::PubRel).packet_id }.should eq expected
          end
          disconnect(io)
          client.@waitgroup.wait
          client.enqueue_reply(LavinMQ::MQTT::Client::Reply::PubRel, 3u16)
          client.@pending_replies.lock(&.empty?).should be_true
          client.@reply_mailbox.should_not(be_nil).closed?.should be_true
        end
      end
    end

    it "queues the next drain without acknowledging beyond the batch being synced" do
      replica = SlowConfirmReplica.new
      with_server(replicator: replica) do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "pub")
          publish_qos2(io, 9u16, topic: "a")
          client = client_session(server, "pub").client.should_not be_nil
          replica.hold.set(true)
          publish(io, topic: "a", qos: 2u8, packet_id: 1u16, expect_response: false)
          replica.waiting.receive?
          with_drain_held do |gate|
            publish(io, topic: "a", qos: 2u8, packet_id: 2u16, expect_response: false)
            pingpong(io)
            server.persister.@pending.lock(&.acks.has_key?(client)).should be_true
            expect_no_packet(io)
            replica.resume.close
            read_packet(io).as(MQTT::Protocol::PubRec).packet_id.should eq 1
            expect_no_packet(io)
            step_drain(gate)
            read_packet(io).as(MQTT::Protocol::PubRec).packet_id.should eq 2
          end
        ensure
          replica.resume.close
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
            publish(pub_io, topic: "a/b", payload: "a".to_slice, qos: 1u8)
            sync = server.persister.last_sync.should_not be_nil
            sync.paths.any?(&.ends_with?("msgs.0000000001")).should be_true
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

module MqttSpecs
  describe "QoS 2 PUBREC durability" do
    it "sends the PUBREC once the publish is durable, without blocking the read loop" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          with_drain_held do |gate|
            publish(io, topic: "a/b", payload: "a".to_slice, qos: 2u8, packet_id: 1u16, expect_response: false)
            ping(io)
            read_packet(io).should be_a(MQTT::Protocol::PingResp)
            expect_no_packet(io) # no PUBREC while the drain is held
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
            expect_no_packet(io) # no PUBCOMP while the drain is held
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

    # The exchange marks QoS 2 publishes for syncing, but only a queued
    # acknowledgement makes the persister sync them
    it "syncs the session segment a QoS 2 publish is written to" do
      with_server do |server|
        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "sub")
          subscribe(sub_io, topic_filters: mk_topic_filters({"a/b", 2}))
          with_client_io(server) do |pub_io|
            connect(pub_io, client_id: "pub")
            # The PUBREC waits for the drain that syncs the segment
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
