require "../spec_helper"

module MqttSpecs
  extend MqttHelpers
  extend MqttMatchers

  describe "MQTT topic permissions: read at delivery" do
    it "does not count a read-denied message as routed" do
      with_server do |server|
        server.users.create("bob", "bob")
        server.users.add_permission("bob", "/", /.*/, /.*/, /.*/)
        service = server.vhosts["/"].mqtt_permission_service
        service.delete("default")
        service.put(LavinMQ::MQTT::PermissionGroup.new("writer", "/", ["guest"],
          [LavinMQ::MQTT::PermissionGroup::Rule.new("all", "#", read: true, write: true)]))
        service.put(LavinMQ::MQTT::PermissionGroup.new("bob-read", "/", ["bob"],
          [LavinMQ::MQTT::PermissionGroup::Rule.new("public", "public/#", read: true)]))

        with_client_io(server) do |bob_io|
          connect(bob_io, client_id: "bob", username: "bob", password: "bob".to_slice)
          subscribe(bob_io, topic_filters: mk_topic_filters({"secret/#", 0}, {"public/#", 0}))

          with_client_io(server) do |pub_io|
            connect(pub_io, client_id: "pub")
            publish(pub_io, topic: "secret/x", payload: "x".to_slice, qos: 0u8)
            # Readable, so delivered next if the one before was dropped.
            publish(pub_io, topic: "public/marker", payload: "marker".to_slice, qos: 0u8)
            pingpong(pub_io)
          end

          read_publish(bob_io).topic.should eq "public/marker"
          exchange = server.vhosts["/"].exchange("mqtt.default")
          exchange.publish_in_count.should eq 2
          exchange.publish_out_count.should eq 1 # the marker only
        end
      end
    end

    it "filters a wildcard subscription to only authorized topics" do
      with_server do |server|
        server.users.create("alice", "alice")
        server.users.add_permission("alice", "/", /.*/, /.*/, /.*/)

        # alice has read on chat/alice/#; guest (the writer) has write on everything
        group = LavinMQ::MQTT::PermissionGroup.new(
          "alice-read", "/",
          ["alice"],
          [
            LavinMQ::MQTT::PermissionGroup::Rule.new("chat-alice--", "chat/alice/#", read: true, write: false),
          ]
        )
        server.vhosts["/"].mqtt_permission_service.delete("default")
        server.vhosts["/"].mqtt_permission_service.put(group)

        writer_group = LavinMQ::MQTT::PermissionGroup.new(
          "writer-all", "/",
          ["guest"],
          [
            LavinMQ::MQTT::PermissionGroup::Rule.new("-", "#", read: true, write: true),
          ]
        )
        server.vhosts["/"].mqtt_permission_service.put(writer_group)

        with_client_io(server) do |alice_io|
          # alice subscribes to wildcard "#"
          connect(alice_io, client_id: "alice", username: "alice", password: "alice".to_slice)
          subscribe(alice_io, topic_filters: mk_topic_filters({"#", 0}))

          with_client_io(server) do |writer_io|
            connect(writer_io, client_id: "writer", username: "guest", password: "guest".to_slice)

            publish(writer_io, topic: "chat/alice/room1", payload: "authorized".to_slice, qos: 0u8)
            publish(writer_io, topic: "chat/bob/room1", payload: "unauthorized".to_slice, qos: 0u8)
            publish(writer_io, topic: "chat/alice/marker", payload: "marker".to_slice, qos: 0u8)

            # Flush: ensure writer has sent both publishes before we check alice's buffer
            pingpong(writer_io)

            # Alice should receive only the authorized message
            msg = read_packet(alice_io)
            msg.should be_a(MQTT::Protocol::Publish)
            msg = msg.as(MQTT::Protocol::Publish)
            msg.topic.should eq("chat/alice/room1")
            msg.payload.should eq("authorized".to_slice)

            # No message should arrive before the marker
            read_publish(alice_io).topic.should eq("chat/alice/marker")
          end
        end
      end
    end

    it "filters retained messages on subscribe" do
      with_server do |server|
        server.users.create("alice", "alice")
        server.users.add_permission("alice", "/", /.*/, /.*/, /.*/)

        # alice: read-only on chat/alice/#
        group = LavinMQ::MQTT::PermissionGroup.new(
          "alice-read", "/",
          ["alice"],
          [
            LavinMQ::MQTT::PermissionGroup::Rule.new("chat-alice--", "chat/alice/#", read: true, write: false),
          ]
        )
        server.vhosts["/"].mqtt_permission_service.delete("default")
        server.vhosts["/"].mqtt_permission_service.put(group)

        # guest (the seeders) may write everything so they can seed retained messages
        writer_group = LavinMQ::MQTT::PermissionGroup.new(
          "seeder-write-all", "/",
          ["guest"],
          [
            LavinMQ::MQTT::PermissionGroup::Rule.new("-", "#", read: true, write: true),
          ]
        )
        server.vhosts["/"].mqtt_permission_service.put(writer_group)

        # Seeded at QoS 1: the PUBACK shows the broker is done with the publish,
        # or alice could subscribe in the middle of it and get the message twice
        # Seed a retained message on a topic alice is NOT allowed to read
        with_client_io(server) do |seed_io|
          connect(seed_io, client_id: "seeder")
          publish(seed_io, topic: "chat/bob/old", payload: "retained-bob".to_slice, qos: 1u8, retain: true)
          disconnect(seed_io)
        end

        # Also seed a retained message alice IS allowed to read
        with_client_io(server) do |seed_io|
          connect(seed_io, client_id: "seeder2")
          publish(seed_io, topic: "chat/alice/news", payload: "retained-alice".to_slice, qos: 1u8, retain: true)
          disconnect(seed_io)
        end

        with_client_io(server) do |alice_io|
          connect(alice_io, client_id: "alice", username: "alice", password: "alice".to_slice)
          # Subscribe to "#" - retained messages are replayed on subscribe
          subscribe(alice_io, topic_filters: mk_topic_filters({"#", 0}))

          # Alice should receive only the retained message she is allowed to read
          msg = read_packet(alice_io)
          msg.should be_a(MQTT::Protocol::Publish)
          msg = msg.as(MQTT::Protocol::Publish)
          msg.topic.should eq("chat/alice/news")
          msg.payload.should eq("retained-alice".to_slice)

          # chat/bob/old must NOT arrive; as a retained message it would come before the marker
          with_client_io(server) do |writer_io|
            connect(writer_io, client_id: "writer")
            publish(writer_io, topic: "chat/alice/marker", payload: "marker".to_slice, qos: 0u8)
            disconnect(writer_io)
          end
          read_publish(alice_io).topic.should eq("chat/alice/marker")
        end
      end
    end
  end
end
