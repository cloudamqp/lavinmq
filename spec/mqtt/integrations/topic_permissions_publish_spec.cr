require "../spec_helper"

module MqttSpecs
  extend MqttHelpers
  extend MqttMatchers

  describe "MQTT topic permissions: publish" do
    it "does not restrict publish or subscribe while the default group exists" do
      with_server do |server|
        server.users.create("alice", "alice")
        server.users.add_permission("alice", "/", /.*/, /.*/, /.*/)

        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "sub", username: "alice", password: "alice".to_slice)
          subscribe(sub_io, topic_filters: mk_topic_filters({"anything/#", 0}))

          with_client_io(server) do |pub_io|
            connect(pub_io, client_id: "alice", username: "alice", password: "alice".to_slice)
            publish(pub_io, topic: "anything/goes", payload: "hi".to_slice, qos: 0u8)

            msg = read_packet(sub_io)
            msg.should be_a(MQTT::Protocol::Publish)
            msg.as(MQTT::Protocol::Publish).topic.should eq("anything/goes")
          end
        end
      end
    end

    it "delivers authorized publishes and drops unauthorized ones, keeping connection open" do
      with_server do |server|
        # Create user "alice" with vhost access
        server.users.create("alice", "alice")
        server.users.add_permission("alice", "/", /.*/, /.*/, /.*/)

        # Grant alice write on chat/{client_id}/# and read on chat/#. Both
        # connections authenticate as alice, so the subscriber gets the broad
        # read rule and the publisher may only write under its own client id.
        group = LavinMQ::MQTT::PermissionGroup.new(
          "alice-chat", "/",
          ["alice"],
          [
            LavinMQ::MQTT::PermissionGroup::Rule.new("chat--client-id---", "chat/{client_id}/#", read: true, write: true),
            LavinMQ::MQTT::PermissionGroup::Rule.new("chat--", "chat/#", read: true, write: false),
          ]
        )
        server.vhosts["/"].mqtt_permission_service.delete("default")
        server.vhosts["/"].mqtt_permission_service.put(group)

        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "sub", username: "alice", password: "alice".to_slice)
          topic_filters = mk_topic_filters({"chat/#", 0})
          subscribe(sub_io, topic_filters: topic_filters)

          with_client_io(server) do |pub_io|
            connect(pub_io, client_id: "alice", username: "alice", password: "alice".to_slice)

            # Publish to authorized topic: chat/alice/room1 matches chat/{client_id}/#
            # for the connection whose client_id is "alice"
            publish(pub_io, topic: "chat/alice/room1", payload: "hello".to_slice, qos: 0u8)

            # Publish to unauthorized topic: chat/other/secret does not match
            publish(pub_io, topic: "chat/other/secret", payload: "secret".to_slice, qos: 0u8)

            # Delivered next if the unauthorized publish was dropped
            publish(pub_io, topic: "chat/alice/marker", payload: "marker".to_slice, qos: 0u8)

            # Send a ping to flush any buffered events (ensures the second publish
            # would arrive at sub if it was going to)
            ping(pub_io)
            pingpong(pub_io)

            # Subscriber should receive only the authorized message
            msg = read_packet(sub_io)
            msg.should be_a(MQTT::Protocol::Publish)
            msg = msg.as(MQTT::Protocol::Publish)
            msg.topic.should eq("chat/alice/room1")
            msg.payload.should eq("hello".to_slice)

            # No message should arrive in between
            read_publish(sub_io).topic.should eq("chat/alice/marker")

            # Publisher connection must still be open
            pub_io.should_not be_closed
          end
        end
      end
    end

    it "drops a retained publish that no write rule with a matching retain condition allows" do
      with_server do |server|
        server.users.create("alice", "alice")
        server.users.add_permission("alice", "/", /.*/, /.*/, /.*/)
        service = server.vhosts["/"].mqtt_permission_service

        # Stored while the default group still allows retained publishes everywhere
        with_client_io(server) do |io|
          connect(io, client_id: "setup", username: "alice", password: "alice".to_slice)
          publish(io, topic: "game/chat", payload: "kept".to_slice, qos: 1u8, retain: true)
          disconnect(io)
        end

        service.delete("default")
        service.put(LavinMQ::MQTT::PermissionGroup.new("players", "/", ["alice"], [
          LavinMQ::MQTT::PermissionGroup::Rule.new("game", "game/#", read: true, write: true, retain: false),
          LavinMQ::MQTT::PermissionGroup::Rule.new("saves", "game/saves/#", write: true, retain: true),
        ]))

        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "live", username: "alice", password: "alice".to_slice)
          subscribe(sub_io, topic_filters: mk_topic_filters({"game/#", 0}))
          read_publish(sub_io).payload.should eq("kept".to_slice)

          with_client_io(server) do |io|
            connect(io, client_id: "player", username: "alice", password: "alice".to_slice)
            # The game rule matches only publishes without the retain flag
            publish(io, topic: "game/moves", payload: "e4".to_slice, qos: 1u8, retain: true)
            # Neither can a retained publish with an empty payload clear a topic
            publish(io, topic: "game/chat", payload: Bytes.empty, qos: 1u8, retain: true)
            publish(io, topic: "game/saves/1", payload: "save".to_slice, qos: 1u8, retain: true)
            publish(io, topic: "game/moves", payload: "d4".to_slice, qos: 1u8, retain: false)
            disconnect(io)
          end

          # Delivered in order, so the marker comes right after the save
          read_publish(sub_io).payload.should eq("save".to_slice)
          read_publish(sub_io).payload.should eq("d4".to_slice)
        end

        retained = Hash(String, String).new
        with_client_io(server) do |io|
          connect(io, client_id: "late", username: "alice", password: "alice".to_slice)
          subscribe(io, topic_filters: mk_topic_filters({"game/#", 0}))
          2.times do
            pub = read_publish(io)
            retained[pub.topic] = String.new(pub.payload)
          end
          disconnect(io)
        end
        retained.should eq({"game/chat" => "kept", "game/saves/1" => "save"})
      end
    end

    it "acks a denied qos>0 publish but does not deliver it, keeping connection open" do
      with_server do |server|
        server.users.create("alice", "alice")
        server.users.add_permission("alice", "/", /.*/, /.*/, /.*/)

        group = LavinMQ::MQTT::PermissionGroup.new(
          "alice-chat", "/",
          ["alice", "sub"],
          [
            LavinMQ::MQTT::PermissionGroup::Rule.new("chat--client-id---", "chat/{client_id}/#", read: true, write: true),
            LavinMQ::MQTT::PermissionGroup::Rule.new("chat--", "chat/#", read: true, write: false),
          ]
        )
        server.vhosts["/"].mqtt_permission_service.delete("default")
        server.vhosts["/"].mqtt_permission_service.put(group)

        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "sub", username: "alice", password: "alice".to_slice)
          topic_filters = mk_topic_filters({"chat/#", 0})
          subscribe(sub_io, topic_filters: topic_filters)

          with_client_io(server) do |pub_io|
            connect(pub_io, client_id: "alice", username: "alice", password: "alice".to_slice)

            # Publish to a denied topic with qos=1 and a packet_id. The publish
            # is dropped but a PubAck must still be returned so client flow
            # continues.
            packet_id = next_packet_id
            ack = publish(pub_io,
              topic: "chat/other/secret",
              payload: "secret".to_slice,
              qos: 1u8,
              packet_id: packet_id
            )
            ack.should be_a(MQTT::Protocol::PubAck)
            ack.as(MQTT::Protocol::PubAck).packet_id.should eq(packet_id)

            # A marker delivered first proves the denied message wasn't
            publish(pub_io, topic: "chat/alice/marker", payload: "marker".to_slice, qos: 0u8)
            read_publish(sub_io).topic.should eq("chat/alice/marker")

            # Publisher connection must still be open, so the ping is answered.
            ping(pub_io)
            pub_io.should_not be_closed
          end
        end
      end
    end

    it "acks a denied publish during a disk alarm instead of disconnecting" do
      # Keeps the stats loop from starting flow again
      LavinMQ::Config.instance.free_disk_min = Int64::MAX
      with_server do |server|
        server.users.create("alice", "alice")
        server.users.add_permission("alice", "/", /.*/, /.*/, /.*/)
        group = LavinMQ::MQTT::PermissionGroup.new(
          "alice-chat", "/",
          ["alice"],
          [LavinMQ::MQTT::PermissionGroup::Rule.new("chat--client-id---", "chat/{client_id}/#", read: true, write: true)]
        )
        server.vhosts["/"].mqtt_permission_service.delete("default")
        server.vhosts["/"].mqtt_permission_service.put(group)
        server.flow(false)

        with_client_io(server) do |pub_io|
          connect(pub_io, client_id: "alice", username: "alice", password: "alice".to_slice)
          ack = publish(pub_io, topic: "chat/other/secret", payload: "secret".to_slice, qos: 1u8)
          ack.should be_a(MQTT::Protocol::PubAck)
          ping(pub_io) # answered unless the connection is closed
          pub_io.should_not be_closed
        end
      end
    ensure
      LavinMQ::Config.instance.free_disk_min = 0
    end
  end
end
