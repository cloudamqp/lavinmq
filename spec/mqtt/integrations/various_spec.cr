require "../spec_helper"

module MqttSpecs
  extend MqttHelpers
  extend MqttMatchers

  describe "session handling" do
    it "messages are delivered to client that connects to a existing session" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, clean_session: false)
          subscribe(io, topic_filters: [subtopic("a/b/c", 1u8)])
          disconnect(io)
        end

        with_client_io(server) do |io|
          connect(io, clean_session: false, client_id: "pub")
          publish(io, topic: "a/b/c", qos: 1u8)
        end

        with_client_io(server) do |io|
          connect(io, clean_session: false)
          packet = read_packet(io).should be_a(MQTT::Protocol::Publish)
          packet.topic.should eq "a/b/c"
        rescue
          fail "timeout; message not routed"
        end
      end
    end

    it "disconnects the client when its session is deleted" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "deleted")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
          server.vhosts["/"].delete_queue("mqtt.deleted")
          io.should be_closed
        end
      end
    end

    it "disconnects a client that attaches while its session is being deleted" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "deleted", clean_session: false)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
          disconnect(io)
        end
        session = server.vhosts["/"].session("mqtt.deleted")
        wait_for { session.client.nil? }
        # Held as by a purge yielding under it, so the attach parks on it
        lock = session.@msg_store_lock
        lock.lock
        locked = true
        begin
          with_client_io(server) do |io|
            connect(io, client_id: "deleted", clean_session: false)
            # Parked on the lock: the mutex has a waiter
            wait_for { lock.@mu.@word.get & Sync::MU::WAITING != 0 }
            spawn { server.vhosts["/"].delete_queue("mqtt.deleted") }
            wait_for { session.closed? }
            lock.unlock
            locked = false
            io.should be_closed
          end
        ensure
          lock.unlock if locked
        end
      end
    end
  end
end
