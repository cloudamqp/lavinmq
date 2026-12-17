require "../spec_helper"
require "log/spec"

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

    it "disconnects the replacement when a session is deleted during CONNACK" do
      with_server do |server|
        vhost = server.vhosts["/"]
        broker = server.mqtt_server.broker("/")
        with_client_io(server) do |io|
          connect(io, client_id: "race")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2}))
          disconnect(io)
        end
        local, peer = UNIXSocket.pair
        peer.read_timeout = 1.second
        packet = MQTT::Protocol::Connect.new(client_id: "race", clean_session: false, keepalive: 30u16,
          username: "guest", password: "guest".to_slice, will: nil)
        spawn do
          broker.run_client(MQTT::Protocol::IO.new(local), LavinMQ::ConnectionInfo.local, server.users["guest"], packet) do
            vhost.delete_queue("mqtt.race")
          end
        end
        peer.read_byte.should be_nil
        wait_for { vhost.connections_size.zero? }
      ensure
        peer.try &.close
        local.try &.close
      end
    end

    it "does not let a stale session bind or delete its replacement" do
      with_server do |server|
        vhost = server.vhosts["/"]
        name = "mqtt.replace"
        vhost.declare_queue(name, true, false, LavinMQ::MQTT::Session::ARGUMENTS)
        old = vhost.session(name)
        old.delete
        vhost.declare_queue(name, true, false, LavinMQ::MQTT::Session::ARGUMENTS)
        replacement = vhost.session(name)
        old.subscribe("a/b", 2u8).should be_false
        old.delete.should be_false
        vhost.session(name).should be replacement
        vhost.mqtt_exchange.binding_count.should eq 0
      end
    end

    it "disconnects the client when its session is deleted" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "deleted")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
          Log.capture("lmq.mqtt.client", :error) do |logs|
            server.vhosts["/"].delete_queue("mqtt.deleted")
            io.should be_closed
            wait_for { server.vhosts["/"].connections_size.zero? }
            logs.empty
          end
        end
      end
    end
  end
end
