require "./spec_helper"

module MqttSpecs
  extend MqttHelpers
  extend MqttMatchers

  def self.connect_packet(client_id, clean_session = true)
    MQTT::Protocol::Connect.new(
      client_id: client_id,
      clean_session: clean_session,
      keepalive: 60u16,
      username: "guest",
      password: nil,
      will: nil,
    )
  end

  def self.publish_packet(topic)
    MQTT::Protocol::Publish.new(
      topic: topic,
      payload: "x".to_slice,
      packet_id: nil,
      qos: 0u8,
      retain: false,
      dup: false,
    )
  end

  describe LavinMQ::MQTT::Broker do
    it "serializes registry updates across client ids without blocking on another CONNACK" do
      with_server do |server|
        broker = server.mqtt_server.broker("/")
        entered = Channel(String).new(2)
        finish = Channel(Nil).new
        broker.@clients.lock do |clients|
          {"a", "b"}.each do |id|
            spawn do
              io = MQTT::Protocol::IO.new(IO::Memory.new)
              broker.run_client(io, LavinMQ::ConnectionInfo.local, server.users["guest"], connect_packet(id)) do
                entered.send(id)
                finish.receive? if id == "a"
                raise IO::Error.new("CONNACK write failed")
              end
            rescue IO::Error
            end
          end
          wait_for { broker.@client_locks.lock(&.size) == 2 }
          clients.should be_empty
        end
        [entered.receive, entered.receive].sort!.should eq ["a", "b"]
        wait_for { broker.@clients.lock(&.keys) == ["a"] }
        finish.close
        wait_for { broker.@clients.lock(&.empty?) }
        wait_for { broker.@client_locks.lock(&.empty?) }
      ensure
        finish.try &.close
      end
    end

    it "does not run a client whose session was deleted before it attached" do
      with_server do |server|
        vhost = server.vhosts["/"]
        broker = server.mqtt_server.broker("/")
        with_client_io(server) do |io|
          connect(io, client_id: "a", clean_session: false)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 0u8}))
          disconnect(io)
        end
        wait_for { broker.@clients.lock(&.empty?) }
        reader, writer = IO.pipe
        done = Channel(Nil).new
        spawn do
          broker.run_client(MQTT::Protocol::IO.new(reader), LavinMQ::ConnectionInfo.local,
            server.users["guest"], connect_packet("a", clean_session: false)) { vhost.delete_queue("mqtt.a") }
          done.send nil
        end
        select
        when done.receive
        when timeout(1.second)
          fail "run_client ran a client without a session"
        end
        vhost.connections_size.should eq 0
      ensure
        reader.try &.close
        writer.try &.close
      end
    end

    it "does not attach a client that a takeover closed before it started" do
      with_server do |server|
        broker = server.mqtt_server.broker("/")
        reader, writer = IO.pipe
        attached = nil
        broker.run_client(MQTT::Protocol::IO.new(reader), LavinMQ::ConnectionInfo.local,
          server.users["guest"], connect_packet("a", clean_session: false)) do
          client = broker.@clients.lock(&.["a"])
          # The takeover's close lands between the CONNACK and Client#run
          client.close("taken over")
          client.run
          attached = client.session.client
        end
        attached.should be_nil
      ensure
        reader.try &.close
        writer.try &.close
      end
    end

    it "takes over a persistent connection that is still sending its CONNACK [MQTT-3.1.4-2]" do
      with_server do |server|
        vhost = server.vhosts["/"]
        broker = server.mqtt_server.broker("/")
        user = server.users["guest"]
        a_reader, a_writer = IO.pipe
        b_reader, b_writer = IO.pipe
        a_done = Channel(Nil).new
        b_client = nil
        spawn do
          broker.run_client(MQTT::Protocol::IO.new(a_reader), LavinMQ::ConnectionInfo.local,
            user, connect_packet("a", clean_session: false)) do
            spawn do
              broker.run_client(MQTT::Protocol::IO.new(b_reader), LavinMQ::ConnectionInfo.local,
                user, connect_packet("a", clean_session: false)) { }
            end
            wait_for { b_client = broker.@clients.lock(&.["a"]?).try { |c| c if c.session.client == c } }
          end
          a_done.send nil
        end
        select
        when a_done.receive
        when timeout(1.second)
          fail "the earlier connection kept running alongside the later one"
        end
        b_client.should_not be_nil
        broker.@clients.lock(&.["a"]).should be b_client
        vhost.connections.should eq [b_client]
      ensure
        {a_reader, a_writer, b_reader, b_writer}.each { |io| io.try &.close }
      end
    end

    it "keeps a session the old connection makes a queue during a takeover [MQTT-3.1.4-2]" do
      with_server do |server|
        vhost = server.vhosts["/"]
        broker = server.mqtt_server.broker("/")
        definitions = vhost.@definitions.should_not be_nil
        lock = definitions.@definitions_lock
        with_client_io(server) do |io|
          connect(io, client_id: "a", clean_session: false)
          lock.lock
          subscribe(io, expect_response: false, topic_filters: mk_topic_filters({"a/b", 0u8}))
          sleep 50.milliseconds # the read fiber parks on the lock
          broker.@clients.lock(&.["a"]).session.registered?.should be_false
          connack = Channel(MQTT::Protocol::Connack).new(1)
          with_client_io(server) do |io2|
            spawn { connack.send connect(io2, client_id: "a", clean_session: false).as(MQTT::Protocol::Connack) }
            sleep 50.milliseconds
            lock.unlock
            connack.receive.session_present?.should be_true
            vhost.session("mqtt.a").@subscriptions.keys.should eq ["a/b"]
            vhost.session("mqtt.a").client.should be broker.@clients.lock(&.["a"])
            disconnect(io2)
          end
        end
      end
    end

    it "gives a clean takeover a new session while the old one is still being deleted" do
      with_server do |server|
        vhost = server.vhosts["/"]
        broker = server.mqtt_server.broker("/")
        definitions = vhost.@definitions.should_not be_nil
        lock = definitions.@definitions_lock
        with_client_io(server) do |io|
          connect(io, client_id: "a", clean_session: true)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 0u8}))
          old_session = vhost.session("mqtt.a")
          # Block queue removal after the session marks itself deleted.
          lock.lock
          with_client_io(server) do |io2|
            connack = Channel(MQTT::Protocol::Connack).new(1)
            spawn { connack.send connect(io2, client_id: "a", clean_session: true).as(MQTT::Protocol::Connack) }
            sleep 50.milliseconds
            lock.unlock
            connack.receive.return_code.should eq MQTT::Protocol::Connack::ReturnCode::Accepted
            n_client = broker.@clients.lock(&.["a"])
            wait_for(1.second) { n_client.session.client == n_client }
            n_client.session.should_not be old_session
            pingpong(io2).should be_a(MQTT::Protocol::PingResp)
            wait_for(1.second) { broker.@client_locks.lock(&.empty?) }
            disconnect(io2)
          end
        end
      end
    end

    it "counts a connection that failed at CONNACK as created and closed once" do
      with_server do |server|
        vhost = server.vhosts["/"]
        broker = server.mqtt_server.broker("/")
        created_before = vhost.connection_created_count
        closed_before = vhost.connection_closed_count
        reader, writer = IO.pipe
        expect_raises(IO::Error) do
          broker.run_client(MQTT::Protocol::IO.new(reader), LavinMQ::ConnectionInfo.local,
            server.users["guest"], connect_packet("a")) { raise IO::Error.new("CONNACK write failed") }
        end
        server.update_stats_rates
        vhost.connection_created_count.should eq created_before + 1
        vhost.connection_closed_count.should eq closed_before + 1
        vhost.connections_size.should eq 0
        broker.@client_locks.lock(&.empty?).should be_true
      ensure
        reader.try &.close
        writer.try &.close
      end
    end

    it "counts a connection that was taken over as closed once" do
      with_server do |server|
        vhost = server.vhosts["/"]
        closed_before = vhost.connection_closed_count
        with_client_io(server) do |io|
          connect(io, client_id: "a")
          with_client_io(server) do |io2|
            connect(io2, client_id: "a")
            io.should be_closed
            disconnect(io2)
          end
        end
        wait_for { vhost.connections_size.zero? }
        server.update_stats_rates
        vhost.connection_closed_count.should eq closed_before + 2
      end
    end

    it "does not deadlock when a session is deleted while its client waits on the definitions lock" do
      with_server do |server|
        vhost = server.vhosts["/"]
        definitions = vhost.@definitions.should_not be_nil
        lock = definitions.@definitions_lock
        with_client_io(server) do |io|
          connect(io, client_id: "a")
          subscribe(io, topic_filters: mk_topic_filters({"x", 0}))
          client = server.mqtt_server.broker("/").@clients.lock(&.["a"])
          holding = Channel(Nil).new
          go = Channel(Nil).new
          deleted = Channel(Nil).new
          # An API delete holds the definitions lock.
          spawn do
            lock.synchronize do
              holding.send nil
              go.receive
              vhost.delete_queue("mqtt.a")
            end
            deleted.send nil
          end
          holding.receive
          subscribe(io, expect_response: false, topic_filters: mk_topic_filters({"a/b", 0}))
          sleep 50.milliseconds
          go.send nil
          select
          when deleted.receive
          when timeout(2.seconds)
            # Break the cycle so the server can shut down.
            client.@waitgroup.done
            fail "Session#delete waited on a client that waits on the lock it holds"
          end
        end
      end
    end

    describe "#publish" do
      it "tells whether any subscription matched" do
        with_server do |server|
          broker = server.mqtt_server.broker("/")
          ctx = LavinMQ::MQTT::PublishContext.new
          with_client_io(server) do |io|
            connect(io, client_id: "sub")
            subscribe(io, topic_filters: mk_topic_filters({"a/+", 0u8}))
            broker.publish(publish_packet("a/b"), ctx).should eq LavinMQ::MQTT::PublishResult::Success
            broker.publish(publish_packet("b"), ctx).should eq LavinMQ::MQTT::PublishResult::NoMatchingSubscribers
            disconnect(io)
          end
        end
      end

      it "does not report a subscriber that refused the message as no match" do
        with_server do |server|
          broker = server.mqtt_server.broker("/")
          with_client_io(server) do |io|
            connect(io, client_id: "sub")
            subscribe(io, topic_filters: mk_topic_filters({"a/+", 0u8}))
            server.vhosts["/"].mqtt_permission_service.delete("default")
            result = broker.publish(publish_packet("a/b"), LavinMQ::MQTT::PublishContext.new)
            result.should eq LavinMQ::MQTT::PublishResult::Success
            disconnect(io)
          end
        end
      end

      it "reports a disk alarm as quota exceeded" do
        # Keeps the stats loop from starting flow again
        LavinMQ::Config.instance.free_disk_min = Int64::MAX
        with_server do |server|
          server.flow(false)
          result = server.mqtt_server.broker("/").publish(publish_packet("a"), LavinMQ::MQTT::PublishContext.new)
          result.should eq LavinMQ::MQTT::PublishResult::QuotaExceeded
        end
      ensure
        LavinMQ::Config.instance.free_disk_min = 0
      end
    end
  end
end
