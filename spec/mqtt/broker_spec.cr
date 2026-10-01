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

  describe LavinMQ::MQTT::Broker do
    it "serializes registry updates across client ids without blocking on another CONNACK" do
      with_server do |server|
        broker = server.mqtt_server.broker("/")
        entered = Channel(String).new(2)
        finish = Channel(Nil).new
        # Both ids can hold their own lock while waiting for the registry.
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
        # A session that is a queue, so it can be deleted
        with_client_io(server) do |io|
          connect(io, client_id: "a", clean_session: false)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 0u8}))
          disconnect(io)
        end
        wait_for { broker.@clients.lock(&.empty?) }
        reader, writer = IO.pipe
        done = Channel(Nil).new
        spawn do
          # Stands in for an API delete of the session while this client is
          # still writing its CONNACK.
          broker.run_client(MQTT::Protocol::IO::V3.new(reader), LavinMQ::ConnectionInfo.local,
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
          broker.run_client(MQTT::Protocol::IO::V3.new(a_reader), LavinMQ::ConnectionInfo.local,
            user, connect_packet("a", clean_session: false)) do
            # B connects in full while A is still writing its CONNACK.
            spawn do
              broker.run_client(MQTT::Protocol::IO::V3.new(b_reader), LavinMQ::ConnectionInfo.local,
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
          # Parks the read fiber in `Sessions#register`, on the definitions lock
          lock.lock
          subscribe(io, expect_response: false, topic_filters: mk_topic_filters({"a/b", 0u8}))
          sleep 50.milliseconds # the read fiber parks on the lock
          broker.@clients.lock(&.["a"]).session.registered?.should be_false
          connack = Channel(MQTT::Protocol::Connack).new(1)
          with_client_io(server) do |io2|
            # The takeover waits for the parked read fiber, see Broker rule 6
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
          # A session that is a queue, so its delete takes the definitions lock
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 0u8}))
          old_session = vhost.session("mqtt.a")
          # Parks the old connection's `Session#delete` in `@vhost.delete_queue`,
          # after it has marked the session deleted.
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
            # The new connection was not closed after CONNACK
            pingpong(io2).should be_a(MQTT::Protocol::PingResp)
            # The old connection's `remove_client` may still be waiting to run.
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
          broker.run_client(MQTT::Protocol::IO::V3.new(reader), LavinMQ::ConnectionInfo.local,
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
          # A session that is a queue, so the delete below reaches it
          subscribe(io, topic_filters: mk_topic_filters({"x", 0}))
          client = server.mqtt_server.broker("/").@clients.lock(&.["a"])
          holding = Channel(Nil).new
          go = Channel(Nil).new
          deleted = Channel(Nil).new
          # An HTTP API queue delete: `DefinitionsStore#apply` calls
          # `Session#delete` with the lock held.
          spawn do
            lock.synchronize do
              holding.send nil
              go.receive
              vhost.delete_queue("mqtt.a")
            end
            deleted.send nil
          end
          holding.receive
          # Parks the client's read fiber on the lock, in `bind_queue`.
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
  end
end
