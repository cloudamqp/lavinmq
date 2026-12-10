require "log/spec"
require "./spec_helper"
require "../src/lavinmq/launcher"
require "../src/lavinmq/clustering/replication/client"
require "../src/lavinmq/proxy_protocol"
require "mqtt-protocol"

# Create a custom slow clustering server for testing
class SlowClusteringServer < LavinMQ::Clustering::Replication::Server
  # Override files_with_hash to add delays during sync to simulate slow network
  def files_with_hash(caps : Hash(String, Int64)? = nil, & : Tuple(String, Bytes) -> Nil)
    super(caps) do |tuple|
      sleep 0.1.seconds
      yield tuple
    end
  end

  # Override close to avoid checksums.sha1 file write issues in tests
  def close
    @listeners.each &.close
    @lock.synchronize do
      @followers.each &.close
      @followers.clear
    end
    Fiber.yield # required for follower/listener fibers to actually finish
    # Skip checksums.store to avoid file write errors in tests
  end
end

describe "extract_conn_info during full_sync with syncing_followers", tags: "slow" do
  it "should handle PROXY protocol from syncing followers during full_sync" do
    leader_config = LavinMQ::Config.instance.dup
    FileUtils.mkdir_p(leader_config.data_dir)
    slow_replicator = SlowClusteringServer.new(leader_config, NullCoordinator.new, 0)
    leader_tcp_server = TCPServer.new("localhost", 0)
    spawn(slow_replicator.listen(leader_tcp_server), name: "slow leader clustering")

    begin
      with_amqp_server(replicator: slow_replicator) do |leader_s|
        leader_s.@config.clustering = true
        with_channel(leader_s) do |ch|
          q = ch.queue("test_queue")
          20.times { |i| q.publish_confirm "message #{i}" }
        end

        follower_data_dir = File.tempname
        Dir.mkdir follower_data_dir

        begin
          follower_config = leader_config.dup.tap &.data_dir = follower_data_dir
          follower_config.metrics_http_port = -1
          follower_client = LavinMQ::Clustering::Replication::Client.new(follower_config, 2, slow_replicator.password)

          spawn(name: "slow follower sync") do
            follower_client.follow("localhost", leader_tcp_server.local_address.port)
          end

          # Wait for the (slowed down) sync to start
          wait_for { slow_replicator.syncing_followers.size > 0 }

          server_port = amqp_port(leader_s)

          client_socket = TCPSocket.new("localhost", server_port)

          begin
            # Since we're connecting from 127.0.0.1 (same as follower), this should work
            proxy_header = "PROXY TCP4 192.168.1.100 127.0.0.1 54321 #{server_port}\r\n"
            client_socket.write(proxy_header.to_slice)
            client_socket.write("AMQP\u0000\u0000\t\u0001".to_slice)
            client_socket.flush

            buffer = Bytes.new(128)
            client_socket.read_timeout = 5.seconds
            bytes_read = client_socket.read(buffer)

            # Verify we got a proper AMQP Connection.Start response
            response_str = String.new(buffer[0, bytes_read])
            response_str.should contain("LavinMQ")
          ensure
            client_socket.close rescue nil
          end
        ensure
          follower_client.try &.close
          FileUtils.rm_rf follower_data_dir if follower_data_dir
        end
      end
    ensure
      slow_replicator.try &.close
    end
  end

  it "should reject PROXY protocol when no followers are syncing or synced" do
    with_amqp_server do |server|
      server.@config.clustering = true

      server_port = amqp_port(server)
      client_socket = TCPSocket.new("localhost", server_port)

      begin
        proxy_header = "PROXY TCP4 192.168.1.100 127.0.0.1 54321 #{server_port}\r\n"
        client_socket.write(proxy_header.to_slice)

        amqp_header = "AMQP\u0000\u0000\t\u0001"
        client_socket.write(amqp_header.to_slice)
        client_socket.flush

        buffer = Bytes.new(8)
        client_socket.read_timeout = 5.seconds
        client_socket.read(buffer)

        buffer.should eq LavinMQ::AMQP::PROTOCOL_START_0_9_1.to_slice
      ensure
        client_socket.close rescue nil
      end
    end
  end

  it "should handle PROXY protocol after follower has fully synced" do
    with_clustering do |cluster|
      with_amqp_server(replicator: cluster.replicator) do |leader_s|
        leader_s.@config.clustering = true
        with_channel(leader_s) do |ch|
          q = ch.queue("test_queue")
          q.publish_confirm "test message"
        end

        wait_for { cluster.replicator.followers.first?.try &.lag_in_bytes == 0 }

        server_port = amqp_port(leader_s)
        client_socket = TCPSocket.new("localhost", server_port)

        begin
          # Get the actual follower's remote address for PROXY header
          follower_remote_addr = cluster.replicator.followers.first.remote_address

          proxy_header = "PROXY TCP4 #{follower_remote_addr.address} 127.0.0.1 #{follower_remote_addr.port} #{server_port}\r\n"
          client_socket.write(proxy_header.to_slice)
          client_socket.write("AMQP\u0000\u0000\t\u0001".to_slice)
          client_socket.flush

          buffer = Bytes.new(128)
          begin
            client_socket.read_timeout = 5.seconds
            bytes_read = client_socket.read(buffer)

            # Verify we got a proper AMQP Connection.Start response
            response_str = String.new(buffer[0, bytes_read])
            response_str.should contain("LavinMQ")
          end
        ensure
          client_socket.close rescue nil
        end

        cluster.stop
      end
    end
  end

  # The trusted sources may list only the load balancers in front of the nodes
  it "takes a follower's PROXY header in front of TLS also when it isn't a trusted proxy source" do
    with_clustering do |cluster|
      with_amqp_server(replicator: cluster.replicator, extra_tls_listener: true) do |leader_s|
        leader_s.@config.clustering = true
        with_proxy_protocol([LavinMQ::IPMatcher.parse("10.0.0.1")]) do
          wait_for { cluster.replicator.followers.first? }
          tls_port = amqp_tls_port(leader_s)
          socket = TCPSocket.new("localhost", tls_port)
          socket.write "PROXY TCP4 192.168.1.100 127.0.0.1 54321 #{tls_port}\r\n".to_slice
          ctx = OpenSSL::SSL::Context::Client.new
          ctx.verify_mode = OpenSSL::SSL::VerifyMode::NONE
          Log.capture("lmq.server", :info) do |logs|
            tls = OpenSSL::SSL::Socket::Client.new(socket, ctx, sync_close: true)
            tls.write "AMQP\u0000\u0000\t\u0001".to_slice
            tls.flush
            tls.read_byte.should eq 1 # a method frame, Connection.Start
            logs.check(:info, /^192\.168\.1\.100:54321 connected with/)
          ensure
            tls.try &.close
          end
        end
        cluster.stop
      end
    end
  end

  it "refuses the default user over MQTT when a synced follower forwards a loopback client" do
    with_clustering do |cluster|
      with_amqp_server(replicator: cluster.replicator) do |leader_s|
        leader_s.@config.clustering = true
        leader_s.@config.default_user_only_loopback = true
        mqtt_tcp = TCPServer.new("localhost", 0)
        leader_s.mqtt_server.bind_tcp(mqtt_tcp)
        spawn(name: "mqtt listener") { leader_s.mqtt_server.listen }
        Fiber.yield

        wait_for { cluster.replicator.followers.first?.try &.lag_in_bytes == 0 }

        mqtt_port = mqtt_tcp.local_address.port
        client_socket = TCPSocket.new("localhost", mqtt_port)
        client_socket.read_timeout = 1.second

        begin
          # The follower forwards a client that connected on the follower's own loopback
          client_socket.write "PROXY TCP4 127.0.0.1 127.0.0.1 54321 #{mqtt_port}\r\n".to_slice
          io = MQTT::Protocol::IO.new(client_socket)
          MQTT::Protocol::Connect.new("c1", false, 30u16, "guest", "guest".to_slice, nil).to_io(io)
          connack = MQTT::Protocol::Packet.from_io(io).should be_a(MQTT::Protocol::Connack)
          connack.return_code.should eq MQTT::Protocol::Connack::ReturnCode::NotAuthorized
        ensure
          client_socket.close rescue nil
        end

        cluster.stop
      end
    end
  end

  it "uses the client address from a synced follower's header when the follower isn't a trusted source" do
    with_clustering do |cluster|
      with_amqp_server(replicator: cluster.replicator) do |leader_s|
        leader_s.@config.clustering = true
        leader_s.@config.default_user_only_loopback = false
        leader_s.@config.tcp_proxy_protocol = true
        leader_s.@config.proxy_protocol_trusted_sources = LavinMQ::IPMatcher.parse_list("10.9.9.9")
        mqtt_tcp = TCPServer.new("localhost", 0)
        leader_s.mqtt_server.bind_tcp(mqtt_tcp)
        spawn(name: "mqtt listener") { leader_s.mqtt_server.listen }
        Fiber.yield

        wait_for { cluster.replicator.followers.first?.try &.lag_in_bytes == 0 }

        mqtt_port = mqtt_tcp.local_address.port
        client_socket = TCPSocket.new("localhost", mqtt_port)
        client_socket.read_timeout = 1.second

        begin
          client_socket.write "PROXY TCP4 192.168.1.100 127.0.0.1 54321 #{mqtt_port}\r\n".to_slice
          io = MQTT::Protocol::IO.new(client_socket)
          MQTT::Protocol::Connect.new("c1", false, 30u16, "guest", "guest".to_slice, nil).to_io(io)
          connack = MQTT::Protocol::Packet.from_io(io).should be_a(MQTT::Protocol::Connack)
          connack.return_code.should eq MQTT::Protocol::Connack::ReturnCode::Accepted
          conn = leader_s.vhosts["/"].connections.first.as(LavinMQ::MQTT::Client)
          conn.connection_info.remote_address.address.should eq "192.168.1.100"
        ensure
          client_socket.close rescue nil
        end

        cluster.stop
      end
    end
  end

  it "trusts a follower's PROXY header from when it authenticates, before it's registered" do
    config = LavinMQ::Config.instance.dup
    FileUtils.mkdir_p(config.data_dir)
    replicator = LavinMQ::Clustering::Replication::Server.new(config, NullCoordinator.new, 0)
    listener = TCPServer.new("127.0.0.1", 0)
    spawn(replicator.listen(listener), name: "leader clustering")
    password = replicator.password
    socket = TCPSocket.new("127.0.0.1", listener.local_address.port)
    socket.read_timeout = 5.seconds
    socket.write LavinMQ::Clustering::StartV3
    header = Bytes.new(8)
    socket.read_fully(header)
    leader_nonce = Bytes.new(LavinMQ::Clustering::CHALLENGE_SIZE)
    socket.read_fully(leader_nonce)
    nonce = Random::Secure.random_bytes(LavinMQ::Clustering::CHALLENGE_SIZE)
    socket.write nonce
    socket.write LavinMQ::Clustering.challenge_response(password, :follower, leader_nonce, nonce)
    socket.read_byte.should eq 0u8 # authenticated, the id isn't sent yet
    replicator.follower_address?("127.0.0.1").should be_true
    replicator.all_followers.should be_empty
    socket.close
    wait_for { !replicator.follower_address?("127.0.0.1") }
  ensure
    socket.try &.close rescue nil
    replicator.try &.close
  end

  # A dual-stack client listener reports the follower as ::ffff:127.0.0.1, the
  # IPv4 replication listener as 127.0.0.1
  it "trusts a follower's PROXY header on a dual-stack listener when it replicates over an IPv4 one" do
    config = LavinMQ::Config.instance.dup
    FileUtils.mkdir_p(config.data_dir)
    replicator = LavinMQ::Clustering::Replication::Server.new(config, NullCoordinator.new, 0)
    listener = TCPServer.new("127.0.0.1", 0)
    spawn(replicator.listen(listener), name: "leader clustering")
    password = replicator.password
    socket = TCPSocket.new("127.0.0.1", listener.local_address.port)
    socket.read_timeout = 5.seconds
    socket.write LavinMQ::Clustering::StartV2
    socket.write_byte password.bytesize.to_u8
    socket.write password.to_slice
    socket.read_byte.should eq 0u8
    replicator.follower_address?("::ffff:127.0.0.1").should be_true
  ensure
    socket.try &.close rescue nil
    replicator.try &.close
  end

  it "forwards client connections while the leader syncs another follower" do
    leader_config = LavinMQ::Config.instance.dup
    FileUtils.mkdir_p(leader_config.data_dir)
    slow_replicator = SlowClusteringServer.new(leader_config, NullCoordinator.new, 0)
    leader_tcp_server = TCPServer.new("localhost", 0)
    spawn(slow_replicator.listen(leader_tcp_server), name: "slow leader clustering")
    with_amqp_server(replicator: slow_replicator) do |leader_s|
      with_channel(leader_s) do |ch|
        q = ch.queue("test_queue")
        20.times { |i| q.publish_confirm "message #{i}" }
      end
      data_dirs = {File.tempname, File.tempname}
      clients = data_dirs.map_with_index do |dir, i|
        Dir.mkdir dir
        config = leader_config.dup.tap &.data_dir = dir
        LavinMQ::Clustering::Replication::Client.new(config, i + 2, slow_replicator.password)
      end
      begin
        first, second = clients
        spawn(name: "first follower") { first.follow("localhost", leader_tcp_server.local_address.port) }
        wait_for { slow_replicator.syncing_followers.size == 1 }
        spawn(name: "second follower") { second.follow("localhost", leader_tcp_server.local_address.port) }
        # Its file list waits for the first follower's sync
        wait_for { slow_replicator.@lock.synchronize { slow_replicator.@follower_addresses.values.sum } == 2 }
        slow_replicator.followers.should be_empty # neither has synced
      ensure
        clients.each &.close
        data_dirs.each { |dir| FileUtils.rm_rf dir }
      end
    end
  ensure
    slow_replicator.try &.close
  end
end
