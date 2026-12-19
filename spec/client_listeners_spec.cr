require "./spec_helper"
require "../src/lavinmq/client_listeners"

private alias Leader = LavinMQ::Clustering::Replication::Client::Leader

# A leader on this host, which can't use this node's ports, so it advertises
# its own, as a leader does in its URI (see Clustering::Runner.advertised_uri)
private def leader_at(host : String, ports : Hash(String, Int32)) : Leader
  Leader.new(host, 5679, ports)
end

# Forward to a leader that has authenticated this node's replication client
private def forward_trusted(listeners : LavinMQ::ClientListeners, leader : Leader) : LavinMQ::ClientListeners
  listeners.trust(leader, true)
  listeners.forward(leader)
  listeners
end

# The connection the leader accepted within *span*, if any
private def accepted_within(accepted : Channel(TCPSocket), span : Time::Span) : TCPSocket?
  select
  when socket = accepted.receive then socket
  when timeout(span) then nil
  end
end

private def tls_context : OpenSSL::SSL::Context::Server
  ctx = OpenSSL::SSL::Context::Server.new
  ctx.certificate_chain = "spec/resources/server_certificate.pem"
  ctx.private_key = "spec/resources/server_key.pem"
  ctx
end

private def tls_client : OpenSSL::SSL::Context::Client
  ctx = OpenSSL::SSL::Context::Client.new
  ctx.verify_mode = OpenSSL::SSL::VerifyMode::NONE
  ctx
end

# Only AMQP and AMQPS, on ports of their own
private def listener_config : LavinMQ::Config
  config = LavinMQ::Config.new
  config.amqp_bind = "127.0.0.1"
  config.amqp_port = free_port
  config.amqps_port = free_port
  config.mqtt_port = config.mqtts_port = config.http_port = config.https_port = -1
  config.unix_path = config.mqtt_unix_path = config.http_unix_path = ""
  config
end

private AMQP_START = "AMQP\u0000\u0000\t\u0001"

private def forwarding_fibers : Array(Fiber)
  fibers = [] of Fiber
  Fiber.list { |f| fibers << f if f.name.try &.starts_with?("Forward ") }
  fibers
end

# Send the payload and AMQP header through a follower to a fake leader. Return
# the bytes preceding the header and the client's address.
private def forward_through_follower(payload : Bytes, *, tls = false, trusted = "")
  config = listener_config
  config.tcp_proxy_protocol = true
  config.proxy_protocol_trusted_sources = LavinMQ::IPMatcher.parse_list(trusted) unless trusted.empty?
  leader = TCPServer.new("127.0.0.1", 0)
  listeners = forward_trusted(LavinMQ::ClientListeners.new(config), leader_at("127.0.0.1", {"amqp" => leader.local_address.port}))
  listeners.bind(tls_context, nil, nil)
  socket = TCPSocket.new("127.0.0.1", tls ? config.amqps_port : config.amqp_port)
  client_address = socket.local_address
  # A load balancer's header comes before TLS
  socket.write payload
  client = tls ? OpenSSL::SSL::Socket::Client.new(socket, tls_client, sync_close: true) : socket
  client.write AMQP_START.to_slice
  client.flush
  upstream = leader.accept
  upstream.read_timeout = 5.seconds
  received = IO::Memory.new
  buf = Bytes.new(256)
  until received.size >= AMQP_START.bytesize && received.to_slice[-AMQP_START.bytesize..] == AMQP_START.to_slice
    n = upstream.read(buf)
    raise "Leader connection closed" if n.zero?
    received.write buf[0, n]
  end
  {received.to_slice[0, received.size - AMQP_START.bytesize], client_address}
ensure
  client.try &.close rescue nil
  upstream.try &.close rescue nil
  listeners.try &.close
  leader.try &.close
end

private def parse_header(bytes : Bytes)
  r, w = IO.pipe
  w.write bytes
  w.close
  LavinMQ::ProxyProtocol.read(r).should_not be_nil
end

# A PROXY v2 header from a load balancer, with an ALPN TLV and an SSL TLV
private def proxy_v2_header_with_tlvs : Bytes
  header = LavinMQ::ProxyProtocol::V2.new(
    Socket::IPAddress.new("203.0.113.7", 40000),
    Socket::IPAddress.new("10.0.0.1", 5672),
    [LavinMQ::ProxyProtocol::V2::TLV.new(0x01u8, "amqp".to_slice),
     LavinMQ::ProxyProtocol::V2.ssl_tlv("TLSv1.2", "lb-cipher")])
  io = IO::Memory.new
  io.write_bytes header, IO::ByteFormat::NetworkEndian
  io.to_slice
end

private LB_V1_HEADER = "PROXY TCP4 203.0.113.7 10.0.0.1 40000 5672\r\n"

private def proxied_connections(s : LavinMQ::Server) : Array(Bool)
  s.connections.map { |c| c.as(LavinMQ::AMQP::Client).connection_info.proxied? }
end

private def tls_connections(s : LavinMQ::Server) : Array(String)
  s.connections.compact_map do |c|
    info = c.as(LavinMQ::AMQP::Client).connection_info
    info.ssl_version if info.ssl?
  end
end

describe LavinMQ::ClientListeners do
  it "forwards AMQP and AMQPS to the leader, with the client's address, until this node serves" do
    # The leader has no TLS port: this node terminates TLS, with its own
    # certificate, and forwards to the leader's plain port
    with_amqp_server do |s|
      with_proxy_protocol do # how the leader trusts a follower's PROXY header
        s.@config.default_user_only_loopback = false
        config = listener_config
        listeners = forward_trusted(LavinMQ::ClientListeners.new(config), leader_at("localhost", {"amqp" => amqp_port(s)}))
        listeners.bind(tls_context, nil, nil)
        begin
          plain = AMQP::Client.new(host: "127.0.0.1", port: config.amqp_port).connect
          tls = AMQP::Client.new(host: "127.0.0.1", port: config.amqps_port, tls: tls_client).connect
          plain.channel.queue("through-follower").publish_confirm("m").should be_true
          tls.channel.queue("through-follower").publish_confirm("m").should be_true
          s.vhosts["/"].queue("through-follower").message_count.should eq 2
          proxied_connections(s).should eq [true, true]
          # The TLS session this node terminated, from the PROXY header
          tls_connections(s).size.should eq 1
          tls_connections(s).first.should start_with "TLSv1."

          # Now this node serves, on the same ports
          listeners.serve(s.amqp_server, s.mqtt_server, s.http_server)
          wait_for { plain.closed? && tls.closed? } # were forwarded to the old leader
          local = AMQP::Client.new(host: "127.0.0.1", port: config.amqp_port).connect
          local.channel.queue("through-follower").publish_confirm("m").should be_true
          proxied_connections(s).should eq [false]
          local.close
        ensure
          listeners.close
        end
      end
    end
  end

  it "passes TLS through to the leader's TLS port when there's no plain port" do
    with_amqp_server(extra_tls_listener: true) do |s|
      with_proxy_protocol do
        s.@config.default_user_only_loopback = false
        config = listener_config
        config.amqp_port = -1
        listeners = forward_trusted(LavinMQ::ClientListeners.new(config), leader_at("localhost", {"amqps" => amqp_tls_port(s)}))
        listeners.bind(tls_context, nil, nil)
        begin
          tls = AMQP::Client.new(host: "127.0.0.1", port: config.amqps_port, tls: tls_client).connect
          tls.channel.queue("passed-through").publish_confirm("m").should be_true
          proxied_connections(s).should eq [true]
          tls_connections(s).size.should eq 1 # terminated by the leader
          tls.close
        ensure
          listeners.close
        end
      end
    end
  end

  describe "with tcp_proxy_protocol" do
    it "replaces the PROXY header of a trusted source with one header for the original client" do
      header, _ = forward_through_follower(LB_V1_HEADER.to_slice, trusted: "127.0.0.1")
      String.new(header).should eq LB_V1_HEADER
    end

    it "closes a connection with the PROXY header of an untrusted source" do
      config = listener_config
      config.tcp_proxy_protocol = true
      config.proxy_protocol_trusted_sources = LavinMQ::IPMatcher.parse_list("10.9.9.9")
      leader = TCPServer.new("127.0.0.1", 0)
      listeners = forward_trusted(LavinMQ::ClientListeners.new(config), leader_at("127.0.0.1", {"amqp" => leader.local_address.port}))
      listeners.bind(tls_context, nil, nil)
      {LB_V1_HEADER.to_slice, proxy_v2_header_with_tlvs}.each do |lb_header|
        socket = TCPSocket.new("127.0.0.1", config.amqp_port)
        socket.read_timeout = 5.seconds
        socket.write lb_header
        socket.write AMQP_START.to_slice
        read = begin
          socket.read(Bytes.new(1))
        rescue ex : IO::TimeoutError
          raise ex
        rescue IO::Error # reset, as what was sent wasn't read
          0
        end
        read.should eq 0
        socket.close
      end
    ensure
      listeners.try &.close
      leader.try &.close
    end

    it "forwards data that came with the header, also beyond the read buffer used for it" do
      data = Bytes.new(1000) { |i| (i % 251).to_u8 }
      received, _ = forward_through_follower(LB_V1_HEADER.to_slice + data)
      String.new(received[0, LB_V1_HEADER.bytesize]).should eq LB_V1_HEADER
      received[LB_V1_HEADER.bytesize..].should eq data
    end
  end

  describe "terminating TLS" do
    it "reads a load balancer's header in front of TLS, and adds the TLS session to it" do
      header, _ = forward_through_follower(LB_V1_HEADER.to_slice, tls: true)
      conn_info = parse_header(header).to_conn_info.should_not be_nil
      conn_info.remote_address.to_s.should eq "203.0.113.7:40000"
      conn_info.ssl?.should be_true
      conn_info.ssl_version.to_s.should start_with "TLSv1."
    end
  end

  it "hands HTTP to the broker with the client's address" do
    with_amqp_server do |s|
      config = listener_config
      config.amqp_port = config.amqps_port = -1
      config.http_bind = "127.0.0.1"
      config.http_port = free_port
      listeners = LavinMQ::ClientListeners.new(config)
      listeners.bind(nil, nil, nil)
      listeners.serve(s.amqp_server, s.mqtt_server, s.http_server)
      # The default user may only log in from loopback
      response = HTTP::Client.new("127.0.0.1", config.http_port).get("/api/whoami",
        headers: HTTP::Headers{"Authorization" => "Basic #{Base64.strict_encode("guest:guest")}"})
      response.status_code.should eq 200
    ensure
      listeners.try &.close
    end
  end

  it "closes the connections forwarded to a previous leader once it forwards to another" do
    config = listener_config
    config.amqps_port = -1
    old_leader = TCPServer.new("127.0.0.1", 0)
    new_leader = TCPServer.new("127.0.0.1", 0)
    listeners = LavinMQ::ClientListeners.new(config)
    listeners.bind(nil, nil, nil)
    forward_trusted(listeners, leader_at("127.0.0.1", {"amqp" => old_leader.local_address.port}))
    client = TCPSocket.new("127.0.0.1", config.amqp_port)
    # Never closed by the leader, as after a power loss or behind a partition
    upstream = old_leader.accept

    # No leader for a while and then the same again, e.g. after missed heartbeats
    listeners.hold
    forward_trusted(listeners, leader_at("127.0.0.1", {"amqp" => old_leader.local_address.port}))
    client.read_timeout = 100.milliseconds
    expect_raises(IO::TimeoutError) { client.read_byte } # not closed

    listeners.hold
    forward_trusted(listeners, leader_at("127.0.0.1", {"amqp" => new_leader.local_address.port}))
    client.read_timeout = 5.seconds
    client.read_byte.should be_nil # closed, so the client reconnects
    reconnected = TCPSocket.new("127.0.0.1", config.amqp_port)
    new_leader.accept.close
  ensure
    client.try &.close
    reconnected.try &.close
    upstream.try &.close
    listeners.try &.close
    old_leader.try &.close
    new_leader.try &.close
  end

  it "keeps forwarded connections flowing while the rest of the process doesn't yield" do
    config = listener_config
    config.amqps_port = -1
    leader = TCPServer.new("127.0.0.1", 0)
    listeners = LavinMQ::ClientListeners.new(config)
    listeners.bind(nil, nil, nil)
    forward_trusted(listeners, leader_at("127.0.0.1", {"amqp" => leader.local_address.port}))
    client = TCPSocket.new("127.0.0.1", config.amqp_port)
    client.read_timeout = 5.seconds
    upstream = leader.accept
    upstream.gets # the PROXY header
    # The leader and the client run on threads of their own, so only the
    # forwarding could be held up by the busy default execution context
    Fiber::ExecutionContext::Isolated.new("spec leader") do
      buf = Bytes.new(4)
      upstream.read_fully buf
      upstream.write buf
    rescue IO::Error
    end
    reply = Atomic(Int32).new(0) # 0: waiting, 1: echoed, -1: failed
    Fiber::ExecutionContext::Isolated.new("spec client") do
      client.write "ping".to_slice
      buf = Bytes.new(4)
      client.read_fully buf
      reply.set(String.new(buf) == "ping" ? 1 : -1)
    rescue IO::Error
      reply.set(-1)
    end
    # Like a CPU bound follower fiber, e.g. one hashing or decompressing
    deadline = Time.instant + 5.seconds
    while reply.get.zero? && Time.instant < deadline
    end
    reply.get.should eq 1
  ensure
    client.try &.close
    upstream.try &.close
    listeners.try &.close
    leader.try &.close
  end

  it "terminates TLS with the contexts of the latest reload" do
    config = listener_config
    leader = TCPServer.new("127.0.0.1", 0)
    listeners = forward_trusted(LavinMQ::ClientListeners.new(config), leader_at("127.0.0.1", {"amqp" => leader.local_address.port}))
    listeners.bind(tls_context, nil, nil)
    reloaded = OpenSSL::SSL::Context::Server.new
    reloaded.certificate_chain = "spec/resources/foobar_localhost_certificate.pem"
    reloaded.private_key = "spec/resources/foobar_localhost_key.pem"
    listeners.reload_tls(reloaded, nil, nil)
    client = OpenSSL::SSL::Socket::Client.new(TCPSocket.new("127.0.0.1", config.amqps_port), tls_client, sync_close: true)
    client.peer_certificate.try(&.subject.to_a.to_h["CN"]?).should eq "foobar.localhost"
  ensure
    client.try &.close rescue nil
    listeners.try &.close
    leader.try &.close
  end

  it "swaps TLS contexts and closes old keylog files while forwarded handshakes run" do
    keylog_path = File.tempname("listener-keylog", ".txt")
    certs = [
      {"spec/resources/server_certificate.pem", "spec/resources/server_key.pem", "anders"},
      {"spec/resources/foobar_localhost_certificate.pem", "spec/resources/foobar_localhost_key.pem", "foobar.localhost"},
    ]
    make_ctx = ->(i : Int32) do
      cert, key, _ = certs[i % 2]
      ctx = OpenSSL::SSL::Context::Server.new
      ctx.certificate_chain = cert
      ctx.private_key = key
      ctx.keylog_file = keylog_path
      ctx
    end
    config = listener_config
    leader = TCPServer.new("127.0.0.1", 0)
    spawn do
      while upstream = leader.accept?
        spawn { upstream.close rescue nil }
      end
    end
    active = make_ctx.call(0)
    listeners = forward_trusted(LavinMQ::ClientListeners.new(config), leader_at("127.0.0.1", {"amqp" => leader.local_address.port}))
    listeners.bind(active, nil, nil)

    cns = Set(String).new
    clients_done = Channel(Exception?).new(1)
    Fiber::ExecutionContext::Isolated.new("spec-forward-tls-clients") do
      40.times do
        client = OpenSSL::SSL::Socket::Client.new(TCPSocket.new("127.0.0.1", config.amqps_port), tls_client, sync_close: true)
        cn = client.peer_certificate.try(&.subject.to_a.to_h["CN"]?)
        raise "Missing CN" unless cn
        cns << cn
        client.close
      end
      clients_done.send nil
    rescue ex
      clients_done.send ex
    end

    30.times do |i|
      next_ctx = make_ctx.call(i + 1)
      listeners.reload_tls(next_ctx, nil, nil)
      active.close_keylog
      active = next_ctx
      Fiber.yield
    end

    if ex = clients_done.receive
      raise ex
    end
    cns.all? { |cn| cn == "anders" || cn == "foobar.localhost" }.should be_true
    File.read(keylog_path).should contain("CLIENT_HANDSHAKE_TRAFFIC_SECRET")
  ensure
    listeners.try &.close
    leader.try &.close
    active.try &.close_keylog
    keylog_path.try { |p| File.delete?(p) }
  end

  it "pauses a client while the leader doesn't read, and still closes it when forwarding to another leader" do
    config = listener_config
    config.amqps_port = -1
    config.tcp_send_timeout = 1
    old_leader = TCPServer.new("127.0.0.1", 0)
    new_leader = TCPServer.new("127.0.0.1", 0)
    listeners = LavinMQ::ClientListeners.new(config)
    listeners.bind(nil, nil, nil)
    forward_trusted(listeners, leader_at("127.0.0.1", {"amqp" => old_leader.local_address.port}))
    client = TCPSocket.new("127.0.0.1", config.amqp_port)
    upstream = old_leader.accept # never reads, e.g. busy with a follower's full sync
    failed = Channel(Exception).new(1)
    spawn(name: "client writing to a leader that doesn't read") do
      chunk = Bytes.new(64 * 1024)
      loop { client.write chunk }
    rescue ex
      failed.send ex
    end
    # Like the leader's own clients, not disconnected after tcp_send_timeout
    select
    when ex = failed.receive
      fail "disconnected while the leader didn't read: #{ex.message}"
    when timeout(3.seconds)
    end
    # The follower's write to the old leader is blocked, and the leader never
    # reads again, as after a power loss: it must not keep the forwarding open
    forward_trusted(listeners, leader_at("127.0.0.1", {"amqp" => new_leader.local_address.port}))
    wait_for { forwarding_fibers.empty? }
  ensure
    client.try &.close rescue nil
    upstream.try &.close rescue nil
    listeners.try &.close
    old_leader.try &.close
    new_leader.try &.close
  end

  it "lets connections wait while neither serving nor knowing of a leader" do
    with_amqp_server do |s|
      config = listener_config
      config.amqps_port = -1
      leader = TCPServer.new("127.0.0.1", 0)
      listeners = LavinMQ::ClientListeners.new(config)
      listeners.bind(nil, nil, nil)
      early = TCPSocket.new("127.0.0.1", config.amqp_port)
      early.read_timeout = 100.milliseconds
      expect_raises(IO::TimeoutError) { early.read_byte } # not closed

      forward_trusted(listeners, leader_at("127.0.0.1", {"amqp" => leader.local_address.port}))
      leader.accept.close # forwarded once there's a leader

      # The leader is gone, e.g. this node won the election and loads its data
      listeners.hold
      promoted = TCPSocket.new("127.0.0.1", config.amqp_port)
      promoted.read_timeout = 100.milliseconds
      expect_raises(IO::TimeoutError) { promoted.read_byte }

      listeners.serve(s.amqp_server, s.mqtt_server, s.http_server)
      promoted.read_timeout = 5.seconds
      promoted.write "AMQP\u0000\u0000\u0009\u0001".to_slice
      promoted.read_byte.should eq 1 # a method frame, Connection.Start
    ensure
      early.try &.close
      promoted.try &.close
      listeners.try &.close
      leader.try &.close
    end
  end

  # As when a follower learns of a new leader that is still starting
  it "forwards connections once the leader has authenticated this node's replication client" do
    leader_config = LavinMQ::Config.instance.dup
    replicator = LavinMQ::Clustering::Replication::Server.new(leader_config, NullCoordinator.new, 0)
    cluster_listener = TCPServer.new("localhost", 0)
    spawn(replicator.listen(cluster_listener), name: "spec replication listener")
    with_amqp_server(replicator: replicator) do |s|
      s.@config.clustering = true
      s.@config.default_user_only_loopback = false
      config = listener_config
      config.amqps_port = -1
      leader = Leader.new("localhost", cluster_listener.local_address.port, {"amqp" => amqp_port(s)})
      listeners = LavinMQ::ClientListeners.new(config).tap(&.forward(leader))
      listeners.bind(nil, nil, nil)
      connected = Channel(AMQP::Client::Connection | Exception).new(1)
      spawn(name: "spec client") do
        connected.send AMQP::Client.new(host: "127.0.0.1", port: config.amqp_port).connect
      rescue ex
        connected.send ex
      end
      # The leader would take the PROXY header for an AMQP protocol header
      select
      when result = connected.receive then fail "Forwarded before the leader trusted this node: #{result.inspect}"
      when timeout(200.milliseconds)
      end
      with_datadir do |follower_dir|
        follower_config = leader_config.dup.tap &.data_dir = follower_dir
        follower = LavinMQ::Clustering::Replication::Client.new(follower_config, 1, replicator.password)
        follower.on_trust { |l, trusted| listeners.trust(l, trusted) }
        spawn(follower.follow(leader), name: "spec follower")
        result = select
        when r = connected.receive then r
        when timeout(10.seconds) then fail "Not forwarded once the leader trusted this node"
        end
        conn = result.as?(AMQP::Client::Connection) || fail "Not connected: #{result.inspect}"
        conn.channel.queue("through-trusted-follower").publish_confirm("m").should be_true
        proxied_connections(s).should eq [true]

        # The leader stops trusting this node when the replication connection ends
        follower.close
        held = TCPSocket.new("127.0.0.1", config.amqp_port)
        held.write AMQP_START.to_slice
        held.read_timeout = 200.milliseconds
        expect_raises(IO::TimeoutError) { held.read_byte }
        conn.closed?.should be_false
      ensure
        conn.try &.close
        held.try &.close
        follower.try &.close
      end
    ensure
      listeners.try &.close
    end
  ensure
    replicator.try &.close
    cluster_listener.try &.close
  end

  it "only lets the leader it forwards to stop trusting this node" do
    config = listener_config
    config.amqps_port = -1
    leader_server = TCPServer.new("127.0.0.1", 0)
    accepted = Channel(TCPSocket).new(8)
    spawn(name: "spec leader") do
      while socket = leader_server.accept?
        accepted.send socket
      end
    end
    leader = leader_at("127.0.0.1", {"amqp" => leader_server.local_address.port})
    previous = leader_at("127.0.0.1", {"amqp" => 1})
    listeners = LavinMQ::ClientListeners.new(config)
    listeners.bind(nil, nil, nil)
    listeners.trust(previous, true)
    listeners.forward(leader)
    waiting = TCPSocket.new("127.0.0.1", config.amqp_port)
    accepted_within(accepted, 200.milliseconds).should be_nil
    listeners.trust(leader, true)
    first = accepted_within(accepted, 5.seconds).should_not be_nil

    # The previous leader's replication connection ends late
    listeners.trust(previous, false)
    later = TCPSocket.new("127.0.0.1", config.amqp_port)
    second = accepted_within(accepted, 5.seconds).should_not be_nil

    listeners.trust(leader, false)
    held = TCPSocket.new("127.0.0.1", config.amqp_port)
    accepted_within(accepted, 200.milliseconds).should be_nil
    # Connections already forwarded stay connected
    waiting.read_timeout = 100.milliseconds
    expect_raises(IO::TimeoutError) { waiting.read_byte }
  ensure
    {waiting, later, held, first, second}.each { |socket| socket.try &.close }
    listeners.try &.close
    leader_server.try &.close
  end
end
