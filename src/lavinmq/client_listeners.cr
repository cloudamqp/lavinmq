require "socket"
require "openssl"
require "./config"
require "./proxy_protocol"
require "./amqp/server"
require "./mqtt/server"
require "./http/http_server"
require "./bool_channel"
require "./clustering/replication/client"

module LavinMQ
  # Bind once. The runner serves locally (#serve), forwards to the leader
  # (#forward), or leaves connections in the backlog (#hold). Normally a
  # follower terminates TLS and forwards plaintext.
  class ClientListeners
    Log = LavinMQ::Log.for "listeners"

    CONNECT_TIMEOUT = 5.seconds

    # Forwarded connections run on threads of their own, so hashing, decompressing
    # or fsyncing on a follower can't stall client traffic to the leader. Each
    # connection stays in one single threaded context: its two directions share
    # a TLS session, which two threads mustn't use at once.
    FORWARD_CONTEXTS = Array.new(Fiber::ExecutionContext.default_workers_count) do |i|
      Fiber::ExecutionContext::Concurrent.new("Forward-#{i}")
    end

    enum Kind
      AMQP
      MQTT
      HTTP
    end

    # Prefer the leader's advertised port for *target_protocol*. Fall back to
    # the local TCP port, which may be nil for a Unix socket. Pass TLS through
    # when no plaintext port is available.
    record Listener, kind : Kind, server : Socket::Server, address : String,
      tls : Bool, target_port : Int32?, tls_passthrough : Bool = false do
      def target_protocol : String
        tls_passthrough ? "#{kind.to_s.downcase}s" : kind.to_s.downcase
      end

      def leader_port(leader : Clustering::Replication::Client::Leader) : Int32?
        target_port.try { |own| leader.forward_port(target_protocol, own) }
      end
    end

    alias ProtocolServers = {AMQP::Server, MQTT::Server, HTTP::Server}

    @listeners = Array(Listener).new
    # Where connections go: this node's protocol servers, the leader, or nowhere yet
    @route : (ProtocolServers | Clustering::Replication::Client::Leader)? = nil
    # Forwarded client connections and their connections to the leader, closed
    # together when this node starts to serve, forwards to another leader or
    # shuts down
    @forwarded = Hash(IO, IO?).new
    @forwarded_to : Clustering::Replication::Client::Leader? = nil
    # The TLS listeners' contexts. A reload replaces them instead of changing
    # them, as handshakes on the forwarding threads use them meanwhile.
    @tls_contexts = Hash(Kind, OpenSSL::SSL::Context::Server?).new
    @next_forward_context = Atomic(UInt32).new(0)
    # The leader that has authenticated this node's replication client, see #trust
    @trusted_by : Clustering::Replication::Client::Leader? = nil
    @lock = Mutex.new
    @closed = false
    # Leave connections in the backlog until a route is available. Wake accept
    # loops on shutdown so they see the closed listeners.
    @accepting = BoolChannel.new(false)

    def initialize(@config : Config)
    end

    # Raises Socket::BindError if a port is in use
    def bind(amqp_tls : OpenSSL::SSL::Context::Server?, mqtt_tls : OpenSSL::SSL::Context::Server?,
             http_tls : OpenSSL::SSL::Context::Server?) : Nil
      reload_tls(amqp_tls, mqtt_tls, http_tls)
      c = @config
      bind(Kind::AMQP, c.amqp_bind, c.amqp_port, c.amqps_port, amqp_tls, c.unix_path)
      bind(Kind::MQTT, c.mqtt_bind, c.mqtt_port, c.mqtts_port, mqtt_tls, c.mqtt_unix_path)
      bind(Kind::HTTP, c.http_bind, c.http_port, c.https_port, http_tls, c.http_unix_path)
      @listeners.each do |l|
        spawn(name: "#{l.kind} listener #{l.address}") { accept_loop(l) }
      end
    end

    private def bind(kind, address, port, tls_port, tls, unix_path) : Nil
      if port > 0
        add kind, tcp_server(address, port), nil, port
      end
      if tls_port > 0 && tls
        # Terminated here and forwarded to the leader's plain port, as the
        # leader may not have a certificate for this node's name
        if port > 0
          add kind, tcp_server(address, tls_port), tls, port
        else
          add kind, tcp_server(address, tls_port), tls, tls_port, tls_passthrough: true
        end
      end
      unless unix_path.empty?
        File.delete?(unix_path)
        server = UNIXServer.new(unix_path, backlog: AcceptLoop::BACKLOG)
        File.chmod(unix_path, 0o666)
        # To the leader's plain TCP port, unix sockets are local only
        add kind, server, nil, port > 0 ? port : nil
      end
    end

    # Accepted sockets inherit TCP_NODELAY from it, see HTTP.tcp_listener
    private def tcp_server(address, port) : TCPServer
      server = TCPServer.new(address, port, backlog: AcceptLoop::BACKLOG)
      server.tcp_nodelay = @config.tcp_nodelay?
      server
    end

    private def add(kind, server, tls, target_port, tls_passthrough = false) : Nil
      address = server.local_address.to_s
      Log.info { "Bound #{kind} to #{address}#{" (TLS)" if tls}" }
      @listeners << Listener.new(kind, server, address, !tls.nil?, target_port, tls_passthrough)
    end

    # New connections use these. Handshakes in progress keep the old ones.
    def reload_tls(amqp : OpenSSL::SSL::Context::Server?, mqtt : OpenSSL::SSL::Context::Server?,
                   http : OpenSSL::SSL::Context::Server?) : Nil
      @lock.synchronize do
        @tls_contexts[Kind::AMQP] = amqp
        @tls_contexts[Kind::MQTT] = mqtt
        @tls_contexts[Kind::HTTP] = http
      end
    end

    # Serve locally and close forwarded connections so clients reconnect here.
    def serve(amqp : AMQP::Server, mqtt : MQTT::Server, http : HTTP::Server) : Nil
      forwarded = @lock.synchronize do
        return if @closed
        @route = {amqp, mqtt, http}
        @accepting.set(true)
        @forwarded.dup.tap { @forwarded.clear }
      end
      close_forwarded(forwarded)
      @listeners.each do |l|
        case l.kind
        in .amqp? then amqp.adopt(l.server)
        in .mqtt? then mqtt.adopt(l.server)
        in .http?
        end
      end
    end

    # New connections wait until the leader trusts this node, see #trust
    def forward(leader : Clustering::Replication::Client::Leader) : Nil
      route(leader)
    end

    # The leader trusts the PROXY headers of connections forwarded from here
    # once it has authenticated this node's replication client, until that
    # connection ends. Before that it would take the header for the client's
    # protocol and reject the connection.
    def trust(leader : Clustering::Replication::Client::Leader, trusted : Bool) : Nil
      @lock.synchronize do
        return if @closed
        if trusted
          @trusted_by = leader
        elsif @trusted_by == leader
          @trusted_by = nil
        end
        @accepting.set(routable?)
      end
    end

    # Connections already forwarded stay connected
    def hold : Nil
      route(nil)
    end

    def close : Nil
      forwarded = @lock.synchronize do
        @closed = true
        @route = nil
        @accepting.set(true)
        @forwarded.dup.tap { @forwarded.clear }
      end
      close_forwarded(forwarded)
      @listeners.each { |l| l.server.close rescue nil }
    end

    # No dispatch sees the old route once this returns. Connections forwarded
    # to another leader are closed, one that lost power never closes them.
    private def route(to) : Nil
      stale = nil
      @lock.synchronize do
        return if @closed
        @route = to
        @accepting.set(routable?)
        next if to.nil? || to == @forwarded_to
        @forwarded_to = to
        stale = @forwarded.dup
        @forwarded.clear
      end
      stale.try { |s| close_forwarded(s) }
    end

    # Closing the connection to the leader too wakes a write blocked on a
    # leader that stopped reading
    private def close_forwarded(forwarded : Hash(IO, IO?)) : Nil
      forwarded.each do |client, target|
        client.close rescue nil
        target.try &.close rescue nil
      end
    end

    # Called with @lock held
    private def routable? : Bool
      case route = @route
      in ProtocolServers                         then true
      in Clustering::Replication::Client::Leader then route == @trusted_by
      in Nil                                     then false
      end
    end

    private def accept_loop(l : Listener) : Nil
      AcceptLoop.each(l.server, "#{l.kind} listener", @accepting) do |client|
        dispatch(l, client.as(Socket))
      end
    rescue ex : IO::Error
      Log.error(exception: ex) { "#{l.kind} listener failed" } unless @lock.synchronize { @closed }
    end

    private def dispatch(l : Listener, client : Socket) : Nil
      loop do
        servers = @lock.synchronize do
          return client.close if @closed
          case route = @route
          in ProtocolServers then route
          in Clustering::Replication::Client::Leader
            next unless route == @trusted_by
            # Tracked under the lock, so #serve closes it if it comes next
            @forwarded[client] = nil
            forward_context.spawn(name: "Forward #{l.kind} to the leader") { forward_to(l, client, route) }
            return
          in Nil then nil
          end
        end
        unless servers
          # Held since it was accepted: it waits like the ones in the backlog
          @accepting.when_true.receive
          next
        end
        amqp, mqtt, http = servers
        tls = tls_context(l)
        case l.kind
        in .amqp? then amqp.accept(client, tls)
        in .mqtt? then mqtt.accept(client, tls)
        in .http? then http.accept(client, tls)
        end
        return
      end
    end

    # A handshake keeps the context it started with, see #reload_tls
    private def tls_context(l : Listener) : OpenSSL::SSL::Context::Server?
      @lock.synchronize { @tls_contexts[l.kind]? } if l.tls
    end

    # Round robin, so connections spread over the forwarding threads
    private def forward_context : Fiber::ExecutionContext::Concurrent
      FORWARD_CONTEXTS[@next_forward_context.add(1, :relaxed) % FORWARD_CONTEXTS.size]
    end

    private def forward_to(l : Listener, client : Socket, leader : Clustering::Replication::Client::Leader) : Nil
      host = leader.host
      unless port = l.leader_port(leader)
        Log.debug { "Closing a #{l.kind} connection to #{l.address}, no port to forward it to" }
        return client.close
      end
      # Bound writes to slow clients so a blocked copy can't hide the leader
      # closing its connection.
      client.write_timeout = @config.tcp_send_timeout.seconds
      set_socket_options(client) if client.is_a?(TCPSocket)
      forward_connection(l, client, host, port)
    rescue ex : OpenSSL::SSL::Error
      Log.debug { "TLS handshake with a #{l.kind} client on #{l.address} failed: #{ex.message}" }
    rescue ex : Socket::Error | ProxyProtocol::Error
      Log.warn { "Forwarding a #{l.kind} connection to #{host}: #{ex.message}" }
    rescue IO::Error | OpenSSL::Error
    rescue ex
      Log.warn { "Forwarding a #{l.kind} connection to #{host}: #{ex.inspect}" }
    ensure
      client.close rescue nil
      @lock.synchronize { @forwarded.delete(client) }
    end

    private def forward_connection(l : Listener, client : Socket, host : String, port : Int32) : Nil
      # The leader parses it from followers, but HTTP has no place for it
      tcp_client = client.as?(TCPSocket) unless l.kind.http?
      # A load balancer's header comes before TLS
      inbound = inbound_proxy_header(tcp_client) if tcp_client
      downstream = terminate_tls(l, client)
      target = TCPSocket.new(host, port, connect_timeout: CONNECT_TIMEOUT)
      # No write timeout: a leader that stops reading pauses the client, like
      # the leader's own clients. Untracked, the client was already closed.
      return unless @lock.synchronize { @forwarded.has_key?(client) && (@forwarded[client] = target) }
      set_socket_options(target)
      if tcp_client
        target.write_bytes proxy_header(tcp_client, inbound, downstream), IO::ByteFormat::NetworkEndian
      end
      # In this connection's context, see FORWARD_CONTEXTS
      spawn(name: "Forward #{l.kind} from the leader") do
        IO.copy(target, downstream)
      rescue IO::Error | OpenSSL::Error
      ensure
        target.close rescue nil
        downstream.close rescue nil
      end
      IO.copy(downstream, target)
    ensure
      target.try &.close rescue nil
      downstream.try &.close rescue nil
    end

    # The leader expects one PROXY header. Reuse a trusted incoming header when
    # enabled and reject untrusted sources.
    private def inbound_proxy_header(client : TCPSocket) : (ProxyProtocol::V1 | ProxyProtocol::V2)?
      return unless @config.tcp_proxy_protocol?
      # Peeking allocates a buffer for the connection's lifetime. Keep it small
      # since v1 fits in 107 bytes and v2 uses read_fully. Resume unbuffered
      # reads after draining it.
      client.buffer_size = 128
      ProxyProtocol.read_trusted(client, client.remote_address, @config)
    end

    # The TLS session with the client, or the client itself when *l* is
    # plaintext or passes TLS through
    private def terminate_tls(l : Listener, client : Socket) : IO
      return client if l.tls_passthrough
      return client unless tls = tls_context(l)
      # A client that never completes the handshake mustn't hold the fiber
      client.read_timeout = ProxyProtocol::HANDSHAKE_TIMEOUT
      ssl = OpenSSL::SSL::Socket::Server.new(client, tls, sync_close: true)
      client.read_timeout = nil
      # IO.copy flushes nothing, and has its own buffer
      ssl.sync = true
      ssl.read_buffering = false
      ssl
    end

    # Reuse the load balancer's header or build one for the client. After TLS
    # termination, add an SSL TLV to a v2 header and preserve other TLVs.
    private def proxy_header(client : TCPSocket, inbound, downstream : IO) : ProxyProtocol::V1 | ProxyProtocol::V2
      header = inbound || ProxyProtocol::V1.new(client.remote_address, client.local_address)
      return header unless downstream.is_a?(OpenSSL::SSL::Socket::Server)
      ssl = ProxyProtocol::V2.ssl_tlv(downstream.tls_version, downstream.cipher)
      if header.is_a?(ProxyProtocol::V2)
        tlvs = header.tlvs.reject(&.ssl?) << ssl
        if (src = header.src) && (dst = header.dst)
          ProxyProtocol::V2.new(src, dst, tlvs)
        else # UNSPEC addresses
          ProxyProtocol::V2.new(client.remote_address, client.local_address, tlvs)
        end
      else
        ProxyProtocol::V2.new(header.src, header.dst, [ssl])
      end
    end

    private def set_socket_options(socket : TCPSocket) : Nil
      socket.sync = true
      socket.read_buffering = false
      socket.tcp_nodelay = true
      @config.apply_tcp_keepalive(socket) unless socket.remote_address.loopback?
    end
  end
end
