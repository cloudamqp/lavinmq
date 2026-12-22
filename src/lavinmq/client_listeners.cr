require "socket"
require "openssl"
require "./config"
require "./accept_loop"
require "./proxy_protocol"
require "./amqp/server"
require "./mqtt/server"
require "./http/http_server"
require "./bool_channel"
require "./clustering/replication/client"
require "./clustering/forwarded_client"

module LavinMQ
  # Bind once. The runner serves locally (#serve), forwards to the leader
  # (#forward), or leaves connections in the backlog (#hold). Normally a
  # follower terminates TLS and forwards plaintext.
  class ClientListeners
    Log = LavinMQ::Log.for "listeners"

    CONNECT_TIMEOUT = 5.seconds

    enum Kind
      AMQP
      MQTT
      HTTP
    end

    # Prefer the leader's advertised port for *target_protocol*. Fall back to
    # the local TCP port, which may be nil for a Unix socket. Pass TLS through
    # when no plaintext port is available.
    record Listener, kind : Kind, server : Socket::Server, address : String,
      tls : OpenSSL::SSL::Context::Server?, target_port : Int32?, tls_passthrough : Bool = false do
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
    # The leader that has authenticated this node's replication client, see #trust
    @trusted_by : Clustering::Replication::Client::Leader? = nil
    # Signs the PROXY headers sent to that leader, nil if it can't verify them
    @signing_password : String? = nil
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
      @listeners << Listener.new(kind, server, address, tls, target_port, tls_passthrough)
    end

    # Serve locally and close forwarded connections so clients reconnect here.
    def serve(amqp : AMQP::Server, mqtt : MQTT::Server, http : HTTP::Server) : Nil
      forwarded = @lock.synchronize do
        return if @closed
        @route = {amqp, mqtt, http}
        @accepting.set(true)
        take_forwarded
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
    # protocol and reject the connection. With *signing_password* the leader
    # also reads a header on HTTP, and accepts this node's word on which
    # clients are local, see Clustering::ForwardedClient.
    def trust(leader : Clustering::Replication::Client::Leader, trusted : Bool,
              signing_password : String? = nil) : Nil
      @lock.synchronize do
        return if @closed
        if trusted
          @trusted_by = leader
          @signing_password = signing_password
        elsif @trusted_by == leader
          @trusted_by = nil
          @signing_password = nil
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
        take_forwarded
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
        stale = take_forwarded
      end
      stale.try { |s| close_forwarded(s) }
    end

    # Called with @lock held
    private def take_forwarded : Hash(IO, IO?)
      forwarded = @forwarded
      @forwarded = Hash(IO, IO?).new
      forwarded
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
            signing_password = @signing_password
            spawn(name: "Forward #{l.kind} to the leader") { forward_to(l, client, route, signing_password) }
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
        case l.kind
        in .amqp? then amqp.accept(client, l.tls)
        in .mqtt? then mqtt.accept(client, l.tls)
        in .http? then http.accept(client, l.tls)
        end
        return
      end
    end

    private def forward_to(l : Listener, client : Socket, leader : Clustering::Replication::Client::Leader,
                           signing_password : String?) : Nil
      host = leader.host
      unless port = l.leader_port(leader)
        Log.debug { "Closing a #{l.kind} connection to #{l.address}, no port to forward it to" }
        return client.close
      end
      # Bound writes to slow clients so a blocked copy can't hide the leader
      # closing its connection.
      client.write_timeout = @config.tcp_send_timeout.seconds
      set_socket_options(client) if client.is_a?(TCPSocket)
      forward_connection(l, client, host, port, signing_password)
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

    private def forward_connection(l : Listener, client : Socket, host : String, port : Int32,
                                   signing_password : String?) : Nil
      # A load balancer's header comes before TLS
      inbound = inbound_proxy_header(l, client) if client.is_a?(TCPSocket)
      downstream = terminate_tls(l, client)
      target = TCPSocket.new(host, port, connect_timeout: CONNECT_TIMEOUT)
      # No write timeout: a leader that stops reading pauses the client, like
      # the leader's own clients. Untracked, the client was already closed.
      return unless @lock.synchronize { @forwarded.has_key?(client) && (@forwarded[client] = target) }
      set_socket_options(target)
      if header = outbound_proxy_header(l, client, inbound, downstream, signing_password)
        target.write_bytes header, IO::ByteFormat::NetworkEndian
      end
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

    # Nil for a leader that can't verify a signature, on HTTP and for the
    # clients of Unix sockets
    private def outbound_proxy_header(l : Listener, client : Socket, inbound, downstream : IO,
                                      signing_password : String?) : (ProxyProtocol::V1 | ProxyProtocol::V2)?
      case client
      when TCPSocket
        proxy_header(client, inbound, downstream, signing_password) if signing_password || !l.kind.http?
      when UNIXSocket
        unix_proxy_header(l, client, signing_password) if signing_password
      end
    end

    # The leader expects one PROXY header. Reuse a trusted incoming header when
    # enabled and reject untrusted sources. Not supported on HTTP.
    private def inbound_proxy_header(l : Listener, client : TCPSocket) : (ProxyProtocol::V1 | ProxyProtocol::V2)?
      return if l.kind.http? || !@config.tcp_proxy_protocol?
      # Peeking allocates a buffer for the connection's lifetime. Keep it small
      # since v1 fits in 107 bytes and v2 uses read_fully. Resume unbuffered
      # reads after draining it.
      client.buffer_size = 128
      ProxyProtocol.read_trusted(client, client.remote_address, @config)
    end

    # The TLS session with the client, or the client itself when *l* is
    # plaintext or passes TLS through
    private def terminate_tls(l : Listener, client : Socket) : IO
      tls = l.tls
      return client if tls.nil? || l.tls_passthrough
      ssl = AcceptLoop.tls_handshake(client, tls)
      # IO.copy flushes nothing, and has its own buffer
      ssl.sync = true
      ssl.read_buffering = false
      ssl
    end

    # Reuse the load balancer's header or build one for the client. After TLS
    # termination, add an SSL TLV to a v2 header and preserve other TLVs. Only
    # a header for a client that connected here directly is signed.
    private def proxy_header(client : TCPSocket, inbound, downstream : IO,
                             signing_password : String?) : ProxyProtocol::V1 | ProxyProtocol::V2
      header = inbound || own_header(client.remote_address, client.local_address, signing_password)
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

    # A client of a Unix socket is local unless a proxy sent a header for it.
    # That header is signed too, as the leader requires on HTTP.
    private def unix_proxy_header(l : Listener, client : UNIXSocket, signing_password : String) : ProxyProtocol::V2
      client.buffer_size = 128 # see #inbound_proxy_header
      header = ProxyProtocol.read(client, http: l.kind.http?)
      if header.nil? || header.local?
        address = Socket::IPAddress.new("127.0.0.1", 0)
        return Clustering::ForwardedClient.header(signing_password, address, address, loopback: true)
      end
      src, dst = header.src, header.dst
      raise ProxyProtocol::InvalidFamily.new("UNSPEC") unless src && dst
      tlvs = header.is_a?(ProxyProtocol::V2) ? header.tlvs : Array(ProxyProtocol::V2::TLV).new
      Clustering::ForwardedClient.header(signing_password, src, dst, loopback: false, tlvs: tlvs)
    end

    private def own_header(src, dst, signing_password : String?) : ProxyProtocol::V1 | ProxyProtocol::V2
      return ProxyProtocol::V1.new(src, dst) unless signing_password
      loopback = ConnectionInfo.accepted(src, dst, from_follower: false).loopback?
      Clustering::ForwardedClient.header(signing_password, src, dst, loopback)
    end

    private def set_socket_options(socket : TCPSocket) : Nil
      socket.sync = true
      socket.read_buffering = false
      socket.tcp_nodelay = true
      @config.apply_tcp_keepalive(socket) unless socket.remote_address.loopback?
    end
  end
end
