require "socket"
require "openssl"
require "./config"
require "./proxy_protocol"

module LavinMQ
  # Forward client connections to the leader. Normally the follower terminates
  # TLS and forwards plaintext.
  class ClientForwarder
    Log = LavinMQ::Log.for "listeners"

    CONNECT_TIMEOUT = 5.seconds

    # Forwarded client connections, closed when this node starts to serve
    @forwarded = Set(IO).new
    @closed = false
    @lock = Mutex.new

    def initialize(@config : Config)
    end

    # Forward as soon as the leader is known. Until replication authenticates,
    # the leader rejects forwarded AMQP and MQTT connections because it cannot
    # yet trust the follower's PROXY headers.
    def forward(l : ClientListeners::Listener, client : Socket, leader : Clustering::Replication::Client::Leader) : Nil
      @lock.synchronize do
        return client.close if @closed
        # The TCP socket, closing it also ends a TLS session over it
        @forwarded << client
      end
      spawn(name: "Forward #{l.kind} to the leader") { forward_to(l, client, leader) }
    end

    # Closes the connections forwarded so far, so their clients reconnect
    def close_forwarded : Nil
      forwarded = @lock.synchronize { @forwarded.dup.tap { @forwarded.clear } }
      forwarded.each { |io| io.close rescue nil }
    end

    def close : Nil
      @lock.synchronize { @closed = true }
      close_forwarded
    end

    private def forward_to(l : ClientListeners::Listener, client : Socket, leader : Clustering::Replication::Client::Leader) : Nil
      host = leader.host
      unless port = leader_port(l, leader)
        Log.debug { "Closing a #{l.kind} connection to #{l.address}, no port to forward it to" }
        return client.close
      end
      # Bound writes to slow clients so a blocked copy can't hide the leader
      # closing its connection.
      client.write_timeout = @config.tcp_send_timeout.seconds
      set_socket_options(client) if client.is_a?(TCPSocket)
      forward(l, client, host, port)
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

    private def forward(l : ClientListeners::Listener, client : Socket, host : String, port : Int32) : Nil
      # The leader parses it from followers, but HTTP has no place for it
      tcp_client = client.as?(TCPSocket) unless l.kind.http?
      # A load balancer's header comes before TLS
      inbound = inbound_proxy_header(tcp_client) if tcp_client
      downstream = terminate_tls(l, client)
      target = TCPSocket.new(host, port, connect_timeout: CONNECT_TIMEOUT)
      set_socket_options(target)
      target.write_timeout = @config.tcp_send_timeout.seconds
      if tcp_client
        target.write_bytes proxy_header(tcp_client, inbound, downstream), IO::ByteFormat::NetworkEndian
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
    private def terminate_tls(l : ClientListeners::Listener, client : Socket) : IO
      tls = l.tls
      return client if tls.nil? || l.tls_passthrough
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

    # The leader's port of the same kind and TLS as *l*: the one it
    # advertises, else the same as this node's
    private def leader_port(l : ClientListeners::Listener, leader : Clustering::Replication::Client::Leader) : Int32?
      l.target_port.try { |own| leader.forward_port(l.target_protocol, own) }
    end

    private def set_socket_options(socket : TCPSocket) : Nil
      socket.sync = true
      socket.read_buffering = false
      socket.tcp_nodelay = true
      @config.apply_tcp_keepalive(socket) unless socket.remote_address.loopback?
    end
  end
end
