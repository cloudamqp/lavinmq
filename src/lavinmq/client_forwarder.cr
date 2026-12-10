require "socket"
require "openssl"
require "./config"
require "./proxy_protocol"
require "./forwarder"

module LavinMQ
  # Forwards what the client ports accept to the leader while this node
  # follows, see ClientListeners. This node terminates TLS itself, with its
  # own certificate, and forwards the plaintext to the leader's plain port.
  class ClientForwarder < Forwarder
    Log = LavinMQ::Log.for "listeners"

    CONNECT_TIMEOUT = 5.seconds

    @leader : Clustering::Replication::Client::Leader? = nil
    # Forwarded client connections, closed when this node starts to serve
    @forwarded = Set(IO).new
    # Set while this node serves, see #serving=
    @serving = false
    @closed = false
    @lock = Mutex.new

    # *on_change* is called when what's forwarded to changes
    def initialize(@config : Config, @on_change : Proc(Nil))
    end

    # Set as soon as the runner knows the leader, not once the replication
    # client has authenticated with it, so this doesn't depend on
    # replication. The leader only trusts the PROXY header of an
    # authenticated follower, so until then it refuses forwarded AMQP and
    # MQTT connections: while the follower hashes its files on startup, after
    # a replication reconnect, or for as long as replication can't
    # authenticate.
    def start(leader : Clustering::Replication::Client::Leader) : Nil
      @lock.synchronize { @leader = leader }
      @on_change.call
    end

    def stop : Nil
      @lock.synchronize { @leader = nil }
      @on_change.call
    end

    # Whether there's a leader to forward to
    def forwarding? : Bool
      @lock.synchronize { !@closed && !@serving && !@leader.nil? }
    end

    # While this node serves nothing is forwarded, and the connections
    # forwarded to the old leader are closed, so their clients reconnect to
    # this node
    def serving=(serving : Bool) : Nil
      forwarded = @lock.synchronize do
        @serving = serving
        @forwarded.dup.tap { @forwarded.clear if serving }
      end
      forwarded.each { |io| io.close rescue nil } if serving
    end

    # Forwards *client*, accepted on *l*, to the leader. False if there's no
    # leader to forward to, while serving or once closed.
    def forward(l : ClientListeners::Listener, client : Socket) : Bool
      leader = @lock.synchronize do
        return false if @closed || @serving
        current = @leader || return false
        # The TCP socket, closing it also ends a TLS session over it
        @forwarded << client
        current
      end
      spawn(name: "Forward #{l.kind} to the leader") { forward(l, client, leader) }
      true
    end

    def close : Nil
      forwarded = @lock.synchronize do
        @closed = true
        @forwarded.dup.tap { @forwarded.clear }
      end
      forwarded.each { |io| io.close rescue nil }
    end

    private def forward(l : ClientListeners::Listener, client : Socket, leader : Clustering::Replication::Client::Leader) : Nil
      host = leader.host
      unless port = leader_port(l, leader)
        Log.debug { "Closing a #{l.kind} connection to #{l.address}, no port to forward it to" }
        return client.close
      end
      # A client that stops reading must not keep the connection open: the
      # copy from the leader would block in its write forever, and never see
      # that the leader closed the connection after its own tcp_send_timeout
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

    # The leader reads a single PROXY header, so a header the client sent
    # (e.g. from a load balancer) can't be forwarded in front of ours. With
    # tcp_proxy_protocol it's consumed here and forwarded instead of ours. One
    # from an untrusted source closes the connection, as the leader would.
    private def inbound_proxy_header(client : TCPSocket) : (ProxyProtocol::V1 | ProxyProtocol::V2)?
      return unless @config.tcp_proxy_protocol?
      # Peeking for the header fills the read buffer, which would be the
      # default 32 KiB, kept for the life of the connection. The header
      # doesn't need more: the peek only matches the start of a signature, a
      # v1 header is at most 107 bytes and a v2 header is read with
      # read_fully. Reads are unbuffered once what's buffered is drained.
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

    # The load balancer's header, else one for the client. When this node
    # terminated TLS it's a v2 header with the TLS session in an SSL TLV, so
    # that the leader lists the connection as over TLS. A v2 header keeps its
    # other TLVs.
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
