require "socket"
require "crypto/subtle"
require "openssl/hmac"
require "random/secure"
require "uri"
require "../../clustering"
require "./messages"
require "../../logger"
require "../../accept_loop"
require "../../../stdlib/channel"

module LavinMQ::Clustering::Raft
  # A peer connected to us, advertising `address` as where to reach it
  record Connected, id : Int32, address : String
  # The peer's last connection to us closed
  record Disconnected, id : Int32, address : String

  alias TransportEvent = Message | Connected | Disconnected

  # A one-shot RPC on the cluster port, independent of the Raft log
  # protocol. Only Add may admit a new member. A retry of Promote must
  # never add back a node removed while it was syncing.
  enum JoinAction : UInt8
    Add
    Discover
    Promote
  end

  enum JoinResult : UInt8
    Done
    Redirect
    Retry
    Refused
    UnknownMember
  end

  record JoinResponse, result : JoinResult, detail : String = ""

  abstract class Transport
    # Best effort: may drop the message, raft retransmits.
    abstract def send(to : String, msg : Message) : Nil
    abstract def close : Nil

    # Connect to exactly these addresses from now on.
    def update_peers(addrs : Enumerable(String)) : Nil
    end

    # The clustering id of the node at `address`, nil if it can't be reached.
    def probe(address : String) : Int32?
    end
  end

  # One outbound connection per peer carries this node's Raft messages.
  # Replies arrive on the peer's own outbound connection. A join uses
  # a separate request/response connection on the same port.
  # Both sides authenticate with an HMAC keyed with the shared
  # clustering password: the client over both sides' nonces and its own
  # clustering id and address, the server over both nonces and its id, so
  # something listening at a peer's address that doesn't know the password
  # isn't taken for that peer.
  #
  # Only one address per clustering id may be connected at a time: a node
  # moving to a new address is accepted once its old connections have closed
  # (keepalive drops dead ones within seconds), a copy of a data dir running
  # next to the original is refused while the original is connected.
  #
  # The challenge nonce distinguishes a connection to ourselves from a copied data directory.
  class TCPTransport < Transport
    Log = LavinMQ::Log.for "clustering.raft.transport"

    MAGIC      = "LMQRAFT3".to_slice
    JOIN_MAGIC = "LMQJOIN1".to_slice
    NONCE_SIZE =  32
    MAC_SIZE   =  32 # HMAC-SHA256
    QUEUE_SIZE = 256
    # Seconds idle before probing, between probes, and unanswered probes
    # before a connection is dropped.
    KEEPALIVE   = {5, 1, 3}
    MAX_ADDRESS = 1024

    private enum Reply : UInt8
      BadPassword = 0
      Ok          = 1
      SameId      = 2
      IdConnected = 3
    end

    @outbound = Hash(String, Channel(Message)).new
    @lock = Mutex.new
    @inbound = Set(TCPSocket).new
    # Clustering ids connected to us: their address and number of connections
    @inbound_ids = Hash(Int32, Tuple(String, Int32)).new
    # Held while an id is claimed or released and the change reported, so
    # Connected and Disconnected are delivered in the order they happened.
    # Not @lock: the handler can block until the node's event loop takes the
    # event, and that loop takes @lock to send.
    @claim_lock = Mutex.new
    # Nonces of the inbound handshakes in progress, see #authenticate_client
    @issued_nonces = Set(Bytes).new
    @server : TCPServer? = nil
    @closed = Atomic(Bool).new(false)

    # Its fibers run in the execution context of the fiber that starts them:
    # outbound connections in that of #update_peers, inbound in #listen's
    def initialize(@password : String, @id : Int32, @address : String,
                   @handler : TransportEvent ->, @connect_timeout = 1.second, @write_timeout = 2.seconds,
                   @on_replication : Proc(TCPSocket, Nil)? = nil,
                   @on_join : Proc(Int32, String, JoinAction, JoinResponse)? = nil)
    end

    def inspect(io : IO)
      io << "#<" << self.class << ": " << "@id=" << @id.to_s(36) << " @address=" << @address << ">"
    end

    # Starts outbound connections to new addresses and closes those to
    # addresses that are no longer wanted.
    def update_peers(addrs : Enumerable(String)) : Nil
      wanted = addrs.to_set
      @lock.synchronize do
        return if @closed.get
        @outbound.reject! do |peer, ch|
          next false if wanted.includes?(peer)
          Log.debug { "Disconnecting from #{peer}" }
          ch.close
          true
        end
        wanted.each do |peer|
          next if @outbound.has_key?(peer)
          ch = @outbound[peer] = Channel(Message).new(QUEUE_SIZE)
          spawn_outbound(peer, ch)
        end
      end
    end

    def listen(server : TCPServer) : Nil
      # Under the lock, like #close: one that came first has closed nothing
      listening = @lock.synchronize do
        @server = server unless @closed.get
        !@closed.get
      end
      return server.close unless listening
      AcceptLoop.each(server, "Cluster listener") do |socket|
        spawn_inbound(socket)
      end
    end

    # Fibers are spawned through these methods so that each gets its own
    # arguments. A block capturing the loop variable directly would see it
    # reassigned by the next iteration before the fiber starts.
    private def spawn_outbound(peer : String, ch : Channel(Message)) : Nil
      spawn(name: "raft outbound #{peer}") { outbound_loop(peer, ch) }
    end

    private def spawn_inbound(socket : TCPSocket) : Nil
      spawn(name: "raft inbound #{socket.remote_address}") { inbound(socket) }
    end

    def send(to : String, msg : Message) : Nil
      ch = @lock.synchronize { @outbound[to]? } || return
      Log.debug { "Outbound queue to #{to} full, dropping #{msg.class}" } unless ch.try_send(msg)
    rescue Channel::ClosedError
      # the peer was removed meanwhile
    end

    def probe(address : String) : Int32?
      socket = connect(address)
      begin
        authenticate_client(socket)
      ensure
        socket.close rescue nil
      end
    rescue SelfConnection
      @id
    rescue ex : IO::Error | Socket::Error | AuthError | ArgumentError
      Log.warn { "Could not reach #{address}: #{ex.message}" }
      nil
    end

    def close : Nil
      @lock.synchronize do
        @closed.set(true)
        @server.try &.close
        @outbound.each_value &.close
        # Or peers stay connected to a transport that discards what they send
        @inbound.each { |socket| socket.close rescue nil }
        @inbound.clear
      end
    end

    private def connect(peer : String) : TCPSocket
      host, _, port = peer.rpartition(':')
      socket = TCPSocket.new(URI.unwrap_ipv6(host), port.to_i, connect_timeout: @connect_timeout)
      socket.sync = false
      socket.tcp_nodelay = true
      enable_keepalive(socket)
      socket.read_timeout = @connect_timeout
      socket.write_timeout = @write_timeout
      socket
    end

    private def outbound_loop(peer : String, ch : Channel(Message)) : Nil
      backoff = 50.milliseconds
      reported_self = false
      until @closed.get || ch.closed?
        connected = false
        begin
          socket = connect(peer)
          begin
            id = authenticate_client(socket)
            Log.debug { "Connected to #{peer} (#{id.to_s(36)})" }
            connected = true
            closed_by_peer = watch_for_close(socket)
            frame = IO::Memory.new
            loop do
              select
              when msg = ch.receive?
                return unless msg
                write_frame(socket, msg, frame)
                socket.flush
              when closed_by_peer.receive?
                raise IO::Error.new("Closed by peer")
              end
            end
          ensure
            socket.close rescue nil
          end
        rescue ex : IO::Error | Socket::Error | AuthError | ArgumentError | SelfConnection
          return if @closed.get || ch.closed?
          reported_self = connection_failed(peer, ex, reported_self)
          drain(ch)
          backoff = connected ? 50.milliseconds : Math.min(backoff * 2, 1.second)
          sleep backoff
        end
      end
    end

    # Log a loopback connection only once per outbound loop.
    private def connection_failed(peer : String, ex : Exception, reported_self : Bool) : Bool
      case ex
      when SelfConnection
        Log.info { "#{peer} is this node (#{@address}), not connecting to it" } unless reported_self
        return true
      when AuthError
        Log.warn { "Connection to #{peer} refused: #{ex.message}" }
      else
        Log.debug { "Connection to #{peer} failed: #{ex.message}" }
      end
      reported_self
    end

    # The peer never writes after the handshake, so a read returns once it has
    # closed the connection, e.g. when it restarted. Otherwise that would only
    # be noticed by losing the next message, and the peer wouldn't see us as
    # connected meanwhile.
    private def watch_for_close(socket : TCPSocket) : Channel(Nil)
      closed = Channel(Nil).new
      socket.read_timeout = nil
      spawn(name: "raft outbound close watch") do
        socket.read_byte
      rescue IO::Error | Socket::Error
      ensure
        closed.close
      end
      closed
    end

    # Messages queued while disconnected are stale by the time a connection
    # is up again; raft resends what still matters.
    private def drain(ch : Channel(Message)) : Nil
      while ch.try_receive?
      end
    end

    private def inbound(socket : TCPSocket) : Nil
      @lock.synchronize do
        if @closed.get
          socket.close rescue nil
          return
        end
        @inbound << socket
      end
      socket.sync = true
      socket.read_timeout = @connect_timeout
      socket.write_timeout = @write_timeout
      magic = Bytes.new(MAGIC.size)
      socket.read_fully(magic)
      return hand_off_replication(socket) if magic == StartV3
      peer = authenticate_server(socket, magic) || return # a join RPC has already been answered
      id, address = peer
      begin
        # No read timeout: peers that aren't leader send each other nothing
        # between elections. Keepalive drops half-open connections instead.
        enable_keepalive(socket)
        socket.read_timeout = nil
        socket.read_buffering = true
        # Decoded straight from the socket's read buffer, a frame at a time
        frame = IO::Sized.new(socket, 0)
        loop do
          len = socket.read_bytes UInt32, Codec::Format
          raise IO::Error.new("Frame too large (#{len} bytes)") if len > Codec::MAX_FRAME
          frame.read_remaining = len.to_u64
          msg = Codec.decode(frame, len.to_i32)
          raise IO::Error.new("#{frame.read_remaining} bytes left in a #{len} byte frame") unless frame.read_remaining.zero?
          @handler.call msg
        end
      ensure
        release(id, address)
      end
    rescue ex : AuthError
      Log.warn { "Rejected raft connection from #{socket.remote_address rescue "?"}: #{ex.message}" }
    rescue ex : IO::Error | Socket::Error
      Log.debug { "Raft inbound connection closed: #{ex.message}" }
    ensure
      if @lock.synchronize { @inbound.delete(socket) }
        socket.close rescue nil
      end
    end

    # Once removed from @inbound, only the replication server owns the socket.
    private def hand_off_replication(socket : TCPSocket) : Nil
      accept = @on_replication || return
      return unless @lock.synchronize { @inbound.delete(socket) }
      accept.call(socket)
    rescue ex
      socket.close rescue nil
      raise ex
    end

    # Registers a connection from `id` at `address`. Returns the address that
    # holds the id instead when it's another one. The first connection of an
    # id is reported as Connected, before any of its messages.
    private def claim(id : Int32, address : String) : String?
      @claim_lock.synchronize do
        first = false
        @lock.synchronize do
          if entry = @inbound_ids[id]?
            holder, count = entry
            return holder if holder != address
            @inbound_ids[id] = {address, count + 1}
          else
            @inbound_ids[id] = {address, 1}
            first = true
          end
        end
        @handler.call Connected.new(id, address) if first
      end
      nil
    end

    private def release(id : Int32, address : String) : Nil
      @claim_lock.synchronize do
        last = false
        @lock.synchronize do
          _, count = @inbound_ids[id]? || return
          if count > 1
            @inbound_ids[id] = {address, count - 1}
          else
            @inbound_ids.delete(id)
            last = true
          end
        end
        @handler.call Disconnected.new(id, address) if last
      end
    end

    private def enable_keepalive(socket : TCPSocket) : Nil
      socket.keepalive = true
      socket.tcp_keepalive_idle, socket.tcp_keepalive_interval, socket.tcp_keepalive_count = KEEPALIVE
    end

    # *frame* is the connection's encoding buffer, reused for every message
    private def write_frame(io : IO, msg : Message, frame : IO::Memory) : Nil
      frame.clear
      Codec.encode(msg, frame)
      io.write_bytes frame.size.to_u32, Codec::Format
      io.write frame.to_slice
    end

    # Returns the client's clustering id and address for a Raft connection,
    # or nil after handling a one-shot join request.
    private def authenticate_server(socket : IO, magic : Bytes) : Tuple(Int32, String)?
      raise AuthError.new("Bad protocol header") unless magic == MAGIC || magic == JOIN_MAGIC
      nonce = Random::Secure.random_bytes(NONCE_SIZE)
      @lock.synchronize { @issued_nonces << nonce }
      begin
        socket.write nonce
        verify_client(socket, nonce, magic)
      ensure
        @lock.synchronize { @issued_nonces.delete(nonce) }
      end
    end

    private def verify_client(socket : IO, nonce : Bytes, magic : Bytes) : Tuple(Int32, String)?
      if magic == JOIN_MAGIC
        action = JoinAction.from_value?(socket.read_byte || raise IO::EOFError.new) || raise AuthError.new("Unknown join action")
      end
      client_nonce = Bytes.new(NONCE_SIZE)
      socket.read_fully(client_nonce)
      id = socket.read_bytes Int32, Codec::Format
      len = socket.read_bytes Int32, Codec::Format
      raise AuthError.new("Invalid address length #{len}") unless 0 < len <= MAX_ADDRESS
      address = socket.read_string(len)
      mac = Bytes.new(MAC_SIZE)
      socket.read_fully(mac)
      unless Crypto::Subtle.constant_time_compare(mac, client_mac(nonce, client_nonce, id, address, action))
        socket.write_byte Reply::BadPassword.value
        raise AuthError.new("Bad password")
      end
      if id == @id
        socket.write_byte Reply::SameId.value
        raise AuthError.new("#{address} has the same clustering id as this node, " \
                            "delete .raft_state on the node with a copied data dir")
      end
      if action
        # A join does not establish a replication connection. In particular
        # it must not trigger relocation by claiming a member's identity.
        answer_join(socket, nonce, client_nonce, id, address, action)
        return
      end
      if holder = claim(id, address)
        socket.write_byte Reply::IdConnected.value
        Codec.write_str socket, holder
        raise AuthError.new("#{address} has clustering id #{id.to_s(36)}, which #{holder} is connected with, " \
                            "delete .raft_state on the node with a copied data dir")
      end
      begin
        socket.write_byte Reply::Ok.value
        socket.write_bytes @id, Codec::Format
        socket.write server_mac(client_nonce, nonce, @id)
      rescue ex
        release(id, address)
        raise ex
      end
      {id, address}
    end

    # Returns the server's clustering id, once it has shown that it knows the
    # password too.
    private def authenticate_client(socket : IO) : Int32
      nonce, client_nonce = send_identity(socket)
      id = socket.read_bytes Int32, Codec::Format
      mac = Bytes.new(MAC_SIZE)
      socket.read_fully(mac)
      unless Crypto::Subtle.constant_time_compare(mac, server_mac(client_nonce, nonce, id))
        raise AuthError.new("The peer doesn't know the clustering password")
      end
      id
    end

    private def send_identity(socket : IO, action : JoinAction? = nil) : Tuple(Bytes, Bytes)
      socket.write(action ? JOIN_MAGIC : MAGIC)
      socket.flush
      nonce = Bytes.new(NONCE_SIZE)
      socket.read_fully(nonce)
      # Our own challenge: this connection reached ourselves. Hang up before
      # answering it, the server side just sees the connection close.
      raise SelfConnection.new if @lock.synchronize { @issued_nonces.includes?(nonce) }
      client_nonce = Random::Secure.random_bytes(NONCE_SIZE)
      socket.write_byte action.value if action
      socket.write client_nonce
      socket.write_bytes @id, Codec::Format
      Codec.write_str socket, @address
      socket.write client_mac(nonce, client_nonce, @id, @address, action)
      socket.flush
      case Reply.from_value?(socket.read_byte || raise IO::EOFError.new)
      when Reply::Ok
        {nonce, client_nonce}
      when Reply::SameId
        raise AuthError.new("The peer has the same clustering id as this node")
      when Reply::IdConnected
        raise AuthError.new("The peer is already connected with #{Codec.read_str(socket)} for this node's clustering id")
      else
        raise AuthError.new("Authentication rejected by peer, check clustering password")
      end
    end

    # Authenticate both the operation and its result (including redirects)
    # against this connection's challenges. An ordinary Raft handshake cannot
    # be repurposed as an admission or promotion request.
    def request_join(peer : String, action : JoinAction, remaining : Time::Span) : JoinResponse
      socket = connect(peer)
      socket.read_timeout = Math.min(remaining, 5.seconds)
      nonce, client_nonce = send_identity(socket, action)
      result = JoinResult.from_value?(socket.read_byte || raise IO::EOFError.new) || raise IO::Error.new("Unknown join result")
      len = socket.read_bytes Int32, Codec::Format
      raise IO::Error.new("Invalid join reply length") unless 0 <= len <= MAX_ADDRESS
      response = JoinResponse.new(result, socket.read_string(len))
      mac = Bytes.new(MAC_SIZE)
      socket.read_fully(mac)
      unless Crypto::Subtle.constant_time_compare(mac, join_mac(nonce, client_nonce, @id, action, response))
        raise AuthError.new("Invalid join response")
      end
      response
    ensure
      socket.try &.close rescue nil
    end

    private def answer_join(socket, nonce, client_nonce, id, address, action) : Nil
      handler = @on_join || raise AuthError.new("Join unavailable")
      response = handler.call(id, address, action)
      socket.write_byte Reply::Ok.value
      socket.write_byte response.result.value
      Codec.write_str socket, response.detail
      socket.write join_mac(nonce, client_nonce, id, action, response)
    end

    private def join_mac(nonce, client_nonce, id, action, response) : Bytes
      mac("join-reply-#{action.value}-#{response.result.value}", nonce, client_nonce, id, response.detail)
    end

    # The label keeps a client's MAC from being reflected as a server's, the
    # nonces bind both to this connection
    private def client_mac(server_nonce : Bytes, client_nonce : Bytes, id : Int32, address : String, action : JoinAction?) : Bytes
      mac(action ? "join-#{action.value}" : "client", server_nonce, client_nonce, id, address)
    end

    private def server_mac(client_nonce : Bytes, server_nonce : Bytes, id : Int32) : Bytes
      mac("server", server_nonce, client_nonce, id, "")
    end

    private def mac(label : String, server_nonce : Bytes, client_nonce : Bytes, id : Int32, address : String) : Bytes
      data = IO::Memory.new(label.bytesize + 2 * NONCE_SIZE + 4 + address.bytesize)
      data.write label.to_slice
      data.write server_nonce
      data.write client_nonce
      data.write_bytes id, Codec::Format
      data.write address.to_slice
      OpenSSL::HMAC.digest(:sha256, @password, data.to_slice)
    end

    class AuthError < Exception; end

    # The peer address leads to this node itself
    class SelfConnection < Exception; end
  end
end
