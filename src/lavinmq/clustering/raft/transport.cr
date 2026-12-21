require "socket"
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

  # Every handshake ends with an action and its argument. None opens a Raft
  # connection, the others make a one-shot request. A node refuses an action
  # it doesn't know, so that newer members can add actions.
  # Only Add admits members. Retrying Promote cannot undo a removal. Neither
  # takes an argument. Members ask the leader to Remove a member or Transfer
  # leadership for lavinmqctl, with the target as the argument.
  enum Action : UInt8
    None     = 0
    Add      = 1
    Promote  = 2
    Remove   = 3
    Transfer = 4

    # The requesting node's own membership, not a command with a target
    def joins? : Bool
      add? || promote?
    end
  end

  enum JoinResult : UInt8
    Done
    Redirect
    Retry
    Refused
    WaitForIsr
  end

  record JoinResponse, result : JoinResult, detail : String = ""

  # Each peer sends Raft messages over its own outbound connection. Joins use
  # separate connections on the same port.
  # Both peers authenticate their IDs and nonces with the cluster password. The
  # client also signs its address.
  # Allow one address per ID until all old connections close. Keepalive
  # eventually releases a dead peer's address.
  class TCPTransport
    Log = LavinMQ::Log.for "clustering.raft.transport"

    MAGIC      = "LMQRAFT1".to_slice
    NONCE_SIZE = Clustering::NONCE_SIZE
    MAC_SIZE   = Clustering::MAC_SIZE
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
    # Serialize claims and notifications to preserve event order. Holding @lock
    # across the callback could deadlock the event loop when it sends.
    @claim_lock = Mutex.new
    @server : TCPServer? = nil
    @closed = Atomic(Bool).new(false)

    # Its fibers run in the execution context of the fiber that starts them:
    # outbound connections in that of #update_peers, inbound in #listen's
    def initialize(@password : String, @id : Int32, @address : String,
                   @handler : TransportEvent ->, @connect_timeout = 1.second, @write_timeout = 2.seconds,
                   @on_replication : Proc(TCPSocket, Nil)? = nil,
                   @on_join : Proc(Int32, String, Action, String, JoinResponse)? = nil)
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

    # Capture arguments per fiber before the next iteration reassigns them.
    private def spawn_outbound(peer : String, ch : Channel(Message)) : Nil
      spawn(name: "raft outbound #{peer}") { outbound_loop(peer, ch) }
    end

    # Not named after the peer's address: reading it fails for a connection
    # that was reset before it was accepted.
    private def spawn_inbound(socket : TCPSocket) : Nil
      spawn(name: "raft inbound") { inbound(socket) }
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
        rescue ex : IO::Error | Socket::Error | AuthError | ArgumentError
          return if @closed.get || ch.closed?
          if ex.is_a?(AuthError)
            Log.warn { "Connection to #{peer} refused: #{ex.message}" }
          else
            Log.debug { "Connection to #{peer} failed: #{ex.message}" }
          end
          drain(ch)
          backoff = connected ? 50.milliseconds : Math.min(backoff * 2, 1.second)
          sleep backoff
        end
      end
    end

    # The peer sends nothing after authentication. Read to detect restarts
    # without losing the next outbound message.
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
      return hand_off_replication(socket, magic) if magic[0, 5] == StartV3[0, 5]
      peer = authenticate_server(socket, magic) || return # a join RPC has already been answered
      id, address = peer
      begin
        # No read timeout: peers that aren't leader send each other nothing
        # between elections. Keepalive drops half-open connections instead.
        enable_keepalive(socket)
        socket.read_timeout = nil
        socket.read_buffering = true
        loop do
          len = socket.read_bytes UInt32, Codec::Format
          raise IO::Error.new("Frame too large (#{len} bytes)") if len > Codec::MAX_FRAME
          buf = Bytes.new(len)
          socket.read_fully(buf)
          msg = Codec.decode(buf)
          # A member can't speak for another: votes and acks count per id
          unless msg.from == id
            raise AuthError.new("#{address} (#{id.to_s(36)}) sent a message from #{msg.from.to_s(36)}")
          end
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
    private def hand_off_replication(socket : TCPSocket, magic : Bytes) : Nil
      accept = @on_replication || return
      unless magic == StartV3
        socket.write StartV3
        raise AuthError.new("Unsupported replication protocol: #{String.new(magic).inspect}")
      end
      return unless @lock.synchronize { @inbound.delete(socket) }
      begin
        accept.call(socket)
      rescue ex
        socket.close rescue nil
        raise ex
      end
    end

    # Report Connected before the first message. Return the conflicting address
    # if another peer holds this ID.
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
    # or nil after handling a one-shot join request. Echo MAGIC before the
    # nonce, or write MAGIC and reject on mismatch so a newer peer learns
    # this node's protocol version (like Replication::Follower).
    private def authenticate_server(socket : IO, magic : Bytes) : Tuple(Int32, String)?
      unless magic == MAGIC
        socket.write MAGIC
        raise AuthError.new("Unsupported raft protocol: #{String.new(magic).inspect}")
      end
      greeting = Bytes.new(MAGIC.size + NONCE_SIZE)
      MAGIC.copy_to(greeting)
      nonce = greeting[MAGIC.size..]
      Random::Secure.random_bytes(nonce)
      socket.write greeting
      verify_client(socket, nonce)
    end

    private def verify_client(socket : IO, nonce : Bytes) : Tuple(Int32, String)?
      client_nonce = Bytes.new(NONCE_SIZE)
      socket.read_fully(client_nonce)
      id = socket.read_bytes Int32, Codec::Format
      address = read_str(socket, min: 1) { |len| AuthError.new("Invalid address length #{len}") }
      action = Action.new(socket.read_byte || raise IO::EOFError.new)
      argument = read_str(socket) { |len| AuthError.new("Invalid argument length #{len}") }
      mac = Bytes.new(MAC_SIZE)
      socket.read_fully(mac)
      unless Clustering.verify_mac(mac, client_mac(nonce, client_nonce, id, address, action, argument))
        socket.write_byte Reply::BadPassword.value
        raise AuthError.new("Bad password")
      end
      if id == @id
        socket.write_byte Reply::SameId.value
        raise AuthError.new("#{address} has the same clustering id as this node, " \
                            "delete .raft_state on the node with a copied data dir")
      end
      unless action.none?
        answer_join(socket, nonce, client_nonce, id, address, action, argument)
        return
      end
      if holder = claim(id, address)
        socket.write_byte Reply::IdConnected.value
        write_str socket, holder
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
      unless Clustering.verify_mac(mac, server_mac(client_nonce, nonce, id))
        raise AuthError.new("The peer doesn't know the clustering password")
      end
      id
    end

    private def send_identity(socket : IO, action = Action::None, argument = "") : Tuple(Bytes, Bytes)
      socket.write MAGIC
      socket.flush
      header = Bytes.new(MAGIC.size)
      socket.read_fully(header)
      unless header == MAGIC
        raise AuthError.new("Unsupported raft protocol: #{String.new(header).inspect}")
      end
      nonce = Bytes.new(NONCE_SIZE)
      socket.read_fully(nonce)
      client_nonce = Random::Secure.random_bytes(NONCE_SIZE)
      socket.write client_nonce
      socket.write_bytes @id, Codec::Format
      write_str socket, @address
      socket.write_byte action.value
      write_str socket, argument
      socket.write client_mac(nonce, client_nonce, @id, @address, action, argument)
      socket.flush
      case Reply.from_value?(socket.read_byte || raise IO::EOFError.new)
      when Reply::Ok
        {nonce, client_nonce}
      when Reply::SameId
        raise AuthError.new("The peer has the same clustering id as this node")
      when Reply::IdConnected
        holder = read_str(socket) { |len| IO::Error.new("Invalid holder address length #{len}") }
        raise AuthError.new("The peer is already connected with #{holder} for this node's clustering id")
      else
        raise AuthError.new("Authentication rejected by peer, check clustering password")
      end
    end

    # Sign the join action, its argument and the response, including
    # redirects, so an ordinary handshake cannot authorize a membership change.
    def request_join(peer : String, action : Action, remaining : Time::Span, argument = "") : JoinResponse
      socket = connect(peer)
      socket.read_timeout = Math.min(remaining, 5.seconds)
      nonce, client_nonce = send_identity(socket, action, argument)
      result = JoinResult.from_value?(socket.read_byte || raise IO::EOFError.new) || raise IO::Error.new("Unknown join result")
      detail = read_str(socket) { IO::Error.new("Invalid join reply length") }
      response = JoinResponse.new(result, detail)
      mac = Bytes.new(MAC_SIZE)
      socket.read_fully(mac)
      unless Clustering.verify_mac(mac, join_mac(nonce, client_nonce, @id, action, response))
        raise AuthError.new("Invalid join response")
      end
      response
    ensure
      socket.try &.close rescue nil
    end

    private def answer_join(socket, nonce, client_nonce, id, address, action, argument) : Nil
      handler = @on_join || raise AuthError.new("Join unavailable")
      response = if Action.valid?(action)
                   handler.call(id, address, action, argument)
                 else
                   JoinResponse.new(JoinResult::Refused, "#{@address} doesn't support this request, upgrade it first")
                 end
      socket.write_byte Reply::Ok.value
      socket.write_byte response.result.value
      write_str socket, response.detail
      socket.write join_mac(nonce, client_nonce, id, action, response)
    end

    private def write_str(io : IO, str : String) : Nil
      io.write_bytes str.bytesize, Codec::Format
      io.write str.to_slice
    end

    private def read_str(io : IO, min = 0, & : Int32 -> Exception) : String
      len = io.read_bytes Int32, Codec::Format
      raise yield(len) unless min <= len <= MAX_ADDRESS
      io.read_string(len)
    end

    private def join_mac(nonce, client_nonce, id, action, response) : Bytes
      mac("join-reply-#{action.value}-#{response.result.value}", nonce, client_nonce, id) do |data|
        data.write response.detail.to_slice
      end
    end

    # The label keeps a client's MAC from being reflected as a server's, the
    # nonces bind both to this connection
    private def client_mac(server_nonce : Bytes, client_nonce : Bytes, id : Int32, address : String,
                           action : Action, argument : String) : Bytes
      mac("client", server_nonce, client_nonce, id) do |data|
        # Delimited, so that the address can't absorb the action
        write_str data, address
        data.write_byte action.value
        data.write argument.to_slice
      end
    end

    private def server_mac(client_nonce : Bytes, server_nonce : Bytes, id : Int32) : Bytes
      mac("server", server_nonce, client_nonce, id) { }
    end

    private def mac(label : String, server_nonce : Bytes, client_nonce : Bytes, id : Int32, & : IO ->) : Bytes
      Clustering.hmac(@password) do |data|
        data.write MAGIC
        data.write label.to_slice
        data.write server_nonce
        data.write client_nonce
        data.write_bytes id, Codec::Format
        yield data
      end
    end

    class AuthError < Exception; end
  end
end
