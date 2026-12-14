require "socket"
require "openssl"
require "wait_group"
require "./server"
require "./proxy_protocol"
require "./accept_loop"
require "../stdlib/io_buffered"

module LavinMQ
  enum Protocol
    AMQP
    MQTT
  end

  abstract class ProtocolServer
    @listeners = Array(Socket::Server).new
    # Listed, but owned by ClientListeners, which accepts on them
    @adopted = Array(Socket::Server).new
    @tls_contexts = Hash(TCPServer, OpenSSL::SSL::Context::Server).new
    # Guards @listeners, @adopted and @tls_contexts: a promotion adopts
    # listeners while the HTTP API lists them
    @listeners_lock = Mutex.new
    @closed = BoolChannel.new(false)
    @config : Config
    @listening = false
    Log = LavinMQ::Log.for "server"

    def initialize(@server : LavinMQ::Server, @config : Config, @protocol : Protocol)
    end

    def closed? : Bool
      @closed.value
    end

    def listening? : Bool
      @listening
    end

    def bind_tcp(s : TCPServer)
      bind(s)
      addr = s.local_address
      Log.info { "Bound #{@protocol} to #{addr}" }
      addr
    end

    def bind_tcp(bind : String, port : Int)
      bind_tcp(TCPServer.new(bind, port, backlog: AcceptLoop::BACKLOG))
    rescue ex : Socket::BindError
      abort "Error: #{ex.message}"
    end

    def bind_tls(s : TCPServer, context : OpenSSL::SSL::Context::Server)
      bind(s)
      @listeners_lock.synchronize { @tls_contexts[s] = context }
      addr = s.local_address
      Log.info { "Bound #{@protocol} to #{addr} (TLS)" }
      addr
    end

    def bind_tls(bind : String, port : Int, context : OpenSSL::SSL::Context::Server)
      bind_tls(TCPServer.new(bind, port, backlog: AcceptLoop::BACKLOG), context)
    rescue ex : Socket::BindError
      abort "Error: #{ex.message}"
    end

    def bind_unix(path : String)
      File.delete?(path)
      s = UNIXServer.new(path, backlog: AcceptLoop::BACKLOG)
      File.chmod(path, 0o666)
      bind(s)
      addr = s.local_address
      Log.info { "Bound #{@protocol} to #{addr}" }
      addr
    rescue ex : Socket::BindError
      abort "Error: #{ex.message}"
    end

    # A listener ClientListeners owns, listed by #listeners. It hands this
    # server what it accepts, see #accept, and it's not closed with it.
    def adopt(s : Socket::Server) : Nil
      @listeners_lock.synchronize do
        return if closed? || @listeners.includes?(s)
        @adopted << s
        @listeners << s
      end
    end

    # A connection accepted on an adopted listener, over TLS with *tls*
    def accept(client : Socket, tls : OpenSSL::SSL::Context::Server?) : Nil
      return client.close if closed? || @server.closed?
      case client
      when TCPSocket  then tls ? accept_tls(client, tls) : accept_tcp(client)
      when UNIXSocket then accept_unix(client)
      else                 client.close
      end
    end

    def listen : Nil
      sockets, tls_contexts = start_listening
      begin
        WaitGroup.wait do |wg|
          sockets.each do |socket|
            wg.spawn(name: "#{@protocol} listener") do
              case socket
              when TCPServer
                if context = tls_contexts[socket]?
                  listen_tls(socket, context)
                else
                  listen_tcp(socket)
                end
              when UNIXServer
                listen_unix(socket)
              else
                raise "Unexpected listener '#{socket.class}'"
              end
            end
          end
        end
      ensure
        @listening = false
      end
    end

    private def bind(s : Socket::Server)
      @listeners_lock.synchronize do
        raise "Can't add socket to running #{@protocol} server" if listening?
        raise "Can't add socket to closed #{@protocol} server" if closed?

        @listeners << s unless @listeners.includes?(s)
      end
    end

    # The sockets to accept on and their TLS contexts, as they are now
    private def start_listening
      @listeners_lock.synchronize do
        raise "Can't re-start closed #{@protocol} server" if closed?
        raise "Can't start #{@protocol} server with no sockets to listen to, use bind first" if @listeners.empty?
        raise "Can't start running #{@protocol} server" if listening?

        @listening = true
        {@listeners.dup, @tls_contexts.dup}
      end
    end

    private def listen_tcp(s : TCPServer)
      AcceptLoop.each(s, "#{@protocol} listener") do |client|
        next client.close if closed? || @server.closed?
        accept_tcp(client)
      end
    rescue ex : IO::Error
      return if closed?
      abort "Unrecoverable error in listener: #{ex.inspect_with_backtrace}"
    end

    private def listen_unix(s : UNIXServer)
      AcceptLoop.each(s, "#{@protocol} unix listener") do |client|
        next client.close if closed? || @server.closed?
        accept_unix(client)
      end
    rescue ex : IO::Error
      return if closed?
      abort "Unrecoverable error in unix listener: #{ex.inspect_with_backtrace}"
    end

    private def listen_tls(s : TCPServer, context : OpenSSL::SSL::Context::Server)
      AcceptLoop.each(s, "#{@protocol} TLS listener") do |client|
        next client.close if closed? || @server.closed?
        accept_tls(client, context)
      end
    rescue ex : IO::Error | OpenSSL::Error
      return if closed?
      abort "Unrecoverable error in TLS listener: #{ex.inspect_with_backtrace}"
    end

    def listeners
      @listeners_lock.synchronize { @listeners.dup }.map do |l|
        case l
        when UNIXServer
          addr = l.local_address
          {
            "path":     addr.path,
            "protocol": @protocol,
          }
        when TCPServer
          addr = l.local_address
          {
            "ip_address": addr.address,
            "protocol":   @protocol,
            "port":       addr.port,
          }
        else raise "Unexpected listener '#{l.class}'"
        end
      end
    end

    def close
      return if @closed.swap(true)
      Log.debug { "Closing #{@protocol} listeners" }
      @listeners_lock.synchronize do
        @listeners.each do |listener|
          next if @adopted.includes?(listener)
          listener.close rescue nil
        end
        @listeners.clear
        @adopted.clear
        @tls_contexts.clear
        @listening = false
      end
    end

    abstract def handle_connection(socket, connection_info)

    private def accept_tcp(client)
      spawn(name: "Accept TCP socket") do
        remote_address = client.remote_address
        set_socket_options(client)
        set_buffer_size(client)
        conn_info = extract_conn_info(client)
        handle_connection(client, conn_info)
      rescue ex
        Log.warn { "Error accepting connection from #{remote_address}: #{ex.message}" }
        client.close rescue nil
      end
    end

    private def accept_unix(client)
      spawn(name: "Accept UNIX socket") do
        remote_address = client.remote_address
        set_write_timeout(client)
        set_buffer_size(client)
        if conn_info = ProxyProtocol.parse(client)
          # PROXY protocol over unix socket
        else
          conn_info = ConnectionInfo.local # TODO: use unix socket address, don't fake local
        end
        handle_connection(client, conn_info)
      rescue ex
        Log.warn(exception: ex) { "Error accepting connection from #{remote_address}" }
        client.close rescue nil
      end
    end

    private def accept_tls(client, context)
      spawn(name: "Accept TLS socket") do
        remote_addr = client.remote_address
        set_socket_options(client)
        set_tls_tcp_read_buffer(client)
        conn_info = tls_conn_info(client, remote_addr) || next
        ssl_client = OpenSSL::SSL::Socket::Server.new(client, context, sync_close: true)
        Log.info { "#{conn_info.remote_address} connected with #{ssl_client.tls_version} #{ssl_client.cipher} kTLS=#{ssl_client.ktls_status}" }
        handle_tls_connection(ssl_client, conn_info)
      rescue ex : OpenSSL::SSL::Error | ProxyProtocol::Error
        Log.warn { "Error accepting TLS connection from #{remote_addr}: #{ex.message}" }
        client.close rescue nil
      rescue ex
        Log.error(exception: ex) { "Error accepting TLS connection from #{remote_addr}" }
        client.close rescue nil
      end
    end

    # The PROXY header, from a follower or a load balancer, comes before the TLS
    # handshake. An invalid one, or a peer that sends nothing (e.g. a health
    # check), is the client's error, so it's logged as a warning like on the
    # TCP listeners, not as unexpected with a backtrace.
    private def tls_conn_info(client, remote_addr) : ConnectionInfo?
      extract_conn_info(client)
    rescue ex : ProxyProtocol::Error | IO::Error
      Log.warn { "Error accepting TLS connection from #{remote_addr}: #{ex.message}" }
      client.close rescue nil
      nil
    end

    private def handle_tls_connection(ssl_client, conn_info : ConnectionInfo)
      set_buffer_size(ssl_client)
      conn_info.ssl = true
      conn_info.ssl_version = ssl_client.tls_version
      conn_info.ssl_cipher = ssl_client.cipher
      handle_connection(ssl_client, conn_info)
    end

    private def extract_conn_info(client) : ConnectionInfo
      remote_address = client.remote_address

      # Followers send a PROXY header in front of connections they proxy to the
      # leader. It's trusted even if the follower isn't listed in
      # proxy_protocol_trusted_sources, else the client address would be lost
      from_follower = from_follower?(remote_address)
      if from_follower || @config.tcp_proxy_protocol?
        if (header = ProxyProtocol.read_trusted(client, remote_address, @config, trusted: from_follower)) &&
           (conn_info = header.to_conn_info)
          return conn_info
        end
      end
      ConnectionInfo.new(remote_address, client.local_address)
    end

    private def from_follower?(remote_address) : Bool
      @config.clustering? && @server.follower_address?(remote_address.address)
    end

    private def set_socket_options(socket)
      @config.apply_tcp_keepalive(socket) unless socket.remote_address.loopback?
      socket.tcp_nodelay = true if @config.tcp_nodelay?
      @config.tcp_recv_buffer_size.try { |v| socket.recv_buffer_size = v }
      @config.tcp_send_buffer_size.try { |v| socket.send_buffer_size = v }
      set_write_timeout(socket)
    end

    # Writes, and closing the connection, wait for the client's write lock,
    # so a client that stops reading mustn't block a write forever
    private def set_write_timeout(socket)
      socket.write_timeout = @config.tcp_send_timeout.seconds
    end

    # The TCP socket under a TLS socket buffers OpenSSL's reads (a record
    # header, then its body). Pooled, so idle TLS connections don't hold it.
    # Writes aren't buffered (sync), OpenSSL writes whole records.
    private def set_tls_tcp_read_buffer(socket)
      if @config.socket_buffer_size.positive?
        socket.buffer_pool = buffer_pool
        socket.read_buffering = true
      end
    end

    @buffer_pool : IO::BufferPool?

    # The pool for the configured socket_buffer_size, cached so that accepting
    # a connection doesn't take IO::BufferPool.for's lock. Looked up again when
    # a config reload changes the size.
    private def buffer_pool : IO::BufferPool
      size = @config.socket_buffer_size
      if (pool = @buffer_pool) && pool.buffer_size == size
        return pool
      end
      @buffer_pool = IO::BufferPool.for(size)
    end

    private def set_buffer_size(socket)
      if @config.socket_buffer_size.positive?
        socket.buffer_pool = buffer_pool
        socket.sync = false
        socket.read_buffering = true
      else
        socket.sync = true
        socket.read_buffering = false
      end
    end
  end
end
