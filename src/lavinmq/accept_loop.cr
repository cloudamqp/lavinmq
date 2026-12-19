require "socket"
require "openssl"
require "./logger"
require "./bool_channel"
require "./proxy_protocol"

module LavinMQ
  # Accepts connections on a listener through errors that pass, instead of
  # letting them stop the listener
  module AcceptLoop
    Log = LavinMQ::Log.for "accept"

    # The connection being accepted failed, for example it was reset before
    # it was accepted. The next one can be accepted right away. On Linux it
    # can also be EHOSTDOWN (112) or ENONET (64), which Errno has no members
    # for there.
    {% begin %}
      CONNECTION_ERRORS = {
        Errno::ECONNABORTED, Errno::EPERM, Errno::EPROTO, Errno::ETIMEDOUT, Errno::ENOPROTOOPT,
        Errno::EOPNOTSUPP, Errno::ENETDOWN, Errno::ENETUNREACH, Errno::EHOSTUNREACH,
        {% if flag?(:linux) %} Errno.new(112), Errno.new(64), {% end %}
      }
    {% end %}

    # Listen backlog for client and clustering listeners. The stdlib default,
    # Socket::SOMAXCONN, is 128, which overflows when thousands of clients
    # reconnect at once, e.g. after a restart or failover. The kernel caps it
    # at net.core.somaxconn, 4096 by default since Linux 5.4.
    BACKLOG = 4096

    RETRY_DELAY     = 10.milliseconds
    RETRY_DELAY_MAX = 1.second

    # Yields each client accepted on *server*, a `TCPServer` or `UNIXServer`,
    # until it's closed. After a connection error, or an `IO::Error` from the
    # block, it accepts again right away. After any other error, like when out
    # of file descriptors (`EMFILE`), retrying right away would only spin, so
    # it retries with a growing delay. With *open* it only accepts while
    # that's true, until then connections wait in the listen backlog.
    def self.each(server, name : String, open : BoolChannel? = nil, &)
      delay = RETRY_DELAY
      loop do
        open.try &.when_true.receive
        client = begin
          server.accept?
        rescue ex : Socket::Error
          break if server.closed?
          if ex.os_error.in?(CONNECTION_ERRORS)
            Log.debug { "#{name} failed to accept a connection: #{ex.message}" }
          else
            Log.error { "#{name} can't accept connections, retrying in #{delay.total_milliseconds.to_i}ms: #{ex.message}" }
            sleep delay
            delay = {delay * 2, RETRY_DELAY_MAX}.min
          end
          next
        end
        break unless client
        delay = RETRY_DELAY
        begin
          yield client
        rescue ex : IO::Error
          # E.g. reading the address of a connection reset before it was
          # accepted. Only that connection fails, not the listener.
          Log.debug { "#{name} failed to accept a connection: #{ex.message}" }
          client.close rescue nil
        end
      end
    end

    # A client that never completes the handshake mustn't hold the fiber
    def self.tls_handshake(client : Socket, context : OpenSSL::SSL::Context::Server) : OpenSSL::SSL::Socket::Server
      client.read_timeout = ProxyProtocol::HANDSHAKE_TIMEOUT
      ssl = OpenSSL::SSL::Socket::Server.new(client, context, sync_close: true)
      client.read_timeout = nil
      ssl
    end
  end
end
