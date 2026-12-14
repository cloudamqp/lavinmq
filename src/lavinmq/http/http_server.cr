require "http/server"
require "../proxy_protocol"
require "../../stdlib/http_server"
require "json"
require "./constants"
require "./listener"
require "./handler/*"
require "./controller"
require "./controller/*"
require "../amqp/server"
require "../auth/user"
require "../mqtt/server"

class HTTP::Server::Context
  property user : LavinMQ::Auth::BaseUser? = nil
end

module LavinMQ
  module HTTP
    Log = LavinMQ::Log.for "http"

    class Server
      Log = LavinMQ::Log.for "http.server"

      # The whole API, also served over the lavinmqctl socket, see ControlSocket
      getter handler : ::HTTP::Handler

      # Requests over *control_path*, the lavinmqctl socket, are authenticated
      # as the direct user. *runner* writes its own metrics, see
      # Runner#write_metrics, and administers the cluster, see
      # Runner#cluster_admin.
      def initialize(@server : LavinMQ::Server, @amqp_server : LavinMQ::AMQP::Server, @mqtt_server : LavinMQ::MQTT::Server,
                     runner : LavinMQ::Runner, control_path = Config.instance.control_unix_path)
        handlers = [
          (::HTTP::LogHandler.new(log: Log) if Log.level == ::Log::Severity::Debug),
          StrictTransportSecurity.new,
          WebsocketProxy.new(@amqp_server, @mqtt_server),
          ViewsController.new,
          StaticController.new,
          OAuthController.new(@server.authenticator),
          AuthHandler.new(@server.authenticator, @server.users.direct_user, control_path),
          ApiErrorHandler.new,
          RequireUserHandler.new,
          PrometheusController.new(runner, @server, require_authentication: true),
          ApiDefaultsHandler.new,
          MainController.new(@server, @amqp_server, @mqtt_server),
          DefinitionsController.new(@server),
          ConnectionsController.new(@server),
          ChannelsController.new(@server),
          ConsumersController.new(@server),
          ExchangesController.new(@server),
          QueuesController.new(@server),
          BindingsController.new(@server),
          VHostsController.new(@server),
          VHostLimitsController.new(@server),
          UsersController.new(@server),
          PermissionsController.new(@server),
          PermissionGroupsController.new(@server),
          ParametersController.new(@server),
          ShovelsController.new(@server),
          NodesController.new(@server),
          ClusterController.new(@server, runner.cluster_admin),
          LogsController.new(@server),
        ].select(::HTTP::Handler) # drops nil entries and types the array to Array(::HTTP::Handler)
        @handler = ::HTTP::Server.build_middleware(handlers)
        @http = ::HTTP::Server.new(@handler)
        @processor = ::HTTP::Server::RequestProcessor.new(@handler)
      end

      @closed = false
      # Connections passed to #accept, closed by #close so that an idle
      # keep-alive connection doesn't outlive the broker it was serving
      @clients = Set(Socket).new
      @clients_lock = Mutex.new

      # A connection accepted on a listener ClientListeners owns, over TLS
      # with *tls*
      def accept(client : Socket, tls : OpenSSL::SSL::Context::Server?) : Nil
        open = @clients_lock.synchronize do
          @clients << client unless @closed
          !@closed
        end
        return client.close unless open
        spawn(name: "HTTP client") do
          client.sync = false
          io = tls ? tls_handshake(client, tls) : client
          # process(io, io) wraps the IO from Crystal 1.22, losing the remote
          # address, e.g. for the loopback-only default user
          {% if compare_versions(Crystal::VERSION, "1.22.0") >= 0 %}
            @processor.process(io)
          {% else %}
            @processor.process(io, io)
          {% end %}
        rescue ex : IO::Error | OpenSSL::SSL::Error
          Log.debug { "HTTP connection error: #{ex.message}" }
        ensure
          io.try &.close rescue nil
          client.close rescue nil
          @clients_lock.synchronize { @clients.delete(client) }
        end
      end

      # A client that never completes the handshake mustn't hold the fiber
      private def tls_handshake(client : Socket, tls : OpenSSL::SSL::Context::Server) : OpenSSL::SSL::Socket::Server
        client.read_timeout = ProxyProtocol::HANDSHAKE_TIMEOUT
        ssl = OpenSSL::SSL::Socket::Server.new(client, tls, sync_close: true)
        client.read_timeout = nil
        ssl
      end

      def bind_tcp(address, port)
        tcp = HTTP.tcp_listener(address, port) { |socket| @http.bind(socket) }
        Log.info { "Bound to #{tcp.local_address}" }
        tcp.local_address
      end

      def bind_tls(address, port, ctx)
        tcp = HTTP.tcp_listener(address, port) do |socket|
          tls = OpenSSL::SSL::Server.new(socket, ctx)
          tls.start_immediately = false
          @http.bind(tls)
        end
        Log.info { "Bound on #{tcp.local_address}" }
        tcp.local_address
      end

      def bind_unix(path)
        File.delete?(path)
        unix = UNIXServer.new(path, backlog: AcceptLoop::BACKLOG)
        begin
          @http.bind(unix)
        rescue ex
          unix.close
          raise ex
        end
        addr = unix.local_address
        File.chmod(path, 0o666)
        Log.info { "Bound to #{addr}" }
        addr
      end

      def listen
        @http.listen
      end

      def close
        clients = @clients_lock.synchronize do
          return if @closed
          @closed = true
          @clients.dup.tap { @clients.clear }
        end
        # Ends busy keep-alive connections after their current request
        @processor.close
        @http.try &.close
        # Idle ones would otherwise wait for their next request, and serve it
        # from the closed broker
        clients.each { |c| c.close rescue nil }
      end
    end
  end
end
