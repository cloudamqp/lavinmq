require "http/server"
require "../proxy_protocol"
require "../../stdlib/http_server"
require "json"
require "./constants"
require "../accept_loop"
require "./handler/*"
require "./controller"
require "./controller/*"
require "../amqp/server"
require "../auth/user"
require "../mqtt/server"

class HTTP::Server::Context
  property user : LavinMQ::Auth::BaseUser? = nil
  # Set by LavinMQ::HTTP::Server#accept, the placeholder for other connections
  # (e.g. on the control socket) doesn't count as loopback
  property connection_info : LavinMQ::ConnectionInfo { LavinMQ::ConnectionInfo.placeholder }
end

module LavinMQ
  module HTTP
    Log = LavinMQ::Log.for "http"

    class Server
      Log = LavinMQ::Log.for "http.server"

      # The whole API, also served over the lavinmqctl socket, see ControlSocket
      getter handler : ::HTTP::Handler

      # Authenticate control socket requests as the direct user. The runner
      # provides metrics and cluster administration.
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
          ClusterController.new(@server, runner),
          LogsController.new(@server),
        ].select(::HTTP::Handler) # drops nil entries and types the array to Array(::HTTP::Handler)
        @handler = ::HTTP::Server.build_middleware(handlers)
      end

      @closed = false
      # Connections passed to #accept, closed by #close so that an idle
      # keep-alive connection doesn't outlive the broker it was serving
      @clients = Hash(Socket, ::HTTP::Server::RequestProcessor?).new
      @clients_lock = Mutex.new

      # A connection accepted on a listener ClientListeners owns, over TLS
      # with *tls*
      def accept(client : Socket, tls : OpenSSL::SSL::Context::Server?) : Nil
        open = @clients_lock.synchronize do
          @clients[client] = nil unless @closed
          !@closed
        end
        return client.close unless open
        spawn(name: "HTTP client") do
          client.sync = false
          conn_info = connection_info(client)
          io = tls ? AcceptLoop.tls_handshake(client, tls) : client
          processor = processor_for(client, conn_info) || next
          # process(io, io) wraps the IO from Crystal 1.22, losing the remote
          # address, e.g. for the loopback-only default user
          {% if compare_versions(Crystal::VERSION, "1.22.0") >= 0 %}
            processor.process(io)
          {% else %}
            processor.process(io, io)
          {% end %}
        rescue ex : ProxyProtocol::Error
          Log.warn { "Error accepting connection: #{ex.message}" }
        rescue ex : IO::Error | OpenSSL::SSL::Error
          Log.debug { "HTTP connection error: #{ex.message}" }
        ensure
          io.try &.close rescue nil
          client.close rescue nil
          @clients_lock.synchronize { @clients.delete(client) }
        end
      end

      # Nil if the server was closed in the meantime
      private def processor_for(client, conn_info) : ::HTTP::Server::RequestProcessor?
        processor = ::HTTP::Server::RequestProcessor.new do |context|
          context.connection_info = conn_info
          @handler.call(context)
        end
        @clients_lock.synchronize do
          next if @closed
          @clients[client] = processor
        end
      end

      # Followers send a signed PROXY header in front of HTTP, and TLS. On TCP no
      # other PROXY header is read, and X-Forwarded-For isn't used.
      private def connection_info(client : Socket) : ConnectionInfo
        unless client.is_a?(TCPSocket)
          return ProxyProtocol.read(client, http: true).try(&.to_conn_info) || ConnectionInfo.accepted_unix
        end
        remote_address = client.remote_address
        from_follower = @server.follower?(remote_address)
        if from_follower && (header = ProxyProtocol.read_v2(client))
          loopback = @server.forwarded_loopback?(header)
          raise ProxyProtocol::Error.new("PROXY header not signed by a follower") if loopback.nil?
          conn_info = header.to_conn_info || raise ProxyProtocol::Error.new("PROXY header without a client")
          return conn_info.accepted_on_follower(loopback: loopback)
        end
        ConnectionInfo.accepted(remote_address, client.local_address, from_follower: from_follower)
      end

      def close
        clients = @clients_lock.synchronize do
          return if @closed
          @closed = true
          @clients.dup.tap { @clients.clear }
        end
        # Ends busy keep-alive connections after their current request
        clients.each_value &.try &.close
        # Idle ones would otherwise wait for their next request, and serve it
        # from the closed broker
        clients.each_key { |c| c.close rescue nil }
      end
    end
  end
end
