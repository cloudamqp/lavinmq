require "http/server"
require "../logger"

module LavinMQ
  module HTTP
    # The control socket can't be bound
    class ControlSocketError < Exception; end

    class ControlSocketInUseError < ControlSocketError; end

    # The internal UNIX socket used by lavinmqctl. BrokerService keeps it bound
    # across role changes and retries at broker startup if it was in use.
    # While serving, requests go to the broker's HTTP API (#api=). Otherwise
    # they get a 503 saying it's starting (#starting) or a follower, or with
    # *cluster_status*, GET /api/cluster gets this node's view of the
    # cluster, so it can be inspected also when there's no leader to proxy to.
    class ControlSocket
      Log = LavinMQ::Log.for "http.control_socket"

      # Verifies that the control socket path is safe to bind to.
      # Deletes the file if it's a socket no one is listening on,
      # raises if it's in use, not a socket, or can't be verified.
      def self.prepare(path : String) : Nil
        return unless info = File.info?(path, follow_symlinks: false)

        unless info.type.socket?
          raise ControlSocketError.new("Control socket #{path} exists and is not a socket")
        end

        begin
          UNIXSocket.open(path) { }
          raise ControlSocketInUseError.new("Control socket #{path} is already in use")
        rescue Socket::ConnectError
          # ECONNREFUSED: socket inode exists, but nobody is listening.
          File.delete(path)
        rescue ex : Socket::Error
          # EACCES or anything ambiguous: fail closed, don't delete.
          raise ControlSocketError.new("Cannot verify stale control socket #{path}: #{ex.message}")
        end
      end

      getter path : String
      @api : ::HTTP::Handler? = nil
      # Set while this node starts to serve, until #api= gives it the API
      @starting = false
      @api_lock = Mutex.new
      @bound = false
      # #bind! from the fiber that starts the broker, #close from the shutdown
      # fiber
      @bind_lock = Mutex.new

      def initialize(@path : String, @cluster_status : Proc(String?)? = nil,
                     @bootstrap : Proc(Bool, String?)? = nil,
                     @join : Proc(String, Bool, Time::Span, String?)? = nil)
        @http = ::HTTP::Server.new { |context| handle(context) }
      end

      # Binds and listens, only for the owner and its group. Raises if it
      # can't, e.g. when another process on this machine serves the socket.
      def bind! : Nil
        addr = @bind_lock.synchronize do
          return if @bound || @http.closed?
          ControlSocket.prepare(@path)
          bound = @http.bind_unix(@path)
          begin
            File.chmod(@path, 0o660)
          rescue ex
            File.delete?(@path) # rather than left open to anyone
            raise ex
          end
          @bound = true
          bound
        end
        Log.info { "Bound to #{addr}" }
        spawn(name: "Control socket listener") do
          @http.listen
        rescue ex
          raise ex unless @http.closed? # closed before listen started
        end
      end

      # Like #bind!, but false with a warning when it can't: a clustered node
      # may share the machine with another node serving the socket
      def bind : Bool
        bind!
        true
      rescue ex
        Log.warn { "#{ex.message}, not serving lavinmqctl socket on this node" }
        false
      end

      # Where requests go while this node serves, nil when it doesn't
      def api=(handler : ::HTTP::Handler?) : Nil
        @api_lock.synchronize do
          @api = handler
          @starting = false
        end
      end

      # This node starts to serve, e.g. loads its data, until #api= is called
      def starting : Nil
        @api_lock.synchronize { @starting = true }
      end

      # Closing the server deletes the socket file it bound
      def close : Nil
        @bind_lock.synchronize do
          @http.close unless @http.closed?
          @bound = false
        end
      end

      # Only exposed on the local, permission-restricted control socket.
      private def formation_request(context) : Bool
        request = context.request
        return false unless request.method == "POST"
        case request.path
        when "/api/cluster/bootstrap"
          bootstrap = @bootstrap || return false
          error = bootstrap.call(request.query_params["use_existing_data"]? == "true")
        when "/api/cluster/join"
          join = @join || return false
          params = request.query_params
          timeout = params["timeout"]?.try(&.to_i?)
          if (peer = params["address"]?) && timeout && timeout > 0
            error = join.call(peer, params["learner"]? == "true", timeout.seconds)
          else
            error = "Expected an address and positive timeout"
          end
        else
          return false
        end
        if error
          context.response.status_code = 409
          context.response.content_type = "application/json"
          {error: "conflict", reason: error}.to_json(context.response)
        else
          context.response.status_code = 204
        end
        true
      end

      private def handle(context : ::HTTP::Server::Context) : Nil
        return if formation_request(context)
        api, starting = @api_lock.synchronize { {@api, @starting} }
        return api.call(context) if api
        if (status = @cluster_status) && context.request.method == "GET" &&
           context.request.path == "/api/cluster" && (json = status.call)
          context.response.content_type = "application/json"
          context.response.print json
          return
        end
        context.response.status_code = 503
        if starting
          context.response.print "This node is starting and does not handle lavinmqctl commands yet, try again shortly."
        else
          context.response.print "This node is a follower and does not handle lavinmqctl commands. \n" \
                                 "Please connect to the leader node by using the --host option."
        end
      end
    end
  end
end
