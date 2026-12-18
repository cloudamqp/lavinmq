require "http/server"
require "../logger"
require "../runner"
require "../clustering/cluster_admin"

module LavinMQ
  module HTTP
    # The control socket can't be bound
    class ControlSocketError < Exception; end

    class ControlSocketInUseError < ControlSocketError; end

    # Keep lavinmqctl's Unix socket bound across role changes. Route to the
    # broker API while serving. Otherwise report local cluster status when
    # available, run cluster commands on the leader and return 503 for broker
    # requests.
    class ControlSocket
      Log = LavinMQ::Log.for "http.control_socket"

      # How long a member waits for the leader to run a cluster command
      CLUSTER_COMMAND_TIMEOUT = 10.seconds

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

      def initialize(@path : String, @runner : Runner? = nil)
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
        runner = @runner || return false
        request = context.request
        return false unless request.method == "POST"
        case request.path
        when "/api/cluster/bootstrap"
          error = runner.bootstrap_cluster(request.query_params["use_existing_data"]? == "true")
        when "/api/cluster/join"
          params = request.query_params
          timeout = params["timeout"]?.try(&.to_i?)
          if (peer = params["address"]?) && timeout && timeout > 0
            error = runner.join_cluster(peer, timeout.seconds)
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

      # The leader's API runs these. Other members ask the leader over the
      # cluster port and answer like the API, with 409 for any refusal.
      private def cluster_command(context) : Bool
        cluster = @runner.as?(Clustering::ClusterAdmin) || return false
        request = context.request
        if request.method == "DELETE" && (member = request.path.lchop?("/api/cluster/members/"))
          member = URI.decode_www_form(member)
          case answer = cluster.node.ask_leader(:remove, member, CLUSTER_COMMAND_TIMEOUT)
          in String then unavailable(context, answer)
          in Clustering::Raft::JoinResponse
            if answer.result.refused?
              error(context, 409, "conflict", answer.detail)
            else
              context.response.status_code = 204
            end
          end
        elsif request.method == "POST" && request.path == "/api/cluster/transfer-leadership"
          target = transfer_target(context) || return true
          case answer = cluster.node.ask_leader(:transfer, target, CLUSTER_COMMAND_TIMEOUT)
          in String then unavailable(context, answer)
          in Clustering::Raft::JoinResponse
            if answer.result.refused?
              error(context, 409, "conflict", answer.detail)
            else
              context.response.status_code = 202
              context.response.content_type = "application/json"
              {target: answer.detail}.to_json(context.response)
            end
          end
        else
          return false
        end
        true
      end

      # Absent or null is any caught-up voter, as in the API
      private def transfer_target(context) : String?
        body = context.request.body.try(&.gets_to_end).presence || "{}"
        json = JSON.parse(body).as_h? || return error(context, 400, "bad_request", "Expected a JSON object")
        target = json["target"]?
        return "" if target.nil? || target.raw.nil?
        target.as_s?.presence || error(context, 400, "bad_request", "target must be a cluster address or clustering id")
      rescue JSON::ParseException
        error(context, 400, "bad_request", "Malformed JSON")
      end

      private def unavailable(context, reason : String) : Nil
        context.response.status_code = 503
        context.response.print reason
      end

      private def error(context, status : Int32, error : String, reason : String) : Nil
        context.response.status_code = status
        context.response.content_type = "application/json"
        {error: error, reason: reason}.to_json(context.response)
      end

      private def handle(context : ::HTTP::Server::Context) : Nil
        return if formation_request(context)
        api, starting = @api_lock.synchronize { {@api, @starting} }
        return api.call(context) if api
        if context.request.method == "GET" && context.request.path == "/api/cluster" &&
           (json = @runner.try &.cluster_status)
          context.response.content_type = "application/json"
          context.response.print json
          return
        end
        return if !starting && cluster_command(context)
        context.response.status_code = 503
        if starting
          context.response.print "This node is starting and does not handle lavinmqctl commands yet, try again shortly."
        else
          context.response.print "This node is a follower and does not handle lavinmqctl commands. \n" \
                                 "Connect to the leader with the --uri option."
        end
      end
    end
  end
end
