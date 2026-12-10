require "systemd"
require "./service"
require "./server"
require "./amqp/server"
require "./mqtt/server"
require "./http/http_server"
require "./http/metrics_server"
require "./http/control_socket"
require "./client_listeners"
require "./definitions"
require "./runner"

module LavinMQ
  # The broker and the AMQP, MQTT and HTTP servers that serve its clients,
  # through the client ports, the lavinmqctl socket and the metrics port,
  # which it binds once for the life of the process
  class BrokerService < Service
    Log = LavinMQ::Log.for "launcher"

    getter server : LavinMQ::Server?
    @amqp_server : LavinMQ::AMQP::Server?
    @mqtt_server : LavinMQ::MQTT::Server?
    @http_server : LavinMQ::HTTP::Server?
    @brokers : ClientListeners::Brokers?
    # The broker's API while this node serves, a follower's 503 otherwise
    @control_socket : HTTP::ControlSocket
    @metrics_server : HTTP::MetricsServer?
    @closed = Atomic(Bool).new(false)

    # *runner* is for the HTTP API and the metrics. *client_listeners* hand
    # connections to the brokers while this node serves, and to their
    # forwarder otherwise.
    def initialize(@config : Config, @runner : Runner, @client_listeners : ClientListeners)
      @control_socket = HTTP::ControlSocket.new(@config.control_unix_path)
      @metrics_server = HTTP::MetricsServer.new(@runner) unless @config.metrics_http_port == -1
    end

    # Binds the ports before the runner knows this node's role, so followers
    # forward clients and are monitored too. Raises if one can't be bound.
    def bind(amqp_tls : OpenSSL::SSL::Context::Server?, mqtt_tls : OpenSSL::SSL::Context::Server?,
             http_tls : OpenSSL::SSL::Context::Server?) : Nil
      if metrics_server = @metrics_server
        metrics_server.bind_tcp(@config.metrics_http_bind, @config.metrics_http_port)
        spawn(name: "HTTP metrics listener") { metrics_server.listen }
      end
      # A clustered node may share the machine with another node serving the
      # socket, a standalone one shouldn't run then
      if @config.clustering?
        @control_socket.bind
      else
        @control_socket.bind!
      end
      @client_listeners.bind(amqp_tls, mqtt_tls, http_tls)
      # A standalone node accepts when it serves, until then connections
      # wait. A clustered one forwards them to the leader meanwhile.
      @client_listeners.listen if @config.clustering?
    end

    def start(replicator : Clustering::Replication::Replicator?) : Nil
      @started_at = Time.instant
      @control_socket.starting
      @server = server = LavinMQ::Server.new(@config, replicator)
      load_definitions(server)
      server.start_log_exchange
      @amqp_server = amqp_server = LavinMQ::AMQP::Server.new(server, @config)
      @mqtt_server = mqtt_server = LavinMQ::MQTT::Server.new(server, @config)
      @http_server = http_server = LavinMQ::HTTP::Server.new(server, amqp_server, mqtt_server, @runner,
        @control_socket.path)
      @brokers = ClientListeners::Brokers.new(amqp_server, mqtt_server, http_server)
    end

    def accept_clients : Nil
      server = @server || return
      brokers = @brokers || return
      @client_listeners.serve(brokers)
      # If it couldn't be bound when the process started, e.g. while another
      # node on this machine had it
      @control_socket.bind
      @control_socket.api = brokers.http.handler
      @metrics_server.try &.broker = server
      SystemD.notify_ready
      Fiber.yield # Yield to let listeners spawn before logging startup time
      if started_at = @started_at
        Log.info { "Finished startup in #{(Time.instant - started_at).total_seconds}s" }
      end
    end

    @started_at : Time::Instant?

    # Stops handing connections to the broker before closing it, then
    # closes the ports
    def close : Nil
      return if @closed.swap(true)
      @control_socket.api = nil
      @client_listeners.serve(nil)
      @http_server.try &.close rescue nil
      @amqp_server.try &.close rescue nil
      @mqtt_server.try &.close rescue nil
      @server.try &.close rescue nil
      @client_listeners.close
      @control_socket.close
      @metrics_server.try &.close rescue nil
    end

    private def load_definitions(amqp_server)
      path = @config.load_definitions
      return if path.empty?
      GlobalDefinitions.import_from_file(path, amqp_server)
    rescue File::NotFoundError
      Log.error { "Failed to load definitions: file '#{path}' does not exist" }
      exit 1
    rescue File::AccessDeniedError
      Log.error { "Failed to load definitions: cannot read '#{path}': permission denied" }
      exit 1
    rescue ex : JSON::ParseException
      Log.error { "Failed to load definitions: invalid JSON in '#{path}': #{ex.message}" }
      exit 1
    rescue ex
      Log.error(exception: ex) { "Failed to load definitions from '#{path}'" }
      exit 1
    end
  end
end
