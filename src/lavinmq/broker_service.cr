require "systemd"
require "./service"
require "./server"
require "./amqp/server"
require "./mqtt/server"
require "./http/http_server"
require "./http/metrics_server"
require "./definitions"
require "./runner"

module LavinMQ
  # The broker and the AMQP, MQTT and HTTP servers that serve its clients
  class BrokerService < Service
    Log = LavinMQ::Log.for "launcher"

    getter server : LavinMQ::Server?
    @amqp_server : LavinMQ::AMQP::Server?
    @mqtt_server : LavinMQ::MQTT::Server?
    @http_server : LavinMQ::HTTP::Server?

    # *runner* is for the HTTP API, the TLS contexts are the ones the
    # Launcher reloads
    def initialize(@config : Config, @runner : Runner, @metrics_server : HTTP::MetricsServer?,
                   @amqp_tls_context : OpenSSL::SSL::Context::Server?,
                   @mqtt_tls_context : OpenSSL::SSL::Context::Server?,
                   @http_tls_context : OpenSSL::SSL::Context::Server?)
    end

    # Raises Socket::BindError or HTTP::ControlSocketError if a listener
    # can't be bound
    def start(replicator : Clustering::Replication::Replicator?) : Nil
      started_at = Time.instant
      @server = server = LavinMQ::Server.new(@config, replicator)
      load_definitions(server)
      server.start_log_exchange
      @amqp_server = amqp_server = LavinMQ::AMQP::Server.new(server, @config)
      @mqtt_server = mqtt_server = LavinMQ::MQTT::Server.new(server, @config)
      @http_server = http_server = LavinMQ::HTTP::Server.new(server, amqp_server, mqtt_server, @runner)
      start_listeners(amqp_server, mqtt_server, http_server)
      @metrics_server.try &.broker = server
      SystemD.notify_ready
      Fiber.yield # Yield to let listeners spawn before logging startup time
      Log.info { "Finished startup in #{(Time.instant - started_at).total_seconds}s" }
    end

    def close : Nil
      @http_server.try &.close rescue nil
      @amqp_server.try &.close rescue nil
      @mqtt_server.try &.close rescue nil
      @server.try &.close rescue nil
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

    private def start_listeners(amqp_server, mqtt_server, http_server)
      bind_listeners(amqp_server, @config.amqp_bind, @config.amqp_port, @config.amqps_port, @amqp_tls_context, @config.unix_path)
      bind_listeners(mqtt_server, @config.mqtt_bind, @config.mqtt_port, @config.mqtts_port, @mqtt_tls_context, @config.mqtt_unix_path)
      bind_listeners(http_server, @config.http_bind, @config.http_port, @config.https_port, @http_tls_context, @config.http_unix_path)
      http_server.bind_internal_unix

      unless amqp_server.listeners.empty?
        spawn(name: "AMQP listener") do
          amqp_server.listen
        end
      end
      unless mqtt_server.listeners.empty?
        spawn(name: "MQTT listener") do
          mqtt_server.listen
        end
      end
      spawn(name: "HTTP listener") do
        http_server.listen
      end
    end

    # Binds the plain TCP, TLS and unix listeners a server is configured for.
    # Works for any server exposing bind_tcp/bind_tls/bind_unix (the protocol
    # servers and the HTTP server).
    private def bind_listeners(server, bind, port, tls_port, tls_context, unix_path)
      server.bind_tcp(bind, port) if port > 0
      if tls_port > 0 && (ctx = tls_context)
        server.bind_tls(bind, tls_port, ctx)
      end
      server.bind_unix(unix_path) unless unix_path.empty?
    end
  end
end
