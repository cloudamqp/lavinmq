require "systemd"
require "./clustering/replication/replicator"
require "./clustering/coordinator"
require "./server"
require "./amqp/server"
require "./mqtt/server"
require "./http/http_server"
require "./http/metrics_server"
require "./http/control_socket"
require "./client_listeners"
require "./definitions"
require "./runner"
require "../stdlib/openssl_on_server_name"

module LavinMQ
  # The broker and the AMQP, MQTT and HTTP servers that serve its clients,
  # through the client ports, the lavinmqctl socket and the metrics port,
  # which it binds once for the life of the process
  class BrokerService
    Log = LavinMQ::Log.for "launcher"

    getter server : LavinMQ::Server?
    @amqp_server : LavinMQ::AMQP::Server?
    @mqtt_server : LavinMQ::MQTT::Server?
    @http_server : LavinMQ::HTTP::Server?
    @started_at : Time::Instant?
    # Serializes starting, stopping and closing, so that #close waits for a
    # startup under way: closing the broker under it would fail what's still
    # to come, e.g. loading definitions exits 1
    @lock = Mutex.new
    @closed = false
    # The broker's API while this node serves, the runner's view of the
    # cluster otherwise
    @control_socket : HTTP::ControlSocket
    @metrics_server : HTTP::MetricsServer?
    @amqp_tls_context : OpenSSL::SSL::Context::Server?
    @mqtt_tls_context : OpenSSL::SSL::Context::Server?
    @http_tls_context : OpenSSL::SSL::Context::Server?

    # *runner* is for the HTTP API and the metrics. *client_listeners* hand
    # connections to the brokers while this node serves, and to the leader
    # otherwise.
    def initialize(@config : Config, @runner : Runner, @client_listeners : ClientListeners)
      runner = @runner
      @control_socket = HTTP::ControlSocket.new(@config.control_unix_path, -> { runner.cluster_status })
      @metrics_server = HTTP::MetricsServer.new(@runner) unless @config.metrics_http_port == -1
      if @config.tls_configured?
        @amqp_tls_context = create_tls_context
        @mqtt_tls_context = create_tls_context
        @http_tls_context = create_tls_context
        warn_if_ktls_unavailable if @config.tls_ktls?
      end
      setup_sni_callbacks
    end

    # Binds the ports before the runner knows this node's role, so followers
    # forward clients and are monitored too. Raises if one can't be bound.
    def bind : Nil
      @lock.synchronize do
        return if @closed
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
        # Connections wait in the listen backlog until the runner routes them
        @client_listeners.bind(@amqp_tls_context, @mqtt_tls_context, @http_tls_context)
      end
    end

    # Starts the broker, with what it replicates through, nil without
    # clustering. Returns the servers that the runner hands client
    # connections to, nil once closed.
    def start(replicator : Clustering::Replication::Replicator?) : ClientListeners::Brokers?
      @lock.synchronize do
        return if @closed
        @started_at = Time.instant
        @control_socket.starting
        @server = server = new_server(replicator)
        load_definitions(server)
        server.start_log_exchange
        @amqp_server = amqp_server = LavinMQ::AMQP::Server.new(server, @config)
        @mqtt_server = mqtt_server = LavinMQ::MQTT::Server.new(server, @config)
        @http_server = http_server = LavinMQ::HTTP::Server.new(server, amqp_server, mqtt_server, @runner,
          @control_socket.path)
        {amqp_server, mqtt_server, http_server}
      end
    end

    # Serves the broker's API over the lavinmqctl socket and its metrics,
    # once the runner hands client connections to it
    def finish_startup : Nil
      @lock.synchronize do
        return if @closed
        server = @server || return
        http_server = @http_server || return
        # If it couldn't be bound when the process started, e.g. while another
        # node on this machine had it
        @control_socket.bind
        @control_socket.api = http_server.handler
        @metrics_server.try &.broker = server
        SystemD.notify_ready
        Fiber.yield # Yield to let listeners spawn before logging startup time
        if started_at = @started_at
          Log.info { "Finished startup in #{(Time.instant - started_at).total_seconds}s" }
        end
      end
    end

    # Stops serving clients and closes the broker, which can be started
    # again. Raises if the broker didn't close. Does nothing once closed.
    # The runner holds new connections first. The broker keeps the
    # replicator's checksums, which the replication client reuses when this
    # node follows.
    def stop : Nil
      @lock.synchronize do
        return if @closed
        # Scrapes would get the closed broker's metrics until it's done
        @metrics_server.try &.broker = nil
        stop_serving
        @http_server = nil
        @amqp_server = nil
        @mqtt_server = nil
        @server = nil
      end
    end

    # Stops serving for good and closes the ports, once a startup under way
    # is done. It doesn't start again.
    def close : Nil
      @lock.synchronize do
        return if @closed
        @closed = true
        @client_listeners.close
        stop_serving rescue nil
        @control_socket.close
        @metrics_server.try &.close rescue nil
      end
    end

    # Raises if the broker didn't close, it may still write to the data
    # directory
    private def stop_serving : Nil
      @control_socket.api = nil
      @http_server.try &.close rescue nil
      @amqp_server.try &.close rescue nil
      @mqtt_server.try &.close rescue nil
      @server.try &.close
    end

    # Replicated writes in it fail once leadership is lost, but what it opened
    # before that wouldn't be closed when stopping to serve, so it exits
    private def new_server(replicator : Clustering::Replication::Replicator?) : LavinMQ::Server
      LavinMQ::Server.new(@config, replicator)
    rescue ex : Clustering::Coordinator::StaleLeadership
      Log.fatal { "Lost leadership while loading the broker, exiting: #{ex.message}" }
      exit 3
    end

    # Applies the reloaded config's TLS and authentication settings
    def reload : Nil
      reload_tls
      reload_authenticator
    end

    private def reload_tls
      reload_tls_context
    rescue ex
      Log.error { "Could not apply TLS changes on reload, a restart is required: #{ex.message}" }
    end

    private def reload_authenticator
      @server.try &.authenticator.reload(@config)
    rescue ex
      Log.error(exception: ex) { "Could not apply authentication changes on reload, a restart is required: #{ex.message}" }
    end

    private def create_tls_context
      ctx = OpenSSL::SSL::Context::Server.new
      configure_tls_context(ctx)
      ctx
    rescue e : OpenSSL::Error
      Log.error { "Failed to initiate the OpenSSL context: #{e.message}" }
      exit 1
    end

    private def warn_if_ktls_unavailable
      {% if flag?(:linux) && compare_versions(LibSSL::OPENSSL_VERSION, "3.0.0") >= 0 %}
        unless File.exists?("/sys/module/tls")
          Log.warn { "Kernel TLS module not loaded, kTLS will not be available (run: modprobe tls)" }
        end
      {% end %}
    end

    private def reload_tls_context
      if @config.tls_configured? && @amqp_tls_context.nil?
        Log.warn { "Enabling TLS requires a restart to take effect" }
        return
      end
      if !@config.tls_configured? && @amqp_tls_context
        Log.warn { "Disabling TLS requires a restart to take effect" }
        return
      end
      {@amqp_tls_context, @mqtt_tls_context, @http_tls_context}.each do |ctx|
        next if ctx.nil?
        configure_tls_context(ctx)
      end
    rescue e : OpenSSL::Error
      Log.error { "Failed to reload the OpenSSL context, keeping previous configuration: #{e.message}" }
    end

    private def configure_tls_context(ctx : OpenSSL::SSL::Context::Server)
      case @config.tls_min_version
      when "1.0"
        ctx.remove_options(OpenSSL::SSL::Options::NO_TLS_V1_2 |
                           OpenSSL::SSL::Options::NO_TLS_V1_1 |
                           OpenSSL::SSL::Options::NO_TLS_V1)
      when "1.1"
        ctx.remove_options(OpenSSL::SSL::Options::NO_TLS_V1_2 | OpenSSL::SSL::Options::NO_TLS_V1_1)
        ctx.add_options(OpenSSL::SSL::Options::NO_TLS_V1)
      when "1.2", ""
        ctx.remove_options(OpenSSL::SSL::Options::NO_TLS_V1_2)
        ctx.add_options(OpenSSL::SSL::Options::NO_TLS_V1_1 | OpenSSL::SSL::Options::NO_TLS_V1)
      when "1.3"
        ctx.add_options(OpenSSL::SSL::Options::NO_TLS_V1_2)
      else
        Log.warn { "Unrecognized @config value for tls_min_version: '#{@config.tls_min_version}'" }
      end
      ctx.certificate_chain = @config.tls_cert_path
      ctx.private_key = @config.tls_key_path.empty? ? @config.tls_cert_path : @config.tls_key_path
      ctx.ciphers = @config.tls_ciphers unless @config.tls_ciphers.empty?
      ctx.cipher_suites = @config.tls_ciphersuites unless @config.tls_ciphersuites.empty?
      if @config.tls_prefer_server_ciphers?
        ctx.add_options(OpenSSL::SSL::Options::CIPHER_SERVER_PREFERENCE)
      else
        ctx.remove_options(OpenSSL::SSL::Options::CIPHER_SERVER_PREFERENCE)
      end
      if @config.tls_ktls?
        {% if OpenSSL::SSL::Options.has_constant?(:ENABLE_KTLS) %}
          ctx.add_options(OpenSSL::SSL::Options::ENABLE_KTLS)
        {% end %}
      end
      reload_ssl_keylog(ctx)
    end

    private def reload_ssl_keylog(ctx)
      keylog_file = @config.tls_keylog_file
      keylog_file = ENV.fetch("SSLKEYLOGFILE", "") if keylog_file.empty?
      if keylog_file.empty?
        ctx.keylog_file = nil
      else
        ctx.keylog_file = keylog_file
        Log.info { "SSL keylog enabled, writing to #{keylog_file}" }
      end
    end

    private def setup_sni_callbacks
      setup_sni_callbacks_for(@amqp_tls_context, :amqp, "AMQP")
      setup_sni_callbacks_for(@mqtt_tls_context, :mqtt, "MQTT")
      setup_sni_callbacks_for(@http_tls_context, :http, "HTTP")
    end

    # The servername callback swaps in the SNI host's context, which carries
    # the certificate and mTLS settings. The TLS version comes from the
    # listener, and the listener's cipher settings are set when Config builds
    # the SNI contexts, so the listener's TLS settings apply to every SNI host.
    private def setup_sni_callbacks_for(ctx : OpenSSL::SSL::Context::Server?, protocol : Symbol, label : String) : Nil
      return unless ctx
      ctx.on_server_name do |hostname|
        if sni_host = @config.sni_manager.get_host(hostname)
          Log.debug { "SNI (#{label}): Using certificate for hostname '#{hostname}'" }
          sni_host.tls_context(protocol)
        else
          Log.debug { "SNI (#{label}): No specific certificate for '#{hostname}', using default" }
          nil
        end
      end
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
    rescue ex : Clustering::Coordinator::StaleLeadership
      raise ex # lost leadership, the runner stops serving
    rescue ex
      Log.error(exception: ex) { "Failed to load definitions from '#{path}'" }
      exit 1
    end
  end
end
