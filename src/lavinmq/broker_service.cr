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
require "../stdlib/openssl_keylog"
require "../stdlib/openssl_on_server_name"

module LavinMQ
  # Owns the client, control and metrics listeners for the life of the
  # process. The broker and its protocol servers run only while serving.
  class BrokerService
    Log = LavinMQ::Log.for "launcher"

    getter server : LavinMQ::Server?
    @amqp_server : LavinMQ::AMQP::Server?
    @mqtt_server : LavinMQ::MQTT::Server?
    @http_server : LavinMQ::HTTP::Server?
    # Shutdown must wait for startup to finish. Closing the broker while
    # loading definitions, for example, would make the import fail.
    @lock = Mutex.new
    @closed = false
    # The broker's API while this node serves, the runner's view of the
    # cluster otherwise
    @control_socket : HTTP::ControlSocket
    @metrics_server : HTTP::MetricsServer?
    @amqp_tls_context : OpenSSL::SSL::Context::Server?
    @mqtt_tls_context : OpenSSL::SSL::Context::Server?
    @http_tls_context : OpenSSL::SSL::Context::Server?

    # *runner* is for the HTTP API and the metrics.
    def initialize(@config : Config, @runner : Runner, @client_listeners = ClientListeners.new(config))
      @control_socket = HTTP::ControlSocket.new(@config.control_unix_path, @runner)
      @metrics_server = HTTP::MetricsServer.new(@runner) unless @config.metrics_http_port == -1
      if @config.tls_configured?
        begin
          @amqp_tls_context, @mqtt_tls_context, @http_tls_context = create_tls_contexts
        rescue e : OpenSSL::Error
          Log.error { "Failed to initiate the OpenSSL context: #{e.message}" }
          exit 1
        end
        warn_if_ktls_unavailable if @config.tls_ktls?
      end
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

    def forward(leader : Clustering::Replication::Client::Leader) : Nil
      @client_listeners.forward(leader)
    end

    def hold : Nil
      @client_listeners.hold
    end

    def trust(leader : Clustering::Replication::Client::Leader, trusted : Bool) : Nil
      @client_listeners.trust(leader, trusted)
    end

    # Standalone brokers have no replicator. Yields right before routing
    # client connections to the newly started protocol servers.
    def start(replicator : Clustering::Replication::Replicator?) : Nil
      start(replicator) { }
    end

    def start(replicator : Clustering::Replication::Replicator?, & : ->) : Nil
      @lock.synchronize do
        return if @closed
        started_at = Time.instant
        @control_socket.starting
        @server = server = new_server(replicator)
        load_definitions(server)
        server.start_log_exchange
        @amqp_server = amqp_server = LavinMQ::AMQP::Server.new(server, @config)
        @mqtt_server = mqtt_server = LavinMQ::MQTT::Server.new(server, @config)
        @http_server = http_server = LavinMQ::HTTP::Server.new(server, amqp_server, mqtt_server, @runner,
          @control_socket.path)
        yield
        @client_listeners.serve(amqp_server, mqtt_server, http_server)
        # If it couldn't be bound when the process started, e.g. while another
        # node on this machine had it
        @control_socket.bind
        @control_socket.api = http_server.handler
        @metrics_server.try &.broker = server
        SystemD.notify_ready
        Fiber.yield
        Log.info { "Finished startup in #{(Time.instant - started_at).total_seconds}s" }
      end
    end

    # On demotion, stop the broker before saving replication checksums. Keep
    # listeners bound for forwarding or re-election.
    def stop_broker : Nil
      @lock.synchronize do
        return if @closed
        # Scrapes would get the closed broker's metrics until it's done
        @metrics_server.try &.broker = nil
        close_servers
        @http_server = nil
        @amqp_server = nil
        @mqtt_server = nil
        @server = nil
      end
    end

    # Permanently close the listeners and prevent any further startup.
    def close : Nil
      contexts = @lock.synchronize do
        return if @closed
        @closed = true
        @client_listeners.close
        close_servers rescue nil
        @control_socket.close
        @metrics_server.try &.close rescue nil
        {@amqp_tls_context, @mqtt_tls_context, @http_tls_context}
      end
      contexts.each &.try &.close_keylog
      @config.sni_manager.close_keylogs
    end

    # Propagate broker close failures. It may still be writing to disk.
    private def close_servers : Nil
      @control_socket.api = nil
      @http_server.try &.close rescue nil
      @amqp_server.try &.close rescue nil
      @mqtt_server.try &.close rescue nil
      @server.try &.close
    end

    # If construction fails on a replicated write, we have no server
    # reference to close during demotion. Exit to release the open files.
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
      @lock.synchronize { @server.try &.authenticator.reload(@config) }
    rescue ex
      Log.error(exception: ex) { "Could not apply authentication changes on reload, a restart is required: #{ex.message}" }
    end

    private def create_tls_contexts
      amqp = create_tls_context(:amqp, "AMQP")
      mqtt = create_tls_context(:mqtt, "MQTT")
      http = create_tls_context(:http, "HTTP")
      {amqp, mqtt, http}
    rescue ex
      amqp.try &.close_keylog
      mqtt.try &.close_keylog
      http.try &.close_keylog
      raise ex
    end

    private def create_tls_context(protocol : Symbol, label : String) : OpenSSL::SSL::Context::Server
      ctx = OpenSSL::SSL::Context::Server.new
      configure_tls_context(ctx)
      setup_sni_callback(ctx, protocol, label)
      ctx
    rescue ex
      ctx.try &.close_keylog
      raise ex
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
      return unless @amqp_tls_context
      # Build new contexts rather than changing the ones in use, as handshakes
      # on the Forward thread read them meanwhile
      amqp, mqtt, http = create_tls_contexts
      to_close = @lock.synchronize do
        next {amqp, mqtt, http} if @closed
        prev = {@amqp_tls_context, @mqtt_tls_context, @http_tls_context}
        @amqp_tls_context, @mqtt_tls_context, @http_tls_context = amqp, mqtt, http
        @client_listeners.reload_tls(amqp, mqtt, http)
        prev
      end
      to_close.each &.try &.close_keylog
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
      configure_ssl_keylog(ctx)
    end

    private def configure_ssl_keylog(ctx)
      keylog_file = @config.tls_keylog_file
      keylog_file = ENV.fetch("SSLKEYLOGFILE", "") if keylog_file.empty?
      unless keylog_file.empty?
        ctx.keylog_file = keylog_file
        Log.info { "SSL keylog enabled, writing to #{keylog_file}" }
      end
    end

    # SNI selects the certificate and mTLS settings. All hosts inherit the
    # listener's TLS version and cipher settings.
    private def setup_sni_callback(ctx : OpenSSL::SSL::Context::Server, protocol : Symbol, label : String) : Nil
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

    private def load_definitions(server)
      path = @config.load_definitions
      return if path.empty?
      GlobalDefinitions.import_from_file(path, server)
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
