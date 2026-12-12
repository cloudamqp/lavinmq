require "systemd"
require "../filesystem"
require "./replication/client"
require "./coordinator"
require "./replication/server"
require "../runner"
require "../client_listeners"
require "../accept_loop"

# Shared broker and replication lifecycle for EtcdRunner and RaftRunner.
# The listener lives for the process. Each leadership term gets its own
# replication server, and each follower replicates from its current leader.
abstract class LavinMQ::Clustering::Runner < LavinMQ::Runner
  Log = LavinMQ::Log.for "clustering.runner"

  getter id : Int32

  abstract def coordinator : Coordinator

  @stopping = Atomic(Bool).new(false)
  @replication_client = Atomic(Replication::Client?).new(nil)
  @replicator = Atomic(Replication::Server?).new(nil)
  @replication_listener = Atomic(TCPServer?).new(nil)
  @accepting_followers = BoolChannel.new(false)
  @demotion_timeout = 60.seconds

  def initialize(@config : Config, @id : Int32, @client_listeners : ClientListeners)
    @advertised_uri = Runner.advertised_uri(@config)
    Log.info { "ID: #{@id.to_s(36)}" }
  end

  def bind : Nil
    server = TCPServer.new(@config.clustering_bind, @config.clustering_port)
    Log.info { "Bound replication to #{server.local_address}" }
    @replication_listener.set(server)
    return close_replication_listener if @stopping.get
    spawn(name: "Replication listener") { accept_followers(server) }
  end

  def shutdown(service : BrokerService) : Nil
    return if @stopping.swap(true)
    begin
      service.close
    ensure
      stop_coordination
      close_replicator
      close_replication_listener
    end
  end

  # Relinquish this node's role and let #run return.
  private abstract def stop_coordination : Nil

  # The startup watchdog starts counting only if leadership is lost.
  # A slow startup is safe while this node still leads.
  private def start_serving(service : BrokerService, leadership_lost : Channel(Nil)) : Replication::Server
    started = Channel(Nil).new
    spawn(watchdog(started, "Lost leadership while starting to serve, and the startup didn't stop, exiting",
      armed: leadership_lost), name: "Startup watchdog")
    run_hook(@config.clustering_on_leader_elected, "leader_elected")
    # The replication client has finished storing its checksums. The new
    # server restores them before the broker starts writing.
    replicator = Replication::Server.new(@config, coordinator, @id)
    @replicator.set(replicator)
    # The watcher signals loss before fencing. Check after publishing in
    # case it ran while the server was being constructed.
    replicator.fence if leadership_lost.closed?
    begin
      servers = service.start(replicator)
      # Followers authenticate before the broker can trust the PROXY
      # headers they forward. Give them a head start on client connections.
      @accepting_followers.set(true) unless @stopping.get
      servers.try { |s| @client_listeners.serve(*s) }
      service.finish_startup
    ensure
      started.close
    end
    replicator
  end

  # On involuntary loss, stop confirming writes before draining the broker.
  private def demote(service : BrokerService) : Nil
    @replicator.get.try &.fence
    stop_serving(service)
  end

  # A planned handover runs after the broker's last writes, while followers
  # are still connected. The next term can start the broker again.
  private def stop_serving(service : BrokerService, handover : Proc(Nil)? = nil) : Nil
    done = Channel(Nil).new
    spawn(watchdog(done, "Stopping the broker took longer than #{@demotion_timeout.total_seconds.to_i}s, exiting"),
      name: "Demotion watchdog")
    begin
      @client_listeners.hold
      service.stop_broker
      handover.try &.call
      close_replicator
    rescue ex
      Log.fatal(exception: ex) { "Failed to stop serving, exiting" }
      exit 3
    ensure
      done.close
    end
  end

  private def accept_followers(server : TCPServer) : Nil
    AcceptLoop.each(server, "Replication listener", @accepting_followers) do |socket|
      if replicator = @replicator.get
        replicator.accept(socket)
      else
        socket.close
      end
    end
  end

  private def close_replication_listener : Nil
    @replication_listener.swap(nil).try &.close
    @accepting_followers.set(true) # so its accept loop sees it closed
  end

  # Disconnects the followers and stores the checksums, after the broker's
  # last writes
  private def close_replicator : Nil
    @accepting_followers.set(false)
    @replicator.swap(nil).try &.close
  end

  # Start the timeout immediately for demotion, or when *armed* closes
  # for a startup that lost leadership.
  private def watchdog(done : Channel(Nil), message : String, armed : Channel? = nil) : Nil
    if armed
      select
      when done.receive?
        return
      when armed.receive?
      end
    end
    select
    when done.receive?
    when timeout(@demotion_timeout)
      Log.fatal { message }
      exit 3
    end
  end

  # Two nodes advertising the same replication address are the same node, even
  # if they advertise different client ports
  private def same_node?(a : String, b : String) : Bool
    a = URI.parse(a)
    b = URI.parse(b)
    a.hostname == b.hostname && (a.port || 5679) == (b.port || 5679)
  end

  private def handle_follow_errors(&)
    yield
  rescue ex : Error
    Log.fatal { ex.message }
    exit 36 # 36 for CF (Cluster Follower)
  rescue ex
    Log.fatal(exception: ex) { "Unhandled exception while following leader" }
    exit 36 # 36 for CF (Cluster Follower)
  end

  # Only followers have replication client metrics.
  def write_metrics(writer) : Nil
    @replication_client.get.try &.write_metrics(writer)
  end

  # Followers replicate from the advertised address and forward clients to
  # the ports in its query. Explicit ports take precedence for NAT and
  # container port mappings.
  def self.advertised_uri(config : Config) : String
    uri = URI.parse(config.clustering_advertised_uri_or_default)
    params = uri.query_params
    tls = config.tls_configured?
    {
      "amqp"  => config.amqp_port,
      "amqps" => tls ? config.amqps_port : 0,
      "mqtt"  => config.mqtt_port,
      "mqtts" => tls ? config.mqtts_port : 0,
      "http"  => config.http_port,
      "https" => tls ? config.https_port : 0,
    }.each do |protocol, port|
      params[protocol] = port.to_s if port > 0 && !params.has_key?(protocol)
    end
    uri.query_params = params
    uri.to_s
  end

  private def run_hook(command : String, event : String)
    return if command.empty?

    Log.info { "Executing #{event} hook in background: #{command}" }

    spawn name: "#{event} hook" do
      status = Process.run(command, shell: true, output: Process::Redirect::Inherit, error: Process::Redirect::Inherit)
      if status.success?
        Log.info { "#{event} hook completed successfully" }
      else
        Log.warn { "#{event} hook failed with exit code #{status.exit_code}" }
      end
    rescue ex
      Log.error(exception: ex) { "Failed to execute #{event} hook" }
    end
  end

  class Error < Exception; end
end
