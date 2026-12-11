require "systemd"
require "../filesystem"
require "./replication/client"
require "./coordinator"
require "./replication/server"
require "./election"
require "../latest_value"
require "../runner"
require "../client_listeners"

# Elects the leader and makes the other nodes follow it. The leader election
# and ISR storage are done by an etcd cluster (EtcdRunner) or by the nodes
# themselves with Raft (RaftRunner), chosen by `[clustering] backend`.
abstract class LavinMQ::Clustering::Runner < LavinMQ::Runner
  Log = LavinMQ::Log.for "clustering.runner"

  def self.create(config : Config, clients : ClientListeners) : Runner
    Log.info { "Clustering backend: #{config.clustering_backend_name}" }
    case config.clustering_backend
    in .etcd?    then EtcdRunner.new(config, clients)
    in .builtin? then RaftRunner.new(config, clients)
    end
  end

  getter id : Int32

  @repli_client = Atomic(Replication::Client?).new(nil)
  # Serializes changes of the replication client, and of where client
  # connections are forwarded. Once elected or stopped, the follower monitor
  # makes no replication client.
  @follow_lock = Mutex.new
  # What #run starts once this node leads, closed by #shutdown
  @service = Atomic(BrokerService?).new(nil)
  # Set by #shutdown and #stop from the shutdown fiber, read by #run's and
  # the HTTP API's fibers
  @stopping = Atomic(Bool).new(false)
  # Closed by #stop, ends #role_loop
  @stop_signal = Channel(Nil).new

  # How long stopping to serve, or a startup that lost leadership, may take
  # before the process exits instead, so a node that isn't the leader anymore
  # never keeps serving
  property demotion_timeout : Time::Span = 60.seconds

  # *id*: this node's unique id, for tracking the ISR. The etcd backend keeps
  # it in .clustering_id, see .clustering_id, the builtin backend in its raft
  # state, see RaftRunner. *clients* is where client connections go while
  # this node doesn't serve them: forwarded to the leader, or held.
  def initialize(@config : Config, @id : Int32, @clients : ClientListeners)
    @advertised_uri = Runner.advertised_uri(@config)
    Log.info { "ID: #{@id.to_s(36)}" }
  end

  abstract def coordinator : Coordinator

  # The replication server of the term this node leads, from #run's fiber
  # until it's closed, see #close_replicator
  @replicator = Atomic(Replication::Server?).new(nil)

  # The replication server for a term this node leads, which #run starts the
  # service with. See #close_replicator.
  private def new_replicator : Replication::Server
    Replication::Server.new(@config, coordinator, @id).tap { |r| @replicator.set(r) }
  end

  # Makes this term's replication server and starts *service* with it, see
  # #run. Accepts followers before clients, so that the leader trusts the
  # PROXY headers of the connections they forward as soon as possible. Exits
  # if *lost* fires and the startup doesn't stop. The replication server is
  # fenced from the start if *lost* fired before it was stored, as nothing
  # fenced it then.
  private def start_serving(lost : Channel, service : BrokerService) : Replication::Server
    started = Channel(Nil).new
    spawn(watchdog(started, "Lost leadership while starting to serve, and the startup didn't stop, exiting",
      armed: lost), name: "Startup watchdog")
    execute_shell_command(@config.clustering_on_leader_elected, "leader_elected")
    # Once the replication client stored the checksums it restores
    replicator = new_replicator
    select
    when lost.receive? then replicator.fence
    else
    end
    begin
      servers = service.start(replicator)
      @accepting_followers.set(true) unless @stopping.get
      servers.try { |s| @clients.serve(*s) }
      service.finish_startup
    ensure
      started.close
    end
    replicator
  end

  # Bound once, followers connect to it whenever this node leads
  @replication_listener = Atomic(TCPServer?).new(nil)
  # Open while this node leads and its broker has started, followers wait in
  # the listen backlog until then
  @accepting_followers = BoolChannel.new(false)

  # Binds the replication listener, unless #run did already
  def bind : Nil
    return if @replication_listener.get
    server = TCPServer.new(@config.clustering_bind, @config.clustering_port)
    unless @replication_listener.compare_and_set(nil, server)[1]
      server.close
      return
    end
    Log.info { "Bound replication to #{server.local_address}" }
    spawn(name: "Replication listener") { accept_followers(server) }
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

  # The URI this node campaigns with, which followers read to find the leader:
  # its replication address, and in the query the client ports it listens on,
  # so followers forward to them even when their own ports differ. Ports given
  # in the configured advertised_uri's query win, for when the leader is reached
  # through other ports than it binds (NAT, container port mappings).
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

  def shutdown : Nil
    @stopping.set(true)
    begin
      @service.get.try &.close
    ensure
      stop
      close_replicator
      close_replication_listener
    end
  end

  # Gives up the node's role, so #run returns, see #shutdown
  private abstract def stop

  # Exits unless *done* is closed within the demotion timeout, counted from
  # when *armed* fires, or right away without it: a node that isn't the
  # leader anymore must never keep serving.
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

  # Stops the service once leadership was lost, without exiting: this node
  # then follows the new leader, and the service starts again the next time
  # it's elected
  private def demote : Nil
    # Nothing more is confirmed. Closed once the broker is, it writes files
    # until then.
    @replicator.get.try &.fence
    stop_serving { }
  end

  # Stops the service, and yields while the followers are still connected,
  # e.g. to hand over leadership, before disconnecting them. Exits if that
  # fails or hangs.
  private def stop_serving(&) : Nil
    done = Channel(Nil).new
    spawn(watchdog(done, "Stopping to serve took longer than #{@demotion_timeout.total_seconds.to_i}s, exiting"),
      name: "Demotion watchdog")
    begin
      # New connections wait from now on, not handed to the closing broker
      @clients.hold
      @service.get.try &.stop
      yield
      close_replicator
    rescue ex
      Log.fatal(exception: ex) { "Failed to stop serving, exiting" }
      exit 3
    ensure
      done.close
    end
  end

  # Acts on each role the election gives this node, the newest one, until
  # stopped: the only fiber that starts or stops the service and follows a
  # leader, so they happen in order.
  private def role_loop(roles : LatestValue(Election::Role), service : BrokerService) : Nil
    changed = roles.subscribe
    until @stopping.get
      case role = roles.get
      in Election::Lead
        next if lead(role, roles, service)
      in Election::Follow
        follow_leader { follow(role) }
      in Election::NoLeader
        Log.warn { "No leader available" } if @repli_client.get
        stop_following
      end
      select
      when changed.receive?
      when @stop_signal.receive?
      end
    end
  ensure
    roles.unsubscribe(changed) if changed
    stop_following
  end

  # Serves until *role*'s term ends, leadership is handed over or this node
  # stops. True if it's to serve again in the same term, as a handover
  # didn't happen.
  private def lead(role : Election::Lead, roles : LatestValue(Election::Role), service : BrokerService) : Bool
    lost = Channel(Nil).new
    ended = Channel(Nil).new
    watched = Channel(Nil).new
    spawn(name: "Leadership watcher") do
      watch_leadership(role, roles, lost, ended)
    ensure
      watched.close
    end
    transfer = begin
      stop_following
      leading(role.term)
      start_serving(lost, service)
      serve_until_lost(lost)
    rescue Coordinator::StaleLeadership
      # Lost while starting to serve, replicated writes during startup fail
      # with it, also when a fenced replicator or the Persister raises it
      nil
    ensure
      ended.close
      watched.receive? # so it can't fence the next term's replicator
    end
    return false if @stopping.get
    step_down_as_leader(role, roles, transfer)
  end

  # Fences the replicator once the role isn't *role* anymore, right away,
  # also while the broker starts or stops: nothing more is confirmed. Closes
  # *lost* first, as a replicator stored after the fence checks it.
  private def watch_leadership(role, roles, lost : Channel(Nil), ended : Channel(Nil)) : Nil
    changed = roles.subscribe
    while roles.get == role
      select
      when changed.receive?
      when ended.receive?
        return
      end
    end
    lost.close
    @replicator.get.try &.fence
  ensure
    roles.unsubscribe(changed) if changed
  end

  # Before this node starts to serve in *term*
  private def leading(term : Int64) : Nil
  end

  # Returns once *lost* or stopped, or with a requested transfer
  private def serve_until_lost(lost : Channel(Nil)) : ClusterAdmin::Transfer?
    select
    when lost.receive?
    when @stop_signal.receive?
    end
    nil
  end

  # Gives leadership to another node, while the followers are still connected
  private def hand_over_leadership : Nil
  end

  # Stops serving. True if leadership wasn't handed over, so this node serves
  # again in the same term.
  private def step_down_as_leader(role : Election::Lead, roles, transfer : ClusterAdmin::Transfer?) : Bool
    Log.warn { transfer ? "Stepping down, handing over leadership to #{transfer.address}" : "Lost leadership, continuing as a follower" }
    execute_shell_command(@config.clustering_on_leader_lost, "leader_lost")
    if transfer
      # Once the clients are disconnected, and the followers have acked
      # everything and are still connected, so the target is still in the ISR
      stop_serving { hand_over_leadership }
      if roles.get == role
        Log.warn { "Leadership wasn't handed over to #{transfer.address}, serving again" }
        return true
      end
    else
      demote
    end
    false
  end

  # Replicates from the leader of *role*, and forwards client connections
  # to it
  private def follow(role : Election::Follow) : Nil
    uri = role.uri
    if client = @repli_client.get
      return if client.follows?(uri)
      stop_following
    end
    raise Error.new("Another node in the cluster is advertising the same URI") if same_node?(uri, @advertised_uri)
    @clients.forward(Replication::Client::Leader.parse(URI.parse(uri)))
    client = replication_client
    @repli_client.set(client)
    Log.info { "Leader: #{uri}" }
    spawn client.follow(uri), name: "Replication client #{uri}"
    SystemD.notify_ready
  end

  private def replication_client : Replication::Client
    Replication::Client.new(@config, @id, coordinator.password)
  end

  # Two nodes advertising the same replication address are the same node, even
  # if they advertise different client ports
  private def same_node?(a : String, b : String) : Bool
    a = URI.parse(a)
    b = URI.parse(b)
    a.hostname == b.hostname && (a.port || 5679) == (b.port || 5679)
  end

  # The id in .clustering_id, generated if there's none
  protected def self.clustering_id(config : Config) : Int32
    stored_clustering_id(config) || begin
      id = rand(Int32::MAX)
      FileSystem.mkdir_p config.data_dir
      FileSystem.replace(File.join(config.data_dir, ".clustering_id"), &.print(id.to_s(36)))
      Log.info { "Generated new clustering ID" }
      id
    end
  end

  # The id in .clustering_id, nil if there's none
  protected def self.stored_clustering_id(config : Config) : Int32?
    File.read(File.join(config.data_dir, ".clustering_id")).to_i(36)
  rescue File::NotFoundError
    nil
  end

  # Runs a follower monitor, which replicates from the leader until this node
  # becomes the leader itself
  private def follow_leader(&)
    yield
  rescue ex : Error
    Log.fatal { ex.message }
    exit 36 # 36 for CF (Cluster Follower)
  rescue ex
    Log.fatal(exception: ex) { "Unhandled exception while following leader" }
    exit 36 # 36 for CF (Cluster Follower)
  end

  # Client connections wait until there's a leader to forward them to again.
  # The replication client stays visible to a promotion until it's closed, as
  # that waits for it to stop writing files.
  private def stop_following : Nil
    client = @follow_lock.synchronize do
      @clients.hold
      @repli_client.get
    end || return
    client.close
    @repli_client.compare_and_set(client, nil)
  end

  # The replication client's while following
  def write_metrics(writer) : Nil
    @repli_client.get.try &.write_metrics(writer)
  end

  private def execute_shell_command(command : String, event : String)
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

require "./etcd_runner"
require "./raft_runner"
