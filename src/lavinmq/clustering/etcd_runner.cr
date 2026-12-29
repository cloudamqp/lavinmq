require "../etcd"
require "./runner"
require "./etcd_coordinator"
require "wait_group"

# Leader election and ISR storage in an external etcd cluster.
class LavinMQ::Clustering::EtcdRunner < LavinMQ::Clustering::Runner
  getter coordinator : EtcdCoordinator

  # Granted by #run, released on shutdown
  @lease = Atomic(Etcd::Lease?).new(nil)
  @releasing_lease = Atomic(Bool).new(false)
  # Set before an explicit step-down release so #watch_lease does not exit twice.
  @stepping_down = Atomic(Bool).new(false)
  @election_won = BoolChannel.new(false)
  # Serialize monitor updates with promotion and shutdown.
  @follow_lock = Mutex.new

  def self.new(config : Config)
    etcd = Etcd.new(config.clustering_etcd_endpoints)
    new(config, etcd, EtcdCoordinator.new(etcd, config.clustering_etcd_prefix))
  end

  def initialize(config : Config, @etcd : Etcd, @coordinator : EtcdCoordinator)
    super(config, EtcdRunner.clustering_id(config))
  end

  def bind : Nil
    super
    if server = @cluster_listener.get
      spawn(name: "Replication listener") { accept_followers(server) }
    end
  end

  # Follow the current leader while campaigning, then serve until shutdown.
  # Exit on lease or leadership loss so a supervisor restarts the process.
  def run(service : BrokerService) : Nil
    return if @stopping.get
    refuse_builtin_backend_state
    # Ensure the secret exists before campaigning. A follower that starts
    # watching after the first leader writes it could miss the change.
    @coordinator.password
    lease = @etcd.lease_grant(ttl: @config.clustering_etcd_lease_ttl, id: @id)
    @lease.set(lease)
    if @releasing_lease.get
      release_lease
      return
    end

    leadership_lost = Channel(Nil).new
    lease_watcher = WaitGroup.new
    lease_watcher.spawn(name: "Lease watcher") { watch_lease(lease, leadership_lost) }
    spawn(name: "Follower monitor") { handle_follow_errors { follow_leader_changes(service) } }
    return lease_watcher.wait unless wait_until_in_sync(lease)
    return lease_watcher.wait if @stopping.get || !win_election

    @election_won.set(true) # retires the follower monitor
    stop_following(service)
    ensure_in_isr!
    return lease_watcher.wait if @stopping.get

    lead(service, leadership_lost)
    lease_watcher.wait
  rescue Etcd::LeaseAlreadyExists
    Log.fatal { "Cluster ID #{@id.to_s(36)} used by another node" }
    exit 3
  rescue Etcd::LeaseNotFound
    Log.fatal { "Lease not found, etcd may have been reset" }
    exit 3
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

  private def lead(service : BrokerService, leadership_lost : Channel(Nil)) : Nil
    replicator = start_serving(service, leadership_lost)
    select
    when leadership_lost.receive?
    when replicator.when_fenced.receive?
      lose_leadership("Not the leader anymore according to etcd, exiting") unless @stopping.get
    when @stop_signal.receive?
    end
  rescue ex : Coordinator::StaleLeadership
    lose_leadership("Lost leadership while starting to serve, exiting: #{ex.message}") unless @stopping.get
  end

  private def lose_leadership(message : String) : NoReturn
    @replicator.get.try &.stop_confirming
    run_leader_lost_hook
    @stepping_down.set(true)
    release_lease_before_exit
    Log.fatal { message }
    exit 3
  end

  # During shutdown keep the lease until final broker writes replicate.
  private def watch_lease(lease : Etcd::Lease, leadership_lost : Channel(Nil)) : Nil
    loop do
      lease.wait(1.hour) # blocks until the lease expires (raises Expired)
    end
  rescue ex : Etcd::Lease::Expired
    return if @stepping_down.get || @releasing_lease.get
    leadership_lost.close
    @replicator.get.try &.stop_confirming
    run_leader_lost_hook
    Log.fatal { "Lease expired: #{ex.cause.try(&.message) || ex.message}" }
    exit 3
  end

  private def stop_coordination(service : BrokerService) : Nil
    @stop_signal.close
    @election_won.set(true)
    stop_following(service)
    @releasing_lease.set(true)
    release_lease
    # Stopping loses leadership too
    run_leader_lost_hook
  end

  private def release_lease(while_doing = "stopping") : Nil
    @lease.swap(nil).try &.release
  rescue ex
    Log.warn(exception: ex) { "Failed to release lease while #{while_doing}, it will expire on its own" }
  end

  # Lets another node win at once. If etcd doesn't answer, the lease expires on its own.
  private def release_lease_before_exit : Nil
    released = Channel(Nil).new
    spawn(name: "Lease release") do
      release_lease("stepping down")
      released.close
    end
    select
    when released.receive?
    when timeout(1.second)
      Log.warn { "etcd didn't answer the lease release, exiting anyway" }
    end
  end

  # Releasing our lease can't interrupt a campaign waiting on another leader's
  # key. Run it separately so it can't block shutdown.
  private def win_election : Bool
    result = Channel(Exception?).new(1)
    spawn(name: "Leader campaign") do
      @coordinator.campaign(@advertised_uri, @id)
      result.send nil
    rescue ex
      result.send ex
    end
    select
    when ex = result.receive
      raise ex if ex
      true
    when @stop_signal.receive?
      false
    end
  end

  # Only an in-sync replica can campaign. A fresh cluster has no ISR yet.
  private def wait_until_in_sync(lease : Etcd::Lease) : Bool
    return false if @stopping.get
    isr = @coordinator.isr
    return true if isr.nil? || isr.includes?(@id)

    Log.info { "ISR: #{isr.join(", ", &.to_s(36))}" }
    Log.info { "Not in sync, waiting for a leader" }
    in_sync = Channel(Nil).new
    spawn(name: "ISR watcher") do
      @coordinator.watch_isr do |members|
        next unless members.try &.includes?(@id)
        in_sync.close
        break
      end
    end
    select
    when lease.expired.receive?
      false
    when in_sync.receive?
      Log.info { "In sync with leader" }
      true
    end
  end

  # Set @election_won first to retire the monitor, unless it's the caller, so
  # it can't forward held connections again. Keep the client visible until its
  # final file writes finish.
  private def stop_following(service : BrokerService) : Nil
    client = @follow_lock.synchronize do
      service.hold
      @replication_client.get
    end || return
    client.close
    @replication_client.compare_and_set(client, nil)
  end

  private def follow_leader_changes(service : BrokerService)
    @etcd.elect_listen("#{@config.clustering_etcd_prefix}/leader") do |uri|
      return if @election_won.value || @stopping.get
      if client = @replication_client.get
        next if client.follows?(uri) # etcd may repeat the leader on reconnect
        stop_following(service)
      end
      if uri.nil? # no leader yet
        Log.warn { "No leader available" }
        next
      end
      if same_node?(uri, @advertised_uri) # if this instance has become leader
        select
        when @election_won.when_true.receive
          Log.debug { "Elected leader, don't replicate from self" }
          return
        when timeout(1.second)
          raise Error.new("Another node in the cluster is advertising the same URI")
        end
      end
      follow(service, uri) || return
    end
  end

  # Return false if promotion or shutdown began while waiting for the secret.
  private def follow(service : BrokerService, uri : String) : Bool
    Log.info { "Leader: #{uri}" }
    key = "#{@config.clustering_etcd_prefix}/clustering_secret"
    secret = @etcd.get(key)
    until secret
      Log.debug { "Clustering secret is missing, watching for it" }
      @etcd.watch(key) do |value|
        secret = value
        break
      end
    end
    leader = Replication::Client::Leader.parse(URI.parse(uri))
    client = @follow_lock.synchronize do
      next if @election_won.value || @stopping.get
      # Creating the client takes over checksums.sha1 in the data directory.
      spawn_replication_client(service, leader, secret)
    end
    return false unless client
    SystemD.notify_ready
    true
  end

  # A queued candidate can leave the ISR. Recheck after election to avoid
  # serving stale files and losing confirmed messages.
  private def ensure_in_isr! : Nil
    isr = @coordinator.isr
    return if isr.nil? || isr.includes?(@id)
    Log.fatal { "Won the leader election but is not in the in-sync replica set (ISR: #{isr.to_a}), stepping down" }
    # Release the election key immediately so an in-sync node can win.
    @stepping_down.set(true)
    release_lease_before_exit
    exit 3
  end

  # The id in .clustering_id, generated if there's none
  protected def self.clustering_id(config : Config) : Int32
    path = File.join(config.data_dir, ".clustering_id")
    begin
      raw = File.read(path).strip
      raw.to_i?(36) || abort "Error: #{path} doesn't hold a clustering id (#{raw.inspect}). Restore it, or delete it to " \
                             "start the node with a new id"
    rescue File::NotFoundError
      id = rand(Int32::MAX)
      FileSystem.mkdir_p config.data_dir
      FileSystem.replace(path, &.print(id.to_s(36)))
      Log.info { "Generated new clustering ID" }
      id
    end
  end

  # Reject leftover builtin backend state so a stale Raft log can't be reused later.
  private def refuse_builtin_backend_state : Nil
    path = File.join(@config.data_dir, ".raft_state")
    return unless File.exists?(path)
    abort "Error: #{path} exists from the builtin clustering backend. Delete it before starting with the etcd " \
          "backend, see \"Migrating from etcd to the builtin backend\" in docs/clustering.md"
  end
end
