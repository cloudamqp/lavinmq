require "../etcd"
require "./runner"
require "./etcd_coordinator"
require "./raft/storage"
require "wait_group"

# Leader election and ISR storage in an external etcd cluster.
class LavinMQ::Clustering::EtcdRunner < LavinMQ::Clustering::Runner
  getter coordinator : EtcdCoordinator

  # Granted by #run for each term, released on shutdown
  @lease = Atomic(Etcd::Lease?).new(nil)
  @releasing_lease = Atomic(Bool).new(false)
  # A node outside the ISR deliberately releases its lease before exiting.
  @stepping_down = Atomic(Bool).new(false)
  @stop_signal = Channel(Nil).new
  # The monitor may still be waiting for a leader or a secret when we win
  # the election. Serialize its changes to replication and client routing
  # with promotion and shutdown.
  @follow_lock = Mutex.new

  def self.new(config : Config, client_listeners : ClientListeners)
    etcd = Etcd.new(config.clustering_etcd_endpoints)
    new(config, etcd, EtcdCoordinator.new(etcd, config.clustering_etcd_prefix), client_listeners)
  end

  def initialize(config : Config, @etcd : Etcd, @coordinator : EtcdCoordinator, client_listeners : ClientListeners)
    super(config, EtcdRunner.clustering_id(config), client_listeners)
  end

  def bind : Nil
    super
    if server = @cluster_listener.get
      spawn(name: "Replication listener") { accept_followers(server) }
    end
  end

  # Follow the current leader while campaigning. After losing leadership,
  # stop the broker and start a fresh election with a new lease.
  def run(service : BrokerService) : Nil
    return if @stopping.get
    refuse_builtin_backend_state
    # Ensure the secret exists before campaigning. A follower that starts
    # watching after the first leader writes it could miss the change.
    @coordinator.password
    loop do
      lease = @etcd.lease_grant(ttl: @config.clustering_etcd_lease_ttl, id: @id)
      @lease.set(lease)
      # Shutdown may have already released the previous lease.
      if @releasing_lease.get
        release_lease
        return
      end

      # Once startup begins, lease loss triggers demotion. Before then it
      # must end the process, since etcd may still report a campaign win.
      startup_begun = BoolChannel.new(false)
      leadership_lost = Channel(Nil).new
      lease_watcher = WaitGroup.new
      lease_watcher.spawn(name: "Lease watcher") { watch_lease(lease, startup_begun, leadership_lost) }

      # A monitor can outlive its term while it waits on etcd. Give each
      # monitor its own signal to prevent it following after promotion.
      election_won = BoolChannel.new(false)
      spawn(name: "Follower monitor") { handle_follow_errors { follow_leader_changes(election_won) } }
      return lease_watcher.wait unless wait_until_in_sync(lease)
      return lease_watcher.wait if @stopping.get
      return lease_watcher.wait unless win_election

      stop_following(election_won)
      ensure_in_isr!
      # Shutdown may have started while waiting for the replication client
      # to close. In that case leave the current ISR intact.
      return lease_watcher.wait if @stopping.get

      startup_begun.set(true)
      lead(service, leadership_lost)
      run_hook(@config.clustering_on_leader_lost, "leader_lost")
      return if @stopping.get
      Log.warn { "Lost leadership, continuing as a follower" }
      demote_and_release_lease(service, lease)
    end
  rescue Etcd::LeaseAlreadyExists
    Log.fatal { "Cluster ID #{@id.to_s(36)} used by another node" }
    exit 3
  rescue Etcd::LeaseNotFound
    Log.fatal { "Lease not found, etcd may have been reset" }
    exit 3
  end

  # Losing the election key can fence replication before the lease expires.
  # In either case the next term needs a fresh lease.
  private def lead(service : BrokerService, leadership_lost : Channel(Nil)) : Nil
    replicator = start_serving(service, leadership_lost)
    select
    when leadership_lost.receive?
    when replicator.when_fenced.receive?
      Log.warn { "Not the leader anymore according to etcd, while the lease lives" }
    end
  rescue Coordinator::StaleLeadership
    # Replicated writes during startup fail as soon as leadership is lost.
  end

  # Revocation can block while etcd is unavailable. Drain the broker in
  # parallel, then wait before reusing this node's lease id.
  private def demote_and_release_lease(service : BrokerService, lease : Etcd::Lease) : Nil
    revoke = WaitGroup.new
    revoke.spawn(name: "Revoke lost lease") { lease.release rescue nil }
    demote(service)
    revoke.wait
  end

  # A lease can expire while following, serving or draining for shutdown.
  # Only a serving node can demote. During shutdown it must retain the
  # lease until its last writes have been replicated.
  private def watch_lease(lease : Etcd::Lease, startup_begun : BoolChannel, leadership_lost : Channel(Nil)) : Nil
    loop do
      lease.wait(1.hour) # blocks until the lease expires (raises Expired)
    end
  rescue ex : Etcd::Lease::Expired
    return if @stepping_down.get
    released = @releasing_lease.get # by #stop_coordination
    if startup_begun.value && (released || !@stopping.get)
      # Signal first so #start_serving can fence a later replicator.
      leadership_lost.close
      # Nothing more is confirmed, also while the broker starts or demotes
      @replicator.get.try &.fence unless released
      return
    end
    return if released
    # Either the campaign could still report a win, or the broker could
    # still be writing while it drains for shutdown.
    run_hook(@config.clustering_on_leader_lost, "leader_lost") if startup_begun.value
    Log.fatal { "Lease expired: #{ex.cause.try(&.message) || ex.message}" }
    exit 3
  end

  private def stop_coordination : Nil
    @stop_signal.close
    stop_following
    @releasing_lease.set(true)
    release_lease
  end

  private def release_lease : Nil
    @lease.swap(nil).try &.release
  rescue ex
    Log.warn(exception: ex) { "Failed to release lease while stopping, it will expire on its own" }
  end

  # The campaign waits on the current leader's key, so releasing our own
  # lease cannot interrupt it. Run it in a separate fiber so shutdown can
  # return once the lease watcher has finished.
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

    Log.info { "ISR: #{isr.to_a}" }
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

  # On promotion, retire the monitor before holding connections so it
  # cannot start forwarding again. Keep the client visible until it has
  # finished writing files, even if another fiber is already closing it.
  private def stop_following(election_won : BoolChannel? = nil) : Nil
    client = @follow_lock.synchronize do
      election_won.try &.set(true)
      @client_listeners.hold
      @replication_client.get
    end || return
    client.close
    @replication_client.compare_and_set(client, nil)
  end

  # Each election has its own follower monitor.
  private def follow_leader_changes(election_won : BoolChannel)
    @etcd.elect_listen("#{@config.clustering_etcd_prefix}/leader") do |uri|
      return if election_won.value || @stopping.get
      if client = @replication_client.get
        next if client.follows?(uri) # etcd may repeat the leader on reconnect
        stop_following
      end
      if uri.nil? # no leader yet
        Log.warn { "No leader available" }
        next
      end
      if same_node?(uri, @advertised_uri) # if this instance has become leader
        select
        when election_won.when_true.receive
          Log.debug { "Elected leader, don't replicate from self" }
          return
        when timeout(1.second)
          raise Error.new("Another node in the cluster is advertising the same URI")
        end
      end
      follow(uri, election_won) || return
    end
  end

  # Return false if the monitor was retired while waiting for the secret.
  private def follow(uri : String, election_won : BoolChannel) : Bool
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
      next if election_won.value || @stopping.get
      @client_listeners.forward(leader)
      # Creating the client takes over checksums.sha1 in the data directory.
      @replication_client.set(Replication::Client.new(@config, @id, secret))
    end
    return false unless client
    spawn client.follow(leader), name: "Replication client #{uri}"
    SystemD.notify_ready
    true
  end

  # A lagging candidate can leave the ISR while queued in etcd. Check
  # again after winning, before followers can sync from stale files and
  # lose confirmed messages. On restart we wait to rejoin the ISR.
  private def ensure_in_isr! : Nil
    isr = @coordinator.isr
    return if isr.nil? # no ISR recorded yet (fresh cluster)
    return if isr.includes?(@id)
    Log.fatal { "Won the leader election but is not in the in-sync replica set (ISR: #{isr.to_a}), stepping down" }
    # Release the election key immediately so an in-sync node can win.
    @stepping_down.set(true)
    begin
      @lease.get.try &.release
    rescue ex
      Log.warn(exception: ex) { "Failed to release lease while stepping down, it will expire on its own" }
    end
    exit 3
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
    path = File.join(config.data_dir, ".clustering_id")
    raw = File.read(path).strip
    raw.to_i?(36) || abort "Error: #{path} doesn't hold a clustering id (#{raw.inspect}). Restore it, or delete it to " \
                           "start the node with a new id"
  rescue File::NotFoundError
    nil
  end

  # Refuses state from the builtin backend that would be out of date: its own
  # log, whose ISR would be stale if the cluster moved back to the builtin
  # backend, and etcd's ISR from before a migration, see MIGRATED_ETCD_ISR
  private def refuse_builtin_backend_state : Nil
    storage = Raft::Storage.new(@config.data_dir)
    if state = storage.load
      if state.snapshot_index > 0 || !state.entries.empty?
        abort "Error: #{storage.path} has the builtin clustering backend's log, from when this node ran with it. " \
              "If the cluster moved back to the builtin backend, that log's ISR would be out of date, so the etcd " \
              "backend doesn't use this data dir. Delete #{storage.path} to use it with the etcd backend, " \
              "see \"Migrating from etcd to the builtin backend\" in docs/clustering.md"
      end
    end
    if @coordinator.migrated?
      abort "Error: The cluster has moved to the builtin clustering backend, so the etcd backend's ISR " \
            "(#{@config.clustering_etcd_prefix}/isr) is out of date and the etcd backend doesn't start. To move back " \
            "to etcd, see \"Migrating from etcd to the builtin backend\" in docs/clustering.md"
    end
  rescue ex : Raft::Storage::CorruptError
    abort "Error: #{ex.message}, it's the builtin clustering backend's state. Delete it to use the data dir with the " \
          "etcd backend, see \"Migrating from etcd to the builtin backend\" in docs/clustering.md"
  end
end
