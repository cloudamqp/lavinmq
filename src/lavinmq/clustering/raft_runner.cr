require "./runner"
require "./cluster_admin"
require "./coordinator"
require "./raft/node"
require "./raft/transport"
require "./election"
require "../latest_value"
require "../etcd"
require "../../stdlib/channel"

# Leader election and ISR storage by the nodes themselves, with Raft.
class LavinMQ::Clustering::RaftRunner < LavinMQ::Clustering::Runner
  getter node : Raft::Node

  include ClusterAdmin
  include Coordinator

  @step_down_requested = Channel(Transfer).new(1)
  # Closed by #stop, ends #role_loop
  @stop_signal = Channel(Nil).new
  @transfer_target : Int32? = nil
  @transfer_lock = Mutex.new
  # Set once, by the first #stop
  @stopped = Atomic(Bool).new(false)
  # Whether this node took its broker data over from the etcd backend, so it
  # retires the etcd backend's ISR once it leads, see #retire_etcd_isr
  @retire_etcd_isr = Atomic(Bool).new(false)

  def initialize(config : Config, clients : ClientListeners)
    FileSystem.mkdir_p config.data_dir
    storage = Raft::Storage.new(config.data_dir)
    state = storage.load_or_create
    has_data = Clustering.broker_data?(config.data_dir)
    # Its raft state has its id from the first start, but no log until the
    # cluster has a first leader
    no_log = state.snapshot_index == 0 && state.entries.empty?
    etcd_id = EtcdRunner.stored_clustering_id(config) if has_data && no_log
    super(config, state.node_id, clients)
    @retire_etcd_isr.set(true) if etcd_id
    @node = Raft::Node.new(storage, @config.clustering_coordination_address, @advertised_uri,
      @config.clustering_seed_addresses,
      @config.clustering_election_timeout.milliseconds, @config.clustering_heartbeat_interval.milliseconds,
      has_data: has_data, etcd_id: etcd_id, etcd_isr: -> { self.class.etcd_isr(config) })
    # The replication server of a term this node leads disconnects it
    @node.on_member_removed { |id| @replicator.get.try &.drop_follower(id) }
  end

  # The ISR of the etcd backend, by the clustering ids the nodes had there
  # (in .clustering_id), read when several seeds have broker data but no
  # raft log, as after a migration. It tells whose data is current, see
  # Raft::Core#etcd_isr=. Empty if there's none, nil while etcd doesn't
  # answer.
  protected def self.etcd_isr(config : Config) : Set(Int32)?
    key = "#{config.clustering_etcd_prefix}/isr"
    raw = Etcd.new(config.clustering_etcd_endpoints).get_once(key) || return Set(Int32).new
    Log.info { "The etcd backend's ISR: #{raw}" }
    raw.split(',').compact_map(&.to_i?(36)).to_set
  rescue ex : Etcd::Error
    Log.warn { "Can't read the etcd backend's ISR: #{ex.message}" }
    nil
  rescue ex : ArgumentError # invalid etcd_endpoints, won't get better
    Log.warn { "Can't read the etcd backend's ISR: #{ex.message}" }
    Set(Int32).new
  end

  # Checks that `target` (a clustering id or coordination address, or without one any
  # in-sync voter, preferably caught up) can take over right now, see
  # Raft::Core#transfer_check, or the leader would stop serving for a
  # handover that can't happen. Returns the accepted transfer, or why not. An
  # accepted transfer is claimed here, so a concurrent request is refused
  # instead of overriding it, and #step_down has to follow.
  def request_transfer(target : String? = nil) : Transfer | String
    @transfer_lock.synchronize do
      return "A leadership transfer is already in progress" if @transfer_target
      plan = check_transfer(target)
      @transfer_target = plan.target if plan.is_a?(Transfer)
      plan
    end
  end

  private def check_transfer(target : String?) : Transfer | String
    return "This node is not the leader" if @stopping.get
    status = @node.status || return "The raft node didn't answer in time, try again"
    if target
      id = status.resolve(target) || return "#{target} is not a member"
    end
    case check = @node.transfer_check(id)
    in Raft::Node::TransferCandidate
      Transfer.new(check.target, status.address_of(check.target) || check.target.to_s(36), check.term)
    in Raft::TransferRefusal
      check.message(target)
    end
  end

  # Gracefully step down in favour of `target`: stop serving, hand over
  # leadership and continue as a follower, see #run. Returns right away, the
  # transfer was already claimed by #request_transfer.
  def step_down(target : Transfer) : Nil
    # Accepted in a term this node has lost since, it must neither be done
    # nor take the place of a later one
    return if stale?(target)
    unless @step_down_requested.try_send?(target)
      Log.warn { "A step down is already pending, not handing over to #{target.address}" }
      # Don't leave the claim behind, or no later transfer could be requested
      @transfer_lock.synchronize { @transfer_target = nil if @transfer_target == target.target }
    end
  end

  # Follows the leader, and starts *service* whenever this node becomes the
  # leader. When it stops being the leader (leadership lost, or handed over)
  # the service is stopped and this node follows again, all in this process:
  # the raft node keeps running, so a node that hands over leadership still
  # counts for the new leader's quorum. Returns once the node is stopped.
  def run(service : BrokerService) : Nil
    return if @stopping.get # #shutdown closed the ports
    @service.set(service)
    bind
    start_node
    role_loop(@node.role, service)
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

  private def stop
    return if @stopped.swap(true)
    @stopping.set(true)
    # Before releasing #run, so the process can't exit while handing over
    hand_over_leadership
    @stop_signal.close
    @node.close
    @coordination_listener.get.try &.close # if the node never ran
  end

  def cluster_status : String?
    status = @node.status || return
    # Replicating from it, which it lets this node do once it serves
    serving = @repli_client.get.try { |c| c.connected? && c.follows?(current_leader_uri) } || false
    JSON.build { |json| status.to_json(json, leader_serving: serving) }
  end

  def cluster_admin : ClusterAdmin?
    self
  end

  def status : Raft::Status?
    @node.status
  end

  def add_learner(address : String) : Raft::MembershipError?
    @node.add_learner(address)
  end

  def promote(id : Int32) : Raft::MembershipError?
    @node.promote(id)
  end

  def remove_member(id : Int32) : Raft::MembershipError?
    @node.remove_member(id)
  end

  # The replication client's metrics while following, and the raft node's
  def write_metrics(writer) : Nil
    super
    @node.metrics.try &.write(writer)
  end

  # No follower is replicating from this node yet, so none of them can be
  # trusted to have what it's about to confirm. They rejoin the ISR as they
  # finish syncing.
  private def leading(term : Int64) : Nil
    ensure_in_isr!
    update_isr(Set{@id})
    retire_etcd_isr
  end

  private def serve_until_lost(lost : Channel(Nil)) : Transfer?
    loop do
      select
      when lost.receive?
        return
      when transfer = @step_down_requested.receive
        return transfer unless stale?(transfer)
      when @stop_signal.receive?
        return
      end
    end
  end

  # Overwrites the etcd backend's ISR with MIGRATED_ETCD_ISR, so the etcd
  # backend refuses to start instead of trusting the ISR from before the
  # migration, as the cluster's ISR is kept here from now on. Done by the
  # first leader after a migration, once its own ISR is committed, and
  # retried while etcd doesn't answer, as until then a node started with the
  # etcd backend could lead with out of date data.
  private def retire_etcd_isr : Nil
    return unless @retire_etcd_isr.swap(false)
    spawn(name: "Retire the etcd ISR") do
      key = "#{@config.clustering_etcd_prefix}/isr"
      etcd = Etcd.new(@config.clustering_etcd_endpoints)
      warned = false
      loop do
        etcd.put_once(key, MIGRATED_ETCD_ISR)
        Log.info { "Marked the etcd backend's ISR (#{key}) as migrated, the etcd backend won't start with it" }
        break
      rescue ex : Etcd::Error
        unless warned
          Log.warn do
            "Can't mark the etcd backend's ISR (#{key}) as migrated: #{ex.message}. Retrying, until then a node " \
            "started with the etcd backend could trust the ISR from before the migration"
          end
          warned = true
        end
        select
        when @stop_signal.receive?
          break
        when timeout(5.seconds)
        end
      end
    rescue ex : ArgumentError # invalid etcd_endpoints, won't get better
      Log.warn { "Can't mark the etcd backend's ISR as migrated: #{ex.message}" }
    end
  end

  # A transfer whose request raced with losing leadership can reach a later
  # term, where nobody asked for it
  private def stale?(transfer : Transfer) : Bool
    term = @node.term
    return false if term == transfer.term
    Log.warn { "Ignoring a leadership transfer to #{transfer.address} requested in term #{transfer.term}, now #{term}" }
    true
  end

  # Stops serving. True if leadership wasn't handed over, so this node serves
  # again in the same term.
  private def step_down_as_leader(role : Election::Lead, roles, transfer : Transfer?) : Bool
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
  ensure
    # A transfer requested as leadership was lost is void, it mustn't be done
    # in a later term or block the next one
    @step_down_requested.try_receive?
    @transfer_lock.synchronize { @transfer_target = nil }
  end

  # Lets an in-sync follower take over right away instead of after an
  # election timeout.
  private def hand_over_leadership : Nil
    return unless leader?
    target = @transfer_lock.synchronize { @transfer_target }
    result = @node.transfer_leadership(target)
    unless result.sent? || result.pending?
      Log.warn { "Leadership transfer refused: #{result}" }
      return
    end
    deadline = Time.instant + @config.clustering_election_timeout.milliseconds * 2
    while @node.leader? && Time.instant < deadline
      select
      when @node.leader_changed.receive
      when timeout(deadline - Time.instant)
      end
    end
  end

  def coordinator : Coordinator
    self
  end

  # Blocks until a majority has the new ISR. Raises when leadership is lost
  # first, the new leader decides the ISR from then on.
  def update_isr(synced_node_ids : Set(Int32)) : Nil
    @node.propose_isr(synced_node_ids) || raise StaleLeadership.new("Not the leader, ISR not updated")
  end

  def password : String
    @config.clustering_secret
  end

  def member?(node_id : Int32) : Bool
    @node.member?(node_id)
  end

  # Bound with the replication listener, served by the raft node
  @coordination_listener = Atomic(TCPServer?).new(nil)

  # Binds the raft port too, unless it's bound already, see Runner#bind
  def bind : Nil
    super
    return if @coordination_listener.get
    server = TCPServer.new(@config.clustering_bind, @config.clustering_coordination_port)
    server.close unless @coordination_listener.compare_and_set(nil, server)[1]
  rescue ex
    close_replication_listener
    raise ex
  end

  private def start_node : Nil
    server = @coordination_listener.get || raise "Raft port not bound"
    @node.run(server, @config.clustering_secret)
  end

  private def replication_client : Replication::Client
    Replication::Client.new(@config, @id, password).tap do |c|
      c.member_check = -> { @node.self_member? }
      c.downgrade_allowed = false # raft clusters have no older nodes
    end
  end

  private def current_leader_uri : String?
    @node.leader_uri
  end

  private def leader? : Bool
    @node.leader?
  end

  # Votes are only granted to ISR members, so this can't trip unless the
  # raft state was tampered with. Serving without confirmed messages would
  # lose them cluster-wide, so refuse.
  private def ensure_in_isr! : Nil
    isr = @node.committed_isr
    return if isr.nil? || isr.includes?(@id)
    Log.fatal { "Elected leader but not in the in-sync replica set (ISR: #{isr.to_a}), stepping down" }
    exit 3
  end
end
