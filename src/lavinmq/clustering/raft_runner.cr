require "wait_group"
require "./runner"
require "./cluster_admin"
require "./raft/node"
require "./etcd_runner"
require "../../stdlib/channel"

# Raft elects a leader and commits the in-sync replica set (ISR).
class LavinMQ::Clustering::RaftRunner < LavinMQ::Clustering::Runner
  include ClusterAdmin
  include Coordinator

  getter node : Raft::Node

  @coordination_listener = Atomic(TCPServer?).new(nil)
  @stop_signal = Channel(Nil).new
  @transfer_requests = Channel(Transfer).new(1)
  @transfer_target : Int32? = nil
  @transfer_lock = Mutex.new
  @forming = Atomic(Bool).new(false)
  # Whether this node took its broker data over from the etcd backend, so it
  # retires the etcd backend's ISR once it leads, see #retire_etcd_isr
  @etcd_id : Int32?
  @retire_etcd_isr = Atomic(Bool).new(false)

  def initialize(config : Config, client_listeners : ClientListeners)
    FileSystem.mkdir_p config.data_dir
    storage = Raft::Storage.new(config.data_dir)
    state = load_state(storage)
    @has_data = Clustering.broker_data?(config.data_dir)
    @etcd_id = EtcdRunner.stored_clustering_id(config) if state.snapshot_index.zero? && state.entries.empty?
    super(config, state.node_id, client_listeners)
    @retire_etcd_isr.set(true) if @etcd_id && @has_data
    @node = Raft::Node.new(storage,
      state: state,
      address: @config.clustering_coordination_address,
      uri: @advertised_uri,
      election_timeout: @config.clustering_election_timeout.milliseconds,
      heartbeat_interval: @config.clustering_heartbeat_interval.milliseconds)
    # Disconnect removed members even if the broker is already running.
    @node.on_member_removed { |id| @replicator.get.try &.drop_follower(id) }
  end

  # Its election state can't be made up again: without it the node can't
  # tell which terms it voted in, so it has to rejoin as a new node.
  private def load_state(storage : Raft::Storage) : Raft::HardState
    storage.load_or_create
  rescue ex : Raft::Storage::CorruptError
    abort "Error: #{ex.message}. It's this node's election state and can't be repaired. Delete it to start the node " \
          "as a new one, then remove its old id from the cluster and add the node again, see \"Changing the cluster " \
          "membership\" in docs/clustering.md"
  end

  def bind : Nil
    super
    server = TCPServer.new(@config.clustering_bind, @config.clustering_coordination_port)
    @coordination_listener.set(server)
    server.close if @stopping.get
  rescue ex
    close_replication_listener
    raise ex
  end

  # Raft keeps running across role changes so a former leader still
  # counts towards the new leader's quorum.
  def run(service : BrokerService) : Nil
    return if @stopping.get
    server = @coordination_listener.get || raise "Raft port not bound"
    @node.run(server, @config.clustering_secret)
    # Pending nodes must be reachable before an operator can add them.
    Log.info { "Waiting for bootstrap_cluster or admission by an existing cluster" } unless @node.membership
    SystemD.notify_ready
    role_loop(service)
  end

  private def stop_coordination : Nil
    hand_over_leadership
    @stop_signal.close
    @node.close
    @coordination_listener.get.try &.close # if the node never ran
  end

  # Serialize broker and replication changes here. If the role changes
  # during startup or demotion, act on the newest role when we're done.
  private def role_loop(service : BrokerService) : Nil
    changed = @node.role.subscribe
    until @stopping.get
      case role = @node.role.get
      in Raft::Node::Lead
        lead(role, service)
      in Raft::Node::Follow
        handle_follow_errors { follow(role) }
      in Raft::Node::NoLeader
        Log.warn { "No leader available" } if @replication_client.get
        stop_following
        SystemD.notify_status("Waiting for a leader")
      end
      select
      when changed.receive?
      when @stop_signal.receive?
      end
    end
  ensure
    @node.role.unsubscribe(changed) if changed
    stop_following
  end

  private def follow(role : Raft::Node::Follow) : Nil
    uri = role.uri
    if client = @replication_client.get
      return if client.follows?(uri)
      stop_following
    end
    raise Error.new("Another node in the cluster is advertising the same URI") if same_node?(uri, @advertised_uri)
    leader = Replication::Client::Leader.parse(URI.parse(uri))
    @client_listeners.forward(leader)
    client = Replication::Client.new(@config, @id, password)
    client.member_check = -> { @node.self_member? }
    client.downgrade_allowed = false # Raft clusters have no older nodes
    @replication_client.set(client)
    Log.info { "Leader: #{uri}" }
    spawn client.follow(leader), name: "Replication client #{uri}"
    SystemD.notify_status("Following #{uri}")
  end

  # Only the role loop changes the replication client. Wait for its last
  # file writes before starting a broker or following a different leader.
  private def stop_following : Nil
    @client_listeners.hold
    @replication_client.get.try &.close
    @replication_client.set(nil)
  end

  private def lead(role : Raft::Node::Lead, service : BrokerService) : Nil
    until @stopping.get
      transfer = serve_as_leader(role, service)
      return if @stopping.get # shutdown owns the broker and the handover
      end_leadership(service, transfer)

      # A failed transfer leaves us in the same term. There won't be a
      # role change to wake the loop, so resume serving immediately.
      return unless transfer && @node.role.get == role
      Log.warn { "Leadership wasn't handed over to #{transfer.address}, serving again" }
    end
  end

  private def serve_as_leader(role : Raft::Node::Lead, service : BrokerService) : Transfer?
    leadership_lost = Channel(Nil).new
    stop_watching = Channel(Nil).new
    watcher = WaitGroup.new
    watcher.spawn(name: "Leadership watcher") { watch_leadership(role, leadership_lost, stop_watching) }
    begin
      stop_following
      prepare_leadership
      start_serving(service, leadership_lost)
      SystemD.notify_status("Leading")
      wait_for_leadership_end(leadership_lost)
    rescue Coordinator::StaleLeadership
      # Replicated writes during startup fail as soon as leadership is lost.
      nil
    ensure
      stop_watching.close
      watcher.wait # the watcher must never fence a later term's replicator
    end
  end

  # Followers rejoin the ISR as they finish syncing with the new leader.
  private def prepare_leadership : Nil
    ensure_in_isr!
    update_isr(Set{@id})
    retire_etcd_isr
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

  # Fence immediately on loss, even if broker startup is blocked. Signal
  # loss first so #start_serving can fence a replicator it publishes later.
  private def watch_leadership(role : Raft::Node::Lead, leadership_lost : Channel(Nil), stop_watching : Channel(Nil)) : Nil
    changed = @node.role.subscribe
    while @node.role.get == role
      select
      when changed.receive?
      when stop_watching.receive?
        return
      end
    end
    leadership_lost.close
    @replicator.get.try &.fence
  ensure
    @node.role.unsubscribe(changed) if changed
  end

  private def wait_for_leadership_end(leadership_lost : Channel(Nil)) : Transfer?
    loop do
      select
      when leadership_lost.receive?
        return
      when transfer = @transfer_requests.receive
        return transfer unless stale?(transfer)
        release_claim(transfer)
      when @stop_signal.receive?
        return
      end
    end
  end

  private def end_leadership(service : BrokerService, transfer : Transfer?) : Nil
    Log.warn { transfer ? "Stepping down, handing over leadership to #{transfer.address}" : "Lost leadership, continuing as a follower" }
    run_hook(@config.clustering_on_leader_lost, "leader_lost")
    if transfer
      stop_serving(service, handover: ->hand_over_leadership)
    else
      demote(service)
    end
  ensure
    # Discard any request that arrived as leadership was lost. A later
    # term must be free to accept a new target.
    @transfer_requests.try_receive?
    @transfer_lock.synchronize { @transfer_target = nil }
  end

  # Reserve a target before the API accepts a transfer. The caller must
  # schedule it once the response is sent, since we close client connections
  # during handover. Concurrent requests cannot replace a reserved target.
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
      id = ClusterAdmin.resolve(status, target) || return "#{target} is not a member"
    end
    case check = @node.transfer_check(id)
    in Raft::Node::TransferCandidate
      Transfer.new(check.target, status.address_of(check.target) || check.target.to_s(36), check.term)
    in Raft::TransferRefusal
      check.message(target)
    end
  end

  def schedule_transfer(transfer : Transfer) : Nil
    unless stale?(transfer)
      return if @transfer_requests.try_send?(transfer)
      Log.warn { "A step down is already pending, not handing over to #{transfer.address}" }
    end
    release_claim(transfer)
  end

  # A transfer that isn't done mustn't block the next request
  private def release_claim(transfer : Transfer) : Nil
    @transfer_lock.synchronize { @transfer_target = nil if @transfer_target == transfer.target }
  end

  # A request can arrive after this node has lost and regained leadership.
  private def stale?(transfer : Transfer) : Bool
    term = @node.term
    return false if term == transfer.term
    Log.warn { "Ignoring a leadership transfer to #{transfer.address} requested in term #{transfer.term}, now #{term}" }
    true
  end

  # Lets an in-sync follower take over right away instead of after an
  # election timeout.
  private def hand_over_leadership : Nil
    return unless @node.leader?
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

  def cluster_status : String?
    status = @node.status || return
    # A follower knows the leader has started once replication connects.
    serving = @replication_client.get.try { |c| c.connected? && c.follows?(@node.leader_uri) } || false
    JSON.build { |json| status.to_json(json, leader_serving: serving) }
  end

  def cluster_admin : ClusterAdmin?
    self
  end

  def status : Raft::Status?
    @node.status
  end

  def add_learner(address : String, expected_id : Int32? = nil) : Raft::MembershipError?
    @node.add_learner(address, expected_id)
  end

  def promote(id : Int32) : Raft::MembershipError?
    @node.promote(id)
  end

  def remove_member(id : Int32) : Raft::MembershipError?
    @node.remove_member(id)
  end

  # Raft metrics are available in every role.
  def write_metrics(writer) : Nil
    super
    @node.metrics.try &.write(writer)
  end

  def coordinator : Coordinator
    self
  end

  # Wait for a majority to commit the ISR. If leadership changes first,
  # the new leader decides which nodes are in sync.
  def update_isr(synced_node_ids : Set(Int32)) : Nil
    @node.propose_isr(synced_node_ids) || raise StaleLeadership.new("Not the leader, ISR not updated")
  end

  def password : String
    @config.clustering_secret
  end

  def member?(node_id : Int32) : Bool
    @node.member?(node_id)
  end

  # Bootstrap and join are mutually exclusive local operator actions.
  private def form_cluster(& : -> String?) : String?
    return "Cluster formation already in progress" if @forming.swap(true)
    begin
      yield
    ensure
      @forming.set(false)
    end
  end

  def join_cluster(address : String, learner : Bool, timeout : Time::Span) : String?
    peer = Config.coordination_address(address)
    if error = Config.coordination_address_error(peer)
      return "Address '#{peer}' #{error}"
    end
    form_cluster { @node.join_cluster(peer, learner, timeout) }
  end

  def bootstrap_cluster(use_existing_data : Bool) : String?
    form_cluster { bootstrap(use_existing_data) }
  end

  # Only an operator on this node may select its data as authoritative.
  # Check the final etcd ISR at bootstrap, never a value cached at startup.
  private def bootstrap(use_existing_data : Bool) : String?
    return "This node already has Raft state" if @node.membership
    if @has_data && !use_existing_data
      return "Broker data exists. Use --use-existing-data only if this copy is authoritative"
    end
    if id = @etcd_id
      return "Missing broker data for this etcd node" unless @has_data
      isr = self.class.etcd_isr(@config) || return "Cannot read the etcd ISR, retry when etcd is available"
      return "This node is not in the etcd ISR" unless isr.includes?(id)
    end
    return "Cannot bootstrap a stopped node or one with Raft state" unless @node.bootstrap
    nil
  end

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

  # After committing the first Raft ISR, mark the old etcd ISR as migrated.
  # Until this succeeds a node started with the etcd backend could still
  # trust stale data and become leader.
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
end
