require "wait_group"
require "./runner"
require "./raft/node"
require "./cluster_admin"
require "../../stdlib/channel"

# Raft elects a leader and commits the in-sync replica set (ISR).
class LavinMQ::Clustering::RaftRunner < LavinMQ::Clustering::Runner
  include Coordinator
  include ClusterAdmin

  getter node : Raft::Node

  @transfer_requests = Channel(Raft::Transfer).new(1)
  @transferring = Atomic(Bool).new(false)
  @forming = Atomic(Bool).new(false)
  # Set when the leader_elected hook runs, so leader_lost only follows it
  @announced_leader = Atomic(Bool).new(false)

  def initialize(config : Config)
    FileSystem.mkdir_p config.data_dir
    storage = Raft::Storage.new(config.data_dir)
    state = load_state(storage)
    @has_data = Clustering.broker_data?(config.data_dir)
    super(config, state.node_id)
    @node = Raft::Node.new(storage,
      state: state,
      address: @config.clustering_advertised_address,
      uri: @advertised_uri,
      election_timeout: @config.clustering_election_timeout.milliseconds,
      heartbeat_interval: @config.clustering_heartbeat_interval.milliseconds)
    # Disconnect removed members even if the broker is already running.
    @node.on_member_removed { |id| @replicator.get.try &.drop_follower(id) }
    # For lavinmqctl on another member, see ControlSocket
    @node.on_transfer_requested do |target|
      plan = nil
      error = transfer_leadership(target) { |p| plan = p }
      error || plan || "The leadership transfer wasn't planned"
    end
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

  # Called on the Raft thread after the protocol header has been read.
  private def accept_replication(socket : TCPSocket) : Nil
    if (server = @replicator.get) && @accepting_followers.value && !@stopping.get
      server.accept(socket, StartV3)
    else
      socket.close
    end
  end

  # Raft keeps running across role changes so a former leader still
  # counts towards the new leader's quorum.
  def run(service : BrokerService) : Nil
    return if @stopping.get
    server = @cluster_listener.get || raise "Cluster port not bound"
    @node.run(server, @config.clustering_secret, ->accept_replication(TCPSocket))
    # Pending nodes must be reachable before an operator can add them.
    Log.info { "Waiting for bootstrap_cluster or admission by an existing cluster" } unless @node.membership
    SystemD.notify_ready
    role_loop(service)
  end

  private def stop_coordination(service : BrokerService) : Nil
    hand_over_leadership
    # Stopping loses leadership too, and #lead leaves it to shutdown
    run_hook(@config.clustering_on_leader_lost, "leader_lost") if @announced_leader.swap(false)
    @stop_signal.close
    @node.close
  end

  # Serialize broker and replication changes here. If the role changes
  # during startup or demotion, act on the newest role when we're done.
  private def role_loop(service : BrokerService) : Nil
    until @stopping.get
      @node.role_changed.try_receive?
      case role = @node.role
      in Raft::Node::Lead
        lead(role, service)
      in Raft::Node::Follow
        handle_follow_errors { follow(role, service) }
      in Raft::Node::NoLeader
        # Often only missed heartbeats: keep replicating from the last leader
        # and the client connections already forwarded to it, until another
        # leader is known. New connections wait.
        Log.warn { "No leader available" } if @replication_client.get
        service.hold
        SystemD.notify_status("Waiting for a leader")
      end
      next if @node.role != role
      select
      when @node.role_changed.receive?
      when @stop_signal.receive?
      end
    end
  ensure
    stop_following(service)
  end

  private def follow(role : Raft::Node::Follow, service : BrokerService) : Nil
    uri = role.uri
    raise Error.new("Another node in the cluster is advertising the same URI") if same_node?(uri, @advertised_uri)
    leader = Replication::Client::Leader.parse(URI.parse(uri))
    if client = @replication_client.get
      # The same leader again after a time without one, still replicating
      return service.forward(leader) if client.follows?(uri)
      stop_following(service)
    end
    Log.info { "Leader: #{uri}" }
    # Raft clusters have no older nodes, so forbid downgrade to plaintext password
    spawn_replication_client(service, uri, leader, password, downgrade_allowed: false)
    SystemD.notify_status("Following #{uri}")
  end

  # Only the role loop changes the replication client. Wait for its last
  # file writes before starting a broker or following a different leader.
  private def stop_following(service : BrokerService) : Nil
    service.hold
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
      return unless transfer && @node.role == role
      Log.warn { "Leadership wasn't handed over to #{transfer.address}, serving again" }
    end
  end

  private def serve_as_leader(role : Raft::Node::Lead, service : BrokerService) : Raft::Transfer?
    leadership_lost = @node.leadership_lost(role.term) || return
    stop_watching = Channel(Nil).new
    watcher = WaitGroup.new
    watcher.spawn(name: "Leadership watcher") do
      select
      when leadership_lost.receive?
        @replicator.get.try &.fence
      when stop_watching.receive?
      end
    end
    begin
      stop_following(service)
      prepare_leadership
      @announced_leader.set(true)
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
    if (isr = @node.committed_isr) && !isr.includes?(@id)
      Log.fatal { "Elected leader but not in the in-sync replica set (ISR: #{isr.to_a}), stepping down" }
      exit 3
    end
    update_isr(Set{@id})
  end

  private def wait_for_leadership_end(leadership_lost : Channel(Nil)) : Raft::Transfer?
    loop do
      select
      when leadership_lost.receive?
        return
      when transfer = @transfer_requests.receive
        return transfer if transfer.term == @node.term
        @transferring.set(false)
      when @stop_signal.receive?
        return
      end
    end
  end

  private def end_leadership(service : BrokerService, transfer : Raft::Transfer?) : Nil
    # Not if leadership was lost before this node was announced as leader
    if @announced_leader.swap(false)
      Log.warn { transfer ? "Stepping down, handing over leadership to #{transfer.address}" : "Lost leadership, continuing as a follower" }
      run_hook(@config.clustering_on_leader_lost, "leader_lost")
    end
    @replicator.get.try &.fence unless transfer
    stop_serving(service, transfer.try(&.target))
  ensure
    # Discard any request that arrived as leadership was lost. A later
    # term must be free to accept a new target.
    @transfer_requests.try_receive?
    @transferring.set(false)
  end

  private def stop_serving(service : BrokerService, transfer_target : Int32? = nil) : Nil
    done = Channel(Nil).new
    spawn(watchdog(done, "Stopping the broker took longer than #{@demotion_timeout.total_seconds.to_i}s, exiting"),
      name: "Demotion watchdog")
    begin
      service.hold
      service.stop_broker
      hand_over_leadership(transfer_target) if transfer_target
      close_replicator
    rescue ex
      Log.fatal(exception: ex) { "Failed to stop serving, exiting" }
      exit 3
    ensure
      done.close
    end
  end

  # Validate and claim a transfer. Yields the plan before scheduling handover
  # so HTTP callers can finish their response before the broker closes.
  def transfer_leadership(target : String? = nil) : String?
    transfer_leadership(target) { }
  end

  def transfer_leadership(target : String? = nil, & : Raft::Transfer ->) : String?
    return "A leadership transfer is already in progress" if @transferring.swap(true)
    begin
      plan = check_transfer(target)
    rescue ex
      @transferring.set(false)
      raise ex
    end
    unless plan.is_a?(Raft::Transfer)
      @transferring.set(false)
      return plan
    end
    begin
      yield plan
    ensure
      # Also if the block raised, e.g. as the HTTP client had disconnected.
      # A queued transfer stays claimed until the role loop is done with it.
      unless @node.term == plan.term && @transfer_requests.try_send?(plan)
        @transferring.set(false)
      end
    end
    nil
  end

  private def check_transfer(target : String?) : Raft::Transfer | String
    return "This node is not the leader" if @stopping.get
    status = @node.status || return "The raft node didn't answer in time, try again"
    if target
      id = status.resolve(target) || return "#{target} is not a member"
    end
    case check = @node.transfer_check(id)
    in Raft::Transfer
      check
    in Raft::TransferRefusal
      check.message(target)
    end
  end

  # Lets an in-sync follower take over right away instead of after an
  # election timeout.
  private def hand_over_leadership(target : Int32? = nil) : Nil
    lost = @node.leadership_lost || return
    # A single voter has nobody to hand over to
    return if target.nil? && @node.membership.try(&.voters.size.<= 1)
    if refusal = @node.transfer_leadership(target)
      Log.warn { "Leadership transfer refused: #{refusal}" }
      return
    end
    select
    when lost.receive?
    when timeout(@config.clustering_election_timeout.milliseconds * 2)
    end
  end

  def cluster_status : String?
    status = @node.status || return
    JSON.build { |json| status.to_json(json, local: true) }
  end

  # Raft metrics are available in every role.
  def write_metrics(writer) : Nil
    super
    @node.write_metrics(writer)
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

  def join_cluster(address : String, timeout : Time::Span) : String?
    peer = Config.normalize_cluster_address(address)
    if error = Config.cluster_address_error(peer)
      return "Address '#{peer}' #{error}"
    end
    form_cluster { @node.join_cluster(peer, timeout) }
  end

  def bootstrap_cluster(use_existing_data : Bool) : String?
    form_cluster { bootstrap(use_existing_data) }
  end

  # Only an operator on this node may select its data as authoritative,
  # also when it comes from the etcd backend: its ISR isn't consulted.
  private def bootstrap(use_existing_data : Bool) : String?
    return "This node already has Raft state" if @node.membership
    if @has_data && !use_existing_data
      return "Broker data exists. Use --use-existing-data only if this copy is authoritative"
    end
    return "Cannot bootstrap a stopped node or one with Raft state" unless @node.bootstrap
    nil
  end
end
