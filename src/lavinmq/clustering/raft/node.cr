require "json"
require "./core"
require "./storage"
require "./transport"
require "../../bool_channel"
require "../../latest_value"
require "../election"
require "../../logger"
require "../../../stdlib/channel"

module LavinMQ::Clustering::Raft
  # A snapshot of the cluster as this node sees it, see Node#status. Only
  # the leader knows `match_index` and `caught_up`.
  record Status, id : Int32, address : String, role : Role, term : Int64,
    leader : Int32?, membership : Membership?,
    match_index : Hash(Int32, Int64), last_index : Int64, caught_up : Set(Int32),
    committed_isr : Set(Int32)?, leader_heard_ago : Time::Span? = nil do
    # The member a clustering id (base 36, as shown) or a raft address refers to
    def resolve(ref : String) : Int32?
      members = addresses
      if id = ref.to_i?(36)
        return id if members.has_key?(id)
      end
      members.key_for?(ref)
    end

    # The members by clustering id, only this node before it has a membership
    def addresses : Hash(Int32, String)
      membership.try(&.addresses) || {@id => @address}
    end

    def address_of(id : Int32) : String?
      membership.try(&.addresses[id]?) || (@address if id == @id)
    end

    # As served by /api/cluster. A node that isn't the leader only shows its
    # own view (`local`): the leader it knows of, if any, and no progress.
    # It knows of a new leader before that serves, `leader_serving` says
    # whether it has seen it serving. Given *leader_serving*, it's the view
    # of a node that doesn't serve, also of a leader that hasn't finished its
    # startup, so it's never taken for the serving leader's answer.
    def to_json(json : JSON::Builder, leader_serving : Bool? = nil) : Nil
      leading = role.leader?
      json.object do
        json.field "leader", leader.try { |l| address_of(l) || l.to_s(36) }
        json.field "term", term
        if !leading || !leader_serving.nil?
          json.field "local", true
          json.field "leader_serving", leader_serving || false
          json.field "node", address
          json.field "role", role.to_s.downcase
          json.field "leader_heard_ago_ms", leader_heard_ago.try(&.total_milliseconds.to_i64)
        end
        json.field "isr" do
          json.array { committed_isr.try &.each { |id| json.string id.to_s(36) } }
        end
        json.field "members" do
          json.array do
            addresses.to_a.sort_by!(&.[1]).each do |member, addr|
              me = member == id
              json.object do
                json.field "address", addr
                json.field "node_id", member.to_s(36)
                json.field "role", membership.try { |m| m.learners.includes?(member) ? "learner" : "voter" } || "pending"
                json.field "in_isr", committed_isr.try(&.includes?(member)) || false
                json.field "match_index", leading ? (me ? last_index : match_index[member]?) : nil
                json.field "caught_up", leading ? (me || caught_up.includes?(member)) : nil
                json.field "leader", member == leader
              end
            end
          end
        end
      end
    end
  end

  # Counters and gauges for Prometheus, see Node#metrics. `peers` maps every
  # other member to whether it's connected, `leader_contact` is zero on the
  # leader and nil on a node that hasn't heard from one. `save_buckets` are
  # per bucket of Node::SAVE_BUCKETS (not cumulative), plus one for slower saves.
  record Metrics, leader : Int32?, is_leader : Bool, term : Int64, leader_changes : UInt64,
    leader_contact : Time::Span?, proposals_pending : Int64, peers : Hash(Int32, Bool),
    isr_size : Int32?, save_buckets : Array(UInt64), save_count : UInt64, save_sum : Float64 do
    # To a HTTP::PrometheusWriter
    def write(writer) : Nil
      writer.write({name: "clustering_has_leader", value: leader ? 1 : 0, type: "gauge",
                    help: "Whether this node knows of a leader"})
      writer.write({name: "clustering_is_leader", value: is_leader ? 1 : 0, type: "gauge",
                    help: "Whether this node is the leader"})
      writer.write({name: "clustering_leader_changes_seen_total", value: leader_changes, type: "counter",
                    help: "Number of leader changes this node has seen"})
      writer.write({name: "clustering_term", value: term, type: "gauge",
                    help: "Current election term"})
      if contact = leader_contact
        writer.write({name: "clustering_leader_last_contact_seconds", value: contact.total_seconds, type: "gauge",
                      help: "Time since this node last heard from the leader, 0 on the leader"})
      end
      writer.write({name: "clustering_proposals_pending", value: proposals_pending, type: "gauge",
                    help: "ISR and membership changes proposed by this leader and not yet committed"})
      if size = isr_size
        writer.write({name: "clustering_isr_size", value: size, type: "gauge",
                      help: "Number of nodes in the committed in-sync replica set"})
      end
      unless peers.empty?
        writer.write_header("clustering_peer_connected", "gauge", "Whether this node is connected to a cluster member")
        peers.each do |id, connected|
          writer.write_value("clustering_peer_connected", connected ? 1 : 0, {"peer" => id.to_s(36)})
        end
      end
      write_save_histogram(writer)
    end

    private def write_save_histogram(writer) : Nil
      name = "clustering_storage_save_duration_seconds"
      writer.write_header(name, "histogram", "Time to persist the election state (term, vote and log) to disk")
      cumulative = 0_u64
      Node::SAVE_BUCKETS.each_with_index do |le, i|
        cumulative += save_buckets[i]
        writer.write_value("#{name}_bucket", cumulative, {"le" => le.to_s})
      end
      writer.write_value("#{name}_bucket", save_count, {"le" => "+Inf"})
      writer.write({name: "#{name}_sum", value: save_sum})
      writer.write({name: "#{name}_count", value: save_count})
    end
  end

  # Runs a Core in a single fiber: every message and request goes through
  # @events, and the Core is ticked after each and at its next deadline, so
  # it needs no locking. State is persisted before any message produced
  # alongside it leaves the node (see Core#dirty?).
  class Node
    Log = LavinMQ::Log.for "clustering.raft"

    private record Propose, isr : Set(Int32), reply : Channel(Bool)
    private record ChangeMembership, change : MembershipChange, id : Int32, address : String?,
      reply : Channel(MembershipError?)
    private record Transfer, target : Int32?, reply : Channel(TransferResult)
    # The voter a leadership transfer would go to, and the term it was checked in
    record TransferCandidate, target : Int32, term : Int64
    private record CheckTransfer, target : Int32?, reply : Channel(TransferCandidate | TransferRefusal)
    private record GetStatus, reply : Channel(Status)
    private record GetMetrics, reply : Channel(Metrics)
    private record EtcdIsr, isr : Set(Int32)
    # A proposal that's answered once its entry is committed, or lost
    private record Pending, index : Int64, term : Int64, done : Bool ->
    private alias Event = TransportEvent | Propose | ChangeMembership | Transfer | CheckTransfer | GetStatus | GetMetrics |
                          EtcdIsr

    # The leader's URI and whether it's this node, read together: read apart,
    # a node that lost its term in between looks like another node at its URI
    record Leadership, uri : String?, leader : Bool

    # True while this node is the leader and has committed an entry in its
    # term, i.e. it knows the latest committed ISR.
    getter serving = BoolChannel.new(false)
    # Notified (non-blocking, coalesced) whenever `leader_uri` changes.
    getter leader_changed = Channel(Nil).new(1)
    # Lead once serving, Follow while another node leads, else NoLeader
    getter role : LatestValue(Election::Role)

    EVENT_QUEUE_SIZE = 256
    ETCD_ISR_RETRY   = 5.seconds
    # Upper bounds, in seconds, of the storage save (fsync) histogram
    SAVE_BUCKETS = {0.001, 0.002, 0.004, 0.008, 0.016, 0.032, 0.064, 0.128, 0.256, 0.512, 1.024, 2.048, 4.096, 8.192}

    @events = Channel(Event).new(EVENT_QUEUE_SIZE)
    @pending = Array(Pending).new
    # Proposals held back while leadership is being transferred
    @deferred = Array(Propose).new
    @leader_uri : String? = nil
    @term = 0i64
    @leader = false
    @committed_isr : Set(Int32)? = nil
    @membership : Membership? = nil
    @committed_membership : Membership? = nil
    @member_removed : (Int32 -> Nil)? = nil
    @state_lock = Mutex.new
    @stopped = Channel(Nil).new
    @transport : Transport? = nil
    @synced_peers = Set(String).new
    # The Core#version last published, nil before the first flush
    @published_version : UInt64? = nil
    @seeds : Set(String)
    @logged_seeds = false
    @election_timeout : Time::Span
    @id : Int32
    @logged_trust_moved = false
    @logged_bootstrap_wait : BootstrapWait? = nil
    @logged_outsiders = Set(Int32).new
    @etcd_isr_requested = false
    # Metrics, only touched by the event loop
    # The leader and term last counted as a leader change: the same node
    # elected again in a later term is a change too
    @last_leader : Tuple(Int32, Int64)? = nil
    @leader_changes = 0_u64
    @save_buckets = Array(UInt64).new(SAVE_BUCKETS.size + 1, 0_u64)
    @save_count = 0_u64
    @save_sum = 0.0

    # Raft (the event loop and the transport's connections) runs in an
    # execution context of its own, a thread the broker's fibers don't run on.
    # Otherwise a busy default context could delay heartbeats past the election
    # timeout: followers would start elections and the leader would step down
    # on losing its quorum, while it's only busy. The work in it is small, so
    # one thread is enough. One for the process, as it can't be stopped: a
    # node runs one per process, but specs run many.
    @@execution_context : Fiber::ExecutionContext::Concurrent? = nil
    @@execution_context_lock = Mutex.new

    private def execution_context : Fiber::ExecutionContext::Concurrent
      @@execution_context_lock.synchronize { @@execution_context ||= Fiber::ExecutionContext::Concurrent.new("Raft") }
    end

    # *storage* has this node's id and raft state, see
    # Storage#load_or_create. Other nodes reach it at *address*, followers
    # replicate from *uri* while it leads, and *seeds* are the nodes to form
    # or join a cluster with. *etcd_id* and *etcd_isr* are for the first
    # leader after a migration from etcd, see Core#etcd_isr=.
    def initialize(@storage : Storage, @address : String, uri : String, seeds : Enumerable(String),
                   @election_timeout : Time::Span, heartbeat_interval : Time::Span,
                   has_data = false, etcd_id : Int32? = nil, @etcd_isr : (-> Set(Int32)?)? = nil)
      state = storage.load || raise ArgumentError.new("No raft state in #{storage.path}")
      @id = state.node_id
      @core = Core.new(@id, @address, seeds, uri, election_timeout, heartbeat_interval,
        Time.instant, state, has_data: has_data, etcd_id: etcd_id)
      @core.etcd_isr = Set(Int32).new unless @etcd_isr
      @seeds = seeds.to_set << @address
      @term = @core.term
      @role = LatestValue(Election::Role).new(Election::NoLeader.new(@term))
      @committed_isr = @core.committed_isr
      @membership = @core.latest_membership
      @committed_membership = @core.committed_membership
    end

    # Serves raft on *server*, and connects to the peers, with a TCPTransport
    def run(server : TCPServer, password : String) : Nil
      transport = TCPTransport.new(password, @id, @address, ->deliver(TransportEvent))
      execution_context.spawn(name: "Raft listener") { transport.listen(server) }
      run(transport)
    end

    def run(transport : Transport) : Nil
      @transport = transport
      execution_context.spawn(name: "raft node #{@id.to_s(36)}") { event_loop }
    end

    # Called by the transport for every received message and connection change.
    def deliver(event : TransportEvent) : Nil
      @events.send event
    rescue Channel::ClosedError
    end

    def leader_uri : String?
      @state_lock.synchronize { @leader_uri }
    end

    def leader? : Bool
      @state_lock.synchronize { @leader }
    end

    def leadership : Leadership
      @state_lock.synchronize { Leadership.new(@leader_uri, @leader) }
    end

    def term : Int64
      @state_lock.synchronize { @term }
    end

    def committed_isr : Set(Int32)?
      @state_lock.synchronize { @committed_isr }
    end

    # The membership in effect, committed or not. Nil until a leader has
    # seeded it.
    def membership : Membership?
      @state_lock.synchronize { @membership }
    end

    # Whether the node with this clustering id is part of the cluster, as
    # voter or learner. True while there's no membership yet.
    def member?(id : Int32) : Bool
      return true if id == @id
      @state_lock.synchronize { (m = @membership).nil? || m.includes?(id) }
    end

    # False once this node has been removed from the cluster.
    def self_member? : Bool
      @state_lock.synchronize { (m = @membership).nil? || m.includes?(@id) }
    end

    # Called, in a fiber of its own, with the clustering id of every node
    # that a committed membership change removed
    def on_member_removed(&block : Int32 -> Nil) : Nil
      @state_lock.synchronize { @member_removed = block }
    end

    # Replicate an ISR change. Blocks until committed (true) or until this
    # node stops being the leader of the term it was proposed in (false).
    def propose_isr(isr : Set(Int32)) : Bool
      reply = Channel(Bool).new(1)
      @events.send Propose.new(isr, reply)
      await reply, false
    rescue Channel::ClosedError
      false
    end

    # Add the node at `address` as non-voting learner. It must be running, so
    # its clustering id can be asked for. Each of the membership changes blocks
    # until the change is committed and returns nil, or returns why it was
    # refused (or lost, see MembershipError::Lost).
    def add_learner(address : String) : MembershipError?
      return MembershipError::NotLeader unless leader?
      id = @transport.try(&.probe(address)) || return MembershipError::Unreachable
      change MembershipChange::AddLearner, id, address
    end

    # Make a learner that has caught up a voter.
    def promote(id : Int32) : MembershipError?
      change MembershipChange::Promote, id
    end

    def remove_member(id : Int32) : MembershipError?
      change MembershipChange::Remove, id
    end

    private def change(change : MembershipChange, id : Int32, address : String? = nil) : MembershipError?
      reply = Channel(MembershipError?).new(1)
      @events.send ChangeMembership.new(change, id, address, reply)
      await reply, MembershipError::Lost
    rescue Channel::ClosedError
      MembershipError::NotLeader
    end

    # Hand leadership over to a caught up in-sync voter, the chosen one or any,
    # so the cluster fails over without waiting for an election timeout.
    def transfer_leadership(target : Int32? = nil) : TransferResult
      reply = Channel(TransferResult).new(1)
      @events.send Transfer.new(target, reply)
      await reply, TransferResult::NotLeader
    rescue Channel::ClosedError
      TransferResult::NotLeader
    end

    # The voter #transfer_leadership would hand over to, with the term it was
    # checked in, or why it can't, see Core#transfer_check.
    def transfer_check(target : Int32? = nil) : TransferCandidate | TransferRefusal
      reply = Channel(TransferCandidate | TransferRefusal).new(1)
      @events.send CheckTransfer.new(target, reply)
      await reply, TransferRefusal::NotLeader
    rescue Channel::ClosedError
      TransferRefusal::NotLeader
    end

    # The cluster as this node sees it right now. Built on demand, in the
    # event loop, so it's consistent. Nil when the node has stopped or
    # doesn't answer in time, see #query.
    def status : Status?
      reply = Channel(Status).new(1)
      query GetStatus.new(reply), reply
    end

    # Built in the event loop, like #status
    def metrics : Metrics?
      reply = Channel(Metrics).new(1)
      query GetMetrics.new(reply), reply
    end

    # For readers that mustn't wait for the event loop when it's stuck, e.g.
    # in an fsync: nil when the node has stopped or doesn't answer within a
    # second. The second includes queueing the request, the queue fills up
    # while it's stuck.
    private def query(request : Event, reply : Channel(T)) : T? forall T
      deadline = Time.instant + 1.second
      select
      when @events.send(request)
      when timeout(deadline - Time.instant)
        return
      end
      select
      when answer = reply.receive
        answer
      when @stopped.receive?
        nil
      when timeout(deadline - Time.instant)
        nil
      end
    rescue Channel::ClosedError
      nil
    end

    private def await(reply : Channel(T), default : T) : T forall T
      select
      when result = reply.receive
        result
      when @stopped.receive?
        default
      end
    end

    def close : Nil
      @events.close
      if @transport
        @stopped.receive?
      else
        @stopped.close
      end
      @transport.try &.close
    end

    # Sleeps until a message or request arrives, or until the Core's next
    # deadline, e.g. a heartbeat or an election timeout.
    private def event_loop : Nil
      loop do
        wait = @core.next_deadline(Time.instant) - Time.instant
        if wait > Time::Span.zero
          select
          when event = @events.receive?
            break unless event
            handle(event)
          when timeout(wait)
          end
        end
        handle_queued || break
        @core.tick(Time.instant)
        propose_deferred
        flush
      end
    rescue ex
      # Without this fiber the node stays up but never takes part again, so
      # let a supervisor restart it instead
      Log.fatal(exception: ex) { "Raft node failed" }
      exit 1
    ensure
      @pending.each &.done.call(false)
      @pending.clear
      @deferred.each &.reply.send(false)
      @deferred.clear
      @serving.set(false)
      @role.set(Election::NoLeader.new(@core.term))
      @stopped.close
    end

    # Handles what arrived while this fiber was busy, e.g. in an fsync, before
    # the next tick: a leader stalled past the election timeout would
    # otherwise step down with its followers' acks still queued. Bounded so
    # ticks keep going under a steady stream. Returns false once closed.
    private def handle_queued : Bool
      EVENT_QUEUE_SIZE.times do
        select
        when event = @events.receive?
          return false unless event
          handle(event)
        else
          return true
        end
      end
      true
    end

    private def handle(event : Event) : Nil
      case event
      in Message
        @core.step(event, Time.instant)
        if event.is_a?(SeedInfo)
          Log.debug { "Seed #{event.from.to_s(36)} has data: #{event.has_data}, log: #{event.last_index > 0}, knows every seed: #{!event.seeds.nil?}" }
          log_bootstrap_wait
        end
      in Connected
        Log.debug { "#{event.address} (#{event.id.to_s(36)}) connected" }
        @core.connected(event.id, event.address, Time.instant)
      in Disconnected
        @core.disconnected(event.id, event.address)
      in Identified
        Log.debug { "#{event.address} is #{event.id.to_s(36)}" }
        @core.identified(event.address, event.id)
      in Propose
        propose(event)
      in ChangeMembership
        case result = @core.propose_membership(event.change, event.id, Time.instant, event.address)
        in Int64
          @pending << pending(result, event.reply)
        in MembershipError
          event.reply.send result
        end
      in Transfer
        event.reply.send @core.transfer_leadership(event.target)
      in CheckTransfer
        result = @core.transfer_check(event.target)
        event.reply.send result.is_a?(Int32) ? TransferCandidate.new(result, @core.term) : result
      in GetStatus
        event.reply.send build_status
      in GetMetrics
        event.reply.send build_metrics
      in EtcdIsr
        @core.etcd_isr = event.isr
      end
    end

    private def propose(event : Propose) : Nil
      now = Time.instant
      if @core.transferring?(now)
        @deferred << event
      elsif index = @core.propose(event.isr, now)
        @pending << pending(index, event.reply)
      else
        event.reply.send false
      end
    end

    # Once the transfer has succeeded they're refused, as this node no longer
    # leads, otherwise proposed
    private def propose_deferred : Nil
      return if @deferred.empty? || @core.transferring?(Time.instant)
      deferred = @deferred
      @deferred = Array(Propose).new
      deferred.each { |event| propose(event) }
    end

    private def build_status : Status
      match_index = Hash(Int32, Int64).new
      caught_up = Set(Int32).new
      if @core.role.leader?
        @core.peers.each do |p|
          match_index[p] = @core.match_index(p)
          caught_up << p if @core.caught_up?(p)
        end
      end
      Status.new(@id, @address, @core.role, @core.term, @core.leader,
        @core.latest_membership, match_index,
        @core.last_index, caught_up, @core.committed_isr, @core.leader_heard_ago(Time.instant))
    end

    private def build_metrics : Metrics
      peers = Hash(Int32, Bool).new
      @core.peers.each { |p| peers[p] = @core.connected?(p) }
      contact = @core.role.leader? ? Time::Span.zero : @core.leader_heard_ago(Time.instant)
      Metrics.new(@core.leader, @core.role.leader?, @core.term, @leader_changes, contact,
        proposals_pending, peers, @core.committed_isr.try(&.size),
        @save_buckets.dup, @save_count, @save_sum)
    end

    # Entries the leader has appended but not committed, whether proposed by
    # a caller or by the Core itself (membership seeding, relocation)
    private def proposals_pending : Int64
      @core.role.leader? ? @core.last_index - @core.commit_index : 0_i64
    end

    private def observe_save(seconds : Float64) : Nil
      bucket = SAVE_BUCKETS.index { |le| seconds <= le } || SAVE_BUCKETS.size
      @save_buckets[bucket] += 1
      @save_count += 1
      @save_sum += seconds
    end

    private def flush : Nil
      save if @core.dirty?
      # Most events, like heartbeats and acks, change nothing published
      version = @core.version
      publish = version != @published_version
      # Before sending: the transport drops what's sent to an address it
      # doesn't connect to, and this step may have added one, e.g. a learner
      # just added or a seed now known by the address it advertises
      sync_transport if publish
      if transport = @transport
        @core.take_outbox.each do |(to, msg)|
          log_election(to, msg)
          @core.address_of(to).try { |address| transport.send(address, msg) }
        end
      end
      resolve_pending
      if publish
        @published_version = version
        publish_state
      end
      # After answering and sending, nothing waits for it, see Core#unsaved_commit?
      save if @core.unsaved_commit?
    end

    private def save : Nil
      started = Time.instant
      @storage.save(@core.hard_state)
      observe_save((Time.instant - started).total_seconds)
      @core.persisted
    rescue ex
      Log.fatal(exception: ex) { "Could not persist raft state to #{@storage.path}" }
      exit 1
    end

    private def pending(index : Int64, reply : Channel(Bool)) : Pending
      Pending.new(index, @core.term, ->(committed : Bool) { reply.send committed })
    end

    private def pending(index : Int64, reply : Channel(MembershipError?)) : Pending
      Pending.new(index, @core.term, ->(committed : Bool) { reply.send(committed ? nil : MembershipError::Lost) })
    end

    private def resolve_pending : Nil
      return if @pending.empty?
      @pending.reject! do |p|
        if p.term == @core.term && @core.commit_index >= p.index
          p.done.call(true)
          true
        elsif p.term != @core.term || !@core.role.leader?
          p.done.call(false)
          true
        else
          false
        end
      end
    end

    private def sync_transport : Nil
      transport = @transport || return
      wanted = @core.connect_to
      return if wanted == @synced_peers
      @synced_peers = wanted
      transport.update_peers(wanted)
    end

    private def publish_state : Nil
      if (leader_id = @core.leader) && {leader_id, @core.term} != @last_leader
        @last_leader = {leader_id, @core.term}
        @leader_changes += 1
      end
      uri = @core.leader_uri
      term = @core.term
      isr = @core.committed_isr
      leader = @core.role.leader?
      membership = @core.latest_membership
      committed = @core.committed_membership
      changed = false
      removed = Array(Int32).new
      callback = nil
      @state_lock.synchronize do
        changed = uri != @leader_uri || leader != @leader
        @leader_uri = uri
        @term = term
        @leader = leader
        @committed_isr = isr
        @membership = membership
        if committed != @committed_membership
          before = @committed_membership
          log_membership_change(before, committed)
          if before && committed
            removed.concat(before.members - committed.members)
          end
          @committed_membership = committed
          callback = @member_removed
        end
      end
      if changed
        Log.info { uri ? "Leader: #{uri} (term #{@core.term})" : "No leader (term #{@core.term})" }
        @leader_changed.try_send?(nil)
      end
      log_seeds_if_different(committed)
      log_trust_moved
      log_bootstrap_wait
      log_outsiders
      request_etcd_isr if @core.bootstrap_wait.try &.etcd_isr_unread?
      removed.each do |id|
        Log.info { "Node #{id.to_s(36)} was removed from the cluster" }
        # Broker code, keep it off the raft context
        callback.try { |cb| Fiber::ExecutionContext.default.spawn(name: "raft member removed") { cb.call(id) } }
      end
      @serving.swap(@core.serving_leader?)
      @role.set(current_role(leader, uri, term))
    end

    private def current_role(leader : Bool, uri : String?, term : Int64) : Election::Role
      if leader
        @core.serving_leader? ? Election::Lead.new(term) : Election::NoLeader.new(term)
      elsif uri
        Election::Follow.new(uri, term)
      else
        Election::NoLeader.new(term)
      end
    end

    # Voters at other addresses than the membership lists are only counted
    # after a long time without a leader, see Core#trusting_moved?.
    private def log_trust_moved : Nil
      trusting = @core.trusting_moved?
      return if trusting == @logged_trust_moved
      @logged_trust_moved = trusting
      if trusting
        moved = @core.moved_from.try { |from| ", including this node, which the membership lists at #{from}" } || ""
        Log.warn do
          "No leader for #{@election_timeout * Core::MOVED_TRUST_AFTER}: counting voters at other addresses " \
          "than the cluster membership lists#{moved}. The leader elected records the new addresses, " \
          "see \"Changing a node's address\" in docs/clustering.md"
        end
      else
        Log.info { "Leader found, counting only voters at their listed addresses again" }
      end
    end

    # Reads it off the event loop, as etcd may be slow, and again while etcd
    # doesn't answer, so every seed gets it
    private def request_etcd_isr : Nil
      return if @etcd_isr_requested
      @etcd_isr_requested = true
      read = @etcd_isr || return
      Fiber::ExecutionContext.default.spawn(name: "raft etcd ISR") do
        warned = false
        until isr = read.call
          unless warned
            Log.warn do
              "No first leader: several seeds have broker data, and etcd, which has the ISR that tells whose is " \
              "current, doesn't answer. Retrying. Start etcd, or empty the data dirs of all but one of them, see " \
              "\"Forming a cluster\" in docs/clustering.md"
            end
            warned = true
          end
          select
          when @stopped.receive? then break
          when timeout(ETCD_ISR_RETRY)
          end
        end
        @events.send EtcdIsr.new(isr) if isr
      rescue Channel::ClosedError
      end
    end

    # Why a new cluster hasn't elected its first leader, see
    # Core#bootstrap_choice, logged when it changes
    # The votes asked for and answered, which elect the leader, and what the
    # seeds tell each other to agree on the first one
    private def log_election(to : Int32, msg : Message) : Nil
      case msg
      when RequestVote
        Log.debug { "Asking #{to.to_s(36)} for a #{vote_kind(msg.pre_vote, msg.transfer)} in term #{msg.term}" }
      when VoteResponse
        Log.debug do
          "#{msg.granted ? "Granted" : "Refused"} #{to.to_s(36)} a #{vote_kind(msg.pre_vote, false)} in term " \
          "#{msg.term}, with log index #{@core.last_index}, ISR #{@core.latest_isr.try &.map(&.to_s(36))}, " \
          "first leader #{@core.bootstrap_choice.try(&.to_s(36)) || "not agreed"}"
        end
      when SeedInfo
        Log.debug { "Telling seed #{to.to_s(36)} this node's data and log, knowing every seed: #{!msg.seeds.nil?}" }
      end
    end

    private def vote_kind(pre_vote : Bool, transfer : Bool) : String
      pre_vote ? "pre-vote" : (transfer ? "vote for a transfer" : "vote")
    end

    private def log_bootstrap_wait : Nil
      wait = @core.bootstrap_wait
      return if wait == @logged_bootstrap_wait
      @logged_bootstrap_wait = wait
      unless wait
        @core.bootstrap_choice.try { |id| Log.debug { "First leader agreed: #{id.to_s(36)}" } }
        return
      end
      if wait.seeds_differ?
        Log.warn do
          "No first leader: #{wait.message}. Give every node the same seeds, see \"Forming a cluster\" in " \
          "docs/clustering.md"
        end
      elsif wait.blocked?
        Log.warn do
          "No first leader: #{wait.message}. Keep etcd_endpoints set until the cluster has a leader, or empty " \
          "the data dirs of all but one of them, see \"Forming a cluster\" in docs/clustering.md"
        end
      else
        Log.info { "No first leader yet: #{wait.message}" }
      end
    end

    # Logged once per node
    private def log_outsiders : Nil
      @core.each_outsider do |id, address|
        next unless @logged_outsiders.add?(id)
        Log.warn do
          "Node #{id.to_s(36)} at #{address} has this node as a seed but isn't a member, so it waits. Add it with " \
          "add_cluster_member, or if it was meant to form the cluster with the others, it has other seeds than " \
          "they had, see \"Forming a cluster\" in docs/clustering.md"
        end
      end
    end

    private def log_membership_change(before : Membership?, after : Membership?) : Nil
      return unless before && after
      after.addresses.each do |id, address|
        old = before.addresses[id]?
        next if old.nil? || old == address
        Log.info { "Node #{id.to_s(36)} moved from #{old} to #{address}" }
      end
    end

    # Seeds that differ from the membership are normal, e.g. on a node that
    # joined through one member, but worth knowing about.
    private def log_seeds_if_different(membership : Membership?) : Nil
      return if @logged_seeds || membership.nil?
      @logged_seeds = true
      return if membership.addresses.values.to_set == @seeds
      Log.info do
        "Using the cluster membership from the raft log (voters: #{describe(membership, membership.voters)}; " \
        "learners: #{describe(membership, membership.learners)}), the configured seeds " \
        "(#{@seeds.to_a.sort.join(", ")}) are only used to form or join a cluster"
      end
    end

    private def describe(membership : Membership, ids : Set(Int32)) : String
      ids.map { |id| "#{membership.addresses[id]? || "?"} (#{id.to_s(36)})" }.sort!.join(", ")
    end
  end
end
