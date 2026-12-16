require "json"
require "./core"
require "./storage"
require "./transport"
require "../../config"
require "../../logger"
require "../../../stdlib/channel"

module LavinMQ::Clustering::Raft
  # A leadership transfer that was accepted, to `target` in `term`.
  record Transfer, target : Int32, address : String, term : Int64

  # A snapshot of the cluster as this node sees it, see Node#status. Only
  # the leader knows `match_index`.
  record Status, id : Int32, address : String, role : Role, term : Int64,
    leader : Int32?, membership : Membership?,
    match_index : Hash(Int32, Int64), last_index : Int64,
    committed_isr : Set(Int32)?, leader_heard_ago : Time::Span? = nil,
    connected : Set(Int32) = Set(Int32).new do
    # The member a clustering id (base 36, as shown) or a cluster address refers to
    def resolve(ref : String) : Int32?
      members = addresses
      if id = ref.to_i?(36)
        return id if members.has_key?(id)
      end
      members.key_for?(ref) || members.key_for?(Config.normalize_cluster_address(ref))
    end

    # The members by clustering id, only this node before it has a membership
    def addresses : Hash(Int32, String)
      membership.try(&.addresses) || {@id => @address}
    end

    def address_of(id : Int32) : String?
      membership.try(&.addresses[id]?) || (@address if id == @id)
    end

    def caught_up?(member : Int32) : Bool
      member == id || (match_index[member]? || 0i64) >= last_index
    end

    # Only leaders report peer progress. In local responses, `leader_serving`
    # distinguishes election from observed service.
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
                json.field "role", membership.try { |m| m.learner?(member) ? "learner" : "voter" } || "pending"
                json.field "in_isr", committed_isr.try(&.includes?(member)) || false
                json.field "match_index", leading ? (me ? last_index : match_index[member]?) : nil
                json.field "caught_up", leading ? caught_up?(member) : nil
                json.field "leader", member == leader
                json.field "connected", connected.includes?(member)
              end
            end
          end
        end
      end
    end
  end

  # Prometheus metrics. Leader contact is zero on the leader and nil before
  # first contact. Save buckets are noncumulative with a final overflow bucket.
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

  # One event loop owns Core and ticks it on events and deadlines. Persist dirty
  # state before sending the corresponding messages.
  class Node
    Log = LavinMQ::Log.for "clustering.raft"

    # A proposal that's answered once its entry is committed, or lost
    private record Pending, index : Int64, term : Int64, done : Bool ->
    private record DeferredProposal, isr : Set(Int32), reply : Channel(Bool)
    private alias Event = TransportEvent | Proc(Nil)

    # A leader may serve only after committing an entry in its term. Include the
    # term so the runner can detect re-election even if it missed the
    # intervening role change.
    record Lead, term : Int64
    record Follow, uri : String, term : Int64
    record NoLeader, term : Int64
    alias BrokerRole = Lead | Follow | NoLeader

    getter role_changed = Channel(Nil).new(1)

    EVENT_QUEUE_SIZE = 256
    # Upper bounds, in seconds, of the storage save (fsync) histogram
    SAVE_BUCKETS = {0.001, 0.002, 0.004, 0.008, 0.016, 0.032, 0.064, 0.128, 0.256, 0.512, 1.024, 2.048, 4.096, 8.192}

    @saves = Channel(HardState).new
    @saved = Channel(Float64 | Exception).new(1)
    @durable_term : Int64
    @events = Channel(Event).new(EVENT_QUEUE_SIZE)
    @pending = Array(Pending).new
    # Proposals held back while leadership is being transferred
    @deferred = Array(DeferredProposal).new
    # Closed on step-down so ISR callers and leadership watchers wake immediately,
    # even when the event queue is full or disk is stuck.
    @leadership_lost : Channel(Nil)? = nil
    @leadership_term = 0i64
    @role : BrokerRole
    @committed_membership : Membership? = nil
    @last_published_leader_uri : String? = nil
    @member_removed : (Int32 -> Nil)? = nil
    # Guards @core (only during non-blocking steps, never across select or disk I/O),
    # @role, @leadership_lost, @member_removed, and save metrics.
    @core_lock = Mutex.new
    @stopped = Channel(Nil).new
    @transport : TCPTransport? = nil
    @synced_peers = Set(String).new
    # The Core#version last published, nil before the first flush
    @published_version : UInt64? = nil
    @election_timeout : Time::Span
    @heartbeat_interval : Time::Span
    @id : Int32
    # Metrics count re-election in a new term as a leader change.
    @last_leader : Tuple(Int32, Int64)? = nil
    @leader_changes = 0_u64
    @save_buckets = Array(UInt64).new(SAVE_BUCKETS.size + 1, 0_u64)
    @save_count = 0_u64
    @save_sum = 0.0

    # Isolate Raft from busy broker threads so heartbeats meet election
    # deadlines. Execution contexts cannot be stopped, so nodes in the same
    # process share one.
    @@execution_context : Fiber::ExecutionContext::Concurrent? = nil
    @@execution_context_lock = Mutex.new

    private def execution_context : Fiber::ExecutionContext::Concurrent
      @@execution_context_lock.synchronize { @@execution_context ||= Fiber::ExecutionContext::Concurrent.new("Raft") }
    end

    # Load *state* from *storage*. Raft uses *address* and followers use *uri*
    # for replication.
    def initialize(@storage : Storage, *, state : HardState, @address : String, uri : String,
                   @election_timeout : Time::Span, @heartbeat_interval : Time::Span)
      @durable_term = state.term
      @id = state.node_id
      @core = Core.new(@id, @address, uri, @election_timeout, @heartbeat_interval,
        Time.instant, state)
      @role = NoLeader.new(@core.term)
      @committed_membership = @core.committed_membership
    end

    # Serves raft on *server*, and connects to the peers, with a TCPTransport
    def run(server : TCPServer, password : String, on_replication : Proc(TCPSocket, Nil)? = nil) : Nil
      transport = TCPTransport.new(password, @id, @address, ->deliver(TransportEvent),
        on_replication: on_replication, on_join: ->handle_join(Int32, String, JoinAction))
      execution_context.spawn(name: "Cluster listener") { transport.listen(server) }
      @transport = transport
      execution_context.spawn(name: "raft node #{@id.to_s(36)}") { event_loop }
    end

    # Called by the transport for every received message and connection change.
    def deliver(event : TransportEvent) : Nil
      @events.send event
    rescue Channel::ClosedError
    end

    def role : BrokerRole
      @core_lock.synchronize { @role }
    end

    # Channel closed when leadership ends (for *term* if given, else the current term).
    # Returns nil if not leading in that term.
    def leadership_lost(term : Int64? = nil) : Channel(Nil)?
      @core_lock.synchronize do
        next unless lost = @leadership_lost
        next if term && @role != Lead.new(term)
        lost
      end
    end

    def leader_uri : String?
      @core_lock.synchronize { @core.leader_uri }
    end

    def leader? : Bool
      @core_lock.synchronize { !@leadership_lost.nil? }
    end

    def term : Int64
      @core_lock.synchronize { @durable_term }
    end

    def committed_isr : Set(Int32)?
      @core_lock.synchronize { @core.committed_isr }
    end

    # The membership in effect, committed or not. Nil while pending.
    def membership : Membership?
      @core_lock.synchronize { @core.latest_membership }
    end

    # Whether the node with this clustering id is part of the cluster, as
    # voter or learner. True while there's no membership yet.
    def member?(id : Int32) : Bool
      return true if id == @id
      @core_lock.synchronize { (m = @core.latest_membership).nil? || m.includes?(id) }
    end

    # Called, in a fiber of its own, with the clustering id of every node
    # that a committed membership change removed
    def on_member_removed(&block : Int32 -> Nil) : Nil
      @core_lock.synchronize { @member_removed = block }
    end

    # Replicate an ISR change. Blocks until committed (true) or until this
    # node stops being the leader of the term it was proposed in (false).
    def propose_isr(isr : Set(Int32)) : Bool
      reply = Channel(Bool).new(1)
      lost = leader_action { propose(DeferredProposal.new(isr, reply)) } || return false
      await reply, false, lost
    end

    def bootstrap : Bool
      reply = Channel(Bool).new(1)
      @events.send(-> do
        if @core.bootstrap(Time.instant)
          @pending << pending(@core.last_index, reply)
        else
          reply.send(false)
        end
        nil
      end)
      await reply, false
    rescue Channel::ClosedError
      false
    end

    # Join an existing cluster as a learner, and promote to voter unless *learner*.
    def join_cluster(peer : String, learner : Bool, timeout : Time::Span) : String?
      return "Raft node unavailable" if @stopped.closed?
      transport = @transport || return "Raft transport unavailable"
      promote = !learner
      latest, committed = @core_lock.synchronize { {@core.latest_membership, @core.committed_membership} }
      action = if latest
                 return "This node was removed from the cluster" unless latest.includes?(@id)
                 if committed && committed.includes?(@id)
                   return if !promote || committed.voter?(@id)
                   JoinAction::Promote
                 else
                   JoinAction::Add
                 end
               else
                 JoinAction::Add
               end
      request_membership(transport, peer, action, promote, Time.instant + timeout)
    end

    private def request_membership(transport : TCPTransport, peer : String, action : JoinAction,
                                   promote : Bool, deadline : Time::Instant) : String?
      redirects = 0
      loop do
        remaining = deadline - Time.instant
        return "Timed out joining the cluster, retry join_cluster to resume" unless remaining.positive?
        response = transport.request_join(peer, action, remaining)
        case response.result
        in .done?
          if promote && !action.promote?
            action = JoinAction::Promote
          else
            return
          end
        in .refused?
          return response.detail
        in .redirect?
          redirects += 1
          return "Leader changed repeatedly, retry join_cluster" if redirects > 3
          peer = response.detail
        in .retry?
          select
          when @stopped.receive? then return "Raft node stopped"
          when timeout((deadline - Time.instant).clamp(Time::Span.zero, 250.milliseconds))
          end
        end
      end
    rescue TCPTransport::SelfConnection
      "Cannot join through this node's own address"
    rescue ex : TCPTransport::AuthError | IO::Error | Socket::Error | ArgumentError
      "Cannot join through #{peer}: #{ex.message}"
    end

    # Runs on a separate authenticated connection, never on the event loop.
    # Only the requesting node's own identity can be admitted or promoted.
    private def handle_join(id : Int32, address : String, action : JoinAction) : JoinResponse
      view = status || return JoinResponse.new(:retry)
      unless view.role.leader?
        leader = view.leader.try { |l| view.address_of(l) }
        return leader ? JoinResponse.new(:redirect, leader) : JoinResponse.new(:refused, "No known leader, try another member")
      end
      committed = @core_lock.synchronize { @core.committed_membership }
      return JoinResponse.new(:retry) unless committed && committed == view.membership
      if committed.includes?(id)
        return JoinResponse.new(:refused, "Node id already in use at another address") unless committed.addresses[id] == address
        return JoinResponse.new(:done) unless action.promote? && committed.learner?(id)
        error = promote(id)
      elsif action.add?
        error = add_learner(address, expected_id: id)
      else
        return JoinResponse.new(:refused, "This node is not a member of that cluster")
      end
      join_result(error)
    end

    private def join_result(error : MembershipError?) : JoinResponse
      case error
      when nil
        JoinResponse.new(:done)
      when MembershipError::NotInIsr, MembershipError::NotCaughtUp, MembershipError::Pending, MembershipError::Lost,
           MembershipError::NotServing, MembershipError::NotLeader, MembershipError::AlreadyMember
        JoinResponse.new(:retry)
      else
        JoinResponse.new(:refused, error.message)
      end
    end

    # Probe the running node for its ID before adding it as a learner.
    # Membership changes return nil on commit or a MembershipError.
    def add_learner(address : String, expected_id : Int32? = nil) : MembershipError?
      return MembershipError::NotLeader unless leader?
      id = @transport.try(&.probe(address)) || return MembershipError::Unreachable
      return MembershipError::AddressInUse if expected_id && expected_id != id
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
      lost = leader_action do
        case result = @core.propose_membership(change, id, Time.instant, address)
        in Int64           then @pending << pending(result, reply)
        in MembershipError then reply.send result
        end
      end || return MembershipError::NotLeader
      await reply, MembershipError::Lost, lost
    end

    # Hand leadership over to a caught up in-sync voter, the chosen one or any,
    # so the cluster fails over without waiting for an election timeout.
    def transfer_leadership(target : Int32? = nil) : Symbol | TransferRefusal
      reply = Channel(Symbol | TransferRefusal).new(1)
      lost = leader_action { reply.send @core.transfer_leadership(target) } || return TransferRefusal::NotLeader
      await reply, TransferRefusal::NotLeader, lost
    end

    # The voter #transfer_leadership would hand over to, with the term it was
    # checked in, or why it can't, see Core#transfer_check.
    def transfer_check(target : Int32? = nil) : Transfer | TransferRefusal
      @core_lock.synchronize do
        return TransferRefusal::NotLeader unless @leadership_lost
        case peer = @core.transfer_check(target)
        in TransferRefusal then peer
        in Int32           then Transfer.new(peer, @core.address_of(peer) || peer.to_s(36), @core.term)
        end
      end
    end

    def status : Status?
      return if @stopped.closed?
      @core_lock.synchronize do
        match_index = Hash(Int32, Int64).new
        connected = Set{@id}
        leading = @core.role.leader?
        @core.peers.each do |p|
          # in_isr and caught_up stay true for a member that went down on an
          # idle cluster, so the leader also requires a recent answer
          connected << p if @core.connected?(p) && (!leading || @core.responsive?(p))
          match_index[p] = @core.match_index(p) if leading
        end
        Status.new(@id, @address, @core.role, @core.term, @core.leader,
          @core.latest_membership, match_index,
          @core.last_index, @core.committed_isr, @core.leader_heard_ago(Time.instant), connected)
      end
    end

    def metrics : Metrics?
      return if @stopped.closed?
      @core_lock.synchronize do
        peers = Hash(Int32, Bool).new
        @core.peers.each { |p| peers[p] = @core.connected?(p) }
        contact = @core.role.leader? ? Time::Span.zero : @core.leader_heard_ago(Time.instant)
        pending = @core.role.leader? ? @core.last_index - @core.commit_index : 0_i64
        Metrics.new(@core.leader, @core.role.leader?, @core.term, @leader_changes, contact,
          pending, peers, @core.committed_isr.try(&.size),
          @save_buckets.dup, @save_count, @save_sum)
      end
    end

    private def leader_action(&block : ->) : Channel(Nil)?
      return unless @transport
      term, lost = @core_lock.synchronize { {@durable_term, @leadership_lost} }
      return unless lost
      action = -> do
        block.call if @core.term == term && @core.role.leader?
        nil
      end
      select
      when @events.send(action)
        lost
      when lost.receive?
        nil
      end
    rescue Channel::ClosedError
      nil
    end

    private def await(reply : Channel(T), default : T, cancelled = @stopped) : T forall T
      select
      when result = reply.receive
        result
      when cancelled.receive?
        # A committed reply may already be buffered when leadership ends.
        select
        when result = reply.receive then result
        else
          default
        end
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
      worker = Fiber::ExecutionContext::Isolated.new("Raft storage") { save_loop }
      loop do
        wait = @core_lock.synchronize { @core.next_deadline(Time.instant) } - Time.instant
        if wait > Time::Span.zero
          select
          when event = @events.receive?
            break unless event
            @core_lock.synchronize { handle(event) }
          when timeout(wait)
          end
        end
        open = @core_lock.synchronize do
          break false unless handle_queued
          @core.tick(Time.instant)
          propose_deferred
          true
        end
        break unless open
        flush
      end
    rescue ex
      # Without this fiber the node stays up but never takes part again, so
      # let a supervisor restart it instead
      Log.fatal(exception: ex) { "Raft node failed" }
      exit 1
    ensure
      @saves.close
      worker.try &.wait
      fail_proposals
      @core_lock.synchronize do
        end_leadership_locked
        @role = NoLeader.new(@core.term)
      end
      @role_changed.try_send?(nil)
      @stopped.close
    end

    # Process queued acks before ticking after a stall to avoid a spurious
    # step-down. Limit the batch so ticks still run under load. False on close.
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

    # Called under @core_lock.
    private def handle(event : Event) : Nil
      case event
      in Message
        @core.step(event, Time.instant)
      in Connected
        Log.debug { "#{event.address} (#{event.id.to_s(36)}) connected" }
        @core.connected(event.id, event.address, Time.instant)
      in Disconnected
        @core.disconnected(event.id, event.address)
      in Proc(Nil)
        event.call
      end
    end

    private def propose(event : DeferredProposal) : Nil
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
      @deferred = Array(DeferredProposal).new
      deferred.each { |event| propose(event) }
    end

    private def observe_save(seconds : Float64) : Nil
      bucket = SAVE_BUCKETS.index { |le| seconds <= le } || SAVE_BUCKETS.size
      @save_buckets[bucket] += 1
      @save_count += 1
      @save_sum += seconds
    end

    private def flush : Nil
      save if @core_lock.synchronize { @core.dirty? }
      version, outbox, wanted, publish = @core_lock.synchronize do
        v = @core.version
        pub = v != @published_version
        {v, @core.take_outbox, pub ? @core.connect_to : nil, pub}
      end
      # Update peers first. The transport drops sends to unknown addresses.
      sync_transport(wanted) if wanted
      if transport = @transport
        outbox.each do |(to, msg)|
          log_election(to, msg)
          @core_lock.synchronize { @core.address_of(to) }.try { |address| transport.send(address, msg) }
        end
      end
      resolve_pending
      if publish
        @published_version = version
        publish_state
      end
      # After answering and sending, nothing waits for it, see Core#unsaved_commit?
      save if @core_lock.synchronize { @core.unsaved_commit? }
    end

    private def save_loop : Nil
      directory = nil
      while state = @saves.receive?
        started = Time.instant
        directory ||= File.open(@storage.dir)
        @storage.save(state, directory)
        @saved.send((Time.instant - started).total_seconds)
      end
    rescue ex
      @saved.send(ex)
    ensure
      directory.try &.close
    end

    private def save : Nil
      stepped_down = false
      state, can_probe, uri, peers = @core_lock.synchronize do
        if !@core.role.leader? && !@leadership_lost.nil?
          Log.info { "No leader (term #{@durable_term}), stepping down before saving raft state" }
          end_leadership_locked
          @role = NoLeader.new(@durable_term)
          stepped_down = true
        end
        probe = @core.role.leader? && @core.term == @durable_term
        addrs = probe ? @core.peers.compact_map { |p| @core.address_of(p) } : Array(String).new
        {@core.hard_state, probe, @core.uri, addrs}
      end
      if stepped_down
        @role_changed.try_send?(nil)
        fail_proposals
      end
      @saves.send state
      result = can_probe ? wait_for_leader_save(uri, peers) : @saved.receive
      raise result if result.is_a?(Exception)
      @core_lock.synchronize do
        observe_save(result)
        @durable_term = state.term
        @core.persisted(Time.instant)
      end
    rescue ex
      Log.fatal(exception: ex) { "Could not persist raft state to #{@storage.path}" }
      exit 1
    end

    # Keep sending empty heartbeats while a leader save is in flight. If the
    # save stalls past the election timeout, step down immediately.
    private def wait_for_leader_save(uri : String, peers : Array(String)) : Float64 | Exception
      deadline = Time.instant + @election_timeout
      probe = AppendEntries.new(@id, @durable_term, uri, 0_i64, 0_i64, Array(Entry).new, 0_i64)
      next_probe = Time.instant + @heartbeat_interval
      loop do
        now = Time.instant
        if now >= deadline
          Log.warn { "No leader (term #{@durable_term}), stepping down because saving raft state took at least #{@election_timeout}" }
          @core_lock.synchronize do
            @core.step_down(now)
            end_leadership_locked
            @role = NoLeader.new(@durable_term)
          end
          @role_changed.try_send?(nil)
          fail_proposals
          return @saved.receive
        end
        if now >= next_probe
          next_probe = now + @heartbeat_interval
          @transport.try { |t| peers.each { |addr| t.send(addr, probe) } }
        end
        wait = {next_probe, deadline}.min - Time.instant
        next unless wait.positive?
        select
        when result = @saved.receive then return result
        when timeout(wait)
        end
      end
    end

    # Called under @core_lock.
    private def end_leadership_locked : Nil
      @leadership_lost.try &.close
      @leadership_lost = nil
    end

    private def fail_proposals : Nil
      @pending.each &.done.call(false)
      @pending.clear
      @deferred.each &.reply.send(false)
      @deferred.clear
    end

    private def pending(index : Int64, reply : Channel(Bool)) : Pending
      Pending.new(index, @core.term, ->(committed : Bool) { reply.send committed })
    end

    private def pending(index : Int64, reply : Channel(MembershipError?)) : Pending
      Pending.new(index, @core.term, ->(committed : Bool) { reply.send(committed ? nil : MembershipError::Lost) })
    end

    private def resolve_pending : Nil
      return if @pending.empty?
      term, commit_index, leading = @core_lock.synchronize { {@core.term, @core.commit_index, @core.role.leader?} }
      @pending.reject! do |p|
        if p.term == term && commit_index >= p.index
          p.done.call(true)
          true
        elsif p.term != term || !leading
          p.done.call(false)
          true
        else
          false
        end
      end
    end

    private def sync_transport(wanted : Set(String)) : Nil
      transport = @transport || return
      return if wanted == @synced_peers
      @synced_peers = wanted
      transport.update_peers(wanted)
    end

    private def publish_state : Nil
      changed_leader, uri, term, removed, callback, role_updated = @core_lock.synchronize do
        publish_state_locked
      end
      if changed_leader
        Log.info { uri ? "Leader: #{uri} (term #{term})" : "No leader (term #{term})" }
      end
      removed.each do |id|
        Log.info { "Node #{id.to_s(36)} was removed from the cluster" }
        # Broker code, keep it off the raft context
        callback.try { |cb| Fiber::ExecutionContext.default.spawn(name: "raft member removed") { cb.call(id) } }
      end
      @role_changed.try_send?(nil) if role_updated
    end

    private def publish_state_locked
      if (leader_id = @core.leader) && {leader_id, @core.term} != @last_leader
        @last_leader = {leader_id, @core.term}
        @leader_changes += 1
      end
      uri = @core.leader_uri
      term = @core.term
      leader = @core.role.leader?
      changed_leader = uri != @last_published_leader_uri || leader != !@leadership_lost.nil?
      @last_published_leader_uri = uri
      update_leadership_locked(leader, term)
      removed, callback = track_committed_membership_locked(@core.committed_membership)
      new_role = current_role(leader, uri, term)
      role_updated = new_role != @role
      @role = new_role
      {changed_leader, uri, term, removed, callback, role_updated}
    end

    private def update_leadership_locked(leader : Bool, term : Int64) : Nil
      end_leadership_locked if !leader || term != @leadership_term
      if leader && @leadership_lost.nil?
        @leadership_lost = Channel(Nil).new
        @leadership_term = term
      end
    end

    private def track_committed_membership_locked(committed : Membership?) : {Array(Int32), Proc(Int32, Nil)?}
      removed = Array(Int32).new
      return {removed, nil} if committed == @committed_membership
      if (before = @committed_membership) && committed
        removed.concat(before.members - committed.members)
      end
      @committed_membership = committed
      {removed, @member_removed}
    end

    private def current_role(leader : Bool, uri : String?, term : Int64) : BrokerRole
      if leader
        @core.serving_leader? ? Lead.new(term) : NoLeader.new(term)
      elsif uri
        Follow.new(uri, term)
      else
        NoLeader.new(term)
      end
    end

    private def log_election(to : Int32, msg : Message) : Nil
      case msg
      when RequestVote
        Log.debug { "Asking #{to.to_s(36)} for a #{vote_kind(msg.pre_vote, msg.transfer)} in term #{msg.term}" }
      when VoteResponse
        Log.debug do
          last_index, latest_isr = @core_lock.synchronize { {@core.last_index, @core.latest_isr} }
          "#{msg.granted ? "Granted" : "Refused"} #{to.to_s(36)} a #{vote_kind(msg.pre_vote, false)} in term " \
          "#{msg.term}, with log index #{last_index}, ISR #{latest_isr.try &.map(&.to_s(36))}"
        end
      end
    end

    private def vote_kind(pre_vote : Bool, transfer : Bool) : String
      pre_vote ? "pre-vote" : (transfer ? "vote for a transfer" : "vote")
    end
  end
end
