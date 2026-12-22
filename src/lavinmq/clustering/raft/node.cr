require "json"
require "./core"
require "./storage"
require "./transport"
require "../../config"
require "../../logger"
require "../../../stdlib/channel"

module LavinMQ::Clustering::Raft
  # A leadership transfer that was accepted, to `target` in `term`.
  record Transfer, target : Int32, address : String, term : Int64 do
    def to_json(json : JSON::Builder) : Nil
      json.object do
        json.field "target", @address
        json.field "node_id", @target.to_s(36)
        json.field "term", @term
      end
    end
  end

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

    # Only leaders report peer progress.
    def to_json(json : JSON::Builder, *, local : Bool = false) : Nil
      leading = role.leader?
      json.object do
        json.field "leader", leader.try { |l| address_of(l) || l.to_s(36) }
        json.field "term", term
        if !leading || local
          json.field "local", true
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

    @events = Channel(Event).new(EVENT_QUEUE_SIZE)
    @pending = Array(Pending).new
    # Proposals held back while leadership is being transferred
    @deferred = Array(DeferredProposal).new
    # Closed on step-down so ISR callers and leadership watchers wake immediately,
    # even when the event queue is full.
    @leadership_lost : Channel(Nil)? = nil
    @leadership_term = 0i64
    @role : BrokerRole
    @committed_membership : Membership? = nil
    @last_published_leader_uri : String? = nil
    @member_removed : (Int32 -> Nil)? = nil
    @transfer_requested : (String? -> Transfer | String)? = nil
    # Closed and replaced whenever the state changes, see #publish_state
    @state_published = Channel(Nil).new
    # Guards @core (only during non-blocking steps, never across select or disk I/O),
    # @role, @leadership_lost, @member_removed, @transfer_requested and
    # @state_published.
    @core_lock = Mutex.new
    @stopped = Channel(Nil).new
    @transport : TCPTransport? = nil
    @synced_peers = Set(String).new
    # The Core#version last published, nil before the first flush
    @published_version : UInt64? = nil
    @election_timeout : Time::Span
    @id : Int32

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
                   @election_timeout : Time::Span, heartbeat_interval : Time::Span)
      @id = state.node_id
      @core = Core.new(@id, @address, uri, @election_timeout, heartbeat_interval,
        Time.instant, state)
      @role = NoLeader.new(@core.term)
      @committed_membership = @core.committed_membership
      if (listed = @core.latest_membership.try(&.addresses[@id]?)) && listed != @address
        Log.warn do
          "The cluster knows this node as #{listed}, not #{@address}: the other members can't reach it. Restore the " \
          "address, or remove the node and join it again as a new one, see docs/clustering.md"
        end
      end
    end

    # Serves raft on *server*, and connects to the peers, with a TCPTransport
    def run(server : TCPServer, password : String, on_replication : Proc(TCPSocket, Nil)? = nil) : Nil
      transport = TCPTransport.new(password, @id, @address, ->deliver(TransportEvent),
        connect_timeout: {@election_timeout, 1.second}.max,
        on_replication: on_replication, on_join: ->handle_join(Int32, String, Action, String))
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
      @core_lock.synchronize { @core.term }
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

    # Called on the leader when another member asks it to hand over
    # leadership, with the target it named. Returns the planned transfer or
    # why there is none.
    def on_transfer_requested(&block : String? -> Transfer | String) : Nil
      @core_lock.synchronize { @transfer_requested = block }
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

    # Join an existing cluster as a learner and promote to voter once synced.
    def join_cluster(peer : String, timeout : Time::Span) : String?
      return "Raft node unavailable" if @stopped.closed?
      return "Cannot join through this node's own address" if peer == @address
      transport = @transport || return "Raft transport unavailable"
      latest, committed = @core_lock.synchronize { {@core.latest_membership, @core.committed_membership} }
      action = if latest
                 return "This node was removed from the cluster" unless latest.includes?(@id)
                 if committed && committed.includes?(@id)
                   # Also as a voter: the member says if it knows this node
                   # at this address
                   Action::Promote
                 else
                   Action::Add
                 end
               else
                 Action::Add
               end
      case answer = ask(transport, peer, action, "", Time.instant + timeout)
      in String       then answer
      in JoinResponse then answer.detail if answer.result.refused?
      end
    end

    # Runs a lavinmqctl command on the leader, for a member that doesn't serve
    # the HTTP API: Remove or Transfer the *target* member, or for a Transfer
    # an empty target for any. Returns the leader's answer, with the Transfer
    # JSON for a Transfer, or why there's none.
    def ask_leader(action : Action, target : String, timeout : Time::Span) : JoinResponse | String
      return "Raft node unavailable" if @stopped.closed?
      transport = @transport || return "Raft transport unavailable"
      view = status || return "The raft node didn't answer in time, try again"
      leader = view.leader.try { |l| view.address_of(l) } || return "No leader is known, try again"
      ask(transport, leader, action, target, Time.instant + timeout)
    end

    # Follows redirects to the leader and retries until it accepts or refuses
    # the request or the deadline passes. Returns its answer or why there's
    # none. A node that was added continues with its promotion.
    private def ask(transport : TCPTransport, peer : String, action : Action, target : String,
                    deadline : Time::Instant) : JoinResponse | String
      redirects = 0
      waiting_for = ""
      loop do
        remaining = deadline - Time.instant
        return timed_out(action, waiting_for) unless remaining.positive?
        response = begin
          request(transport, peer, action, target, remaining)
        rescue ex : IO::TimeoutError
          # The member didn't answer before the deadline: the request timed out
          raise ex if Time.instant < deadline
          next
        end
        case response.result
        in .done?
          return response unless action.add?
          action = Action::Promote
        in .refused?
          return response
        in .redirect?
          redirects += 1
          return "Leader changed repeatedly, #{action.joins? ? "retry join_cluster" : "try again"}" if redirects > 3
          peer = response.detail
        in .retry?, .wait_for_isr?
          waiting_for = response.detail
          wait_before_retry(response.result, deadline) || return "Raft node stopped"
        end
      end
    rescue ex : TCPTransport::AuthError | IO::Error | Socket::Error | ArgumentError
      action.joins? ? "Cannot join through #{peer}: #{ex.message}" : "Cannot reach the leader at #{peer}: #{ex.message}"
    end

    private def wait_before_retry(result : JoinResult, deadline : Time::Instant) : Bool
      if result.wait_for_isr? && await_isr(deadline)
        return !@stopped.closed?
      end
      select
      when @stopped.receive?
        false
      when timeout((deadline - Time.instant).clamp(Time::Span.zero, 250.milliseconds))
        true
      end
    end

    private def request(transport, peer, action, target, remaining) : JoinResponse
      # This node leads, but doesn't serve the API yet
      return handle_join(@id, @address, action, target) if peer == @address
      transport.request_join(peer, action, remaining, target)
    end

    # A learner is promoted once the leader has added it to the ISR, which
    # takes as long as copying the broker data. The learner sees that commit
    # in its own log, so it waits for it here instead of asking the leader.
    # Returns true once the local log changed (or the deadline passed or the
    # node stopped), false if the local log wasn't waiting on the ISR so the
    # caller backs off before retrying.
    private def await_isr(deadline : Time::Instant) : Bool
      waited = false
      loop do
        published = @core_lock.synchronize do
          return waited if @core.committed_isr.try(&.includes?(@id))
          if m = @core.latest_membership
            return waited unless m.learner?(@id)
          end
          @state_published
        end
        remaining = deadline - Time.instant
        return true unless remaining.positive?
        waited = true
        select
        when published.receive?
        when @stopped.receive? then return true
        when timeout(remaining) then return true
        end
      end
    end

    private def timed_out(action : Action, waiting_for : String) : String
      if action.joins?
        return "Timed out joining the cluster, retry join_cluster to resume" if waiting_for.empty?
        "Timed out joining the cluster: #{waiting_for}. Retry join_cluster to resume, or try another member"
      else
        return "Timed out waiting for the leader, try again" if waiting_for.empty?
        "Timed out waiting for the leader: #{waiting_for}"
      end
    end

    # Runs on a separate authenticated connection, never on the event loop.
    # Only the requesting node's own identity can be admitted or promoted.
    private def handle_join(id : Int32, address : String, action : Action, target : String) : JoinResponse
      view = status || return JoinResponse.new(:retry)
      unless view.role.leader?
        leader = view.leader.try { |l| view.address_of(l) }
        return JoinResponse.new(:redirect, leader) if leader
        # Often only for a moment, during an election: the joining node
        # retries until its own timeout
        return JoinResponse.new(:retry, "#{@address} knows no leader")
      end
      committed = @core_lock.synchronize { @core.committed_membership } || return JoinResponse.new(:retry)
      # As in the API, a command doesn't wait for a pending change to commit
      return handle_command(view, committed, id, address, action, target) unless action.joins?
      return JoinResponse.new(:retry) unless committed == view.membership
      if committed.includes?(id)
        return JoinResponse.new(:refused, "Node id already in use at another address") unless committed.addresses[id] == address
        return JoinResponse.new(:done) unless action.promote? && committed.learner?(id)
        join_result(change(MembershipChange::Promote, id))
      elsif action.add?
        admit_learner(id, address)
      else
        JoinResponse.new(:refused, "This node is not a member of that cluster")
      end
    end

    # A lavinmqctl command that another member runs on the leader. Its id
    # isn't secret, but a node that was removed is told so.
    private def handle_command(view : Status, committed : Membership, id : Int32, address : String,
                               action : Action, target : String) : JoinResponse
      unless committed.addresses[id]? == address
        return JoinResponse.new(:refused, "#{address} is not a member of the cluster")
      end
      if action.remove?
        member = view.resolve(target) || return JoinResponse.new(:refused, "#{target} is not a member of the cluster")
        case error = remove_member(member)
        in nil
          JoinResponse.new(:done)
        in MembershipError::NotLeader, MembershipError::NotServing
          # Leadership is changing, ask the next leader. The API refuses a
          # pending change instead of waiting for it, and so does this.
          JoinResponse.new(:retry, error.message)
        in MembershipError
          JoinResponse.new(:refused, error.message)
        end
      else
        handler = @core_lock.synchronize { @transfer_requested } ||
                  return JoinResponse.new(:refused, "This node can't hand over leadership")
        case plan = handler.call(target.presence)
        in Transfer then JoinResponse.new(:done, plan.to_json)
        in String   then JoinResponse.new(:refused, plan)
        end
      end
    end

    private def admit_learner(id : Int32, address : String) : JoinResponse
      probed = @transport.try(&.probe(address)) || return JoinResponse.new(:refused, "Couldn't reach #{address}, check advertised_uri")
      return JoinResponse.new(:refused, "Another node answered at #{address}") unless probed == id
      join_result(change(MembershipChange::AddLearner, id, address))
    end

    private def join_result(error : MembershipError?) : JoinResponse
      case error
      when nil
        JoinResponse.new(:done)
      when MembershipError::NotInIsr
        JoinResponse.new(:wait_for_isr, error.message)
      when MembershipError::NotCaughtUp, MembershipError::Pending, MembershipError::Lost,
           MembershipError::NotServing, MembershipError::NotLeader, MembershipError::AlreadyMember
        JoinResponse.new(:retry, error.message)
      else
        JoinResponse.new(:refused, error.message)
      end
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

    # Hand leadership over to a caught-up in-sync voter, the chosen one or any,
    # so the cluster fails over without waiting for an election timeout.
    def transfer_leadership(target : Int32? = nil) : TransferRefusal?
      reply = Channel(TransferRefusal?).new(1)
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

    def write_metrics(writer) : Nil
      return if @stopped.closed?
      is_leader, term, isr_size, peers = @core_lock.synchronize do
        peer_map = Hash(Int32, Bool).new
        @core.peers.each { |p| peer_map[p] = @core.connected?(p) }
        {@core.role.leader?, @core.term, @core.committed_isr.try(&.size), peer_map}
      end
      writer.write({name: "clustering_is_leader", value: is_leader ? 1 : 0, type: "gauge",
                    help: "Whether this node is the leader"})
      writer.write({name: "clustering_term", value: term, type: "gauge",
                    help: "Current election term"})
      if size = isr_size
        writer.write({name: "clustering_isr_size", value: size, type: "gauge",
                      help: "Number of nodes in the committed in-sync replica set"})
      end
      unless peers.empty?
        writer.write_header("clustering_peer_connected", "gauge", "Whether this node is connected to a cluster member")
        peers.each do |id, connected|
          writer.write_value("clustering_peer_connected", connected ? 1 : 0, {id: id.to_s(36)})
        end
      end
    end

    private def leader_action(&block : ->) : Channel(Nil)?
      return unless @transport
      term, lost = @core_lock.synchronize { {@leadership_term, @leadership_lost} }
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
        @storage.close
        @stopped.close
      end
      @transport.try &.close
    end

    # Sleeps until a message or request arrives, or until the Core's next
    # deadline, e.g. a heartbeat or an election timeout.
    private def event_loop : Nil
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
      @storage.close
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

    private def save : Nil
      stepped_down = false
      state = @core_lock.synchronize do
        if !@core.role.leader? && !@leadership_lost.nil?
          Log.info { "No leader (term #{@leadership_term}), stepping down before saving raft state" }
          end_leadership_locked
          @role = NoLeader.new(@core.term)
          stepped_down = true
        end
        @core.hard_state
      end
      if stepped_down
        @role_changed.try_send?(nil)
        fail_proposals
      end
      @storage.save(state)
      @core_lock.synchronize { @core.persisted(Time.instant) }
    rescue ex
      Log.fatal(exception: ex) { "Could not persist raft state to #{@storage.path}" }
      exit 1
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
      changed_leader, uri, term, removed, callback, role_updated, published = @core_lock.synchronize do
        publish_state_locked
      end
      published.close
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
      published = @state_published
      @state_published = Channel(Nil).new
      {changed_leader, uri, term, removed, callback, role_updated, published}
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
