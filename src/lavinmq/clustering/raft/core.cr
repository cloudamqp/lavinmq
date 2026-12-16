require "./messages"

module LavinMQ::Clustering::Raft
  enum Role
    Follower
    Candidate
    Leader
  end

  # Persist before sending messages. Keeping the node ID with its vote
  # prevents a node that lost its vote from voting twice in one term.
  record HardState, term : Int64, voted_for : Int32?,
    snapshot_index : Int64, snapshot_term : Int64, snapshot_isr : Set(Int32)?,
    entries : Array(Entry), snapshot_membership : Membership?, node_id : Int32

  enum TransferResult
    # TimeoutNow was sent to the target
    Sent
    # Send TimeoutNow once the target catches up.
    Pending
    NotLeader
    # See TransferRefusal for why
    NotEligible
  end

  # Why Core#transfer_check refused a leadership transfer.
  enum TransferRefusal
    NotLeader
    # The leader needs a commit in its term to know the latest committed ISR.
    NotServing
    IsLeader
    NotMember
    NotVoter
    NotInIsr
    # No reply within the election timeout or connected at the wrong address.
    Unresponsive
    NoEligibleVoter

    def message(target : String?) : String
      case self
      in NotLeader       then "This node is not the leader"
      in NotServing      then "The leader hasn't committed an entry in its term yet"
      in IsLeader        then "#{target} is the leader"
      in NotMember       then "#{target} is not a member"
      in NotVoter        then "#{target} is not a voter"
      in NotInIsr        then "#{target} is not in the in-sync replica set"
      in Unresponsive    then "#{target} hasn't answered the leader recently"
      in NoEligibleVoter then "No reachable voter is in the in-sync replica set"
      end
    end
  end

  enum MembershipError
    NotLeader
    NotServing
    Pending
    AlreadyMember
    NotLearner
    UnknownMember
    IsLeader
    NotInIsr
    NotCaughtUp
    AddressInUse
    # Couldn't probe the node for its clustering ID.
    Unreachable
    # The next leader may still commit the change.
    Lost

    def message : String
      case self
      in NotLeader     then "Not the leader"
      in NotServing    then "The leader hasn't committed an entry in its term yet"
      in Pending       then "Another membership change is pending"
      in AlreadyMember then "Already a member"
      in NotLearner    then "Not a learner"
      in UnknownMember then "Not a member"
      in IsLeader      then "The leader can't be removed, transfer leadership first"
      in NotInIsr      then "Not in the in-sync replica set yet"
      in NotCaughtUp   then "Not caught up with the leader's log yet"
      in AddressInUse  then "Another member has that address"
      in Unreachable   then "Couldn't reach the node, start it first"
      in Lost          then "Leadership was lost before the change was committed"
      end
    end
  end

  enum MembershipChange
    AddLearner
    Promote
    Remove
  end

  # Raft state machine for cluster membership and the in-sync replica set
  # (ISR). The caller supplies messages and time. When `dirty?`, persist
  # `hard_state` before sending anything from `outbox`.
  #
  # Only bootstrap creates the first voter. Other nodes join as learners.
  # Votes and pre-votes require the candidate to be in the voter's latest
  # ISR, unless the candidate's log is ahead: then the voter's ISR is out of
  # date. Leaders step down if they lose contact with a majority.
  #
  # After committing its term's no-op, the leader changes membership one
  # node at a time. Changes take effect on append and revert on truncation.
  # Removing a member also removes it from the ISR in the same entry.
  #
  # Voters normally count only at their registered address. A moved voter
  # rejoins as a learner until caught up and in sync. After `MOVED_TRUST_AFTER`
  # election timeouts without a leader, voters trust known IDs at new
  # addresses to recover quorum. This assumes a move, not a copied data dir.
  class Core
    private record Departing, index : Int64, deadline : Time::Instant, address : String
    # Committed ISR and membership through `index`, updated by #commit_to.
    private record Snapshot, index : Int64, term : Int64, isr : Set(Int32)?, membership : Membership?

    private class Progress
      property next_index : Int64
      # Last entry the peer is known to have.
      property match_index = 0i64
      # Check-quorum gives new peers one election timeout to reply.
      property last_ack : Time::Instant
      # Actual last reply, never seeded like last_ack.
      property answered : Time::Instant? = nil

      def initialize(@next_index : Int64, @last_ack : Time::Instant)
      end
    end

    # Allow time for a normal election before trusting moved voters.
    MOVED_TRUST_AFTER = 3

    getter id : Int32
    getter address : String
    getter term = 0i64
    getter voted_for : Int32? = nil
    getter role = Role::Follower
    getter leader : Int32? = nil
    getter leader_uri : String? = nil
    @outbox = Array(Tuple(Int32, Message)).new
    # Persist hard_state before sending the outbox.
    getter? dirty = false
    # Snapshot updates can wait. The entries are already durable on a
    # majority and may reappear as uncommitted after a crash.
    getter? unsaved_commit = false

    @snapshot = Snapshot.new(0i64, 0i64, nil, nil)
    @entries = Array(Entry).new
    @discovered = Hash(Int32, String).new
    # Advertised addresses of connected peers.
    @live = Hash(Int32, String).new
    @saving_live : Hash(Int32, String)?
    @peers = Array(Int32).new
    @voters = Set(Int32).new
    private record PendingTransfer, peer : Int32, deadline : Time::Instant
    @transfer_target : PendingTransfer? = nil
    # New entries could make the campaigning target's log stale.
    @timeout_now_until : Time::Instant? = nil
    # Keep notifying removed nodes until they acknowledge removal or time out.
    @departing = Hash(Int32, Departing).new
    @now : Time::Instant
    @votes = Set(Int32).new
    @pre_votes = Set(Int32).new
    @pre_voting = false
    @progress = Hash(Int32, Progress).new
    @term_start_index = 0i64
    @election_deadline : Time::Instant
    @heartbeat_due : Time::Instant
    @last_heard_leader : Time::Instant? = nil
    # Startup or last step-down, whichever came later.
    @leaderless_since : Time::Instant
    # Allow moved voters to campaign and count toward quorum until we hear
    # from a leader or record the new addresses ourselves.
    @trust_moved = false

    # Lets the owner skip publishing state and updating connections when
    # a heartbeat or ack changes neither.
    getter version = 0u64

    def initialize(@id : Int32, @address : String, @uri : String,
                   @election_timeout : Time::Span, @heartbeat_interval : Time::Span,
                   now : Time::Instant, state : HardState? = nil, @random : Random = Random.new)
      @now = now
      @leaderless_since = now
      if state
        @term = state.term
        @voted_for = state.voted_for
        @snapshot = Snapshot.new(state.snapshot_index, state.snapshot_term, state.snapshot_isr,
          state.snapshot_membership)
        @entries = state.entries.dup
      end
      @election_deadline = now + randomized_election_timeout
      @heartbeat_due = now
      refresh_membership
    end

    def hard_state : HardState
      HardState.new(@term, @voted_for, @snapshot.index, @snapshot.term, @snapshot.isr, @entries.dup,
        @snapshot.membership, @id)
    end

    # The outbox remains frozen during a save. Only contact and loss of
    # leadership may change, neither of which changes HardState.
    def heartbeat_during_save(now : Time::Instant) : AppendEntries?
      @now = now
      return unless @role.leader? && now >= @heartbeat_due
      @heartbeat_due = now + @heartbeat_interval
      AppendEntries.new(@id, @term, @uri, 0_i64, 0_i64, Array(Entry).new, 0_i64)
    end

    # Validate acks against connection events in arrival order. Replay the
    # events normally after the save, when membership changes are safe.
    def connection_during_save(id : Int32, address : String, connected : Bool) : Nil
      return unless @role.leader?
      live = @saving_live ||= @live.dup
      if connected
        live[id] = address
      elsif live[id]? == address
        live.delete(id)
      end
    end

    def contact_during_save(msg : AppendResponse, now : Time::Instant) : Nil
      return unless @role.leader? && msg.term == @term
      return unless connected?(msg.from) && at_home?(msg.from)
      progress = @progress[msg.from]? || return
      progress.last_ack = progress.answered = now
    end

    def supersedes_leader?(msg : Message) : Bool
      case msg
      in RequestVote
        msg.transfer && !msg.pre_vote && msg.term > @term
      in VoteResponse
        !(msg.pre_vote && msg.granted) && msg.term > @term
      in AppendEntries, InstallSnapshot
        msg.term >= @term
      in AppendResponse, CatchUp
        msg.term > @term
      in TimeoutNow
        false
      end
    end

    def check_saving_leader(now : Time::Instant, force : Bool) : Bool
      @now = now
      return false unless @role.leader? && (force || lost_quorum?(now))
      become_follower(@term, nil)
      @outbox.clear
      true
    end

    # Heartbeats and quorum checks continue while persistence blocks other timers.
    def save_deadline(now : Time::Instant) : Time::Instant
      deadline = @heartbeat_due
      @peers.each do |p|
        next unless counted?(p)
        expires = (@progress[p]? || next).last_ack + @election_timeout
        deadline = expires if now < expires < deadline
      end
      deadline
    end

    private def releasing_vote? : Bool
      @outbox.any? do |_, msg|
        next false unless msg.term == @term
        case msg
        when RequestVote  then !msg.pre_vote
        when VoteResponse then !msg.pre_vote && msg.granted
        else                   false
        end
      end
    end

    # Start the response window when the durable vote leaves the outbox.
    def persisted(now : Time::Instant? = nil) : Nil
      @saving_live = nil
      if now && releasing_vote?
        @election_deadline = now + randomized_election_timeout
      end
      @dirty = @unsaved_commit = false
    end

    def take_outbox : Array(Tuple(Int32, Message))
      msgs = @outbox
      @outbox = Array(Tuple(Int32, Message)).new
      msgs
    end

    def last_index : Int64
      @snapshot.index + @entries.size
    end

    def last_term : Int64
      @entries.last?.try(&.term) || @snapshot.term
    end

    # The ISR of the latest entry in the log, committed or not.
    def latest_isr : Set(Int32)?
      @entries.reverse_each { |e| e.isr.try { |isr| return isr } }
      @snapshot.isr
    end

    def commit_index : Int64
      @snapshot.index
    end

    def committed_isr : Set(Int32)?
      @snapshot.isr
    end

    # Latest membership, including pending changes. Nil until bootstrap or admission.
    def latest_membership : Membership?
      @entries.reverse_each { |e| e.membership.try { |m| return m } }
      @snapshot.membership
    end

    def committed_membership : Membership?
      @snapshot.membership
    end

    # Other voters and learners in the latest membership.
    def peers : Array(Int32)
      @peers
    end

    private def live_addresses : Hash(Int32, String)
      @saving_live || @live
    end

    def connected?(id : Int32) : Bool
      live_addresses.has_key?(id)
    end

    # Removed nodes still awaiting notification.
    def departing : Array(Int32)
      @departing.keys
    end

    def match_index(id : Int32) : Int64
      @progress[id]?.try(&.match_index) || 0i64
    end

    def voter?(id : Int32) : Bool
      @voters.includes?(id)
    end

    # This voter's registered address if it has moved.
    def moved_from : String?
      return unless @voters.includes?(@id)
      listed = latest_membership.try(&.addresses[@id]?) || return
      listed unless listed == @address
    end

    # Time since last leader contact, even after forgetting the leader.
    def leader_heard_ago(now : Time::Instant) : Time::Span?
      return if @role.leader?
      @last_heard_leader.try { |heard| now - heard }
    end

    # Time since the latest of startup, step-down or leader contact.
    def leaderless_for(now : Time::Instant) : Time::Span
      return Time::Span.zero if @role.leader?
      now - leaderless_start
    end

    private def leaderless_start : Time::Instant
      since = @leaderless_since
      @last_heard_leader.try { |heard| since = heard if heard > since }
      since
    end

    def trusting_moved? : Bool
      @trust_moved
    end

    # Whether the peer replied within the election timeout.
    def responsive?(id : Int32) : Bool
      return false unless @role.leader?
      answered = @progress[id]?.try(&.answered) || return false
      @now - answered < @election_timeout
    end

    def caught_up?(id : Int32) : Bool
      @role.leader? && match_index(id) >= last_index
    end

    def address_of(id : Int32) : String?
      live_addresses[id]? || latest_membership.try(&.addresses[id]?) || @departing[id]?.try(&.address)
    end

    # Keep a route to the leader even before a joining node has a membership
    # entry, so it can reply with an empty log.
    def connect_to : Set(String)
      addrs = Set(String).new
      @peers.each { |p| address_of(p).try { |a| addrs << a } }
      @departing.each_value { |d| addrs << d.address }
      @leader.try { |l| address_of(l).try { |a| addrs << a } }
      @discovered.each_value { |a| addrs << a }
      addrs.delete(@address)
      addrs
    end

    # Discovery only tells us where to dial. Wait for a connection back
    # before routing Raft messages to that address.
    def rediscover(id : Int32, address : String) : Bool
      m = latest_membership
      return false unless m && m.includes?(@id) && @peers.includes?(id)
      return true if @live.has_key?(id)
      @discovered[id] = address
      changed
      true
    end

    # The transport allows only one connected address per peer ID.
    def connected(id : Int32, address : String, now : Time::Instant) : Nil
      @now = now
      return if id == @id
      @discovered.delete(id)
      @live[id] = address
      changed
      manage_membership
    end

    def disconnected(id : Int32, address : String) : Nil
      return unless @live[id]? == address
      @live.delete(id)
      changed
    end

    # Bootstrap only a fresh node. Removal never makes a node fresh again.
    def bootstrap(now : Time::Instant) : Bool
      return false if @term > 0 || @voted_for || last_index > 0 || latest_membership || @leader
      @now = now
      @term = 1_i64
      @voted_for = @id
      become_leader(now)
      true
    end

    # Committing this term's no-op makes the ISR safe to act on.
    def serving_leader? : Bool
      @role.leader? && @snapshot.index >= @term_start_index
    end

    def quorum : Int32
      @voters.size // 2 + 1
    end

    # Append an ISR change excluding removed nodes. A leader can confirm it
    # when commit_index reaches the returned index in the same term.
    def propose(isr : Set(Int32), now : Time::Instant) : Int64?
      return unless @role.leader?
      @now = now
      if m = latest_membership
        isr = isr.select { |id| m.includes?(id) }.to_set
      end
      append Entry.new(@term, isr)
      advance_commit
      broadcast_append
      last_index
    end

    # Return the change's log index or the reason for refusal. As with
    # #propose, confirm only in the same term. Serialize changes after the
    # term's first commit so successive leaders can't form disjoint majorities.
    # ameba:disable Metrics/CyclomaticComplexity
    def propose_membership(change : MembershipChange, id : Int32, now : Time::Instant,
                           address : String? = nil) : Int64 | MembershipError
      return MembershipError::NotLeader unless @role.leader?
      @now = now
      return MembershipError::NotServing unless serving_leader?
      return MembershipError::Pending if membership_pending?
      current = latest_membership || return MembershipError::NotServing
      voters = current.voters.dup
      learners = current.learners.dup
      addresses = current.addresses.dup
      relocated = current.relocated.dup
      isr = nil
      departing_address = nil
      case change
      in .add_learner?
        address || raise ArgumentError.new("A learner needs an address")
        return MembershipError::AlreadyMember if current.includes?(id)
        return MembershipError::AddressInUse if addresses.values.includes?(address)
        learners << id
        addresses[id] = address
      in .promote?
        return MembershipError::NotLearner unless learners.includes?(id)
        return MembershipError::NotInIsr unless committed_isr.try(&.includes?(id))
        return MembershipError::NotCaughtUp unless caught_up?(id)
        learners.delete(id)
        relocated.delete(id)
        voters << id
      in .remove?
        return MembershipError::IsLeader if id == @id
        return MembershipError::UnknownMember unless current.includes?(id)
        departing_address = address_of(id)
        voters.delete(id)
        learners.delete(id)
        relocated.delete(id)
        addresses.delete(id)
        isr = latest_isr.try &.dup.tap &.delete(id)
      end
      # Dropped with the entry that removes it, but it's still told so
      progress = @progress[id]?
      append Entry.new(@term, isr, Membership.new(voters, learners, addresses, relocated))
      if departing_address
        @departing[id] = Departing.new(last_index, now + @election_timeout * 5, departing_address)
        changed
        @progress[id] = progress || Progress.new(last_index, now)
      end
      advance_commit
      broadcast_append
      last_index
    end

    def tick(now : Time::Instant) : Nil
      @now = now
      if (t = @transfer_target) && now >= t.deadline
        @transfer_target = nil
      end
      if (t = @timeout_now_until) && now >= t
        @timeout_now_until = nil
      end
      expire_departing(now) unless @departing.empty?
      if @role.leader?
        if lost_quorum?(now)
          become_follower(@term, nil)
          return
        end
        manage_membership
        if now >= @heartbeat_due
          @heartbeat_due = now + @heartbeat_interval
          broadcast_append
        end
      else
        if waiting_for_moved_voters? && leaderless_for(now) >= @election_timeout * MOVED_TRUST_AFTER
          @trust_moved = true
          changed
        end
        if now >= @election_deadline
          @election_deadline = now + randomized_election_timeout
          forget_leader
          start_pre_vote(now)
        end
      end
    end

    private def waiting_for_moved_voters? : Bool
      !@trust_moved && !latest_membership.nil?
    end

    # The caller can sleep until this deadline unless it receives input.
    def next_deadline(now : Time::Instant) : Time::Instant
      if @role.leader?
        deadline = save_deadline(now)
      else
        deadline = @election_deadline
        if waiting_for_moved_voters?
          deadline = {deadline, leaderless_start + @election_timeout * MOVED_TRUST_AFTER}.min
        end
      end
      @transfer_target.try { |t| deadline = {deadline, t.deadline}.min }
      @timeout_now_until.try { |t| deadline = {deadline, t}.min }
      @departing.each_value { |d| deadline = {deadline, d.deadline}.min }
      deadline
    end

    # Wait up to one election timeout for the selected voter to catch up
    # before sending TimeoutNow.
    def transfer_leadership(target : Int32? = nil) : TransferResult
      case peer = transfer_check(target)
      in TransferRefusal
        peer.not_leader? ? TransferResult::NotLeader : TransferResult::NotEligible
      in Int32
        if match_index(peer) == last_index
          @transfer_target = nil
          send_timeout_now(peer)
          TransferResult::Sent
        else
          @transfer_target = PendingTransfer.new(peer, @now + @election_timeout)
          send_append(peer)
          TransferResult::Pending
        end
      end
    end

    # Check eligibility without starting a transfer. Prefer a caught-up
    # ISR voter when no target is specified.
    def transfer_check(target : Int32? = nil) : Int32 | TransferRefusal
      return TransferRefusal::NotLeader unless @role.leader?
      return TransferRefusal::NotServing unless serving_leader?
      if target
        return TransferRefusal::IsLeader if target == @id
        transfer_refusal(target) || target
      else
        @peers.find { |p| transfer_refusal(p).nil? && match_index(p) == last_index } ||
          @peers.find { |p| transfer_refusal(p).nil? } ||
          TransferRefusal::NoEligibleVoter
      end
    end

    # Pause proposals while the target campaigns after TimeoutNow.
    def transferring?(now : Time::Instant) : Bool
      if t = @timeout_now_until
        @role.leader? && now < t
      else
        false
      end
    end

    private def send_timeout_now(peer : Int32) : Nil
      @timeout_now_until = @now + @election_timeout
      send peer, TimeoutNow.new(@id, @term)
    end

    private def transfer_refusal(peer : Int32) : TransferRefusal?
      return TransferRefusal::NotMember unless @peers.includes?(peer)
      return TransferRefusal::NotVoter unless @voters.includes?(peer)
      return TransferRefusal::NotInIsr unless latest_isr.try(&.includes?(peer))
      TransferRefusal::Unresponsive unless at_home?(peer) && responsive?(peer)
    end

    def step(msg : Message, now : Time::Instant) : Nil
      @now = now
      case msg
      in RequestVote     then handle_request_vote(msg, now)
      in VoteResponse    then handle_vote_response(msg, now)
      in AppendEntries   then handle_append_entries(msg, now)
      in AppendResponse  then handle_append_response(msg, now)
      in InstallSnapshot then handle_install_snapshot(msg, now)
      in TimeoutNow      then handle_timeout_now(msg, now)
      in CatchUp         then handle_catch_up(msg, now)
      end
    end

    private def handle_request_vote(msg : RequestVote, now : Time::Instant) : Nil
      up_to_date = log_up_to_date?(msg.last_log_index, msg.last_log_term)
      candidate_in_isr = in_isr?(latest_isr, msg.from)
      # Our ISR is out of date when the candidate's log is ahead of ours. It
      # only campaigns when it's in the ISR of its own log, see may_campaign?
      vouched = candidate_in_isr || log_ahead?(msg.last_log_index, msg.last_log_term)
      eligible = up_to_date && vouched && counted?(msg.from)
      sticky = !msg.transfer && leader_recent?(now)
      if msg.pre_vote
        granted = msg.term > @term && !sticky && eligible
        # Return our term so a stale candidate can advance.
        send msg.from, VoteResponse.new(@id, granted ? msg.term : @term, granted, pre_vote: true)
      else
        handle_vote(msg, eligible, sticky, now)
      end
      if candidate_in_isr && !up_to_date
        send msg.from, CatchUp.new(@id, @term, @snapshot.index, @snapshot.term, @snapshot.isr, @entries.dup,
          @snapshot.membership)
      end
    end

    private def handle_vote(msg : RequestVote, eligible : Bool, sticky : Bool, now : Time::Instant) : Nil
      if msg.term > @term
        if sticky
          send msg.from, VoteResponse.new(@id, @term, false, pre_vote: false)
          return
        end
        become_follower(msg.term, nil)
      end
      granted = msg.term == @term && eligible && (@voted_for.nil? || @voted_for == msg.from)
      if granted && @voted_for != msg.from
        @voted_for = msg.from
        @dirty = true
      end
      @election_deadline = now + randomized_election_timeout if granted
      send msg.from, VoteResponse.new(@id, @term, granted, pre_vote: false)
    end

    # ameba:disable Metrics/CyclomaticComplexity
    private def handle_vote_response(msg : VoteResponse, now : Time::Instant) : Nil
      if msg.pre_vote
        if !msg.granted && msg.term > @term
          become_follower(msg.term, nil)
          return
        end
        return unless @pre_voting && msg.granted && msg.term == @term + 1
        return unless counted?(msg.from)
        @pre_votes << msg.from
        start_election(now, transfer: false) if @pre_votes.size >= quorum
        return
      end
      if msg.term > @term
        become_follower(msg.term, nil)
        return
      end
      return unless @role.candidate? && msg.term == @term && msg.granted
      return unless counted?(msg.from)
      @votes << msg.from
      become_leader(now) if @votes.size >= quorum
    end

    private def handle_append_entries(msg : AppendEntries, now : Time::Instant) : Nil
      if msg.term < @term
        send msg.from, AppendResponse.new(@id, @term, false, last_index)
        return
      end
      accept_leader(msg.term, msg.from, msg.leader_uri, now)
      if msg.prev_index > last_index
        send msg.from, AppendResponse.new(@id, @term, false, last_index)
        return
      end
      if msg.prev_index >= @snapshot.index && term_at(msg.prev_index) != msg.prev_term
        truncate_from(msg.prev_index)
        send msg.from, AppendResponse.new(@id, @term, false, msg.prev_index - 1)
        return
      end
      merge_entries(msg.prev_index, msg.entries)
      match = msg.prev_index + msg.entries.size
      if msg.commit > @snapshot.index
        commit_to Math.min(msg.commit, match)
      end
      send msg.from, AppendResponse.new(@id, @term, true, match)
    end

    private def handle_install_snapshot(msg : InstallSnapshot, now : Time::Instant) : Nil
      if msg.term < @term
        send msg.from, AppendResponse.new(@id, @term, false, last_index)
        return
      end
      accept_leader(msg.term, msg.from, msg.leader_uri, now)
      install_snapshot(msg.index, msg.snapshot_term, msg.isr, msg.membership)
      send msg.from, AppendResponse.new(@id, @term, true, msg.index)
    end

    # A newer log preserves committed entries. A later term contains them,
    # and a longer log in the same last term extends ours. Cancel campaigns
    # based on the old log and membership.
    private def handle_catch_up(msg : CatchUp, now : Time::Instant) : Nil
      become_follower(msg.term, nil) if msg.term > @term
      return unless @voters.includes?(msg.from)
      return if leader_recent?(now)
      last = msg.snapshot_index + msg.entries.size
      last_term = msg.entries.last?.try(&.term) || msg.snapshot_term
      return unless last_term > self.last_term || (last_term == self.last_term && last > last_index)
      install_snapshot(msg.snapshot_index, msg.snapshot_term, msg.snapshot_isr, msg.snapshot_membership)
      merge_entries(msg.snapshot_index, msg.entries)
      become_follower(@term, nil) if @role.candidate? || @pre_voting
    end

    private def install_snapshot(index : Int64, term : Int64, isr : Set(Int32)?, membership : Membership?) : Nil
      return if index <= @snapshot.index
      changed
      if index <= last_index && term_at(index) == term
        # A resent snapshot may precede entries we've already acknowledged.
        @entries = @entries[(index - @snapshot.index).to_i..]
      else
        @entries.clear
      end
      @snapshot = Snapshot.new(index, term, isr, membership)
      @dirty = true
      refresh_membership
    end

    private def merge_entries(prev_index : Int64, entries : Array(Entry)) : Nil
      entries.each_with_index do |entry, i|
        index = prev_index + 1 + i
        next if index <= @snapshot.index
        if index <= last_index
          next if term_at(index) == entry.term
          truncate_from(index)
        end
        append entry
      end
    end

    # ameba:disable Metrics/CyclomaticComplexity
    private def handle_append_response(msg : AppendResponse, now : Time::Instant) : Nil
      if msg.term > @term
        become_follower(msg.term, nil)
        return
      end
      return unless @role.leader? && msg.term == @term
      # Ignore acks from a different address, including delayed replies.
      return unless at_home?(msg.from)
      # Removed peers can still acknowledge their removal.
      progress = @progress[msg.from]? || return
      progress.last_ack = progress.answered = now
      return if msg.probe_reply?
      if msg.success
        if msg.match_index > progress.match_index
          progress.match_index = msg.match_index
          advance_commit
        end
        progress.next_index = Math.max(progress.next_index, msg.match_index + 1)
        send_append(msg.from) if progress.next_index <= last_index
        if (d = @departing[msg.from]?) && msg.match_index >= d.index
          @departing.delete(msg.from)
          refresh_membership
        end
        if (t = @transfer_target) && t.peer == msg.from && msg.match_index == last_index
          @transfer_target = nil
          send_timeout_now(msg.from)
        end
      else
        progress.next_index = Math.max(1i64, Math.min(progress.next_index - 1, msg.match_index + 1))
        send_append(msg.from)
      end
    end

    private def handle_timeout_now(msg : TimeoutNow, now : Time::Instant) : Nil
      return unless msg.term == @term && msg.from == @leader
      start_election(now, transfer: true)
    end

    private def accept_leader(term : Int64, leader : Int32, uri : String, now : Time::Instant) : Nil
      if term > @term || !@role.follower?
        become_follower(term, leader)
      end
      @pre_voting = false
      changed if @leader != leader || @leader_uri != uri || @trust_moved
      @leader = leader
      @leader_uri = uri
      @last_heard_leader = now
      @trust_moved = false
      @election_deadline = now + randomized_election_timeout
    end

    private def may_campaign? : Bool
      return false unless @voters.includes?(@id)
      # A moved voter normally waits for the leader to relocate it.
      return false if moved_from && !@trust_moved
      in_isr?(latest_isr, @id)
    end

    # Stop minority followers from forwarding to a lost leader even when
    # they can't elect a replacement.
    private def forget_leader : Nil
      return if @leader.nil?
      @leader = nil
      @leader_uri = nil
      changed
    end

    private def start_pre_vote(now : Time::Instant) : Nil
      return unless may_campaign?
      @pre_voting = true
      @pre_votes.clear
      @pre_votes << @id
      if @pre_votes.size >= quorum
        start_election(now, transfer: false)
        return
      end
      voting_peers.each do |p|
        send p, RequestVote.new(@id, @term + 1, last_index, last_term, pre_vote: true, transfer: false)
      end
    end

    private def start_election(now : Time::Instant, transfer : Bool) : Nil
      @pre_voting = false
      return unless may_campaign?
      changed
      @role = Role::Candidate
      @term += 1
      @voted_for = @id
      @leader = nil
      @leader_uri = nil
      @dirty = true
      @votes.clear
      @votes << @id
      @election_deadline = now + randomized_election_timeout
      if @votes.size >= quorum
        become_leader(now)
        return
      end
      voting_peers.each do |p|
        send p, RequestVote.new(@id, @term, last_index, last_term, pre_vote: false, transfer: transfer)
      end
    end

    private def become_follower(term : Int64, leader : Int32?) : Nil
      changed
      if term > @term
        @term = term
        @voted_for = nil
        @dirty = true
      end
      if @role.leader?
        @leaderless_since = @now
        # Reset the pre-leadership deadline to avoid immediately campaigning
        # against the new leader.
        @election_deadline = @now + randomized_election_timeout
      end
      @role = Role::Follower
      @pre_voting = false
      @transfer_target = nil
      @timeout_now_until = nil
      @departing.clear
      @leader = leader
      @leader_uri = nil if leader.nil?
    end

    private def become_leader(now : Time::Instant) : Nil
      changed
      @role = Role::Leader
      @leader = @id
      @leader_uri = @uri
      @transfer_target = nil
      @timeout_now_until = nil
      @departing.clear
      @progress.clear
      @peers.each { |p| @progress[p] = Progress.new(last_index + 1, now) }
      membership = if latest_membership.nil?
                     Membership.new(Set{@id}, Set(Int32).new, {@id => @address})
                   elsif @trust_moved && !membership_pending?
                     # Record new addresses in the first entry unless a prior
                     # change is pending. In that case #manage_membership
                     # finishes recovery after it commits.
                     moved_addresses_membership
                   end
      @trust_moved = false unless membership_pending?
      append Entry.new(@term, latest_isr ? nil : Set{@id}, membership)
      @term_start_index = last_index
      advance_commit
      @heartbeat_due = now + @heartbeat_interval
      broadcast_append
    end

    private def lost_quorum?(now : Time::Instant) : Bool
      acked = self_vote + @peers.count do |p|
        counted?(p) && (pr = @progress[p]?) && now - pr.last_ack < @election_timeout
      end
      acked < quorum
    end

    private def leader_recent?(now : Time::Instant) : Bool
      return true if @role.leader?
      heard = @last_heard_leader
      !@leader.nil? && !heard.nil? && now - heard < @election_timeout
    end

    # Relocate one member at a time and promote it again once eligible.
    private def manage_membership : Nil
      return if !serving_leader? || membership_pending?
      m = latest_membership || return
      if @trust_moved
        @trust_moved = false
        changed
        moved_addresses_membership.try { |moved| append_membership(moved) }
        return
      end
      @live.each do |id, address|
        next if !m.includes?(id) || m.addresses[id]? == address
        relocate(m, id, address)
        return
      end
      m.relocated.each do |id|
        next unless m.learners.includes?(id) && committed_isr.try(&.includes?(id)) && caught_up?(id)
        propose_membership(MembershipChange::Promote, id, @now)
        return
      end
    end

    # Demoting one voter preserves quorum overlap even if a copy of the
    # data directory is still running at the old address.
    private def relocate(m : Membership, id : Int32, address : String) : Nil
      voters = m.voters.dup
      learners = m.learners.dup
      relocated = m.relocated.dup
      if voters.delete(id)
        learners << id
        relocated << id
      end
      addresses = m.addresses.dup
      addresses[id] = address
      append_membership Membership.new(voters, learners, addresses, relocated)
    end

    # Update addresses without changing roles. Nil if none moved.
    private def moved_addresses_membership : Membership?
      m = latest_membership || return
      addresses = m.addresses.dup
      addresses[@id] = @address if m.includes?(@id)
      @live.each { |id, address| addresses[id] = address if m.includes?(id) }
      return if addresses == m.addresses
      m.copy_with(addresses: addresses)
    end

    private def append_membership(membership : Membership) : Nil
      append Entry.new(@term, nil, membership)
      advance_commit
      broadcast_append
    end

    private def membership_pending? : Bool
      @entries.any?(&.membership)
    end

    # Reject only known address mismatches outside recovery. A restarting
    # peer may not have reconnected, and a removed peer can still ack removal.
    private def at_home?(id : Int32) : Bool
      return true if id == @id || @trust_moved
      address = live_addresses[id]? || return true
      expected = latest_membership.try(&.addresses[id]?) || return true
      expected == address
    end

    private def in_isr?(isr : Set(Int32)?, node_id : Int32) : Bool
      isr.nil? || isr.includes?(node_id)
    end

    private def log_up_to_date?(index : Int64, term : Int64) : Bool
      term > last_term || (term == last_term && index >= last_index)
    end

    private def log_ahead?(index : Int64, term : Int64) : Bool
      term > last_term || (term == last_term && index > last_index)
    end

    private def broadcast_append : Nil
      @peers.each { |p| send_append(p) }
      @departing.each_key { |p| send_append(p) }
    end

    private def expire_departing(now : Time::Instant) : Nil
      expired = @departing.select { |_, d| now >= d.deadline }.keys
      return if expired.empty?
      expired.each { |id| @departing.delete(id) }
      refresh_membership
    end

    private def tracked?(id : Int32) : Bool
      @peers.includes?(id) || @departing.has_key?(id)
    end

    private def voting_peers : Array(Int32)
      @peers.select { |p| @voters.includes?(p) }
    end

    private def counted?(peer : Int32) : Bool
      @voters.includes?(peer) && at_home?(peer)
    end

    private def self_vote : Int32
      @voters.includes?(@id) ? 1 : 0
    end

    # Rebuild peer and voter sets after a log or snapshot change.
    private def refresh_membership : Nil
      if m = latest_membership
        @voters = m.voters.dup
        @peers = m.members.reject(@id)
        @discovered.reject! { |id, _| !m.includes?(@id) || !@peers.includes?(id) }
      else
        @discovered.clear
        @voters.clear
        @peers.clear
      end
      changed
      # Forget departed peers so they can rejoin as new nodes.
      @progress.reject! { |p, _| !tracked?(p) }
      @peers.each { |p| @progress[p] ||= Progress.new(last_index + 1, @now) }
    end

    private def send_append(peer : Int32) : Nil
      next_index = @progress[peer]?.try(&.next_index) || last_index + 1
      if next_index <= @snapshot.index
        send peer, InstallSnapshot.new(@id, @term, @uri, @snapshot.index, @snapshot.term, @snapshot.isr,
          @snapshot.membership)
        return
      end
      prev = next_index - 1
      entries = @entries[(next_index - @snapshot.index - 1).to_i..]? || Array(Entry).new
      send peer, AppendEntries.new(@id, @term, @uri, prev, term_at(prev), entries, @snapshot.index)
    end

    private def advance_commit : Nil
      n = last_index
      while n > @snapshot.index
        break if term_at(n) != @term # only entries of the current term are committed by counting
        replicated = self_vote + @peers.count { |p| counted?(p) && match_index(p) >= n }
        if replicated >= quorum
          commit_to n
          return
        end
        n -= 1
      end
    end

    # Fold committed entries into the ISR and membership snapshot immediately.
    private def commit_to(index : Int64) : Nil
      return if index <= @snapshot.index
      isr = @snapshot.isr
      membership = @snapshot.membership
      count = (index - @snapshot.index).to_i
      @entries.first(count).each do |e|
        e.isr.try { |s| isr = s }
        e.membership.try { |m| membership = m }
      end
      @snapshot = Snapshot.new(index, term_at(index), isr, membership)
      @entries.shift(count)
      @unsaved_commit = true
      changed
    end

    private def term_at(index : Int64) : Int64
      return @snapshot.term if index == @snapshot.index
      return 0i64 if index < @snapshot.index
      @entries[(index - @snapshot.index - 1).to_i]?.try(&.term) || 0i64
    end

    private def append(entry : Entry) : Nil
      @entries << entry
      @dirty = true
      changed
      refresh_membership if entry.membership
    end

    private def truncate_from(index : Int64) : Nil
      keep = (index - @snapshot.index - 1).to_i
      return if keep >= @entries.size || keep < 0
      reverted = @entries[keep..].any?(&.membership)
      @entries.truncate(0, keep)
      @dirty = true
      changed
      refresh_membership if reverted
    end

    private def changed : Nil
      @version &+= 1
    end

    private def send(to : Int32, msg : Message) : Nil
      @outbox << {to, msg}
    end

    private def randomized_election_timeout : Time::Span
      @election_timeout + @election_timeout * @random.rand
    end
  end
end
