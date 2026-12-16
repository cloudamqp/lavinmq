require "./messages"

module LavinMQ::Clustering::Raft
  enum Role
    Follower
    Candidate
    Leader
  end

  # Why Core refused a leadership transfer.
  enum TransferRefusal
    NotLeader
    # The leader needs a commit in its term to know the latest committed ISR.
    NotServing
    IsLeader
    NotMember
    NotVoter
    NotInIsr
    # No reply within the election timeout.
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
  class Core
    private record Departing, index : Int64, deadline : Time::Instant, address : String
    private record PendingTransfer, peer : Int32, deadline : Time::Instant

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

    getter id : Int32
    getter address : String
    getter uri : String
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

    @snapshot = Snapshot.new
    @entries = Array(Entry).new
    # Advertised addresses of connected peers.
    @live = Hash(Int32, String).new
    @peers = Array(Int32).new
    @voters = Set(Int32).new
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

    # Lets the owner skip publishing state and updating connections when
    # a heartbeat or ack changes neither.
    getter version = 0u64

    def initialize(@id : Int32, @address : String, @uri : String,
                   @election_timeout : Time::Span, @heartbeat_interval : Time::Span,
                   now : Time::Instant, state : HardState? = nil, @random : Random = Random.new)
      @now = now
      if state
        @term = state.term
        @voted_for = state.voted_for
        @snapshot = state.snapshot
        @entries = state.entries.dup
      end
      @election_deadline = now + randomized_election_timeout
      @heartbeat_due = now
      refresh_membership
    end

    def hard_state : HardState
      HardState.new(@term, @voted_for, @snapshot, @entries.dup, @id)
    end

    # Step down when persistence stalls past the election timeout.
    def step_down(now : Time::Instant) : Bool
      @now = now
      return false unless @role.leader?
      become_follower(@term, nil)
      @outbox.clear
      true
    end

    # Start the response window when the durable vote leaves the outbox.
    def persisted(now : Time::Instant? = nil) : Nil
      if now && releasing_vote?
        @election_deadline = now + randomized_election_timeout
      end
      @dirty = @unsaved_commit = false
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

    def connected?(id : Int32) : Bool
      @live.has_key?(id)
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

    # Time since last leader contact, even after forgetting the leader.
    def leader_heard_ago(now : Time::Instant) : Time::Span?
      return if @role.leader?
      @last_heard_leader.try { |heard| now - heard }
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
      latest_membership.try(&.addresses[id]?) || @departing[id]?.try(&.address) || @live[id]?
    end

    # Keep a route to the leader even before a joining node has a membership
    # entry, so it can reply with an empty log.
    def connect_to : Set(String)
      addrs = Set(String).new
      @peers.each { |p| address_of(p).try { |a| addrs << a } }
      @departing.each_value { |d| addrs << d.address }
      @leader.try { |l| address_of(l).try { |a| addrs << a } }
      addrs.delete(@address)
      addrs
    end

    # The transport allows only one connected address per peer ID.
    def connected(id : Int32, address : String, now : Time::Instant) : Nil
      @now = now
      return if id == @id
      @live[id] = address
      changed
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
      replicate Entry.new(@term, isr)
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
      addresses = current.addresses.dup
      isr = nil
      departing_address = nil
      case change
      in .add_learner?
        address || raise ArgumentError.new("A learner needs an address")
        return MembershipError::AlreadyMember if current.includes?(id)
        return MembershipError::AddressInUse if addresses.values.includes?(address)
        addresses[id] = address
      in .promote?
        return MembershipError::NotLearner unless current.learner?(id)
        return MembershipError::NotInIsr unless committed_isr.try(&.includes?(id))
        return MembershipError::NotCaughtUp unless caught_up?(id)
        voters << id
      in .remove?
        return MembershipError::IsLeader if id == @id
        return MembershipError::UnknownMember unless current.includes?(id)
        departing_address = address_of(id)
        voters.delete(id)
        addresses.delete(id)
        isr = latest_isr.try &.dup.tap &.delete(id)
      end
      # Dropped with the entry that removes it, but it's still told so
      progress = @progress[id]?
      append Entry.new(@term, isr, Membership.new(voters, addresses))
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
        if now >= @heartbeat_due
          @heartbeat_due = now + @heartbeat_interval
          broadcast_append
        end
      elsif now >= @election_deadline
        @election_deadline = now + randomized_election_timeout
        forget_leader
        start_pre_vote(now)
      end
    end

    # The caller can sleep until this deadline unless it receives input.
    def next_deadline(now : Time::Instant) : Time::Instant
      deadline = if @role.leader?
                   leader_deadline(now)
                 else
                   @election_deadline
                 end
      @transfer_target.try { |t| deadline = {deadline, t.deadline}.min }
      @timeout_now_until.try { |t| deadline = {deadline, t}.min }
      @departing.each_value { |d| deadline = {deadline, d.deadline}.min }
      deadline
    end

    private def leader_deadline(now : Time::Instant) : Time::Instant
      deadline = @heartbeat_due
      @peers.each do |p|
        next unless @voters.includes?(p)
        expires = (@progress[p]? || next).last_ack + @election_timeout
        deadline = expires if now < expires < deadline
      end
      deadline
    end

    # Wait up to one election timeout for the selected voter to catch up
    # before sending TimeoutNow. Returns :sent, :pending, or a TransferRefusal.
    def transfer_leadership(target : Int32? = nil) : Symbol | TransferRefusal
      case peer = transfer_check(target)
      in TransferRefusal
        peer
      in Int32
        if match_index(peer) == last_index
          @transfer_target = nil
          send_timeout_now(peer)
          :sent
        else
          @transfer_target = PendingTransfer.new(peer, @now + @election_timeout)
          send_append(peer)
          :pending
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
      TransferRefusal::Unresponsive unless responsive?(peer)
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
      eligible = up_to_date && vouched && @voters.includes?(msg.from)
      sticky = !msg.transfer && leader_recent?(now)
      if msg.pre_vote
        granted = msg.term > @term && !sticky && eligible
        # Return our term so a stale candidate can advance.
        send msg.from, VoteResponse.new(@id, granted ? msg.term : @term, granted, pre_vote: true)
      else
        handle_vote(msg, eligible, sticky, now)
      end
      if candidate_in_isr && !up_to_date
        send msg.from, CatchUp.new(@id, @term, @snapshot, @entries.dup)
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
        return unless @pre_voting && msg.granted && msg.term == @term + 1 && @voters.includes?(msg.from)
        @pre_votes << msg.from
        start_election(now, transfer: false) if @pre_votes.size >= quorum
        return
      end
      if msg.term > @term
        become_follower(msg.term, nil)
        return
      end
      return unless @role.candidate? && msg.term == @term && msg.granted && @voters.includes?(msg.from)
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
      install_snapshot(msg.snapshot)
      send msg.from, AppendResponse.new(@id, @term, true, msg.snapshot.index)
    end

    # A newer log preserves committed entries. A later term contains them,
    # and a longer log in the same last term extends ours. Cancel campaigns
    # based on the old log and membership.
    private def handle_catch_up(msg : CatchUp, now : Time::Instant) : Nil
      become_follower(msg.term, nil) if msg.term > @term
      return unless @voters.includes?(msg.from)
      return if leader_recent?(now)
      last = msg.snapshot.index + msg.entries.size
      last_term = msg.entries.last?.try(&.term) || msg.snapshot.term
      return unless log_ahead?(last, last_term)
      install_snapshot(msg.snapshot)
      merge_entries(msg.snapshot.index, msg.entries)
      become_follower(@term, nil) if @role.candidate? || @pre_voting
    end

    private def install_snapshot(snapshot : Snapshot) : Nil
      return if snapshot.index <= @snapshot.index
      changed
      if snapshot.index <= last_index && term_at(snapshot.index) == snapshot.term
        # A resent snapshot may precede entries we've already acknowledged.
        @entries = @entries[(snapshot.index - @snapshot.index).to_i..]
      else
        @entries.clear
      end
      @snapshot = snapshot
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
      # Removed peers can still acknowledge their removal.
      progress = @progress[msg.from]? || return
      progress.last_ack = progress.answered = now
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
      changed if @leader != leader || @leader_uri != uri
      @leader = leader
      @leader_uri = uri
      @last_heard_leader = now
      @election_deadline = now + randomized_election_timeout
    end

    private def may_campaign? : Bool
      @voters.includes?(@id) && in_isr?(latest_isr, @id)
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
      membership = Membership.new(Set{@id}, {@id => @address}) if latest_membership.nil?
      @term_start_index = last_index + 1
      @heartbeat_due = now + @heartbeat_interval
      replicate Entry.new(@term, latest_isr ? nil : Set{@id}, membership)
    end

    private def lost_quorum?(now : Time::Instant) : Bool
      acked = self_vote + @peers.count do |p|
        @voters.includes?(p) && (pr = @progress[p]?) && now - pr.last_ack < @election_timeout
      end
      acked < quorum
    end

    private def leader_recent?(now : Time::Instant) : Bool
      return true if @role.leader?
      heard = @last_heard_leader
      !@leader.nil? && !heard.nil? && now - heard < @election_timeout
    end

    private def membership_pending? : Bool
      @entries.any?(&.membership)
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

    private def replicate(entry : Entry) : Nil
      append entry
      advance_commit
      broadcast_append
    end

    private def broadcast_append : Nil
      @peers.each { |p| send_append(p) }
      @departing.each_key { |p| send_append(p) }
    end

    private def expire_departing(now : Time::Instant) : Nil
      before = @departing.size
      @departing.reject! { |_, d| now >= d.deadline }
      refresh_membership if @departing.size != before
    end

    private def tracked?(id : Int32) : Bool
      @peers.includes?(id) || @departing.has_key?(id)
    end

    private def voting_peers : Array(Int32)
      @peers.select { |p| @voters.includes?(p) }
    end

    private def self_vote : Int32
      @voters.includes?(@id) ? 1 : 0
    end

    # Rebuild peer and voter sets after a log or snapshot change.
    private def refresh_membership : Nil
      if m = latest_membership
        @voters = m.voters.dup
        @peers = m.addresses.keys.reject!(@id)
      else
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
        send peer, InstallSnapshot.new(@id, @term, @uri, @snapshot)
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
        replicated = self_vote + @peers.count { |p| @voters.includes?(p) && match_index(p) >= n }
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
