require "spec"
require "../../src/lavinmq/clustering/raft/core"

# Workstream G: deterministic Core scenarios written during the review.
# Run: crystal spec review/G/raft_review_spec.cr

private alias Raft = LavinMQ::Clustering::Raft

private ET = 100.milliseconds
private HB = 20.milliseconds

# Instances by name ("1", "2", "3", "3copy"). Each instance has a routing
# table: which instance a message to clustering id N reaches, like the
# transport, which lets one address per id be connected to each node.
private class Net
  getter cores = Hash(String, Raft::Core).new
  getter routes = Hash(String, Hash(Int32, String)).new
  getter now : Time::Instant
  getter disk = Hash(String, Raft::HardState).new

  def initialize(@now)
  end

  def add(name : String, core : Raft::Core) : Nil
    @cores[name] = core
    @routes[name] = Hash(Int32, String).new
  end

  # *a* and *b* connected both ways, each seen at its own address
  def link(a : String, b : String) : Nil
    ca, cb = @cores[a], @cores[b]
    @routes[a][cb.id] = b
    @routes[b][ca.id] = a
    ca.connected(cb.id, cb.address, @now)
    cb.connected(ca.id, ca.address, @now)
  end

  def pump : Nil
    loop do
      inflight = Array(Tuple(String, Raft::Message)).new
      @cores.each do |name, c|
        if c.dirty?
          @disk[name] = c.hard_state
          c.persisted
        end
        c.take_outbox.each do |(to, msg)|
          dest = @routes[name][to]? || next
          inflight << {dest, msg}
        end
      end
      break if inflight.empty?
      inflight.each { |(dest, msg)| @cores[dest].step(msg, @now) }
    end
  end

  def advance(span : Time::Span, step = 5.milliseconds) : Nil
    (span / step).to_i.times do
      @now += step
      @cores.each_value &.tick(@now)
      pump
    end
  end

  # Ticks only the given instances (the others are frozen, e.g. paused)
  def advance_only(names : Array(String), span : Time::Span, step = 5.milliseconds) : Nil
    (span / step).to_i.times do
      @now += step
      names.each { |n| @cores[n].tick(@now) }
      pump
    end
  end

  def leaders : Array(Tuple(String, Raft::Core))
    @cores.to_a.select { |(_, c)| c.role.leader? }
  end
end

private def three_node_state(id : Int32) : Raft::HardState
  m = Raft::Membership.new(Set{1, 2, 3}, Set(Int32).new, {1 => "n1", 2 => "n2", 3 => "n3"})
  Raft::HardState.new(4i64, nil, 10i64, 4i64, Set{1, 2, 3}, Array(Raft::Entry).new, m, id)
end

private def core(id : Int32, address : String, now : Time::Instant, seed : Int32,
                 state = three_node_state(id)) : Raft::Core
  Raft::Core.new(id, address, ["n1", "n2", "n3"], "tcp://#{address}:5679", ET, HB, now, state, Random.new(seed))
end

describe "Raft core review (workstream G)" do
  # G1: the "count voters wherever they are after MOVED_TRUST_AFTER election
  # timeouts" shortcut. docs/clustering.md says a node and a copy of its data
  # dir must never run at the same time, "without [a leader] for long enough
  # both could be counted". This shows what that means: two leaders in the
  # same term, whose no-op entries (here different memberships) share
  # index and term, and the loser silently keeps its own entry when it
  # follows the winner, so committed state diverges between nodes.
  it "elects two leaders in one term when a copy of a voter runs at another address after a long leaderless period" do
    now = Time.instant
    net = Net.new(now)
    net.add("1", core(1, "n1", now, 1))
    net.add("2", core(2, "n2", now, 2))
    net.add("3", core(3, "n3", now, 3))
    net.add("3copy", core(3, "n3copy", now, 4)) # rsync'ed data dir started on a new VM
    # Nodes 1 and 2 can't reach each other (or are each paused). Node 1 is
    # connected to the original node 3, node 2 to the copy: the transport
    # only admits one address per id, whichever connected first.
    net.link("1", "3")
    net.link("2", "3copy")
    # Without a leader for longer than MOVED_TRUST_AFTER election timeouts
    net.advance(ET * (Raft::Core::MOVED_TRUST_AFTER + 3))
    leaders = net.leaders
    puts "\n  leaders: #{leaders.map { |(n, c)| "#{n}(id #{c.id}, term #{c.term})" }.join(", ")}"
    # One on each side, in the same term: election safety is violated
    leaders.size.should eq 2
    leaders.map(&.[1].term).uniq!.size.should eq 1
  end

  it "without the shortcut (leader recently heard) the copy isn't counted" do
    now = Time.instant
    net = Net.new(now)
    net.add("1", core(1, "n1", now, 1))
    net.add("2", core(2, "n2", now, 2))
    net.add("3", core(3, "n3", now, 3))
    net.add("3copy", core(3, "n3copy", now, 4))
    net.link("1", "3")
    net.link("2", "3copy")
    net.advance(ET * (Raft::Core::MOVED_TRUST_AFTER - 1))
    # Only the side with the original node 3 elects a leader
    names = net.leaders.map(&.[0])
    names.size.should eq 1
    (names.first.in?("1", "3")).should be_true
  end

  it "after the split, committed state diverges at the same index and term (log matching broken)" do
    now = Time.instant
    net = Net.new(now)
    net.add("1", core(1, "n1", now, 1))
    net.add("2", core(2, "n2", now, 2))
    net.add("3", core(3, "n3", now, 3))
    net.add("3copy", core(3, "n3copy", now, 4))
    net.link("1", "3")
    net.link("2", "3copy")
    net.advance(ET * (Raft::Core::MOVED_TRUST_AFTER + 3))
    net.leaders.size.should eq 2
    # Each side records where it sees node 3 in its first entry
    show = ->(label : String) do
      puts "\n  #{label}:"
      net.cores.each do |n, c|
        m = c.committed_membership
        puts "    #{n}: role=#{c.role} term=#{c.term} commit=#{c.commit_index} (term #{c.hard_state.snapshot_term}) n3 at #{m.try &.addresses[3]?}"
      end
    end
    show.call("split")
    # The partition between 1 and 2 heals
    net.link("1", "2")
    net.advance(ET * 2)
    show.call("healed")
    by_index = net.cores.values.group_by { |c| {c.commit_index, c.hard_state.snapshot_term} }
    diverged = by_index.any? { |_, cs| cs.map { |c| c.committed_membership.try &.addresses[3]? }.uniq.size > 1 }
    diverged.should be_true
  end
end

# D4 (from workstream D): a member whose seeds are only itself (single node
# grown into a cluster) loses its data dir and .raft_state, restarts as a
# new id at its old address and bootstraps a one-node cluster at once. The
# old cluster's leader later sends AppendEntries addressed to the old id to
# that address, and the new node adopts them: what it confirmed is gone.
describe "Raft core review: self-bootstrap after state loss (D4)" do
  it "a restarted seeds=self node with no state leads alone, then is absorbed by the old cluster" do
    now = Time.instant
    fresh = Raft::Core.new(99, "n1", ["n1"], "tcp://n1:5679", ET, HB, now, nil, Random.new(1))
    # Nobody else is consulted: quorum is 1 (core.cr:476) and it may
    # campaign with an empty log because seeds are empty (core.cr:915)
    fresh.quorum.should eq 1
    fresh.tick(now + ET * 3)
    fresh.role.leader?.should be_true
    fresh.term.should eq 1
    fresh.latest_membership.should_not be_nil
    fresh.latest_membership.not_nil!.voters.should eq Set{99}
    fresh.commit_index.should eq 1 # its own cluster, serving: confirms would go out from here
    fresh.take_outbox
    # The old cluster (ids 1, 2, 3, node 1 was at n1) comes back at a
    # higher term; its leader 2 still sends to "node 1" at n1. Messages have
    # no destination id, so the fresh node (id 99) takes them as its own.
    old = Raft::Membership.new(Set{1, 2, 3}, Set(Int32).new, {1 => "n1", 2 => "n2", 3 => "n3"})
    fresh.step(Raft::InstallSnapshot.new(2, 7i64, "tcp://n2:5679", 40i64, 7i64, Set{2, 3}, old), now + ET * 4)
    fresh.role.follower?.should be_true
    fresh.leader.should eq 2
    fresh.term.should eq 7
    # Its own one-node cluster's log and membership are gone, replaced by a
    # membership it's not even part of
    fresh.commit_index.should eq 40
    fresh.committed_membership.should eq old
    fresh.committed_membership.not_nil!.includes?(99).should be_false
  end

  it "with seeds = all members it waits instead of bootstrapping" do
    now = Time.instant
    fresh = Raft::Core.new(99, "n1", ["n1", "n2", "n3"], "tcp://n1:5679", ET, HB, now, nil, Random.new(1))
    fresh.tick(now + ET * 10)
    fresh.role.leader?.should be_false
    fresh.bootstrap_wait.should eq Raft::BootstrapWait::SeedsUnidentified
  end
end

# Workstream F's election deadlock: ISR {1,2,3} is committed on 1 (dead
# leader) and 2, while 3 missed it (its raft log stopped at ISR {1}). With 1
# gone, 3 refuses 2 because 2 isn't in 3's stale ISR, and doesn't send it a
# CatchUp either; 3 can't campaign itself (not in its own ISR).
private def isr_state(id : Int32, index : Int64, isr : Set(Int32)) : Raft::HardState
  m = Raft::Membership.new(Set{1, 2, 3}, Set(Int32).new, {1 => "n1", 2 => "n2", 3 => "n3"})
  Raft::HardState.new(4i64, nil, index, 4i64, isr, Array(Raft::Entry).new, m, id)
end

describe "Raft core review: stale voter ISR deadlock (workstream F)" do
  it "elects 2, whose log is newer and lists it in the ISR, when the leader is gone" do
    now = Time.instant
    net = Net.new(now)
    net.add("2", core(2, "n2", now, 2, isr_state(2, 12i64, Set{1, 2, 3})))
    net.add("3", core(3, "n3", now, 3, isr_state(3, 10i64, Set{1})))
    net.link("2", "3")
    net.advance(ET * 20)
    leaders = net.leaders.map(&.[0])
    puts "\n  leaders after #{ET * 20}: #{leaders}, terms #{net.cores.transform_values(&.term)}"
    leaders.should eq ["2"]
  end
end
