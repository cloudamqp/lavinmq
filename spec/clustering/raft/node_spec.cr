require "../../spec_helper"
require "../../../src/lavinmq/clustering/raft/node"
require "../../../src/lavinmq/clustering/raft/transport"

private alias Raft = LavinMQ::Clustering::Raft

private def new_node(dir : String, id : Int32, address : String,
                     heartbeat = 20.milliseconds) : Raft::Node
  storage = Raft::Storage.new(dir)
  Raft::Node.new(storage, state: storage.load_or_create(id),
    address: address, uri: "tcp://#{address}",
    election_timeout: 100.milliseconds, heartbeat_interval: heartbeat)
end

private def save_voters(dir, id, addrs)
  addresses = addrs.map_with_index { |a, i| {i + 1, a} }.to_h
  membership = Raft::Membership.new(addresses.keys.to_set, Set(Int32).new, addresses)
  Raft::Storage.new(dir).save(Raft::HardState.new(1, nil, 1, 1, Set{1}, [] of Raft::Entry, membership, id))
end

private class TCPRaftCluster
  getter nodes = Hash(String, Raft::Node).new
  getter dirs = Array(String).new
  @servers = Hash(String, TCPServer).new
  @addrs : Array(String)

  def initialize(size : Int32, @password = "secret", @heartbeat : Time::Span = 20.milliseconds)
    size.times { @servers["x#{@servers.size}"] = TCPServer.new("127.0.0.1", 0) }
    listeners = @servers.values
    @servers.clear
    @addrs = listeners.map { |s| "127.0.0.1:#{s.local_address.port}" }
    @addrs.each_with_index do |addr, i|
      @servers[addr] = listeners[i]
      dirs << (dir = File.tempname("raft-node-spec"))
      Dir.mkdir_p dir
      save_voters(dir, i + 1, @addrs)
      start(addr, i)
    end
  end

  def start(addr : String, index = @addrs.index!(addr), id = index + 1, dir = dirs[index]) : Raft::Node
    server = @servers[addr]? || (@servers[addr] = TCPServer.new("127.0.0.1", addr.split(':').last.to_i))
    node = @nodes[addr] = new_node(dir, id, addr, heartbeat: @heartbeat)
    node.run(server, @password)
    node
  end

  def address(index : Int32) : String
    @addrs[index]
  end

  # Restarts a node on a new port with its data dir. Returns the new address.
  def move(addr : String) : String
    index = @addrs.index!(addr)
    stop(addr)
    server = TCPServer.new("127.0.0.1", 0)
    new_addr = "127.0.0.1:#{server.local_address.port}"
    @addrs[index] = new_addr
    @servers[new_addr] = server
    start(new_addr, index)
    new_addr
  end

  # Reserve new ports before releasing the old ones to avoid reusing them.
  def move_all : Array(String)
    servers = @addrs.map { TCPServer.new("127.0.0.1", 0) }
    @addrs.each { |a| stop(a) }
    @addrs = servers.map { |s| "127.0.0.1:#{s.local_address.port}" }
    @addrs.each_with_index { |a, i| @servers[a] = servers[i] }
    @addrs.each_with_index { |a, i| start(a, i) }
    @addrs
  end

  # Starts a node with a new data dir that isn't part of the cluster.
  def start_extra(id : Int32, dir = new_dir) : Tuple(String, Raft::Node)
    server = TCPServer.new("127.0.0.1", 0)
    addr = "127.0.0.1:#{server.local_address.port}"
    @servers[addr] = server
    node = start(addr, 0, id, dir)
    {addr, node}
  end

  def new_dir : String
    dir = File.tempname("raft-node-spec")
    Dir.mkdir_p dir
    dirs << dir
    dir
  end

  def stop(addr : String)
    @servers.delete(addr).try &.close
    @nodes.delete(addr).try &.close
  end

  def leader : Raft::Node?
    @nodes.values.find(&.serving?)
  end

  def wait_for_leader(except : Raft::Node? = nil) : Raft::Node
    node = nil
    wait_for(5.seconds) { (node = leader) && node != except }
    node.should_not(be_nil)
  end

  # Leadership may change during the 100 ms timeout. Return the leader that
  # actually committed the ISR.
  def propose_isr(isr : Set(Int32)) : Raft::Node
    node = nil
    wait_for(5.seconds) { (node = wait_for_leader).propose_isr(isr) }
    node.should_not(be_nil)
  end

  def close
    @nodes.keys.each { |a| stop(a) }
    dirs.each { |d| FileUtils.rm_rf d }
  end
end

# Simulate peers that grant every vote. A stall delays the node past the
# election timeout with a stale message queued ahead of the acks.
private class StallingTransport < Raft::Transport
  property stall : Time::Span? = nil
  # When false, followers answer appends without taking any entries
  property? ack = true
  # When true, followers don't answer appends at all, but still vote
  property? drop_appends = false
  @node : Raft::Node? = nil

  def initialize(@node_ids : Hash(String, Int32))
  end

  def node=(node : Raft::Node)
    @node = node
    @node_ids.each { |addr, id| node.deliver Raft::Connected.new(id, addr) }
  end

  def send(to : String, msg : Raft::Message) : Nil
    node = @node.should_not(be_nil)
    id = @node_ids[to]? || return
    case msg
    when Raft::RequestVote
      node.deliver Raft::VoteResponse.new(id, msg.term, true, pre_vote: msg.pre_vote)
    when Raft::AppendEntries
      return if drop_appends?
      unless ack?
        # From another fiber: the leader resends right away and would fill
        # its event queue from its own fiber
        nack = Raft::AppendResponse.new(id, msg.term, true, msg.prev_index)
        spawn { sleep 5.milliseconds; node.deliver nack }
        return
      end
      ack = Raft::AppendResponse.new(id, msg.term, true, msg.prev_index + msg.entries.size)
      # Probes are sent by the event loop even when both queues are full.
      # Never block the loop trying to send a reply to itself.
      return node.try_deliver_probe(ack) if ack.probe_reply?
      if (stall = @stall) && !msg.entries.empty?
        @stall = nil
        node.deliver Raft::AppendResponse.new(id, 0, false, 0)
        node.deliver ack
        ts = LibC::Timespec.new(tv_sec: 0, tv_nsec: stall.total_nanoseconds.to_i64)
        LibC.nanosleep(pointerof(ts), nil) # blocks like a slow fsync
      else
        node.deliver ack
      end
    end
  end

  def close : Nil
  end
end

private def with_raft_cluster(size = 3, heartbeat = 20.milliseconds, &)
  cluster = TCPRaftCluster.new(size, heartbeat: heartbeat)
  yield cluster
ensure
  cluster.try &.close
end

# Retry on the next leader if leadership changes before commit. The new
# leader may still commit the original request (Pending, then AlreadyMember).
private def on_current_leader(cluster, & : Raft::Node -> Raft::MembershipError?) : Raft::MembershipError?
  result = nil
  wait_for(5.seconds) do
    result = yield cluster.wait_for_leader
    !result.in?(Raft::MembershipError::NotLeader, Raft::MembershipError::NotServing,
      Raft::MembershipError::Lost, Raft::MembershipError::Pending)
  end
  result
end

private def stalling_node(dir)
  save_voters(dir, 1, ["a", "b", "c"])
  new_node(dir, 1, "a")
end

private class BlockingStorage < Raft::Storage
  getter directories = Channel(File).new(2)
  getter started = Channel(Nil).new(1)
  getter release = Channel(Nil).new

  def save(state : Raft::HardState, directory : File) : Nil
    directories.try_send(directory)
    if !@release.closed? && state.entries.any? { |e| e.isr == Set{1, 2} }
      started.send(nil)
      release.receive?
    end
    super
  end
end

class LavinMQ::Clustering::Raft::Node
  def try_deliver_probe(reply : AppendResponse) : Nil
    @events.try_send?(reply)
  end

  # Queue in order with the membership change without waiting for commit.
  def enqueue_isr(isr : Set(Int32), reply : Channel(Bool)) : Nil
    committed = Channel(Bool).new(1)
    lost = enqueue(Propose.new(isr, committed)) || raise "expected a leader"
    spawn { reply.send(await(committed, false, lost)) }
  end
end

private def with_blocked_save(transfer = false, superseded = false, peers = {"b" => 2, "c" => 3}, &)
  with_datadir do |dir|
    save_voters(dir, 1, ["a", "b", "c"])
    if transfer
      disk = Raft::Storage.new(dir)
      disk.save(disk.load.should_not(be_nil).copy_with(snapshot_isr: Set{1, 2}))
    end
    storage = BlockingStorage.new(dir)
    node = Raft::Node.new(storage, state: storage.load.should_not(be_nil),
      address: "a", uri: "tcp://a", election_timeout: 300.milliseconds, heartbeat_interval: 30.milliseconds)
    transport = StallingTransport.new(peers)
    transport.node = node
    node.run(transport)
    begin
      wait_for { node.serving? }
      reply = Channel(Bool).new(1)
      if superseded
        status = node.status.should_not(be_nil)
        higher = status.term + 1
        entry = Raft::Entry.new(higher, Set{1, 2})
        node.deliver Raft::AppendEntries.new(2, higher, "tcp://b", status.last_index, status.term, [entry], status.last_index)
      elsif transfer
        node.transfer_leadership(2).sent?.should be_true
        node.enqueue_isr(Set{1}, reply)
        # Removal writes the remaining ISR while the proposal is deferred.
        spawn { node.remove_member(3) }
      else
        spawn { reply.send(node.propose_isr(Set{1, 2})) }
      end
      await storage.started, "save never started"
      yield node, storage, reply
    ensure
      storage.release.close
      node.close
    end
  end
end

describe Raft::Node do
  it "reuses the directory descriptor across saves and closes it on shutdown" do
    directory = with_blocked_save do |_, storage, _|
      first = storage.directories.try_receive?.should_not(be_nil)
      storage.directories.try_receive?.should be(first)
      first.closed?.should be_false
      first
    end
    directory.closed?.should be_true
  end

  it "keeps quorum during a slow save but steps down if the disk stays stuck" do
    with_blocked_save do |node, _, reply|
      sleep 390.milliseconds
      node.metrics.should_not(be_nil).is_leader.should be_true
      node.committed_isr.should eq Set{1}
      wait_for { !node.leader? }
      reply.receive.should be_false
    end
  end

  it "answers requests queued during a save on step-down, even if the disk stays blocked" do
    with_blocked_save do |node, _, _|
      queued = Channel(Bool).new(1)
      node.enqueue_isr(Set{1}, queued)
      node.deliver Raft::AppendResponse.new(2, node.term + 1, false, 0)
      await(queued, "proposal waited for storage", 1.second).should be_false
      # Requests arriving after step-down must also be refused immediately.
      responses = Channel(Bool).new(4)
      spawn { responses.send(!node.propose_isr(Set{1})) }
      spawn { responses.send(node.remove_member(3) == Raft::MembershipError::NotLeader) }
      spawn { responses.send(node.transfer_leadership == Raft::TransferResult::NotLeader) }
      spawn { responses.send(node.transfer_check == Raft::TransferRefusal::NotLeader) }
      4.times { await(responses, "request waited for storage", 1.second).should be_true }
    end
  end

  it "revokes leadership before waiting for a higher term to reach disk" do
    with_blocked_save(superseded: true) do |node, _, _|
      node.serving?.should be_false
      result = Channel(Bool).new(1)
      spawn { result.send(node.propose_isr(Set{1})) }
      await(result, "proposal waited for the new term to reach disk", 1.second).should be_false
    end
  end

  it "releases an ISR caller blocked on enqueue when both queues are full at step-down" do
    with_blocked_save do |node, _, _|
      (2 * Raft::Node::EVENT_QUEUE_SIZE).times { node.deliver Raft::Disconnected.new(3, "c") }
      node.leader?.should be_true
      result = Channel(Bool).new(1)
      spawn { result.send(node.propose_isr(Set{1})) }
      await(result, "proposal waited for space in the event queue", 1.second).should be_false
    end
  end

  it "keeps rejected probe replies out of the backlog during a save" do
    with_blocked_save do |node, _, _|
      node.deliver Raft::Disconnected.new(3, "c")
      # A full backlog would prevent the leader from answering status.
      {node.term, node.term - 1}.each do |term|
        probe = Raft::AppendResponse.new(3, term, true, 0)
        Raft::Node::EVENT_QUEUE_SIZE.times { node.deliver probe }
        node.status.should_not(be_nil).role.leader?.should be_true
      end
    end
  end

  it "persists a higher term from a probe reply after the blocked save" do
    with_blocked_save do |node, storage, reply|
      higher = node.term + 1
      node.deliver Raft::AppendResponse.new(2, higher, true, 0)
      await(reply, "leader did not step down", 1.second).should be_false
      storage.release.close
      wait_for(1.second) { node.term == higher }
      storage.load.should_not(be_nil).term.should eq higher
    end
  end

  it "ignores a higher-term TimeoutNow during a save" do
    with_blocked_save do |node, storage, reply|
      node.deliver Raft::TimeoutNow.new(2, node.term + 1)
      node.status.should_not(be_nil).role.leader?.should be_true
      storage.release.send(nil)
      await(reply, "proposal never committed", 1.second).should be_true
    end
  end

  it "counts probes from a reconnected voter while the save is blocked" do
    with_blocked_save(peers: {"b" => 2}) do |node, storage, reply|
      node.deliver Raft::Disconnected.new(2, "b")
      node.deliver Raft::Connected.new(2, "b")
      sleep 390.milliseconds
      node.serving?.should be_true
      storage.release.send(nil)
      await(reply, "proposal never committed").should be_true
    end
  end

  it "ignores probes from a voter reconnected at the wrong address during a save" do
    with_blocked_save(peers: {"b" => 2}) do |node, _, reply|
      node.deliver Raft::Disconnected.new(2, "b")
      node.deliver Raft::Connected.new(2, "other")
      await(reply, "stale contact kept leadership", 500.milliseconds).should be_false
      node.serving?.should be_false
    end
  end

  it "stops serving on a higher term before the save completes" do
    with_blocked_save do |node, _, reply|
      node.deliver Raft::AppendResponse.new(2, node.term + 1, false, 0)
      wait_for(250.milliseconds) { !node.serving? }
      reply.receive.should be_false
    end
  end

  it "fails proposals deferred during transfer on step-down even while disk is blocked" do
    with_blocked_save(transfer: true) do |node, _, reply|
      node.deliver Raft::AppendResponse.new(2, node.term + 1, false, 0)
      await(reply, "deferred proposal still waiting for storage", 1.second).should be_false
    end
  end

  it "replicates a blocked proposal only after the save completes" do
    with_blocked_save do |node, storage, reply|
      sleep 390.milliseconds
      node.committed_isr.should eq Set{1}
      storage.release.send(nil)
      reply.receive.should be_true
      wait_for { node.committed_isr == Set{1, 2} }
    end
  end

  it "elects a leader over TCP and replicates the ISR" do
    with_raft_cluster do |c|
      c.propose_isr(Set{1, 2, 3})
      wait_for { c.nodes.values.all? { |n| n.committed_isr == Set{1, 2, 3} } }
      c.nodes.values.count(&.leader?).should eq 1
      uris = c.nodes.values.map(&.leader_uri).uniq!
      uris.size.should eq 1
    end
  end

  it "publishes its role: the serving leader leads, the others follow it, in its term" do
    with_raft_cluster do |c|
      leader = c.wait_for_leader
      leader_addr = c.nodes.key_for(leader)
      wait_for(5.seconds) do
        term = leader.term
        leader.role.get == Raft::Node::Lead.new(term) &&
          c.nodes.each_value.all? do |n|
            n == leader || n.role.get == Raft::Node::Follow.new("tcp://#{leader_addr}", term)
          end
      end
      follower = c.nodes.each_value.find! { |n| n != leader }
      changed = follower.role.subscribe
      c.stop(leader_addr)
      # Its next role, whichever it is, notifies it
      await changed, "follower's role didn't change"
      follower.role.get.should_not eq Raft::Node::Follow.new("tcp://#{leader_addr}", leader.term)
      leader.role.get.should be_a Raft::Node::NoLeader # stopped
    end
  end

  it "reports metrics" do
    with_raft_cluster do |c|
      leader = c.propose_isr(Set{1, 2, 3})
      # With a 100 ms election timeout a loaded machine can move leadership
      # on its own, so wait for a settled view rather than read it once
      m = nil
      wait_for do
        leader = c.wait_for_leader
        s = leader.status
        x = leader.metrics
        m = x if s && x && x.is_leader && x.leader == s.id && x.term == s.term && x.isr_size == 3 &&
                 x.proposals_pending == 0 && x.peers.size == 2 && x.peers.values.all?
      end
      m = m.should_not(be_nil)
      m.leader_contact.should eq Time::Span.zero
      m.leader_changes.should be >= 1
      m.save_count.should be > 0
      m.save_buckets.sum.should eq m.save_count
      m.save_buckets.size.should eq Raft::Node::SAVE_BUCKETS.size + 1

      follower = c.nodes.values.find! { |n| n != leader }
      fm = nil
      wait_for { fm = follower.metrics.try { |x| x if !x.is_leader && x.leader == m.leader && x.isr_size } }
      fm = fm.should_not(be_nil)
      fm.leader_contact.should_not(be_nil).should be < 1.second

      c.stop(c.nodes.key_for(leader))
      wait_for do
        follower.metrics.try do |x|
          x.leader_changes > fm.leader_changes && x.leader != m.leader && x.peers.values.count(false) == 1
        end
      end
    end
  end

  it "counts the entries a leader appended itself among pending proposals" do
    dir = File.tempname("raft-node-spec")
    Dir.mkdir_p dir
    transport = StallingTransport.new({"b" => 2, "c" => 3})
    transport.ack = false
    node = stalling_node(dir)
    transport.node = node
    node.run(transport)
    # Its first no-op, which no caller proposed, can't commit
    wait_for { node.metrics.try &.is_leader }
    node.metrics.should_not(be_nil).proposals_pending.should be > 0
  ensure
    node.try &.close
    FileUtils.rm_rf dir if dir
  end

  it "counts the same node elected again in a later term as a leader change" do
    dir = File.tempname("raft-node-spec")
    Dir.mkdir_p dir
    transport = StallingTransport.new({"b" => 2, "c" => 3})
    node = stalling_node(dir)
    transport.node = node
    node.run(transport)
    wait_for { node.serving? }
    first = node.metrics.should_not(be_nil)
    first.leader_changes.should eq 1
    # No followers answering: it steps down on losing its quorum, and the
    # votes they still grant elect it again
    transport.drop_appends = true
    wait_for { node.metrics.try { |m| m.is_leader && m.term > first.term && m.leader_changes > 1 } }
  ensure
    node.try &.close
    FileUtils.rm_rf dir if dir
  end

  {"doesn't answer" => 0, "doesn't take requests" => Raft::Node::EVENT_QUEUE_SIZE}.each do |stuck, queued|
    it "gives up on status and metrics when the event loop #{stuck}" do
      dir = File.tempname("raft-node-spec")
      Dir.mkdir_p dir
      # Not run, like an event loop stuck in an fsync while events queue up
      node = new_node(dir, 1, "127.0.0.1:1")
      queued.times { node.deliver Raft::Disconnected.new(2, "127.0.0.1:2") }
      gave_up = Channel(Bool).new(2)
      spawn { gave_up.send node.status.nil? }
      spawn { gave_up.send node.metrics.nil? }
      2.times do
        select
        when nil_answer = gave_up.receive
          nil_answer.should be_true
        when timeout(3.seconds)
          fail "a reader hung"
        end
      end
    ensure
      FileUtils.rm_rf dir if dir
    end
  end

  it "hands over leadership when an ISR change is proposed right after the transfer" do
    with_raft_cluster do |c|
      leader = c.propose_isr(Set{1, 2, 3})
      wait_for { c.nodes.values.all? { |n| n.committed_isr == Set{1, 2, 3} } }
      term = 0i64
      proposed = Channel(Bool).new(1)
      wait_for do
        leader = c.wait_for_leader
        term = leader.status.should_not(be_nil).term
        leader.transfer_leadership.sent?
      end
      # Appended after TimeoutNow, the target would campaign with a log
      # that's behind, and the others would refuse it
      spawn { proposed.send leader.propose_isr(Set{1, 2, 3}) }
      new_leader = c.wait_for_leader(except: leader)
      new_leader.status.should_not(be_nil).term.should eq term + 1
      proposed.receive.should be_false
    end
  end

  it "reports a stopped member as not connected while it's still in the ISR" do
    with_raft_cluster do |c|
      c.propose_isr(Set{1, 2, 3})
      # The view of whichever node leads now: leadership can move on its own
      members = -> do
        status = c.wait_for_leader.status
        if status && status.role.leader?
          JSON.parse(JSON.build { |j| status.to_json(j) })["members"].as_a
        end
      end
      wait_for { members.call.try(&.all? { |m| m["connected"].as_bool && m["caught_up"].as_bool? }) }
      leader = c.wait_for_leader
      stopped = c.nodes.find! { |_, n| n != leader }[0]
      c.stop(stopped)
      wait_for do
        if all = members.call
          down = all.find! { |m| m["address"] == stopped }
          !down["connected"].as_bool && down["in_isr"].as_bool && all.count(&.["connected"].as_bool) == 2
        end
      end
    end
  end

  it "reports the persisted membership and refuses changes on a follower" do
    with_raft_cluster do |c|
      c.propose_isr(Set{1, 2, 3})
      wait_for { c.nodes.values.all? { |n| n.membership.try(&.voters.size) == 3 } }
      # With a 100 ms election timeout a loaded machine can move leadership
      # on its own, so read a leader's and a follower's status that agree
      follower = nil
      status = follower_status = nil
      wait_for do
        leader = c.wait_for_leader
        follower = c.nodes.values.find! { |n| n != leader }
        status = leader.status
        follower_status = follower.status
        # A leader that was just elected knows its followers have caught up
        # once they have acked an entry of its term
        status && follower_status && status.role.leader? && follower_status.role.follower? &&
          follower_status.leader == status.id && status.caught_up.size == 2
      end
      status = status.should_not(be_nil)
      follower_status = follower_status.should_not(be_nil)
      follower = follower.should_not(be_nil)
      status.role.leader?.should be_true
      status.membership.should_not(be_nil).voters.should eq Set{1, 2, 3}
      status.membership.should_not(be_nil).addresses.values.to_set.should eq c.nodes.keys.to_set
      status.membership.should_not(be_nil).learners.should be_empty
      status.resolve(c.address(1)).should eq 2
      status.resolve("2").should eq 2
      status.resolve("9").should be_nil
      status.committed_isr.should eq Set{1, 2, 3}
      leader_json = JSON.parse(JSON.build { |j| status.to_json(j) })
      leader_json["leader"].should eq status.address
      leader_json["local"]?.should be_nil
      leader_json["members"].as_a.all?(&.["caught_up"].as_bool?).should be_true
      local = JSON.parse(JSON.build { |j| follower_status.to_json(j) })
      local["local"].as_bool.should be_true
      local["role"].should eq "follower"
      local["node"].should eq follower_status.address
      local["leader"].should eq status.address
      local["leader_heard_ago_ms"].as_i64.should be < 1000
      local["members"].as_a.map(&.["match_index"]).uniq!.should eq [nil]
      follower.add_learner("127.0.0.1:1").should eq Raft::MembershipError::NotLeader
      follower.transfer_leadership.should eq Raft::TransferResult::NotLeader
      follower.member?(1).should be_true
      follower.member?(99).should be_false
    end
  end

  it "closes without having been run" do
    dir = File.tempname("raft-node-spec")
    Dir.mkdir_p dir
    node = new_node(dir, 1, "127.0.0.1:1")
    done = Channel(Nil).new
    spawn { node.close; done.close }
    await done, "close hung", 1.second
  ensure
    FileUtils.rm_rf dir if dir
  end

  it "handles acks that queued up while stalled before checking the quorum" do
    dir = File.tempname("raft-node-spec")
    Dir.mkdir_p dir
    transport = StallingTransport.new({"b" => 2, "c" => 3})
    node = stalling_node(dir)
    transport.node = node
    node.run(transport)
    wait_for { node.serving? }
    transport.stall = 250.milliseconds
    node.propose_isr(Set{1, 2, 3}).should be_true
    node.serving?.should be_true
  ensure
    node.try &.close
    FileUtils.rm_rf dir if dir
  end

  it "doesn't elect with peers using another password" do
    dir = File.tempname("raft-node-spec")
    Dir.mkdir_p dir
    servers = Array.new(2) { TCPServer.new("127.0.0.1", 0) }
    addrs = servers.map { |s| "127.0.0.1:#{s.local_address.port}" }
    nodes = addrs.map_with_index do |addr, i|
      node_dir = File.join(dir, i.to_s)
      Dir.mkdir_p node_dir
      save_voters(node_dir, i + 1, addrs)
      node = new_node(node_dir, i + 1, addr)
      node.run(servers[i], "password#{i}")
      node
    end
    sleep 500.milliseconds
    nodes.none?(&.leader?).should be_true
  ensure
    servers.try &.each &.close
    nodes.try &.each &.close
    FileUtils.rm_rf dir if dir
  end

  it "joins through a follower, waits for the ISR and can resume promotion" do
    with_raft_cluster do |c|
      leader = c.wait_for_leader
      follower = c.nodes.values.find! { |n| n != leader }
      wait_for { follower.leader_uri }
      peer = c.nodes.key_for(follower)
      _, joining = c.start_extra(40)
      joining.join_cluster(peer, true, 5.seconds).should be_nil
      wait_for { joining.membership.try &.learners.includes?(40) }
      joining.join_cluster(peer, false, 500.milliseconds).should_not(be_nil).should contain "Timed out"
      leader.membership.should_not(be_nil).learners.should contain 40
      c.propose_isr(Set{1, 2, 3, 40})
      joining.join_cluster(peer, false, 5.seconds).should be_nil
      wait_for { joining.membership.try &.voters.includes?(40) }
      joining.join_cluster(peer, false, 5.seconds).should be_nil
      c.wait_for_leader.membership.should_not(be_nil).voters.should eq Set{1, 2, 3, 40}
    end
  end

  it "retries an uncommitted learner admission after the next leader overwrote it" do
    with_raft_cluster do |c|
      leader = c.wait_for_leader
      original = leader.membership.should_not(be_nil)
      # The joiner persisted the old leader's last entry. The other voters
      # elected a new leader without it and committed a new term at index 2.
      dir = c.new_dir
      address, _ = c.start_extra(40, dir)
      c.stop(address)
      pending = Raft::Membership.new(original.voters, Set{40}, original.addresses.merge({40 => address}))
      entries = [Raft::Entry.new(1, nil, pending)]
      Raft::Storage.new(dir).save(Raft::HardState.new(1, nil, 1, 1, Set{1}, entries, original, 40))
      joining = c.start(address, 0, 40, dir)
      foreign_address, foreign = c.start_extra(41)
      foreign.bootstrap.should be_true
      joining.join_cluster(foreign_address, true, 5.seconds).should_not(be_nil).should contain "same cluster"
      foreign.membership.should_not(be_nil).learners.should be_empty
      joining.join_cluster(c.nodes.key_for(leader), true, 5.seconds).should be_nil
      wait_for { leader.membership.try &.learners.includes?(40) }
      wait_for { Raft::Storage.new(dir).load.try &.snapshot_membership.try &.learners.includes?(40) }
    end
  end

  it "only admits the authenticated node if its advertised address reaches that same node" do
    with_raft_cluster(1) do |c|
      leader = c.wait_for_leader
      address, _ = c.start_extra(40)
      client = Raft::TCPTransport.new("secret", 41, address, ->(_event : Raft::TransportEvent) { })
      client.request_join(c.address(0), Raft::JoinAction::Add, 5.seconds).result.refused?.should be_true
      leader.membership.should_not(be_nil).learners.should be_empty
    ensure
      client.try &.close
    end
  end

  it "doesn't readmit a removed learner on a delayed promotion request" do
    with_raft_cluster(1) do |c|
      leader = c.wait_for_leader
      address, joining = c.start_extra(40)
      joining.join_cluster(c.address(0), true, 5.seconds).should be_nil
      leader.remove_member(40).should be_nil
      wait_for { !joining.self_member? }
      joining.join_cluster(c.address(0), true, 5.seconds).should_not(be_nil).should contain "removed"
      client = Raft::TCPTransport.new("secret", 40, address, ->(_event : Raft::TransportEvent) { })
      client.request_join(c.address(0), Raft::JoinAction::Promote, 5.seconds).result.refused?.should be_true
      leader.membership.should_not(be_nil).includes?(40).should be_false
    ensure
      client.try &.close
    end
  end

  it "rejects a join with a different password before admitting the learner" do
    with_raft_cluster(1) do |c|
      leader = c.wait_for_leader
      server = TCPServer.new("127.0.0.1", 0)
      joining = new_node(c.new_dir, 40, "127.0.0.1:#{server.local_address.port}")
      joining.run(server, "wrong")
      joining.join_cluster(c.address(0), true, 5.seconds).should_not(be_nil).should contain "password"
      leader.membership.should_not(be_nil).learners.should be_empty
    ensure
      joining.try &.close
      server.try &.close
    end
  end

  it "adds a learner by address, asking it for its clustering id" do
    with_raft_cluster do |c|
      c.propose_isr(Set{1, 2, 3})
      addr, _ = c.start_extra(40)
      # With its 100 ms election timeout a loaded runner can move leadership
      # between finding the leader and asking it, so ask whoever leads then
      on_current_leader(c, &.add_learner(addr)).in?(nil, Raft::MembershipError::AlreadyMember).should be_true
      membership = c.wait_for_leader.membership.should_not(be_nil)
      membership.learners.should eq Set{40}
      membership.addresses[40].should eq addr
      on_current_leader(c, &.add_learner("127.0.0.1:1")).should eq Raft::MembershipError::Unreachable
    end
  end

  # The transport drops what's sent to an address it doesn't connect to yet
  it "replicates to a learner it just added without waiting for the next heartbeat" do
    with_raft_cluster(1, heartbeat: 1.minute) do |c|
      c.wait_for_leader
      addr, learner = c.start_extra(40)
      on_current_leader(c, &.add_learner(addr)).should be_nil
      wait_for(5.seconds) { learner.membership.try &.learners.includes?(40) }
    end
  end

  it "refuses discovery across clusters sharing the same password" do
    with_raft_cluster(1) do |c|
      leader = c.wait_for_leader
      _, other = c.start_extra(40)
      other.bootstrap.should be_true
      other.join_cluster(c.address(0), false, 5.seconds).should_not(be_nil).should contain "same cluster"
      leader.membership.should_not(be_nil).voters.should eq Set{1}
      other.membership.should_not(be_nil).voters.should eq Set{40}
    end
  end

  it "cannot elect a leader after rediscovering only a minority of voters" do
    with_raft_cluster(5) do |c|
      c.wait_for_leader
      voters = c.move_all
      first = c.nodes[voters.first]
      first.join_cluster(voters[1], false, 5.seconds).should be_nil
      wait_for { first.metrics.try &.peers[2]? }
      sleep 600.milliseconds # beyond the timeout for trusting moved voters
      c.nodes.values.none?(&.leader?).should be_true
      first.membership.should_not(be_nil).voters.should eq Set{1, 2, 3, 4, 5}
    end
  end

  it "elects a leader after every node moved at once using join_cluster" do
    with_raft_cluster do |c|
      c.wait_for_leader
      wait_for { c.nodes.values.all? { |n| n.membership.try(&.voters.size) == 3 } }
      new_addrs = c.move_all
      new_addrs.skip(1).each do |address|
        c.nodes[address].join_cluster(new_addrs.first, false, 5.seconds).should be_nil
      end
      leader = c.wait_for_leader
      wait_for(5.seconds) do
        m = leader.membership
        !m.nil? && m.voters.size == 3 && (1..3).all? { |id| m.addresses[id]? == new_addrs[id - 1] }
      end
    end
  end

  it "only leads after explicit bootstrap and persists it before answering" do
    server = TCPServer.new("127.0.0.1", 0)
    addr = "127.0.0.1:#{server.local_address.port}"
    dir = File.tempname("raft-node-spec")
    Dir.mkdir_p dir
    node = new_node(dir, 1, addr)
    node.run(server, "secret")
    node.bootstrap.should be_true
    state = Raft::Storage.new(dir).load.should_not(be_nil)
    state.snapshot_membership.should eq Raft::Membership.new(Set{1}, Set(Int32).new, {1 => addr})
    node.bootstrap.should be_false
    wait_for(5.seconds) { node.serving? }
    node.membership.should eq Raft::Membership.new(Set{1}, Set(Int32).new, {1 => addr})
  ensure
    node.try &.close
    server.try &.close
    FileUtils.rm_rf(dir) if dir
  end

  it "ignores a copy of a node's data dir while the original is connected" do
    with_raft_cluster do |c|
      leader = c.propose_isr(Set{1, 2, 3})
      wait_for { c.nodes.values.all? { |n| n.membership.try(&.voters.size) == 3 } }
      index = (0..2).find! { |i| c.nodes[c.address(i)] != leader }
      original = c.address(index)
      copy_dir = c.new_dir
      FileUtils.cp(File.join(c.dirs[index], ".raft_state"), copy_dir)
      _, copy = c.start_extra(index + 1, copy_dir)
      sleep 1.second
      membership = leader.membership.should_not(be_nil)
      membership.addresses[index + 1].should eq original
      membership.voters.should eq Set{1, 2, 3}
      copy.leader_uri.should be_nil
    end
  end
end

# Fails its first accept like when out of file descriptors
private class FailingOnceServer < TCPServer
  @failed = false

  def accept? : TCPSocket?
    unless @failed
      @failed = true
      raise Socket::Error.from_os_error("accept", Errno::EMFILE)
    end
    super
  end
end

describe Raft::TCPTransport do
  it "closes a listener it's given after it was closed" do
    transport = Raft::TCPTransport.new("secret", 1, "node1:5679", ->(_e : Raft::TransportEvent) { })
    transport.close
    server = TCPServer.new("127.0.0.1", 0)
    transport.listen(server) # returns instead of accepting
    server.closed?.should be_true
  end

  it "inspects without the password" do
    transport = Raft::TCPTransport.new("hunter2", 1, "node1:5679", ->(_e : Raft::TransportEvent) { })
    transport.inspect.should_not contain "hunter2"
    transport.inspect.should contain "node1:5679"
  end

  it "keeps accepting after an accept fails" do
    server = FailingOnceServer.new("127.0.0.1", 0)
    addr = "127.0.0.1:#{server.local_address.port}"
    events = Channel(Raft::TransportEvent).new(16)
    transport = Raft::TCPTransport.new("secret", 1, addr, ->(e : Raft::TransportEvent) { events.send e })
    spawn transport.listen(server)
    client = Raft::TCPTransport.new("secret", 2, "client:1", ->(_e : Raft::TransportEvent) { }).tap &.update_peers([addr])
    select
    when event = events.receive
      event.should eq Raft::Connected.new(2, "client:1")
    when timeout(3.seconds)
      fail "stopped accepting"
    end
  ensure
    client.try &.close
    transport.try &.close
  end

  it "lets one address at a time connect with a clustering id" do
    server = TCPServer.new("127.0.0.1", 0)
    addr = "127.0.0.1:#{server.local_address.port}"
    events = Channel(Raft::TransportEvent).new(16)
    transport = Raft::TCPTransport.new("secret", 1, addr, ->(e : Raft::TransportEvent) { events.send e })
    spawn transport.listen(server)
    first = Raft::TCPTransport.new("secret", 2, "first:1", ->(_e : Raft::TransportEvent) { }).tap &.update_peers([addr])
    events.receive.should eq Raft::Connected.new(2, "first:1")
    copy = Raft::TCPTransport.new("secret", 2, "copy:1", ->(_e : Raft::TransportEvent) { })
    copy.probe(addr).should be_nil
    myself = Raft::TCPTransport.new("secret", 1, "other:1", ->(_e : Raft::TransportEvent) { })
    myself.probe(addr).should be_nil
    first.close
    events.receive.should eq Raft::Disconnected.new(2, "first:1")
    copy.probe(addr).should eq 1
  ensure
    transport.try &.close
    first.try &.close
    copy.try &.close
    myself.try &.close
  end

  # A peer that reconnects while its old connection's Disconnected is still
  # on the way, e.g. while the node's event queue is full
  it "reports a reconnect after the old connection's disconnect" do
    server = TCPServer.new("127.0.0.1", 0)
    addr = "127.0.0.1:#{server.local_address.port}"
    events = Channel(Raft::TransportEvent).new(16)
    reporting = Channel(Nil).new
    stalled = Channel(Nil).new
    stall = true
    handler = ->(e : Raft::TransportEvent) do
      if e.is_a?(Raft::Disconnected) && stall
        stall = false
        reporting.send nil
        stalled.receive
      end
      events.send e
    end
    transport = Raft::TCPTransport.new("secret", 1, addr, handler)
    spawn transport.listen(server)
    first = Raft::TCPTransport.new("secret", 2, "peer:1", ->(_e : Raft::TransportEvent) { }).tap &.update_peers([addr])
    events.receive.should eq Raft::Connected.new(2, "peer:1")
    first.close
    reporting.receive
    second = Raft::TCPTransport.new("secret", 2, "peer:1", ->(_e : Raft::TransportEvent) { }).tap &.update_peers([addr])
    sleep 200.milliseconds # the reconnect's handshake is done meanwhile
    stalled.send nil
    events.receive.should eq Raft::Disconnected.new(2, "peer:1")
    events.receive.should eq Raft::Connected.new(2, "peer:1")
  ensure
    transport.try &.close
    first.try &.close
    second.try &.close
  end

  it "recognizes a connection to itself under another address" do
    server = TCPServer.new("127.0.0.1", 0)
    addr = "127.0.0.1:#{server.local_address.port}"
    alias_addr = "localhost:#{server.local_address.port}"
    transport = Raft::TCPTransport.new("secret", 1, addr, ->(_e : Raft::TransportEvent) { })
    spawn transport.listen(server)
    transport.probe(alias_addr).should eq 1
  ensure
    transport.try &.close
  end

  it "delivers frames that shrink and grow over one connection intact" do
    server = TCPServer.new("127.0.0.1", 0)
    addr = "127.0.0.1:#{server.local_address.port}"
    events = Channel(Raft::TransportEvent).new(16)
    peer = Raft::TCPTransport.new("secret", 1, addr, ->(e : Raft::TransportEvent) { events.send e })
    spawn peer.listen(server)
    client = Raft::TCPTransport.new("secret", 2, "client:1", ->(_e : Raft::TransportEvent) { }).tap &.update_peers([addr])
    events.receive.should eq Raft::Connected.new(2, "client:1")
    # Larger than the initial read buffer, with addresses that differ per size
    big = ->(n : Int32) do
      addresses = (1..n).to_h { |i| {i, "node-#{n}-#{i}.example.com:5679"} }
      membership = Raft::Membership.new(addresses.keys.to_set, Set(Int32).new, addresses)
      Raft::InstallSnapshot.new(2, 3, "tcp://client:5679", 9, 2, Set{1, 2}, membership).as(Raft::Message)
    end
    sent = [big.call(300), Raft::TimeoutNow.new(2, 3), big.call(200), big.call(400), Raft::AppendResponse.new(2, 3, true, 9)]
    sent.each { |msg| client.send(addr, msg) }
    sent.each do |msg|
      select
      when event = events.receive
        event.should eq msg
      when timeout(3.seconds)
        fail "didn't receive #{msg.class}"
      end
    end
  ensure
    client.try &.close
    peer.try &.close
  end

  # Something at a peer's address that doesn't know the password, e.g. after
  # the peer went down, mustn't be taken for it
  it "refuses a peer that accepts it without knowing the password" do
    rogue = TCPServer.new("127.0.0.1", 0)
    addr = "127.0.0.1:#{rogue.local_address.port}"
    spawn do
      while socket = rogue.accept?
        socket.write Bytes.new(Raft::TCPTransport::NONCE_SIZE)
        # MAGIC, nonce, id, address, MAC
        socket.read_fully(Bytes.new(Raft::TCPTransport::MAGIC.size + Raft::TCPTransport::NONCE_SIZE + 4))
        socket.read_fully(Bytes.new(socket.read_bytes(Int32, Raft::Codec::Format) + Raft::TCPTransport::MAC_SIZE))
        socket.write_byte 1u8 # Ok
        socket.write_bytes 99, Raft::Codec::Format
        socket.write Bytes.new(Raft::TCPTransport::MAC_SIZE)
        socket.flush
      end
    end
    client = Raft::TCPTransport.new("secret", 2, "client:1", ->(_e : Raft::TransportEvent) { })
    client.probe(addr).should be_nil
  ensure
    client.try &.close
    rogue.try &.close
  end

  # Frames are decoded straight from the socket, leftovers would be read as
  # the start of the next one
  it "drops a connection with a frame longer than its message" do
    server = TCPServer.new("127.0.0.1", 0)
    addr = "127.0.0.1:#{server.local_address.port}"
    events = Channel(Raft::TransportEvent).new(16)
    peer = Raft::TCPTransport.new("secret", 1, addr, ->(e : Raft::TransportEvent) { events.send e })
    spawn peer.listen(server)
    socket = TCPSocket.new("127.0.0.1", server.local_address.port)
    socket.write Raft::TCPTransport::MAGIC
    socket.flush
    nonce = Bytes.new(Raft::TCPTransport::NONCE_SIZE)
    socket.read_fully(nonce)
    client_nonce = Bytes.new(Raft::TCPTransport::NONCE_SIZE, 7u8)
    signed = IO::Memory.new
    signed.write "client".to_slice
    signed.write nonce
    signed.write client_nonce
    signed.write_bytes 2, Raft::Codec::Format
    signed.write "raw:1".to_slice
    socket.write client_nonce
    socket.write_bytes 2, Raft::Codec::Format
    Raft::Codec.write_str socket, "raw:1"
    socket.write OpenSSL::HMAC.digest(:sha256, "secret", signed.to_slice)
    socket.read_byte.should eq 1 # accepted
    socket.read_bytes Int32, Raft::Codec::Format
    socket.read_fully(Bytes.new(Raft::TCPTransport::MAC_SIZE))
    events.receive.should eq Raft::Connected.new(2, "raw:1")
    msg = Raft::Codec.encode(Raft::TimeoutNow.new(2, 3))
    socket.write_bytes (msg.size + 3).to_u32, Raft::Codec::Format
    socket.write msg
    socket.write Bytes.new(3)
    socket.flush
    select
    when event = events.receive
      event.should eq Raft::Disconnected.new(2, "raw:1")
    when timeout(3.seconds)
      fail "kept reading after a frame with bytes left over"
    end
  ensure
    socket.try &.close
    peer.try &.close
  end

  it "reconnects to a peer that restarted without anything to send" do
    server = TCPServer.new("127.0.0.1", 0)
    port = server.local_address.port
    addr = "127.0.0.1:#{port}"
    events = Channel(Raft::TransportEvent).new(16)
    handler = ->(e : Raft::TransportEvent) { events.send e }
    peer = Raft::TCPTransport.new("secret", 1, addr, handler)
    spawn peer.listen(server)
    client = Raft::TCPTransport.new("secret", 2, "client:1", ->(_e : Raft::TransportEvent) { }).tap &.update_peers([addr])
    events.receive.should eq Raft::Connected.new(2, "client:1")
    peer.close
    events.receive.should eq Raft::Disconnected.new(2, "client:1")
    restarted = Raft::TCPTransport.new("secret", 1, addr, handler)
    spawn restarted.listen(TCPServer.new("127.0.0.1", port, reuse_port: true))
    select
    when event = events.receive
      event.should eq Raft::Connected.new(2, "client:1")
    when timeout(3.seconds)
      fail "didn't reconnect"
    end
  ensure
    client.try &.close
    restarted.try &.close
  end
end

private def raft_state_body(storage : Raft::Storage) : Bytes
  bytes = File.open(storage.path, &.getb_to_end)
  bytes[0, bytes.size - 4]
end

private def write_raft_state(storage : Raft::Storage, body : Bytes) : Nil
  File.open(storage.path, "w") do |f|
    f.write body
    f.write_bytes Digest::CRC32.checksum(body), IO::ByteFormat::LittleEndian
  end
end

describe Raft::Storage do
  it "rewrites the recovered state before relying on possibly cached bytes" do
    with_datadir do |dir|
      storage = Raft::Storage.new(dir)
      base = storage.load_or_create(42)
      vote = base.copy_with(term: 2_i64, voted_for: 7, entries: [Raft::Entry.new(2, Set{42})])
      storage.save(vote)
      path = storage.path
      File.open(path) do |cached|
        Raft::Storage.new(dir).load_or_create.should eq vote
        cached.info.same_file?(File.info(path)).should be_false
        cached.getb_to_end.should eq File.read(path).to_slice
      end
    end
  end

  it "round-trips the hard state" do
    with_datadir do |dir|
      storage = Raft::Storage.new(dir)
      storage.load.should be_nil
      members = Raft::Membership.new(Set{1, 2, 3}, Set{4}, {1 => "a:1", 2 => "b:1", 3 => "c:1", 4 => "d:1"}, Set{4})
      state = Raft::HardState.new(7, 2, 3, 6, Set{1, 2}, [
        Raft::Entry.new(7, nil),
        Raft::Entry.new(7, Set{2}, Raft::Membership.new(Set{1, 2}, Set(Int32).new, {1 => "a:1", 2 => "b:1"})),
      ], members, node_id: 42)
      storage.save(state)
      storage.load.should eq state
      # The checksum is the body's CRC32, little endian
      body = raft_state_body(storage)
      crc = File.read(storage.path).to_slice[body.size, 4]
      IO::ByteFormat::LittleEndian.decode(UInt32, crc).should eq Digest::CRC32.checksum(body)
    end
  end

  it "refuses a state of another version" do
    with_datadir do |dir|
      storage = Raft::Storage.new(dir)
      storage.save(Raft::HardState.new(7, 2, 0, 0, nil, [] of Raft::Entry, nil, node_id: 42))
      body = raft_state_body(storage)
      body[Raft::Storage::MAGIC.bytesize] = Raft::Storage::VERSION - 1
      write_raft_state(storage, body)
      expect_raises(Raft::Storage::CorruptError, /unsupported version #{Raft::Storage::VERSION - 1}/) { storage.load }
    end
  end

  it "refuses a state with a valid checksum that doesn't match the format" do
    with_datadir do |dir|
      storage = Raft::Storage.new(dir)
      storage.save(Raft::HardState.new(7, 2, 0, 0, nil, [] of Raft::Entry, nil, node_id: 42))
      body = raft_state_body(storage)
      write_raft_state(storage, body[0, body.size - 1])
      expect_raises(Raft::Storage::CorruptError) { storage.load }
      invalid_count = body.dup
      IO::ByteFormat::LittleEndian.encode(-1, invalid_count[invalid_count.size - 4, 4])
      write_raft_state(storage, invalid_count)
      expect_raises(Raft::Storage::CorruptError, /Invalid entry count/) { storage.load }
      write_raft_state(storage, body)
      File.open(storage.path, "a", &.write_byte(0u8))
      expect_raises(Raft::Storage::CorruptError, /bytes after the state/) { storage.load }
    end
  end

  it "detects a corrupt state file" do
    with_datadir do |dir|
      storage = Raft::Storage.new(dir)
      storage.save(Raft::HardState.new(7, nil, 0, 0, nil, [] of Raft::Entry, nil, node_id: 42))
      bytes = File.read(storage.path).to_slice.dup
      bytes[10] ^= 0xff
      File.write(storage.path, bytes)
      expect_raises(Raft::Storage::CorruptError) { storage.load }
      File.write(storage.path, bytes[0, 5])
      expect_raises(Raft::Storage::CorruptError) { storage.load }
    end
  end
end

describe Raft::Codec do
  it "round-trips every message type, with and without a membership" do
    members = Raft::Membership.new(Set{1, 2}, Set{3}, {1 => "a:5679", 2 => "b:5679", 3 => "c:5679"}, Set{3})
    entries = [Raft::Entry.new(3, nil, members), Raft::Entry.new(3, Set{1})]
    msgs = [
      Raft::AppendEntries.new(1, 3, "tcp://a:5679", 8, 2, entries, 7),
      Raft::InstallSnapshot.new(1, 3, "tcp://a:5679", 8, 2, Set{42}, members),
      Raft::CatchUp.new(2, 3, 8, 2, nil, entries, members),
      Raft::RequestVote.new(1, 3, 9, 2, pre_vote: true, transfer: false),
      Raft::VoteResponse.new(2, 3, true, pre_vote: false),
      Raft::AppendEntries.new(1, 3, "tcp://a:5679", 8, 2, [Raft::Entry.new(3, nil), Raft::Entry.new(3, Set{1, 42})], 7),
      Raft::AppendResponse.new(2, 3, false, 5),
      Raft::InstallSnapshot.new(1, 3, "tcp://a:5679", 8, 2, Set{42}),
      Raft::TimeoutNow.new(1, 3),
      Raft::CatchUp.new(2, 3, 8, 2, Set{42}, [Raft::Entry.new(3, Set{7})]),
    ] of Raft::Message
    msgs.each { |m| Raft::Codec.decode(Raft::Codec.encode(m)).should eq m }
  end

  it "rejects an implausible member count" do
    membership = Raft::Membership.new(Set{1}, Set(Int32).new, {1 => "a"})
    bytes = Raft::Codec.encode(Raft::InstallSnapshot.new(1, 3, "u", 8, 2, nil, membership))
    # the address count is followed by the one address: id, length and "a"
    offset = bytes.size - (4 + 4 + 4 + 1)
    bytes[offset, 4].copy_from(Bytes[0xff, 0xff, 0xff, 0x7f])
    expect_raises(IO::Error) { Raft::Codec.decode(bytes) }
  end
end
