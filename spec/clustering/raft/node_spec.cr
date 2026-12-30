require "../../spec_helper"
require "../../../src/lavinmq/clustering/raft/node"
require "../../../src/lavinmq/clustering/raft/transport"

private alias Raft = LavinMQ::Clustering::Raft

private def new_node(dir : String, id : Int32, address : String,
                     election_timeout = 100.milliseconds, heartbeat = 20.milliseconds) : Raft::Node
  storage = Raft::Storage.new(dir)
  Raft::Node.new(storage, state: storage.load_or_create(id),
    address: address, uri: "tcp://#{address}",
    election_timeout: election_timeout, heartbeat_interval: heartbeat)
end

private def save_voters(dir, id, addrs)
  addresses = addrs.map_with_index { |a, i| {i + 1, a} }.to_h
  membership = Raft::Membership.new(addresses.keys.to_set, addresses)
  snap = Raft::Snapshot.new(1, 1, Set{1}, membership)
  Raft::Storage.new(dir).save(Raft::HardState.new(1, nil, snap, [] of Raft::Entry, id))
end

# Forwards connections to *target*, delaying each chunk by *delay* in both
# directions, like a slow network link. Calls *accepted* for each connection.
private def delay_proxy(target : String, delay : Time::Span, accepted : -> = -> { }) : TCPServer
  proxy = TCPServer.new("127.0.0.1", 0)
  host, _, port = target.rpartition(':')
  relay = ->(from : TCPSocket, to : TCPSocket) do
    spawn(name: "delay proxy relay") do
      buf = Bytes.new(4096)
      while (count = from.read(buf)) > 0
        sleep delay if delay.positive?
        to.write buf[0, count]
      end
    rescue IO::Error
    ensure
      to.close rescue nil
    end
  end
  spawn(name: "delay proxy") do
    while client = proxy.accept?
      accepted.call
      upstream = TCPSocket.new(host, port.to_i)
      relay.call(client, upstream)
      relay.call(upstream, client)
    end
  end
  proxy
end

private class TCPRaftCluster
  getter nodes = Hash(String, Raft::Node).new
  getter dirs = Array(String).new
  @servers = Hash(String, TCPServer).new
  @addrs : Array(String)

  def initialize(size : Int32, @password = "secret", @election_timeout : Time::Span = 100.milliseconds,
                 @heartbeat : Time::Span = 20.milliseconds)
    size.times { @servers["x#{@servers.size}"] = TCPServer.new("127.0.0.1", unused_port) }
    listeners = @servers.values
    @servers.clear
    @addrs = listeners.map { |s| "127.0.0.1:#{s.local_address.port}" }
    @addrs.each_with_index do |addr, i|
      @servers[addr] = listeners[i]
      dir = File.tempname("raft-node-spec")
      Dir.mkdir_p dir
      dirs << dir
      save_voters(dir, i + 1, @addrs)
      start(addr, i)
    end
  end

  def start(addr : String, index = @addrs.index!(addr), id = index + 1, dir = dirs[index]) : Raft::Node
    server = @servers[addr]? || (@servers[addr] = TCPServer.new("127.0.0.1", addr.split(':').last.to_i))
    storage = Raft::Storage.new(dir)
    state = storage.load || storage.load_or_create(id)
    node = @nodes[addr] = Raft::Node.new(storage, state: state,
      address: addr, uri: "tcp://#{addr}",
      election_timeout: @election_timeout, heartbeat_interval: @heartbeat)
    node.run(server, @password)
    node
  end

  def address(index : Int32) : String
    @addrs[index]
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

# For specs that need the same leader throughout: with the default 100 ms a
# stall on a loaded runner is enough to lose the leadership.
private STABLE_ELECTION_TIMEOUT = 1.second

private def with_raft_cluster(size = 3, election_timeout = 100.milliseconds, heartbeat = 20.milliseconds, &)
  cluster = TCPRaftCluster.new(size, election_timeout: election_timeout, heartbeat: heartbeat)
  yield cluster
ensure
  cluster.try &.close
end

describe Raft::Node do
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
        leader.role == Raft::Node::Lead.new(term) &&
          c.nodes.each_value.all? do |n|
            n == leader || n.role == Raft::Node::Follow.new("tcp://#{leader_addr}", term)
          end
      end
      follower = c.nodes.each_value.find! { |n| n != leader }
      follower.role_changed.try_receive? # drain any earlier notification
      c.stop(leader_addr)
      # Its next role, whichever it is, notifies it
      await follower.role_changed, "follower's role didn't change"
      follower.role.should_not eq Raft::Node::Follow.new("tcp://#{leader_addr}", leader.term)
      leader.role.should be_a Raft::Node::NoLeader # stopped
    end
  end

  it "reports metrics" do
    scrape = ->(node : Raft::Node) do
      String.build { |io| LavinMQ::HTTP::PrometheusWriter.open(io, "lavinmq") { |w| node.write_metrics(w) } }
    end
    with_raft_cluster do |c|
      c.propose_isr(Set{1, 2, 3})
      leader = nil
      wait_for do
        leader = c.wait_for_leader
        body = scrape.call(leader)
        body.includes?("lavinmq_clustering_is_leader 1") &&
          body.includes?("lavinmq_clustering_isr_size 3") &&
          body.scan(/lavinmq_clustering_peer_connected\{id="[^"]+"\} 1/).size == 2
      end
      leader = leader.should_not(be_nil)
      follower = c.nodes.values.find! { |n| n != leader }
      wait_for do
        body = scrape.call(follower)
        body.includes?("lavinmq_clustering_is_leader 0") && body.includes?("lavinmq_clustering_isr_size 3")
      end
      c.stop(c.nodes.key_for(leader))
      wait_for do
        scrape.call(follower).scan(/lavinmq_clustering_peer_connected\{id="[^"]+"\} 0/).size == 1
      end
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
        leader.transfer_leadership.nil?
      end
      # Appended after TimeoutNow, the target would campaign with a log
      # that's behind, and the others would refuse it
      spawn { proposed.send leader.propose_isr(Set{1, 2, 3}) }
      new_leader = c.wait_for_leader(except: leader)
      new_leader.status.should_not(be_nil).term.should eq term + 1
      proposed.receive.should be_false
    end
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
    with_raft_cluster(election_timeout: STABLE_ELECTION_TIMEOUT) do |c|
      leader = c.wait_for_leader
      follower = c.nodes.values.find! { |n| n != leader }
      wait_for { follower.leader_uri }
      peer = c.nodes.key_for(follower)
      _, joining = c.start_extra(40)
      joining.join_cluster(peer, 300.milliseconds).should_not(be_nil).should contain "Timed out"
      wait_for { joining.membership.try &.learner?(40) }
      leader.membership.should_not(be_nil).learners.should contain 40
      c.propose_isr(Set{1, 2, 3, 40})
      joining.join_cluster(peer, 5.seconds).should be_nil
      wait_for { joining.membership.try &.voters.includes?(40) }
      joining.join_cluster(peer, 5.seconds).should be_nil
      c.wait_for_leader.membership.should_not(be_nil).voters.should eq Set{1, 2, 3, 40}
    end
  end

  it "waits for the ISR in its own log instead of asking the leader while it syncs" do
    with_raft_cluster(election_timeout: STABLE_ELECTION_TIMEOUT) do |c|
      leader = c.wait_for_leader
      requests = Atomic(Int32).new(0)
      proxy = delay_proxy(c.nodes.key_for(leader), Time::Span.zero, -> { requests.add(1); nil })
      peer = "127.0.0.1:#{proxy.local_address.port}"
      addr, joining = c.start_extra(40)
      error = joining.join_cluster(peer, 1.5.seconds)
      # The admission, and promotion requests until it has the learner entry
      requests.get.should be <= 3
      error.should_not(be_nil).should contain "Not in the in-sync replica set yet"
      probe = Raft::TCPTransport.new("secret", 40, addr, ->(_e : Raft::TransportEvent) { })
      probe.request_join(c.nodes.key_for(c.wait_for_leader), Raft::Action::Promote, 2.seconds).result
        .should eq Raft::JoinResult::WaitForIsr
      done = Channel(String?).new(1)
      spawn(name: "join spec") { done.send joining.join_cluster(peer, 5.seconds) }
      sleep 300.milliseconds
      c.propose_isr(Set{1, 2, 3, 40})
      await(done, "The learner wasn't promoted once in the ISR", 2.seconds).should be_nil
      c.wait_for_leader.membership.should_not(be_nil).voters.should contain 40
    ensure
      probe.try &.close
      proxy.try &.close
    end
  end

  it "asks the leader right away when a learner was removed while down" do
    with_raft_cluster(1) do |c|
      leader = c.wait_for_leader
      dir = c.new_dir
      address, joining = c.start_extra(40, dir)
      joining.join_cluster(c.address(0), 250.milliseconds).should_not(be_nil).should contain "Timed out"
      wait_for { Raft::Storage.new(dir).load.try &.snapshot.membership.try &.learner?(40) }
      c.stop(address)
      leader.remove_member(40).should be_nil
      # After the leader forgets the departing node (timeout or restart), the
      # learner's own log never learns it was removed.
      c.stop(c.address(0))
      c.start(c.address(0), 0, 1, c.dirs[0])
      c.wait_for_leader
      joining = c.start(address, 0, 40, dir)
      started = Time.instant
      joining.join_cluster(c.address(0), 2.seconds).should_not(be_nil).should contain "not a member"
      (Time.instant - started).should be < 1.second
    end
  end

  it "keeps a replacement at a listed address pending until it's admitted" do
    with_raft_cluster do |c|
      c.propose_isr(Set{1, 2, 3})
      leader = c.wait_for_leader
      lost = c.nodes.key_for(c.nodes.values.find! { |n| n != leader })
      old_id = c.nodes[lost].status.should_not(be_nil).id
      c.stop(lost)
      # Committed without the lost node, so the leader sends it a snapshot
      c.propose_isr(Set{1, 2, 3} - Set{old_id})
      replacement = c.start(lost, 0, 40, c.new_dir)
      sleep 300.milliseconds
      replacement.membership.should be_nil
      replacement.join_cluster(c.nodes.key_for(c.wait_for_leader), 2.seconds)
        .should_not(be_nil).should contain "Another member has that address"
      # Leadership can move on its own, and a retry finds it already removed
      wait_for { (e = c.wait_for_leader.remove_member(old_id)).nil? || e.unknown_member? }
      # Promotion waits for the ISR, so the join itself times out
      wait_for do
        replacement.join_cluster(c.nodes.key_for(c.wait_for_leader), 1.second)
        replacement.membership.try &.learner?(40)
      end
    end
  end

  it "doesn't report a join for a voter the member doesn't know at its address" do
    with_raft_cluster do |c|
      c.propose_isr(Set{1, 2, 3})
      leader = c.wait_for_leader
      old_addr = c.nodes.key_for(c.nodes.values.find! { |n| n != leader })
      index = (0..2).find! { |i| c.address(i) == old_addr }
      c.stop(old_addr)
      port = unused_port
      moved = c.start("127.0.0.1:#{port}", index, index + 1, c.dirs[index])
      moved.join_cluster(c.nodes.key_for(c.wait_for_leader), 2.seconds)
        .should_not(be_nil).should contain "another address"
      # Bootstrapped on its own: a voter, but of another cluster
      _, foreign = c.start_extra(41)
      foreign.bootstrap.should be_true
      foreign.join_cluster(c.nodes.key_for(c.wait_for_leader), 2.seconds)
        .should_not(be_nil).should contain "not a member"
    end
  end

  it "keeps trying to join while the contacted member knows no leader" do
    with_raft_cluster(1) do |c|
      # A node that was never bootstrapped has no leader to redirect to
      pending, _ = c.start_extra(41)
      _, joining = c.start_extra(40)
      error = joining.join_cluster(pending, 300.milliseconds).should_not(be_nil)
      error.should contain "Timed out"
      error.should contain "knows no leader"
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
      pending = Raft::Membership.new(original.voters, original.addresses.merge({40 => address}))
      entries = [Raft::Entry.new(1, nil, pending)]
      Raft::Storage.new(dir).save(Raft::HardState.new(1, nil, Raft::Snapshot.new(1, 1, Set{1}, original), entries, 40))
      joining = c.start(address, 0, 40, dir)
      # An attempt can time out before it's admitted, if there's no leader meanwhile
      wait_for do
        joining.join_cluster(c.nodes.key_for(leader), 300.milliseconds).should_not(be_nil)
        Raft::Storage.new(dir).load.try &.snapshot.membership.try &.learner?(40)
      end
      wait_for { leader.membership.try &.learner?(40) }
    end
  end

  it "only admits the authenticated node if its advertised address reaches that same node" do
    with_raft_cluster(1) do |c|
      leader = c.wait_for_leader
      address, _ = c.start_extra(40)
      client = Raft::TCPTransport.new("secret", 41, address, ->(_event : Raft::TransportEvent) { })
      client.request_join(c.address(0), Raft::Action::Add, 5.seconds).result.refused?.should be_true
      leader.membership.should_not(be_nil).learners.should be_empty
    ensure
      client.try &.close
    end
  end

  it "doesn't readmit a removed learner on a delayed promotion request" do
    with_raft_cluster(1) do |c|
      leader = c.wait_for_leader
      address, joining = c.start_extra(40)
      joining.join_cluster(c.address(0), 250.milliseconds).should_not(be_nil).should contain "Timed out"
      # Removed before it knows it's a member, it would never see its removal
      wait_for { joining.membership.try &.learner?(40) }
      leader.remove_member(40).should be_nil
      wait_for { joining.membership.try { |m| !m.includes?(40) } }
      joining.join_cluster(c.address(0), 5.seconds).should_not(be_nil).should contain "removed"
      client = Raft::TCPTransport.new("secret", 40, address, ->(_event : Raft::TransportEvent) { })
      client.request_join(c.address(0), Raft::Action::Promote, 5.seconds).result.refused?.should be_true
      leader.membership.should_not(be_nil).includes?(40).should be_false
    ensure
      client.try &.close
    end
  end

  it "refuses a join action it doesn't know with a signed answer" do
    with_raft_cluster(1) do |c|
      leader = c.wait_for_leader
      client = Raft::TCPTransport.new("secret", 40, "127.0.0.1:1", ->(_event : Raft::TransportEvent) { })
      # As a newer member would send it
      response = client.request_join(c.address(0), Raft::Action.new(255u8), 5.seconds, "argument")
      response.result.refused?.should be_true
      response.detail.should eq "#{c.address(0)} doesn't support this request, upgrade it first"
      leader.membership.should_not(be_nil).includes?(40).should be_false
    ensure
      client.try &.close
    end
  end

  it "reports a join as timed out when the member doesn't answer before the deadline" do
    # The kernel accepts connections into the backlog, nobody answers them
    silent = TCPServer.new("127.0.0.1", 0)
    server = TCPServer.new("127.0.0.1", 0)
    dir = File.tempname("raft-node-spec")
    Dir.mkdir_p dir
    joining = new_node(dir, 40, "127.0.0.1:#{server.local_address.port}")
    joining.run(server, "secret")
    joining.join_cluster("127.0.0.1:#{silent.local_address.port}", 200.milliseconds)
      .should eq "Timed out joining the cluster, retry join_cluster to resume"
  ensure
    joining.try &.close
    server.try &.close
    silent.try &.close
    dir.try { |d| FileUtils.rm_rf d }
  end

  it "removes the member a follower asks the leader to remove, for lavinmqctl" do
    with_raft_cluster(election_timeout: STABLE_ELECTION_TIMEOUT) do |c|
      leader = c.wait_for_leader
      follower = c.nodes.values.find! { |n| n != leader }
      removed = c.nodes.keys.find! { |a| c.nodes[a] != leader && c.nodes[a] != follower }
      follower.ask_leader(Raft::Action::Remove, removed, 5.seconds).should eq Raft::JoinResponse.new(:done)
      wait_for { c.wait_for_leader.membership.try { |m| !m.addresses.values.includes?(removed) } }
      answer = follower.ask_leader(Raft::Action::Remove, removed, 5.seconds).as(Raft::JoinResponse)
      answer.result.refused?.should be_true
      answer.detail.should eq "#{removed} is not a member of the cluster"
    end
  end

  it "refuses a follower's command while another membership change is pending, as the API does" do
    # Long enough for the leader to keep its lease while a voter is down
    with_raft_cluster(election_timeout: 1.second) do |c|
      leader = c.wait_for_leader
      asking, down = c.nodes.keys.reject { |a| c.nodes[a] == leader }
      asking_id = c.nodes[asking].status.should_not(be_nil).id
      c.stop(down)
      # Needs the stopped voter to commit, so it stays pending
      spawn leader.remove_member(asking_id)
      wait_for { leader.membership.try { |m| !m.includes?(asking_id) } }
      answer = c.nodes[asking].ask_leader(Raft::Action::Remove, down, 5.seconds)
      answer.should eq Raft::JoinResponse.new(:refused, "Another membership change is pending")
    end
  end

  it "asks the leader to hand over leadership for a follower, to the target it names or any" do
    with_raft_cluster do |c|
      requested = Channel(String?).new(4)
      c.nodes.each_value do |node|
        node.on_transfer_requested do |target|
          requested.send target
          target == "nobody" ? "nobody is not a member" : Raft::Transfer.new(2, "127.0.0.1:2", 1)
        end
      end
      leader = c.wait_for_leader
      follower = c.nodes.values.find! { |n| n != leader }
      answer = follower.ask_leader(Raft::Action::Transfer, "2", 5.seconds).as(Raft::JoinResponse)
      {answer.result, answer.detail}.should eq({Raft::JoinResult::Done, %({"target":"127.0.0.1:2","node_id":"2","term":1})})
      requested.receive.should eq "2"
      follower.ask_leader(Raft::Action::Transfer, "", 5.seconds).as(Raft::JoinResponse).result.done?.should be_true
      requested.receive.should be_nil
      answer = follower.ask_leader(Raft::Action::Transfer, "nobody", 5.seconds).as(Raft::JoinResponse)
      {answer.result, answer.detail}.should eq({Raft::JoinResult::Refused, "nobody is not a member"})
    end
  end

  it "refuses cluster commands from a node that isn't a member" do
    with_raft_cluster(1) do |c|
      leader = c.wait_for_leader
      # Knows the password, but was removed or never joined
      client = Raft::TCPTransport.new("secret", 41, "127.0.0.1:1", ->(_event : Raft::TransportEvent) { })
      response = client.request_join(c.address(0), Raft::Action::Remove, 5.seconds, "1")
      {response.result, response.detail}.should eq({Raft::JoinResult::Refused, "127.0.0.1:1 is not a member of the cluster"})
      leader.membership.should_not(be_nil).voters.should eq Set{1}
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
      joining.join_cluster(c.address(0), 5.seconds).should_not(be_nil).should contain "password"
      leader.membership.should_not(be_nil).learners.should be_empty
    ensure
      joining.try &.close
      server.try &.close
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
    state.snapshot.membership.should eq Raft::Membership.new(Set{1}, {1 => addr})
    node.bootstrap.should be_false
    wait_for(5.seconds) { node.serving? }
    node.membership.should eq Raft::Membership.new(Set{1}, {1 => addr})
  ensure
    node.try &.close
    server.try &.close
    FileUtils.rm_rf(dir) if dir
  end

  it "authenticates peers over a link slower than a second when the election timeout allows it" do
    server = TCPServer.new("127.0.0.1", 0)
    addr = "127.0.0.1:#{server.local_address.port}"
    dir = File.tempname("raft-node-spec")
    Dir.mkdir_p dir
    node = new_node(dir, 1, addr, election_timeout: 3.seconds, heartbeat: 500.milliseconds)
    node.run(server, "secret")
    proxy = delay_proxy(addr, 700.milliseconds) # a round trip of 1.4 s
    client = Raft::TCPTransport.new("secret", 2, "client:1", ->(_e : Raft::TransportEvent) { },
      connect_timeout: 3.seconds)
    client.probe("127.0.0.1:#{proxy.local_address.port}").should eq 1
  ensure
    client.try &.close
    proxy.try &.close
    node.try &.close
    server.try &.close
    FileUtils.rm_rf(dir) if dir
  end
end

describe Raft::TCPTransport do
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

  it "keeps accepting peers after a connection is reset before it's accepted" do
    server = TCPServer.new("127.0.0.1", 0)
    addr = "127.0.0.1:#{server.local_address.port}"
    # Reset while still in the listen backlog, like a TCP health check
    probe = TCPSocket.new("127.0.0.1", server.local_address.port)
    probe.linger = 0
    probe.close
    events = Channel(Raft::TransportEvent).new(16)
    transport = Raft::TCPTransport.new("secret", 1, addr, ->(e : Raft::TransportEvent) { events.send e })
    spawn transport.listen(server)
    client = Raft::TCPTransport.new("secret", 2, "client:1", ->(_e : Raft::TransportEvent) { }).tap &.update_peers([addr])
    select
    when event = events.receive
      event.should eq Raft::Connected.new(2, "client:1")
    when timeout(3.seconds)
      fail "stopped accepting connections"
    end
  ensure
    client.try &.close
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
      membership = Raft::Membership.new(addresses.keys.to_set, addresses)
      Raft::InstallSnapshot.new(2, 3, "tcp://client:5679", Raft::Snapshot.new(9, 2, Set{1, 2}, membership)).as(Raft::Message)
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

  it "disconnects a peer that sends messages from another clustering id than it authenticated with" do
    server = TCPServer.new("127.0.0.1", 0)
    addr = "127.0.0.1:#{server.local_address.port}"
    events = Channel(Raft::TransportEvent).new(16)
    peer = Raft::TCPTransport.new("secret", 1, addr, ->(e : Raft::TransportEvent) { events.send e })
    spawn peer.listen(server)
    client = Raft::TCPTransport.new("secret", 2, "client:1", ->(_e : Raft::TransportEvent) { }).tap &.update_peers([addr])
    events.receive.should eq Raft::Connected.new(2, "client:1")
    client.send(addr, Raft::AppendResponse.new(3, 7, true, 9)) # as if from node 3
    select
    when event = events.receive
      event.should eq Raft::Disconnected.new(2, "client:1")
    when timeout(3.seconds)
      fail "the peer kept the connection"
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
        socket.write Raft::TCPTransport::MAGIC
        socket.write Bytes.new(Raft::TCPTransport::NONCE_SIZE)
        # MAGIC, nonce, id, address, action, argument, MAC
        socket.read_fully(Bytes.new(Raft::TCPTransport::MAGIC.size + Raft::TCPTransport::NONCE_SIZE + 4))
        socket.read_fully(Bytes.new(socket.read_bytes(Int32, Raft::Codec::Format) + 1))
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

  it "echoes its protocol header on mismatch for raft and replication" do
    server = TCPServer.new("127.0.0.1", 0)
    port = server.local_address.port
    addr = "127.0.0.1:#{port}"
    transport = Raft::TCPTransport.new("secret", 1, addr, ->(_e : Raft::TransportEvent) { },
      on_replication: ->(s : TCPSocket) { s.close })
    spawn transport.listen(server)

    # A future Raft peer gets MAGIC back and EOF
    TCPSocket.open("127.0.0.1", port) do |sock|
      sock.write "LMQRAFT2".to_slice
      reply = Bytes.new(Raft::TCPTransport::MAGIC.size)
      sock.read_fully(reply)
      reply.should eq Raft::TCPTransport::MAGIC
      sock.read_byte.should be_nil
    end

    # A future replication peer on the shared port gets StartV3 back and EOF
    TCPSocket.open("127.0.0.1", port) do |sock|
      sock.write Bytes['R'.ord, 'E'.ord, 'P'.ord, 'L'.ord, 'I'.ord, 4, 0, 0]
      reply = Bytes.new(LavinMQ::Clustering::StartV3.size)
      sock.read_fully(reply)
      reply.should eq LavinMQ::Clustering::StartV3
      sock.read_byte.should be_nil
    end

    # A client rejects a peer that echoes another Raft version
    other = TCPServer.new("127.0.0.1", 0)
    spawn do
      while sock = other.accept?
        sock.read_fully(Bytes.new(Raft::TCPTransport::MAGIC.size))
        sock.write "LMQRAFT2".to_slice
        sock.close
      end
    end
    client = Raft::TCPTransport.new("secret", 2, "client:1", ->(_e : Raft::TransportEvent) { })
    expect_raises(Raft::TCPTransport::AuthError, /Unsupported raft protocol/) do
      client.request_join("127.0.0.1:#{other.local_address.port}", Raft::Action::Add, 2.seconds)
    end
  ensure
    client.try &.close
    other.try &.close
    transport.try &.close
  end

  it "reconnects to a peer that restarted without anything to send" do
    port = unused_port
    server = TCPServer.new("127.0.0.1", port)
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

describe Raft::Storage do
  it "round-trips the hard state" do
    with_datadir do |dir|
      storage = Raft::Storage.new(dir)
      storage.load.should be_nil
      members = Raft::Membership.new(Set{1, 2, 3}, {1 => "a:1", 2 => "b:1", 3 => "c:1", 4 => "d:1"})
      state = Raft::HardState.new(7, 2, Raft::Snapshot.new(3, 6, Set{1, 2}, members), [
        Raft::Entry.new(7, nil),
        Raft::Entry.new(7, Set{2}, Raft::Membership.new(Set{1, 2}, {1 => "a:1", 2 => "b:1"})),
      ], node_id: 42)
      storage.save(state)
      storage.load.should eq state
    end
  end

  it "detects a corrupt state file" do
    with_datadir do |dir|
      storage = Raft::Storage.new(dir)
      storage.save(Raft::HardState.new(7, nil, Raft::Snapshot.new, [] of Raft::Entry, node_id: 42))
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
    members = Raft::Membership.new(Set{1, 2}, {1 => "a:5679", 2 => "b:5679", 3 => "c:5679"})
    entries = [Raft::Entry.new(3, nil, members), Raft::Entry.new(3, Set{1})]
    snap = Raft::Snapshot.new(8, 2, Set{42}, members)
    snap_no_members = Raft::Snapshot.new(8, 2, Set{42})
    msgs = [
      Raft::AppendEntries.new(1, 3, "tcp://a:5679", 8, 2, entries, 7),
      Raft::InstallSnapshot.new(1, 3, "tcp://a:5679", snap),
      Raft::CatchUp.new(2, 3, Raft::Snapshot.new(8, 2, nil, members), entries),
      Raft::RequestVote.new(1, 3, 9, 2, pre_vote: true, transfer: false),
      Raft::VoteResponse.new(2, 3, true, pre_vote: false),
      Raft::AppendEntries.new(1, 3, "tcp://a:5679", 8, 2, [Raft::Entry.new(3, nil), Raft::Entry.new(3, Set{1, 42})], 7),
      Raft::AppendResponse.new(2, 3, false, 5),
      Raft::InstallSnapshot.new(1, 3, "tcp://a:5679", snap_no_members),
      Raft::TimeoutNow.new(1, 3),
      Raft::CatchUp.new(2, 3, snap_no_members, [Raft::Entry.new(3, Set{7})]),
    ] of Raft::Message
    msgs.each { |m| Raft::Codec.decode(Raft::Codec.encode(m)).should eq m }
  end
end
