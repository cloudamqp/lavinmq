require "log/spec"
require "../spec_helper"
require "../../src/lavinmq/clustering/raft_runner"

private alias RaftNode = LavinMQ::Clustering::Raft::Node

private SpecLog = LavinMQ::Log.for "clustering.spec"

# Collects log entries from every thread, raft logs from its own
private class LockedLogBackend < Log::Backend
  @lock = Mutex.new
  @lines = Array(String).new

  def initialize
    super(:direct)
  end

  def write(entry : Log::Entry) : Nil
    # Written by the fiber that logs, its name tells the nodes apart
    line = "#{entry.timestamp.to_s("%H:%M:%S.%6N")} #{entry.severity.label} #{entry.source} " \
           "[#{Fiber.current.name}]: #{entry.message}"
    entry.exception.try { |ex| line += " (#{ex.class}: #{ex.message})" }
    @lock.synchronize { @lines << line }
  end

  def to_s(io : IO) : Nil
    @lock.synchronize { @lines.join(io, '\n') }
  end
end

# Yields the entries logged under *source* at *level* and above meanwhile
private def with_logs(source : String, level : Log::Severity, &)
  backend = LockedLogBackend.new
  Log.builder.bind(source, level, backend)
  begin
    yield backend
  ensure
    Log.builder.unbind(source, level, backend)
  end
end

# What the runner did with client connections and the service, in order
private class EventLog
  @lock = Mutex.new
  @events = Array(String).new

  def <<(event : String) : Nil
    @lock.synchronize { @events << event }
  end

  def to_a : Array(String)
    @lock.synchronize { @events.dup }
  end
end

# Runs the role loop on roles the spec sets, without raft
class LavinMQ::Clustering::Raft::Node
  def role=(role : BrokerRole) : Nil
    changed = @core_lock.synchronize do
      next false if @role == role
      if role.is_a?(Lead)
        end_leadership_locked if @role.is_a?(Lead)
        @leadership_lost = Channel(Nil).new
        @leadership_term = role.term
      elsif @role.is_a?(Lead)
        end_leadership_locked
      end
      @role = role
      true
    end
    @role_changed.try_send?(nil) if changed
  end
end

private class LoopRunner < LavinMQ::Clustering::RaftRunner
  def run(service : LavinMQ::BrokerService) : Nil
    role_loop(service)
  end

  def while_running(service : SpecService, &) : Nil
    running = WaitGroup.new
    running.spawn { run(service) }
    begin
      yield self
    ensure
      shutdown(service)
      running.wait
    end
  end

  def replication_client : LavinMQ::Clustering::Replication::Client?
    @replication_client.get
  end

  def update_isr(synced_node_ids : Set(Int32)) : Nil
  end
end

# Loses leadership before its first ISR change is committed
private class NeverAnnouncedRunner < LoopRunner
  def update_isr(synced_node_ids : Set(Int32)) : Nil
    raise LavinMQ::Clustering::Coordinator::StaleLeadership.new("spec")
  end
end

# Accepts any transfer, without a cluster to check it against
private class AcceptingRunner < LoopRunner
  private def check_transfer(target : String?) : LavinMQ::Clustering::Raft::Transfer | String
    LavinMQ::Clustering::Raft::Transfer.new(2, "peer:5679", @node.term)
  end
end

private def loop_runner_config(data_dir : String) : LavinMQ::Config
  config = LavinMQ::Config.new
  config.data_dir = data_dir
  config.clustering_secret = "secret"
  config.clustering_advertised_uri = "tcp://localhost:5685"
  config
end

# A service that logs what it's told to do, and waits while starting
# until *startup* returns
private def logging_service(log : EventLog, &startup : -> Nil) : SpecService
  service = SpecService.new do
    log << "start"
    startup.call
  end
  service.on_finish_startup = -> { log << "started"; nil }
  service.on_stop = -> { log << "stop"; nil }
  service.on_forward = -> { log << "forward"; nil }
  service.on_hold = -> { log << "hold"; nil }
  service
end

private alias RunnerExit = Tuple(LavinMQ::Clustering::RaftRunner, Int32)

# Records the exits of the watchdogs, which run in fibers of their own.
private class ExitRecordingRunner < LavinMQ::Clustering::RaftRunner
  getter service = SpecService.new { }
  getter running = WaitGroup.new
  setter demotion_timeout : Time::Span

  def shutdown : Nil
    shutdown(service)
  end

  def initialize(config : LavinMQ::Config, @exits : Channel(RunnerExit))
    super(config)
  end

  private def watchdog(done : Channel(Nil), message : String, armed : Channel(Nil)? = nil) : Nil
    super
  rescue ex : SpecExit
    @exits.send({self, ex.code})
  end
end

private alias RunnerDemotion = Tuple(LavinMQ::Clustering::RaftRunner, Bool)

private def should_not_have_exited(cluster) : Nil
  if exit = receive_within(cluster.exits, 0.seconds)
    fail "exited with #{exit[1]}"
  end
end

# Runners of a cluster, each with its own data dir and cluster port. The
# service reports each startup so specs can see who is serving.
private class RunnerCluster
  getter runners = Array(ExitRecordingRunner).new
  getter serving = Channel(ExitRecordingRunner).new(8)
  getter exits = Channel(RunnerExit).new(8)
  # Each time a leader stops serving, and whether it lost leadership
  getter demotions = Channel(RunnerDemotion).new(8)
  getter dirs = Array(String).new
  getter configs = Array(LavinMQ::Config).new
  @reserved_ports = Hash(Int32, TCPServer).new
  @closed = Channel(Nil).new

  # Start election tests from an existing membership. Bootstrap and
  # migration tests start with no Raft log.
  def initialize(size : Int32, data = [0], @election_timeout = 300, pending = false)
    ports = Array.new(size) { reserve_port }
    # Another process can take a reserved port between its release and the
    # node binding it, so don't let a node join someone else's cluster
    @password = Random::Secure.hex(16)
    unless pending
      addresses = ports.map_with_index { |port, i| {i + 1, "127.0.0.1:#{port}"} }.to_h
      membership = LavinMQ::Clustering::Raft::Membership.new(addresses.keys.to_set, addresses)
    end
    ports.each do |port|
      add_node(port, data.includes?(@dirs.size), membership)
    end
  end

  # A free port, kept bound until a node using it as its cluster port starts
  def reserve_port : Int32
    listener = TCPServer.new("127.0.0.1", 0)
    port = listener.local_address.port
    @reserved_ports[port] = listener
    port
  end

  # A node that isn't started yet, with broker data if `data`
  def add_node(port : Int32, data = false, membership = nil) : ExitRecordingRunner
    dir = File.tempname("lavinmq", "runner-spec")
    Dir.mkdir_p dir
    if membership
      snap = LavinMQ::Clustering::Raft::Snapshot.new(1, 1, Set{1}, membership)
      state = LavinMQ::Clustering::Raft::HardState.new(1, nil, snap, [] of LavinMQ::Clustering::Raft::Entry, @dirs.size + 1)
      LavinMQ::Clustering::Raft::Storage.new(dir).save(state)
    end
    if data
      vhost_dir = File.join(dir, Digest::SHA1.hexdigest("/"))
      Dir.mkdir_p vhost_dir
      File.write(File.join(vhost_dir, ".vhost"), "/")
    end
    @dirs << dir
    config = LavinMQ::Config.new
    @configs << config
    config.data_dir = dir
    config.clustering = true
    config.clustering_bind = "127.0.0.1"
    config.clustering_port = port
    config.clustering_backend = LavinMQ::ClusteringBackend::Builtin
    config.clustering_secret = @password
    config.clustering_election_timeout = @election_timeout
    config.clustering_heartbeat_interval = @election_timeout // 6
    config.metrics_http_port = -1
    config.amqp_port = config.http_port = config.mqtt_port = 0
    config.unix_path = config.http_unix_path = config.mqtt_unix_path = ""
    ExitRecordingRunner.new(config, @exits).tap do |c|
      @runners << c
    end
  end

  def address(runner : LavinMQ::Clustering::RaftRunner) : String
    @configs[@runners.index!(runner)].clustering_advertised_address
  end

  # Starts a new runner with the config of a stopped one, like a
  # supervisor restarting the process.
  def restart(runner : ExitRecordingRunner) : ExitRecordingRunner
    runner.running.wait
    index = @runners.index!(runner)
    @runners[index] = fresh = ExitRecordingRunner.new(@configs[index], @exits)
    start(fresh)
    fresh
  end

  # *startup* runs as the leader's startup, after it's reported as serving.
  def start(runner, startup : Proc(Nil) = -> { })
    config = @configs[@runners.index!(runner)]
    @reserved_ports.delete(config.clustering_port).try &.close
    runner.bind
    service = runner.service
    service.on_start = ->(_replicator : LavinMQ::Clustering::Replication::Replicator?) do
      @serving.send runner
      startup.call
    end
    service.on_stop = -> do
      # Fenced first when leadership was lost, not when it's handed over
      lost = runner.@replicator.get.try(&.fenced?) || false
      @demotions.send({runner, lost})
    end
    runner.running.spawn(name: "runner spec #{runner.id}") do
      runner.run(service)
    rescue ex : SpecExit
      @exits.send({runner, ex.code})
    rescue ex
      # Would otherwise only show as no leader being elected
      STDERR.puts "runner spec #{runner.id} failed: #{ex.inspect_with_backtrace}"
      raise ex
    end
  end

  def start_all(startup : Proc(Nil) = -> { })
    @runners.each { |c| start(c, startup) }
  end

  # Skip stale startup events. A runner may lose and regain leadership in the
  # same process.
  def next_leader(timeout = 5.seconds) : ExitRecordingRunner
    deadline = Time.instant + timeout
    loop do
      select
      when c = @serving.receive
        return c if c.raft_node.leader?
      when timeout(deadline - Time.instant)
        fail "no leader elected within #{timeout}"
      end
    end
  end

  # Blocks until the cluster is closed, like a startup that hangs
  def hang : Nil
    @closed.receive?
  end

  def close
    @closed.close
    @reserved_ports.each_value &.close
    @runners.each &.shutdown
    # The role loop stores follower checksums before returning.
    @runners.each &.running.wait
    @dirs.each { |d| FileUtils.rm_rf d }
  end
end

# A failure has the clustering logs of the example, to say why
private def with_runners(size = 3, data = [0], election_timeout = 300, pending = false, &)
  with_logs("lmq.clustering.*", :debug) do |logs|
    cluster = RunnerCluster.new(size, data, election_timeout, pending)
    yield cluster
  rescue ex : Spec::AssertionFailed
    raise Spec::AssertionFailed.new("#{ex.message}, logs:\n#{logs}", ex.file, ex.line)
  ensure
    cluster.try &.close
  end
end

# A single node raft config, for a runner that isn't started
private def raft_config(data_dir : String) : LavinMQ::Config
  config = LavinMQ::Config.new
  config.data_dir = data_dir
  config.clustering = true
  config.clustering_bind = "127.0.0.1"
  config.clustering_backend = LavinMQ::ClusteringBackend::Builtin
  config.clustering_secret = "raft-runner-spec"
  config.clustering_advertised_uri = "tcp://127.0.0.1:5679"
  config
end

describe LavinMQ::Clustering::RaftRunner do
  it "follows the leader, and keeps replicating from it while there's none" do
    with_datadir do |data_dir|
      log = EventLog.new
      runner = LoopRunner.new(loop_runner_config(data_dir))
      service = logging_service(log) { }
      runner.while_running(service) do
        runner.raft_node.role = RaftNode::Follow.new("tcp://127.0.0.1:1", 1)
        wait_for { runner.replication_client.try &.follows?("tcp://127.0.0.1:1") }
        log.to_a.last.should eq "forward"
        client = runner.replication_client
        runner.raft_node.role = RaftNode::NoLeader.new(1)
        wait_for { log.to_a.last == "hold" }
        runner.replication_client.should be client
        # The same leader is heard from again
        runner.raft_node.role = RaftNode::Follow.new("tcp://127.0.0.1:1", 1)
        wait_for { log.to_a.last == "forward" }
        runner.replication_client.should be client
        # Another leader: it replicates from that one
        runner.raft_node.role = RaftNode::Follow.new("tcp://127.0.0.1:2", 2)
        wait_for { runner.replication_client.try &.follows?("tcp://127.0.0.1:2") }
        runner.replication_client.should_not be client
      end
    end
  end

  it "only runs the leader_lost hook after the leader_elected hook" do
    with_datadir do |data_dir|
      lost = File.join(data_dir, "leader_lost")
      config = loop_runner_config(data_dir)
      config.clustering_on_leader_lost = "touch #{lost}"
      log = EventLog.new
      service = logging_service(log) { }
      NeverAnnouncedRunner.new(config).while_running(service) do |runner|
        runner.raft_node.role = RaftNode::Lead.new(1)
        wait_for { log.to_a.includes?("stop") }
        sleep 200.milliseconds # the hook runs in a fiber of its own
        File.exists?(lost).should be_false
      end
      LoopRunner.new(config).while_running(service) do |runner|
        runner.raft_node.role = RaftNode::Lead.new(1)
        wait_for { log.to_a.includes?("started") }
        runner.raft_node.role = RaftNode::NoLeader.new(1)
        wait_for { File.exists?(lost) }
      end
    end
  end

  it "runs the leader_lost hook when it stops while leading" do
    with_datadir do |data_dir|
      lost = File.join(data_dir, "leader_lost")
      config = loop_runner_config(data_dir)
      config.clustering_on_leader_lost = "touch #{lost}"
      log = EventLog.new
      service = logging_service(log) { }
      LoopRunner.new(config).while_running(service) do |runner|
        runner.raft_node.role = RaftNode::Lead.new(1)
        wait_for { log.to_a.includes?("started") }
      end
      wait_for { File.exists?(lost) }
    end
  end

  it "stops serving and holds connections before it forwards them to a new leader" do
    with_datadir do |data_dir|
      log = EventLog.new
      runner = LoopRunner.new(loop_runner_config(data_dir))
      service = logging_service(log) { }
      runner.while_running(service) do
        runner.raft_node.role = RaftNode::Lead.new(1)
        wait_for { log.to_a.includes?("started") }
        runner.raft_node.role = RaftNode::Follow.new("tcp://127.0.0.1:1", 2)
        wait_for { runner.replication_client }
        # No connection reaches the stopping broker, nor is one forwarded before it stopped
        events = log.to_a
        events[events.index!("started")..].should eq ["started", "hold", "stop", "forward"]
      end
    end
  end

  it "ends in the latest role when roles change while it starts to serve" do
    with_datadir do |data_dir|
      log = EventLog.new
      runner = LoopRunner.new(loop_runner_config(data_dir))
      startups = 0
      service = logging_service(log) do
        if (startups += 1) == 1
          runner.raft_node.role = RaftNode::Follow.new("tcp://127.0.0.1:1", 2)
          runner.raft_node.role = RaftNode::Lead.new(3)
        end
      end
      runner.while_running(service) do
        runner.raft_node.role = RaftNode::Lead.new(1)
        wait_for { log.to_a.count("started") == 2 }
        # The leader of term 2 is never followed
        log.to_a.should_not contain "forward"
        runner.replication_client.should be_nil
      end
    end
  end

  it "resumes serving in the same term when a handover fails" do
    with_datadir do |data_dir|
      log = EventLog.new
      runner = LoopRunner.new(loop_runner_config(data_dir))
      service = logging_service(log) { }
      term = runner.raft_node.term
      runner.raft_node.role = RaftNode::Lead.new(term)
      runner.while_running(service) do
        wait_for { log.to_a.includes?("started") }
        # The scripted node has no peers and stays in the same role.
        runner.@transfer_requests.send(LavinMQ::Clustering::Raft::Transfer.new(2, "peer:5679", term))
        wait_for { log.to_a.count("started") == 2 }
        log.to_a.reject { |event| event == "hold" }.should eq ["start", "started", "stop", "start", "started"]
      end
    end
  end

  it "keeps an accepted transfer claimed when its caller fails" do
    with_datadir do |data_dir|
      runner = AcceptingRunner.new(loop_runner_config(data_dir))
      begin
        # Like the HTTP client disconnecting before it's sent the response
        expect_raises(IO::Error, "client gone") do
          runner.transfer_leadership { raise IO::Error.new("client gone") }
        end
        # It's queued for the role loop, a second request can't override it
        runner.transfer_leadership.should_not(be_nil).should contain "already in progress"
      ensure
        runner.shutdown(SpecService.new { })
      end
    end
  end

  it "elects a single leader and fails over", tags: "slow" do
    with_runners do |cluster|
      cluster.start_all
      first = cluster.next_leader
      first.coordinator.update_isr(cluster.runners.map(&.id).to_set)
      first.shutdown
      second = cluster.next_leader
      second.should_not eq first
      select
      when extra = cluster.serving.receive
        fail "two leaders serving: #{extra.id}"
      when timeout(500.milliseconds)
      end
    end
  end

  it "keeps raft running while the default execution context is busy", tags: "slow" do
    with_runners do |cluster|
      cluster.start_all
      leader = cluster.next_leader
      leader.coordinator.update_isr(cluster.runners.map(&.id).to_set)
      follower = cluster.runners.find! { |c| c != leader }
      term = leader.raft_node.status.should_not(be_nil).term
      busy_until = Time.instant + 300.milliseconds * 5
      # Watches from a thread of its own how long the follower's raft node
      # takes to answer, and how long ago it heard from the leader
      worst = Channel(Time::Span).new(1)
      Fiber::ExecutionContext::Isolated.new("raft observer") do
        max = Time::Span.zero
        until Time.instant >= busy_until
          asked = Time.instant
          status = follower.raft_node.status.should_not(be_nil)
          max = {max, Time.instant - asked, status.leader_heard_ago || Time::Span.zero}.max
          sleep 20.milliseconds
        end
        worst.send max
      end
      # Hog every default context thread for several election timeouts,
      # without yielding, like a broker busy with heavy work
      hogs = WaitGroup.new
      Fiber::ExecutionContext.default.capacity.times do
        hogs.spawn do
          until Time.instant >= busy_until
          end
        end
      end
      hogs.wait
      worst.receive.should be < 300.milliseconds
      leader.raft_node.status.should_not(be_nil).role.leader?.should be_true
      cluster.runners.each(&.raft_node.status.should_not(be_nil).term.should(eq(term)))
    end
  end

  it "hands over leadership on shutdown faster than an election timeout", tags: "slow" do
    # Generous, the handover takes several fsyncs that can be slow on CI
    with_runners(election_timeout: 1000) do |cluster|
      cluster.start_all
      first = cluster.next_leader
      first.coordinator.update_isr(cluster.runners.map(&.id).to_set)
      SpecLog.info { "Shutting down the leader, #{cluster.address(first)}" }
      started = Time.instant
      spawn { first.shutdown }
      cluster.next_leader(timeout: 2.seconds)
      (Time.instant - started).should be < 1.second
    end
  end

  it "commits its ISR once as it starts to lead, not again on the first write" do
    with_runners(size: 1) do |cluster|
      cluster.start_all
      leader = cluster.next_leader
      # Before the broker started
      leader.raft_node.committed_isr.should eq Set{leader.id}
      log_index = leader.raft_node.status.should_not be_nil
      replicator = leader.@replicator.get.should_not be_nil
      # Like the persister before its first publish confirm
      replicator.wait_for_followers
      leader.raft_node.status.try(&.last_index).should eq log_index.last_index
    end
  end

  it "only fails over to nodes in the ISR", tags: "slow" do
    with_runners do |cluster|
      cluster.start_all
      first = cluster.next_leader
      # A new leader's ISR is just itself until followers have synced from it
      others = cluster.runners.reject(first)
      in_sync = others.first
      first.coordinator.update_isr(Set{first.id, in_sync.id})
      first.shutdown
      cluster.next_leader.should eq in_sync
    end
  end

  it "requires explicit selection of an authoritative copy when bootstrapping existing data", tags: "slow" do
    with_runners(data: [0, 1], pending: true) do |cluster|
      cluster.start_all
      receive_within(cluster.serving, 1.second).should be_nil
      chosen = cluster.runners[1]
      chosen.bootstrap_cluster(false).should_not(be_nil).should contain "--use-existing-data"
      chosen.bootstrap_cluster(true).should be_nil
      cluster.next_leader.should eq chosen
      chosen.bootstrap_cluster(true).should_not be_nil
      chosen.raft_node.membership.should_not(be_nil).voters.should eq Set{chosen.id}
    end
  end

  # The id and vote history must be lost together. A node without its
  # voting record cannot safely vote again under its old id.
  it "keeps its clustering id in its raft state, and starts as a new node without it" do
    with_datadir do |data_dir|
      config = raft_config(data_dir)
      id = LavinMQ::Clustering::RaftRunner.new(config).id
      LavinMQ::Clustering::Raft::Storage.new(data_dir).load.should_not(be_nil).node_id.should eq id
      File.exists?(File.join(data_dir, ".clustering_id")).should be_false
      LavinMQ::Clustering::RaftRunner.new(config).id.should eq id
      File.delete(File.join(data_dir, ".raft_state"))
      # Not even the etcd backend's id, kept from before a migration
      File.write(File.join(data_dir, ".clustering_id"), id.to_s(36))
      LavinMQ::Clustering::RaftRunner.new(config).id.should_not eq id
    end
  end

  it "exits when it loses leadership during a startup that hangs", tags: "slow" do
    with_runners do |cluster|
      cluster.runners.each &.demotion_timeout = 500.milliseconds
      cluster.start_all(-> { cluster.hang })
      first = cluster.next_leader
      first.coordinator.update_isr(cluster.runners.map(&.id).to_set)
      cluster.runners.reject(first).each &.shutdown
      deadline = Time.instant + 5.seconds
      loop do
        exit = receive_within(cluster.exits, deadline - Time.instant)
        fail "leader cut off from the majority during startup kept running" unless exit
        next unless exit[0] == first
        exit[1].should eq 3
        break
      end
    end
  end

  it "stops serving and follows when it loses leadership", tags: "slow" do
    with_runners do |cluster|
      cluster.start_all
      first = cluster.next_leader
      first.coordinator.update_isr(cluster.runners.map(&.id).to_set)
      # Cut the leader off from its peers: it has to step down on its own
      others = cluster.runners.reject(first)
      others.each &.shutdown
      receive_within(cluster.demotions, 5.seconds).should eq({first, true})
      should_not_have_exited(cluster)
      first.raft_node.leader?.should be_false
      # When its peers are back it can be elected again, in the same process
      others.each { |c| cluster.restart(c) }
      wait_for(10.seconds) { cluster.runners.any?(&.raft_node.serving?) }
      should_not_have_exited(cluster)
    end
  end

  it "relocates a replica: join, handover and removal", tags: "slow" do
    # A longer election timeout, so a loaded runner doesn't lose the
    # leadership before it hands it over
    with_runners(election_timeout: 1000) do |cluster|
      cluster.start_all
      a = cluster.next_leader
      wait_for(10.seconds) { a.raft_node.committed_isr == cluster.runners.map(&.id).to_set }

      # A new node waits for admission without campaigning.
      port = cluster.reserve_port
      d = cluster.add_node(port)
      cluster.start(d)
      d_addr = cluster.address(d)
      sleep 100.milliseconds
      d.raft_node.leader?.should be_false
      d.raft_node.leader_uri.should be_nil

      d.join_cluster(cluster.address(a), 10.seconds).should be_nil
      a.raft_node.membership.should_not(be_nil).voters.should contain(d.id)
      wait_for(10.seconds) { a.raft_node.status.try(&.caught_up?(d.id)) }

      a.transfer_leadership("localhost:1").should be_a String # not a member
      a.transfer_leadership(d_addr) do
        # A second request before the step down can't override the accepted one
        a.transfer_leadership("localhost:1").should_not(be_nil).should contain "already in progress"
      end.should be_nil
      leader = cluster.next_leader(10.seconds)
      cluster.demotions.receive.should eq({a, false})
      2.times do
        break if leader == d
        wait_for(10.seconds) { a.transfer_leadership(d_addr).nil? }
        leader = cluster.next_leader(10.seconds)
        cluster.demotions.receive.should eq({a, false})
      end
      leader.should eq d

      # The old leader continues as a follower, in the same process, and
      # replicates from the new one
      wait_for(10.seconds) { d.raft_node.committed_isr.try(&.includes?(a.id)) }
      d.@replicator.get.should_not(be_nil).all_followers.map(&.id).should contain(a.id)

      d.raft_node.remove_member(a.id).should be_nil
      d.raft_node.remove_member(a.id).should eq LavinMQ::Clustering::Raft::MembershipError::UnknownMember
      d.raft_node.committed_isr.should_not(be_nil).should_not contain(a.id)
      d.raft_node.membership.should_not(be_nil).members.should_not contain(a.id)

      # It's told, disconnected and refused when it comes back
      wait_for(10.seconds) { a.raft_node.membership.try { |m| !m.includes?(a.id) } }
      wait_for(10.seconds) { d.@replicator.get.should_not(be_nil).all_followers.none? { |f| f.id == a.id } }
      sleep 2.5.seconds # a few reconnect attempts
      d.@replicator.get.should_not(be_nil).all_followers.none? { |f| f.id == a.id }.should be_true
      d.raft_node.committed_isr.should_not(be_nil).should_not contain(a.id)
    end
  end
end
