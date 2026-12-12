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
private class LoopRunner < LavinMQ::Clustering::RaftRunner
  def run(service : LavinMQ::BrokerService) : Nil
    role_loop(service)
  end

  def while_running(service : SpecService, &) : Nil
    running = WaitGroup.new
    running.spawn { run(service) }
    begin
      yield
    ensure
      shutdown(service)
      running.wait
    end
  end

  def replication_client : LavinMQ::Clustering::Replication::Client?
    @replication_client.get
  end

  private def prepare_leadership : Nil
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
  service
end

# Records whether connections were held, as when there's no leader to forward to
private class RecordingRoute < LavinMQ::ClientListeners
  @held = Atomic(Bool).new(false)

  def initialize(@log : EventLog? = nil)
    super(LavinMQ::Config.new)
  end

  def held? : Bool
    @held.get
  end

  def forward(leader : LavinMQ::Clustering::Replication::Client::Leader) : Nil
    @log.try &.<< "forward"
  end

  def hold : Nil
    @held.set(true)
    @log.try &.<< "hold"
  end
end

private def no_route : LavinMQ::ClientListeners
  RecordingRoute.new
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

  def initialize(config : LavinMQ::Config, @exits : Channel(RunnerExit), route : LavinMQ::ClientListeners)
    super(config, route)
  end

  private def watchdog(done : Channel(Nil), message : String, armed : Channel(Nil)? = nil) : Nil
    super
  rescue ex : SpecExit
    @exits.send({self, ex.code})
  end
end

private alias RunnerDemotion = Tuple(LavinMQ::Clustering::RaftRunner, Bool)

private def receive_within(channel : Channel(T), span : Time::Span) : T? forall T
  select
  when value = channel.receive
    value
  when timeout(span)
    nil
  end
end

private def should_not_have_exited(cluster) : Nil
  if exit = receive_within(cluster.exits, 0.seconds)
    fail "exited with #{exit[1]}"
  end
end

# Runners of a cluster, each with its own data dir and coordination port. The
# service reports each startup so specs can see who is serving.
private class RunnerCluster
  getter runners = Array(ExitRecordingRunner).new
  getter serving = Channel(ExitRecordingRunner).new(8)
  getter exits = Channel(RunnerExit).new(8)
  # Each time a leader stops serving, and whether it lost leadership
  getter demotions = Channel(RunnerDemotion).new(8)
  getter dirs = Array(String).new
  getter configs = Array(LavinMQ::Config).new
  # Replication ports of the nodes that haven't started, by config index,
  # held bound until they do, like the coordination ports
  @replication_listeners = Hash(Int32, TCPServer).new
  # Raft ports picked for nodes that haven't started, held bound until they
  # do so a listener bound meanwhile, e.g. a replication listener, can't get one
  @reserved_ports = Hash(Int32, TCPServer).new
  @closed = Channel(Nil).new
  # Shared by the runners, never bound
  getter route = RecordingRoute.new

  # Start election tests from an existing membership. Bootstrap and
  # migration tests start with no Raft log.
  def initialize(size : Int32, data = [0], @election_timeout = 300,
                 @etcd_endpoints = "localhost:1", @ids = [] of Int32, pending = false)
    ports = Array.new(size) { reserve_port }
    # Another process can take a reserved port between its release and the
    # node binding it, so don't let a node join someone else's cluster
    @password = Random::Secure.hex(16)
    unless pending
      addresses = ports.map_with_index { |port, i| {i + 1, "127.0.0.1:#{port}"} }.to_h
      membership = LavinMQ::Clustering::Raft::Membership.new(addresses.keys.to_set, Set(Int32).new, addresses)
    end
    ports.each do |port|
      add_node(port, data.includes?(@dirs.size), membership)
    end
  end

  # A free port, kept bound until a node using it as its coordination port starts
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
      state = LavinMQ::Clustering::Raft::HardState.new(1, nil, 1, 1, Set{1},
        [] of LavinMQ::Clustering::Raft::Entry, membership, @dirs.size + 1)
      LavinMQ::Clustering::Raft::Storage.new(dir).save(state)
    end
    if data
      vhost_dir = File.join(dir, Digest::SHA1.hexdigest("/"))
      Dir.mkdir_p vhost_dir
      File.write(File.join(vhost_dir, ".vhost"), "/")
    end
    @ids[@dirs.size]?.try { |id| File.write(File.join(dir, ".clustering_id"), id.to_s(36)) }
    @dirs << dir
    config = LavinMQ::Config.new
    @configs << config
    config.clustering_etcd_endpoints = @etcd_endpoints
    config.data_dir = dir
    config.clustering = true
    config.clustering_bind = "127.0.0.1"
    config.clustering_coordination_port = port
    config.clustering_backend = LavinMQ::ClusteringBackend::Builtin
    config.clustering_secret = @password
    config.clustering_election_timeout = @election_timeout
    config.clustering_heartbeat_interval = @election_timeout // 6
    # Bound now and kept until the node starts: a port picked and bound only
    # later could be taken by then, e.g. as the source port of one of the
    # nodes' coordination connections
    replication_listener = TCPServer.new("127.0.0.1", 0)
    @replication_listeners[@configs.size - 1] = replication_listener
    config.clustering_port = replication_listener.local_address.port
    config.clustering_advertised_uri = "tcp://127.0.0.1:#{config.clustering_port}"
    config.metrics_http_port = -1
    config.amqp_port = config.http_port = config.mqtt_port = 0
    config.unix_path = config.http_unix_path = config.mqtt_unix_path = ""
    ExitRecordingRunner.new(config, @exits, @route).tap do |c|
      @runners << c
    end
  end

  def address(runner : LavinMQ::Clustering::RaftRunner) : String
    @configs[@runners.index!(runner)].clustering_coordination_address
  end

  # Starts a new runner with the config of a stopped one, like a
  # supervisor restarting the process.
  def restart(runner : ExitRecordingRunner) : ExitRecordingRunner
    runner.running.wait
    index = @runners.index!(runner)
    @runners[index] = fresh = ExitRecordingRunner.new(@configs[index], @exits, @route)
    start(fresh)
    fresh
  end

  # *startup* runs as the leader's startup, after it's reported as serving.
  def start(runner, startup : Proc(Nil) = -> { })
    config = @configs[@runners.index!(runner)]
    @reserved_ports.delete(config.clustering_coordination_port).try &.close
    @replication_listeners.delete(@configs.index!(config)).try &.close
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

  # The next runner that serves and still leads. A leader can serve
  # again in the same process after losing leadership, so a node that has
  # stopped leading since, e.g. one a spec stopped, is skipped.
  def next_leader(timeout = 5.seconds) : ExitRecordingRunner
    deadline = Time.instant + timeout
    loop do
      select
      when c = @serving.receive
        return c if c.node.leader?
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
    @replication_listeners.each_value &.close
    @runners.each &.shutdown
    # The role loop stores follower checksums before returning.
    @runners.each &.running.wait
    @dirs.each { |d| FileUtils.rm_rf d }
  end
end

# A failure has the clustering logs of the example, to say why
private def with_runners(size = 3, data = [0], election_timeout = 300,
                         etcd_endpoints = "localhost:1", ids = [] of Int32, pending = false, &)
  with_logs("lmq.clustering.*", :debug) do |logs|
    cluster = RunnerCluster.new(size, data, election_timeout, etcd_endpoints, ids, pending)
    yield cluster
  rescue ex : Spec::AssertionFailed
    raise Spec::AssertionFailed.new("#{ex.message}, logs:\n#{logs}", ex.file, ex.line)
  ensure
    cluster.try &.close
  end
end

# Expose the runner's metrics as BrokerService does and yield a scrape.
private def with_metrics_of(runner : LavinMQ::Clustering::RaftRunner, &)
  metrics = LavinMQ::HTTP::MetricsServer.new(runner: runner)
  addr = metrics.bind_tcp("127.0.0.1", 0)
  spawn metrics.listen
  yield -> { HTTP::Client.get("http://#{addr}/metrics").body rescue "" }
ensure
  metrics.try &.close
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
  it "follows the leader, and holds connections while there's none" do
    with_datadir do |data_dir|
      log = EventLog.new
      runner = LoopRunner.new(loop_runner_config(data_dir), RecordingRoute.new(log))
      service = logging_service(log) { }
      runner.while_running(service) do
        runner.node.role.set(RaftNode::Follow.new("tcp://127.0.0.1:1", 1))
        wait_for { runner.replication_client.try &.follows?("tcp://127.0.0.1:1") }
        log.to_a.last.should eq "forward"
        runner.node.role.set(RaftNode::NoLeader.new(2))
        wait_for { runner.replication_client.nil? }
        log.to_a.last.should eq "hold"
      end
    end
  end

  it "stops serving and holds connections before it forwards them to a new leader" do
    with_datadir do |data_dir|
      log = EventLog.new
      runner = LoopRunner.new(loop_runner_config(data_dir), RecordingRoute.new(log))
      service = logging_service(log) { }
      runner.while_running(service) do
        runner.node.role.set(RaftNode::Lead.new(1))
        wait_for { log.to_a.includes?("started") }
        runner.node.role.set(RaftNode::Follow.new("tcp://127.0.0.1:1", 2))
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
      runner = LoopRunner.new(loop_runner_config(data_dir), RecordingRoute.new(log))
      startups = 0
      service = logging_service(log) do
        if (startups += 1) == 1
          runner.node.role.set(RaftNode::Follow.new("tcp://127.0.0.1:1", 2))
          runner.node.role.set(RaftNode::Lead.new(3))
        end
      end
      runner.while_running(service) do
        runner.node.role.set(RaftNode::Lead.new(1))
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
      runner = LoopRunner.new(loop_runner_config(data_dir), RecordingRoute.new(log))
      service = logging_service(log) { }
      term = runner.node.term
      runner.node.role.set(RaftNode::Lead.new(term))
      runner.while_running(service) do
        wait_for { log.to_a.includes?("started") }
        # The scripted node has no peers and stays in the same role.
        runner.schedule_transfer(LavinMQ::Clustering::RaftRunner::Transfer.new(2, "peer:5680", term))
        wait_for { log.to_a.count("started") == 2 }
        log.to_a.reject { |event| event == "hold" }.should eq ["start", "started", "stop", "start", "started"]
      end
    end
  end

  it "exits when another node advertises the same URI" do
    with_datadir do |data_dir|
      config = loop_runner_config(data_dir)
      runner = LoopRunner.new(config, no_route)
      runner.node.role.set(RaftNode::Follow.new("tcp://localhost:5685", 1))
      ex = expect_raises(SpecExit) { runner.run(SpecService.new { }) }
      ex.code.should eq 36
    end
  end

  it "makes no replication client once stopping" do
    with_datadir do |data_dir|
      runner = LoopRunner.new(loop_runner_config(data_dir), no_route)
      runner.node.role.set(RaftNode::Follow.new("tcp://127.0.0.1:1", 1))
      service = SpecService.new { fail "served once stopped" }
      runner.shutdown(service)
      runner.run(service)
      runner.replication_client.should be_nil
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
      term = leader.node.status.should_not(be_nil).term
      busy_until = Time.instant + 300.milliseconds * 5
      # Watches from a thread of its own how long the follower's raft node
      # takes to answer, and how long ago it heard from the leader
      worst = Channel(Time::Span).new(1)
      Fiber::ExecutionContext::Isolated.new("raft observer") do
        max = Time::Span.zero
        until Time.instant >= busy_until
          asked = Time.instant
          status = follower.node.status.should_not(be_nil)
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
      leader.node.status.should_not(be_nil).role.leader?.should be_true
      cluster.runners.each(&.node.status.should_not(be_nil).term.should(eq(term)))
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

  it "doesn't fail over when no other node is in the ISR", tags: "slow" do
    with_runners do |cluster|
      cluster.start_all
      first = cluster.next_leader
      first.shutdown
      select
      when c = cluster.serving.receive
        fail "#{c.id} was elected without being in the ISR"
      when timeout(2.seconds)
      end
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
      chosen.node.membership.should_not(be_nil).voters.should eq Set{chosen.id}
    end
  end

  it "refuses to start when the replication port is in use, before joining raft" do
    with_datadir do |data_dir|
      blocker = TCPServer.new("127.0.0.1", 0)
      config = raft_config(data_dir)
      config.clustering_port = blocker.local_address.port
      config.clustering_coordination_port = free_port
      runner = LavinMQ::Clustering::RaftRunner.new(config, no_route)
      expect_raises(Socket::BindError) { runner.bind }
      # Not bound, so not joined
      TCPServer.new("127.0.0.1", config.clustering_coordination_port).close
    ensure
      blocker.try &.close
    end
  end

  it "binds its ports once, and leads with them", tags: "slow" do
    with_datadir do |data_dir|
      config = raft_config(data_dir)
      config.clustering_port = free_port
      config.clustering_coordination_port = free_port
      config.clustering_backend = LavinMQ::ClusteringBackend::Builtin
      config.clustering_advertised_uri = "tcp://127.0.0.1:#{config.clustering_port}"
      runner = LavinMQ::Clustering::RaftRunner.new(config, no_route)
      runner.bind
      expect_raises(Socket::BindError) { TCPServer.new("127.0.0.1", config.clustering_port).close }
      expect_raises(Socket::BindError) { TCPServer.new("127.0.0.1", config.clustering_coordination_port).close }
      served = Channel(Nil).new
      done = Channel(Nil).new
      service = SpecService.new { served.close }
      spawn do
        runner.run(service)
      ensure
        done.close
      end
      runner.bootstrap_cluster(false).should be_nil
      select
      when served.receive?
      when timeout(10.seconds) then fail "didn't lead"
      end
      runner.shutdown(service)
      done.receive?
      TCPServer.new("127.0.0.1", config.clustering_port).close
      TCPServer.new("127.0.0.1", config.clustering_coordination_port).close
    end
  end

  # The id and vote history must be lost together. A node without its
  # voting record cannot safely vote again under its old id.
  it "keeps its clustering id in its raft state, and starts as a new node without it" do
    with_datadir do |data_dir|
      config = raft_config(data_dir)
      id = LavinMQ::Clustering::RaftRunner.new(config, no_route).id
      LavinMQ::Clustering::Raft::Storage.new(data_dir).load.should_not(be_nil).node_id.should eq id
      File.exists?(File.join(data_dir, ".clustering_id")).should be_false
      LavinMQ::Clustering::RaftRunner.new(config, no_route).id.should eq id
      File.delete(File.join(data_dir, ".raft_state"))
      # Not even the etcd backend's id, kept from before a migration
      File.write(File.join(data_dir, ".clustering_id"), id.to_s(36))
      LavinMQ::Clustering::RaftRunner.new(config, no_route).id.should_not eq id
    end
  end

  it "takes a node that lost its raft state for a new node, which isn't a voter", tags: "slow" do
    with_runners do |cluster|
      cluster.start_all
      leader = cluster.next_leader
      wait_for { leader.node.membership.try(&.voters.size) == 3 }
      follower = cluster.runners.find! { |c| c != leader }
      old_id = follower.id
      follower.shutdown
      File.delete(File.join(cluster.dirs[cluster.runners.index!(follower)], ".raft_state"))
      fresh = cluster.restart(follower)
      fresh.id.should_not eq old_id
      sleep 1.second # a few election timeouts, connected to the others
      leader.node.leader?.should be_true
      fresh.node.leader?.should be_false
      voters = leader.node.membership.should_not(be_nil).voters
      voters.should contain old_id
      voters.should_not contain fresh.id
    end
  end

  # Asked over the lavinmqctl socket only while the node doesn't serve, also
  # by a leader that hasn't finished its startup, which `transfer_leadership
  # --wait` mustn't take for the serving leader's own answer
  it "reports its own view, not serving, also as a leader", tags: "slow" do
    with_runners(size: 1) do |cluster|
      cluster.start_all
      leader = cluster.next_leader
      status = JSON.parse(leader.cluster_status.should_not(be_nil))
      status["leader"].as_s.should eq cluster.address(leader)
      status["local"].as_bool.should be_true
      status["leader_serving"].as_bool.should be_false
    end
  end

  # Client connections then wait for this node to serve, see ClientListeners
  it "stops forwarding before it serves", tags: "slow" do
    with_runners(size: 1) do |cluster|
      runner = cluster.runners.first
      told = Channel(Bool).new(1)
      cluster.start(runner, -> { told.send cluster.route.held? })
      cluster.next_leader
      told.receive.should be_true
    end
  end

  # Bootstrap requires confirmation for an existing broker.
  it "doesn't count a leftover socket, schema backups or a volume's lost+found as broker data" do
    with_datadir do |data_dir|
      Dir.mkdir_p File.join(data_dir, "lost+found")
      File.write(File.join(data_dir, ".clustering_id"), "1")
      File.write(File.join(data_dir, "checksums.sha1"), "")
      Dir.mkdir_p File.join(data_dir, "backups", "2026-01-01T00:00:00Z")
      # The file outlives the process, as after a crash
      UNIXServer.new(File.join(data_dir, "lavinmqctl.sock")).close(delete: false)
      LavinMQ::Clustering.broker_data?(data_dir).should be_false
      File.write(File.join(data_dir, "users.json"), "[]")
      LavinMQ::Clustering.broker_data?(data_dir).should be_true
      File.delete(File.join(data_dir, "users.json"))
      vhost_dir = File.join(data_dir, Digest::SHA1.hexdigest("/"))
      Dir.mkdir_p vhost_dir
      File.write(File.join(vhost_dir, ".vhost"), "/")
      LavinMQ::Clustering.broker_data?(data_dir).should be_true
    end
  end

  it "refuses to bootstrap an etcd replica outside the last ISR", tags: %w[etcd slow] do
    with_etcd do
      LavinMQ::Etcd.new("127.0.0.1:12379").put("lavinmq/isr", 200.to_s(36))
      with_runners(data: [0, 1, 2], etcd_endpoints: "127.0.0.1:12379", ids: [100, 200, 300], pending: true) do |cluster|
        cluster.start_all
        cluster.runners[0].bootstrap_cluster(true).should_not(be_nil).should contain "not in the etcd ISR"
        cluster.runners[1].bootstrap_cluster(true).should be_nil
        cluster.next_leader.should eq cluster.runners[1]
      end
    end
  end

  # The etcd backend refuses to start with it then
  it "retires the etcd backend's ISR once the first leader after a migration leads", tags: %w[etcd slow] do
    with_etcd do
      etcd = LavinMQ::Etcd.new("127.0.0.1:12379")
      etcd.put("lavinmq/isr", 200.to_s(36))
      with_runners(data: [0, 1, 2], etcd_endpoints: "127.0.0.1:12379", ids: [100, 200, 300], pending: true) do |cluster|
        cluster.start_all
        cluster.runners[1].bootstrap_cluster(true).should be_nil
        cluster.next_leader.should eq cluster.runners[1]
        wait_for { etcd.get("lavinmq/isr") == LavinMQ::Clustering::MIGRATED_ETCD_ISR }
      end
    end
  end

  # Its raft state has its clustering id by then, but no log
  it "elects the node in the etcd backend's ISR also when the nodes restarted before the first leader",
    tags: %w[etcd slow] do
    with_etcd do
      LavinMQ::Etcd.new("127.0.0.1:12379").put("lavinmq/isr", 200.to_s(36))
      with_runners(data: [0, 1, 2], etcd_endpoints: "127.0.0.1:12379", ids: [100, 200, 300], pending: true) do |cluster|
        cluster.runners.dup.each { |c| cluster.restart(c) }
        cluster.runners[1].bootstrap_cluster(true).should be_nil
        cluster.next_leader.should eq cluster.runners[1]
      end
    end
  end

  # A follower that switched to raft first saw itself in the etcd ISR, but the
  # etcd leader went on confirming without it
  it "checks the etcd ISR at bootstrap, even if it changed after startup",
    tags: %w[etcd slow] do
    with_etcd do
      etcd = LavinMQ::Etcd.new("127.0.0.1:12379")
      etcd.put("lavinmq/isr", [100, 200].join(',', &.to_s(36)))
      with_runners(data: [0, 1, 2], etcd_endpoints: "127.0.0.1:12379", ids: [100, 200, 300], pending: true) do |cluster|
        etcd.put("lavinmq/isr", 200.to_s(36))
        cluster.start_all
        cluster.runners[0].bootstrap_cluster(true).should_not be_nil
        cluster.runners[1].bootstrap_cluster(true).should be_nil
        cluster.next_leader.should eq cluster.runners[1]
      end
    end
  end

  it "can retry bootstrap when etcd becomes available", tags: %w[etcd slow] do
    with_runners(data: [0, 1, 2], etcd_endpoints: "127.0.0.1:12379", ids: [100, 200, 300], pending: true) do |cluster|
      cluster.start_all
      cluster.runners[2].bootstrap_cluster(true).should_not(be_nil).should contain "Cannot read"
      with_etcd do
        LavinMQ::Etcd.new("127.0.0.1:12379").put("lavinmq/isr", 300.to_s(36))
        cluster.runners[2].bootstrap_cluster(true).should be_nil
        cluster.next_leader(timeout: 15.seconds).should eq cluster.runners[2]
      end
    end
  end

  it "reports raft metrics without a leader and while following", tags: "slow" do
    with_runners(data: [0, 1], pending: true) do |cluster|
      with_metrics_of(cluster.runners[0]) do |scrape|
        cluster.start_all
        wait_for { scrape.call.includes? "lavinmq_clustering_has_leader 0" }
        body = scrape.call
        body.should contain "lavinmq_clustering_has_leader 0"
        body.should contain "lavinmq_clustering_is_leader 0"
        body.should_not contain "lavinmq_clustering_leader_last_contact_seconds"
        body.should_not contain "lavinmq_cluster_received_bytes_total"
      end
    end
    with_runners do |cluster|
      with_metrics_of(cluster.runners[1]) do |scrape|
        cluster.start_all
        cluster.next_leader.should eq cluster.runners[0]
        # Along with the replication client's
        wait_for { scrape.call.includes? "lavinmq_cluster_received_bytes_total" }
        body = scrape.call
        body.should contain "lavinmq_clustering_has_leader 1"
        body.should contain "lavinmq_clustering_is_leader 0"
        body.should contain "lavinmq_clustering_leader_changes_seen_total 1"
        body.should contain "lavinmq_clustering_leader_last_contact_seconds"
        body.should contain "# TYPE lavinmq_clustering_storage_save_duration_seconds histogram"
        body.should match /^lavinmq_clustering_storage_save_duration_seconds_bucket\{le="0.001"\} \d+$/m
        body.should match /^lavinmq_clustering_storage_save_duration_seconds_bucket\{le="\+Inf"\} [1-9]\d*$/m
        body.should match /^lavinmq_clustering_storage_save_duration_seconds_count [1-9]\d*$/m
        body.should match /^lavinmq_clustering_storage_save_duration_seconds_sum \d/m
      end
    end
  end

  it "doesn't step down when losing leadership while shutting down", tags: "slow" do
    with_runners do |cluster|
      cluster.start_all
      first = cluster.next_leader
      first.coordinator.update_isr(cluster.runners.map(&.id).to_set)
      # Its peers shut down while it closes its broker
      first.service.on_close = -> do
        cluster.runners.reject(first).each &.shutdown
        if demotion = receive_within(cluster.demotions, 2.seconds)
          fail "stepped down to follow during a graceful shutdown (lost: #{demotion[1]})"
        end
        should_not_have_exited(cluster)
        nil
      end
      first.shutdown
    end
  end

  it "stops serving when a startup that writes the ISR fails on stale leadership", tags: "slow" do
    with_runners do |cluster|
      # A replicated write during startup fails once leadership is lost
      cluster.start_all(-> {
        wait_for(5.seconds) { cluster.runners.none?(&.node.serving?) }
        raise LavinMQ::Clustering::Coordinator::StaleLeadership.new("Replication is fenced (spec)")
      })
      first = cluster.next_leader
      first.coordinator.update_isr(cluster.runners.map(&.id).to_set)
      cluster.runners.reject(first).each &.shutdown
      receive_within(cluster.demotions, 5.seconds).should eq({first, true})
      should_not_have_exited(cluster)
    end
  end

  it "starts over when it loses leadership and wins it back while starting to serve", tags: "slow" do
    with_runners do |cluster|
      first_startup = Atomic(Bool).new(true)
      cluster.start_all(-> {
        if first_startup.swap(false)
          # Cut off from its peers the leader steps down. Only it is in the
          # ISR, so once they're back it's elected again, in a later term.
          leader = cluster.runners.find!(&.node.leader?)
          others = cluster.runners.reject(leader)
          others.each &.shutdown
          wait_for(5.seconds) { !leader.node.serving? }
          others.each { |c| cluster.restart(c) }
          wait_for(10.seconds) { leader.node.serving? }
        end
      })
      first = cluster.next_leader
      # The replicator of the term it lost is fenced, so it can't keep serving
      receive_within(cluster.demotions, 15.seconds).should eq({first, true})
      cluster.next_leader(10.seconds).should eq first
      should_not_have_exited(cluster)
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
      first.node.leader?.should be_false
      # When its peers are back it can be elected again, in the same process
      others.each { |c| cluster.restart(c) }
      wait_for(10.seconds) { cluster.runners.any?(&.node.serving?) }
      should_not_have_exited(cluster)
    end
  end

  it "relocates a replica: learner, promotion, handover and removal", tags: "slow" do
    # A longer election timeout, so a loaded runner doesn't lose the
    # leadership before it hands it over
    with_runners(election_timeout: 1000) do |cluster|
      cluster.start_all
      a = cluster.next_leader
      wait_for(10.seconds) { a.node.committed_isr == cluster.runners.map(&.id).to_set }

      # A new node waits for admission without campaigning.
      port = cluster.reserve_port
      d = cluster.add_node(port)
      cluster.start(d)
      d_addr = cluster.address(d)
      sleep 100.milliseconds
      d.node.leader?.should be_false
      d.node.leader_uri.should be_nil

      a.node.add_learner(d_addr).should be_nil
      a.node.membership.should_not(be_nil).learners.should eq Set{d.id}
      # It gets the broker data from the leader and ends up in the ISR
      wait_for(10.seconds) { a.node.committed_isr.try(&.includes?(d.id)) }
      a.node.membership.should_not(be_nil).voters.size.should eq 3

      deadline = Time.instant + 10.seconds
      while error = a.node.promote(d.id)
        error.should(be_a(LavinMQ::Clustering::Raft::MembershipError))
        fail "not promoted: #{error.message}" if Time.instant > deadline
        sleep 50.milliseconds
      end
      a.node.membership.should_not(be_nil).voters.should contain(d.id)

      a.request_transfer("localhost:1").should be_a String # not a member
      plan = a.request_transfer(d_addr).as(LavinMQ::Clustering::RaftRunner::Transfer)
      plan.target.should eq d.id
      plan.address.should eq d_addr
      # A second request before the step down can't override the accepted one
      a.request_transfer("localhost:1").as(String).should contain "already in progress"
      a.request_transfer(d_addr).as(String).should contain "already in progress"
      a.schedule_transfer(plan)
      leader = cluster.next_leader(10.seconds)
      cluster.demotions.receive.should eq({a, false})
      # The leader serves again if the target hasn't answered it within an
      # election timeout when it's handed over, as on a busy CI runner
      2.times do
        break if leader == d
        a.schedule_transfer(a.request_transfer(d_addr).as(LavinMQ::Clustering::RaftRunner::Transfer))
        leader = cluster.next_leader(10.seconds)
        cluster.demotions.receive.should eq({a, false})
      end
      leader.should eq d

      # The old leader continues as a follower, in the same process, and
      # replicates from the new one
      wait_for(10.seconds) { d.node.committed_isr.try(&.includes?(a.id)) }
      d.@replicator.get.should_not(be_nil).all_followers.map(&.id).should contain(a.id)

      d.node.remove_member(a.id).should be_nil
      d.node.remove_member(a.id).should eq LavinMQ::Clustering::Raft::MembershipError::UnknownMember
      d.node.committed_isr.should_not(be_nil).should_not contain(a.id)
      d.node.membership.should_not(be_nil).members.should_not contain(a.id)

      # It's told, disconnected and refused when it comes back
      wait_for(10.seconds) { !a.node.self_member? }
      wait_for(10.seconds) { d.@replicator.get.should_not(be_nil).all_followers.none? { |f| f.id == a.id } }
      sleep 2.5.seconds # a few reconnect attempts
      d.@replicator.get.should_not(be_nil).all_followers.none? { |f| f.id == a.id }.should be_true
      d.node.committed_isr.should_not(be_nil).should_not contain(a.id)
    end
  end

  it "ignores a transfer requested in an earlier term", tags: "slow" do
    # A longer election timeout, so a loaded runner doesn't lose the
    # leadership between the checks
    with_runners(election_timeout: 1000) do |cluster|
      cluster.start_all
      leader = cluster.next_leader
      other = cluster.runners.find! { |c| c != leader }
      # The ISR the replicator keeps, as it would overwrite one set here while
      # followers sync
      wait_for(10.seconds) { leader.node.committed_isr == cluster.runners.map(&.id).to_set }
      claimed = leader.request_transfer(cluster.address(other)).as(LavinMQ::Clustering::RaftRunner::Transfer)
      # As when a request raced with losing leadership and this node leads again
      leader.schedule_transfer(claimed.copy_with(term: claimed.term - 1))
      receive_within(cluster.demotions, 1.second).should be_nil
      leader.node.leader?.should be_true
      # and its claim is released, so it doesn't get in the way of one
      # requested now
      plan = leader.request_transfer(cluster.address(other))
      plan.should be_a(LavinMQ::Clustering::RaftRunner::Transfer)
      plan = plan.as(LavinMQ::Clustering::RaftRunner::Transfer)
      SpecLog.info { "Handing over leadership to #{plan.address}" }
      leader.schedule_transfer(plan)
      receive_within(cluster.demotions, 5.seconds).should eq({leader, false})
      cluster.next_leader.should eq other
    end
  end

  it "refuses to hand over leadership to a voter that stopped answering" do
    with_runners do |cluster|
      cluster.start_all
      leader = cluster.next_leader
      wait_for(10.seconds) { leader.node.committed_isr == cluster.runners.map(&.id).to_set }
      gone, other = cluster.runners.reject(leader)
      gone.shutdown
      sleep 500.milliseconds # longer than the election timeout
      leader.request_transfer(cluster.address(gone)).as(String).should contain "answered"
      plan = leader.request_transfer.as(LavinMQ::Clustering::RaftRunner::Transfer)
      plan.target.should eq other.id
    end
  end

  it "takes a follower back at a new coordination address with its data dir", tags: "slow" do
    with_runners do |cluster|
      cluster.start_all
      a = cluster.next_leader
      wait_for(10.seconds) { a.node.committed_isr == cluster.runners.map(&.id).to_set }
      b = cluster.runners.find! { |c| c != a }
      b.shutdown
      port = cluster.reserve_port
      config = cluster.configs[cluster.runners.index!(b)]
      config.clustering_coordination_port = port
      cluster.restart(b)
      wait_for(10.seconds) do
        m = a.node.membership
        !m.nil? && m.addresses[b.id]? == "127.0.0.1:#{port}" && m.voters.includes?(b.id)
      end
      wait_for(10.seconds) { a.node.committed_isr.try(&.includes?(b.id)) }
    end
  end
end
