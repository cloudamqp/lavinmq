require "log/spec"
require "../spec_helper"
require "../../src/lavinmq/launcher"

private class SelfLeaderEtcd < LavinMQ::Etcd
  getter observed = Channel(Nil).new(1)

  def initialize(@uri : String)
    super("localhost:1")
  end

  def elect_listen(_name, &)
    @observed.send nil
    yield @uri
  end
end

# Records whether connections were held, as when there's no leader to forward to
private class RecordingRoute < LavinMQ::ClientListeners
  @held = Atomic(Bool).new(false)

  def initialize
    super(LavinMQ::Config.new)
  end

  def held? : Bool
    @held.get
  end

  def forward(leader : LavinMQ::Clustering::Replication::Client::Leader) : Nil
  end

  def hold : Nil
    @held.set(true)
  end
end

private def no_route : LavinMQ::ClientListeners
  RecordingRoute.new
end

private class SelfLeaderRunner < LavinMQ::Clustering::EtcdRunner
  # A follower monitor of the term of *elected*
  def follow_leader_public(elected : BoolChannel)
    handle_follow_errors { follow_leader_changes(elected) }
  end

  def replication_client : LavinMQ::Clustering::Replication::Client?
    @replication_client.get
  end
end

# Observes the leaders a spec sends
private class ScriptedEtcd < LavinMQ::Etcd
  getter leaders = Channel(String).new

  def initialize
    super("localhost:1")
  end

  def elect_listen(_name, &)
    while uri = @leaders.receive?
      yield uri
    end
  end

  def get(_key) : String?
    "secret"
  end
end

# The clustering secret is only there once a spec sends it
private class SecretlessEtcd < ScriptedEtcd
  getter watching = Channel(Nil).new(1)
  getter secret = Channel(String).new

  def get(_key) : String?
  end

  def watch(_key, &)
    @watching.send nil
    yield @secret.receive
  end
end

# Revoking a lease hangs, as while etcd is unavailable, until *gate* is closed
private class HangingRevokeEtcd < LavinMQ::Etcd
  getter gate = Channel(Nil).new

  def lease_revoke(id) : Nil
    @gate.receive?
    super
  end
end

# No follower monitor: a replication client set with #following_for_spec is
# left to #run, as when this node is elected before the monitor sees it
private class UnmonitoredRunner < LavinMQ::Clustering::EtcdRunner
  def following_for_spec(client : LavinMQ::Clustering::Replication::Client) : Nil
    @replication_client.set(client)
  end

  def start_serving_public(service : LavinMQ::BrokerService, lost : Channel(Nil))
    start_serving(service, lost)
  end

  private def follow_leader_changes(election_won)
  end
end

# Revoking a lease fails, as when etcd is unreachable
private class FailingRevokeEtcd < LavinMQ::Etcd
  getter watching_isr = Channel(Nil).new

  def watch(key, &)
    @watching_isr.close if key.ends_with?("/isr")
    super(key) { |value| yield value }
  end

  def lease_revoke(id) : Nil
    raise LavinMQ::Etcd::Error.new("etcd unreachable")
  end
end

# Rejects ISR writes once *stale* is set, as etcd does once this node's
# election key is gone
private class StaleOnDemandCoordinator < LavinMQ::Clustering::EtcdCoordinator
  property? stale = false

  def update_isr(synced_node_ids : Set(Int32)) : Nil
    raise StaleLeadership.new("Not the leader (spec)") if stale?
    super
  end
end

# Records the exit code instead of exiting, from whichever fiber exits, and
# parks that fiber like a real exit would
private class ExitRecordingRunner < LavinMQ::Clustering::EtcdRunner
  getter service = SpecService.new { }
  setter demotion_timeout : Time::Span
  getter exit_codes = Channel(Int32).new(1)

  def exit(code : Int32) : NoReturn
    @exit_codes.send code
    loop { sleep 1.hour }
  end

  # Whether the leader_lost hook from `lease_spec_config` has run
  def leader_lost_hook_ran? : Bool
    File.exists?(File.join(@config.data_dir, "leader_lost"))
  end
end

# Block the replication server's password read after the election. The
# pre-election read still creates the secret for followers.
private class HangingPasswordCoordinator < LavinMQ::Clustering::EtcdCoordinator
  getter reading_password = Channel(Nil).new

  def password : String
    return super unless @election_leader.get
    @reading_password.close
    Channel(String).new.receive # never sent
  end
end

private def lease_spec_config(data_dir : String, port : Int32, ttl = 10) : LavinMQ::Config
  config = LavinMQ::Config.new
  config.data_dir = data_dir
  config.clustering_etcd_endpoints = "localhost:12379"
  config.clustering_advertised_uri = "tcp://localhost:#{port}"
  config.clustering_etcd_lease_ttl = ttl
  config.amqp_bind = config.http_bind = config.mqtt_bind = "127.0.0.1"
  config.amqp_port = config.mqtt_port = config.http_port = 0
  config.clustering_port = 0 # a leader listens for followers on it
  # Quiet when a runner stopped during cleanup runs it after its dir is gone
  config.clustering_on_leader_lost = "touch #{File.join(data_dir, "leader_lost")} 2>/dev/null"
  config
end

# Starts a leader and a candidate queued in the election behind it
private def with_leader_and_candidate(name : String, candidate_ttl = 10, &)
  with_datadir do |leader_dir|
    with_datadir do |candidate_dir|
      leader = ExitRecordingRunner.new(lease_spec_config(leader_dir, 5686), no_route)
      candidate = ExitRecordingRunner.new(lease_spec_config(candidate_dir, 5687, ttl: candidate_ttl), no_route)
      begin
        etcd = LavinMQ::Etcd.new("localhost:12379")
        leader.bind
        spawn(name: "#{name} leader") { leader.run(leader.service) }
        wait_for { etcd.get("lavinmq/leader/#{leader.id.to_s(16)}") }
        candidate.bind
        spawn(name: "#{name} candidate") { candidate.run(candidate.service) }
        wait_for { etcd.get("lavinmq/leader/#{candidate.id.to_s(16)}") }
        yield leader, candidate, etcd
      ensure
        leader.shutdown(leader.service) rescue nil
        candidate.shutdown(candidate.service) rescue nil
      end
    end
  end
end

# Exit code of *runner* within *within*, or nil
private def exit_code(runner : ExitRecordingRunner, within : Time::Span) : Int32?
  select
  when code = runner.exit_codes.receive
    code
  when timeout(within)
  end
end

# Test-only seam: drive the SIGTERM shutdown path without raising the signal.
class LavinMQ::Launcher
  def shutdown_for_spec
    handle_shutdown_signal
  end
end

private def with_clustered_launcher_config(data_dir : String, &)
  config = LavinMQ::Config.new
  config.data_dir = data_dir
  config.clustering = true
  config.clustering_etcd_endpoints = "localhost:12379"
  config.clustering_advertised_uri = "tcp://localhost:5681"
  config.clustering_port = 0
  config.amqp_port = -1
  config.mqtt_port = -1
  config.http_port = -1
  config.metrics_http_port = 0
  control_unix_path = LavinMQ::Config.instance.control_unix_path
  LavinMQ::Config.instance.control_unix_path = File.join(data_dir, "control.sock")
  yield config
ensure
  LavinMQ::Config.instance.control_unix_path = control_unix_path if control_unix_path
end

describe LavinMQ::Clustering::EtcdRunner do
  it "keeps the previous follower visible to promotion until close finishes" do
    with_datadir do |data_dir|
      config = lease_spec_config(data_dir, 5687)
      uri = config.clustering_advertised_uri.to_s
      etcd = SelfLeaderEtcd.new(uri)
      runner = SelfLeaderRunner.new(config, etcd, LavinMQ::Clustering::EtcdCoordinator.new(etcd, config.clustering_etcd_prefix), no_route)
      client = LavinMQ::Clustering::Replication::Client.new(config, runner.id, "secret")
      client.@follow_claimed.set(true)
      runner.@replication_client.set(client)
      elected = BoolChannel.new(false)
      done = Channel(Nil).new
      spawn do
        runner.follow_leader_public(elected)
        done.close
      end
      client.@closing.receive?
      begin
        runner.replication_client.should eq client
      ensure
        elected.set(true) # this node won the election, see the follower monitor
        client.@follower_done.send(nil)
        done.receive?
      end
    end
  end
end

describe LavinMQ::Clustering::EtcdRunner, tags: "etcd" do
  add_etcd_around_each

  it "returns from run when revoking an out-of-sync follower's lease fails" do
    with_datadir do |data_dir|
      config = lease_spec_config(data_dir, 5687)
      etcd = FailingRevokeEtcd.new(config.clustering_etcd_endpoints)
      runner = UnmonitoredRunner.new(config, etcd, LavinMQ::Clustering::EtcdCoordinator.new(etcd, config.clustering_etcd_prefix), no_route)
      etcd.put("lavinmq/isr", (runner.id + 1).to_s(36))
      returned = Channel(Nil).new
      service = SpecService.new { fail "out-of-sync follower became leader" }
      runner.bind
      spawn do
        runner.run(service)
        returned.close
      end
      etcd.watching_isr.receive?
      runner.shutdown(service)
      select
      when returned.receive?
      when timeout(5.seconds)
        fail "runner did not return after revoke failed"
      end
    end
  end

  it "binds the replication port before starting the broker" do
    with_datadir do |data_dir|
      config = lease_spec_config(data_dir, 5687)
      config.clustering_bind = "127.0.0.1"
      probe = TCPServer.new("127.0.0.1", 0)
      config.clustering_port = probe.local_address.port
      probe.close
      runner = LavinMQ::Clustering::EtcdRunner.new(config, no_route)
      runner.bind
      expect_raises(Socket::BindError) { TCPServer.new("127.0.0.1", config.clustering_port).close }
    ensure
      runner.try &.shutdown(SpecService.new { })
    end
  end

  it "will failover", tags: "slow" do
    config1 = LavinMQ::Config.new
    config1.data_dir = "/tmp/failover1"
    config1.clustering_etcd_endpoints = "localhost:12379"
    config1.clustering_advertised_uri = "tcp://localhost:5681"
    config1.clustering_port = 5681
    config1.amqp_port = config1.mqtt_port = config1.http_port = 0
    runner1 = LavinMQ::Clustering::EtcdRunner.new(config1, no_route)

    config2 = LavinMQ::Config.new
    config2.data_dir = "/tmp/failover2"
    config2.clustering_etcd_endpoints = "localhost:12379"
    config2.clustering_advertised_uri = "tcp://localhost:5682"
    config2.clustering_port = 5682
    config2.amqp_port = config2.mqtt_port = config2.http_port = 0
    runner2 = LavinMQ::Clustering::EtcdRunner.new(config2, no_route)

    listen = Channel(String?).new
    spawn(name: "etcd elect leader spec") do
      etcd = LavinMQ::Etcd.new("localhost:12379")
      etcd.elect_listen("lavinmq/leader") do |value|
        listen.send value
      end
    rescue SpecExit
      # expect this when etcd nodes are terminated
    end
    # No need to wait for the observer: it starts with the current leader
    service1 = SpecService.new { }
    runner1.bind
    spawn(name: "failover1") do
      runner1.run(service1)
    rescue SpecExit
    end
    service2 = SpecService.new { }
    runner2.bind
    spawn(name: "failover2") do
      runner2.run(service2)
    rescue SpecExit
    end
    leader = listen.receive
    case leader
    when .try &.starts_with?(config1.clustering_advertised_uri.to_s)
      runner1.shutdown(service1)
      listen.receive.to_s.should start_with config2.clustering_advertised_uri.to_s
      sleep 0.1.seconds
      runner2.shutdown(service2)
    when .try &.starts_with?(config2.clustering_advertised_uri.to_s)
      runner2.shutdown(service2)
      listen.receive.to_s.should start_with config1.clustering_advertised_uri.to_s
      sleep 0.1.seconds
      runner1.shutdown(service1)
    else fail("no leader elected")
    end
  ensure
    (runner1.shutdown(service1) if runner1 && service1) rescue nil
    (runner2.shutdown(service2) if runner2 && service2) rescue nil
  end

  it "steps down if it wins the election while not in the ISR" do
    config1 = LavinMQ::Config.new
    config1.data_dir = "/tmp/isr-stepdown1"
    config1.clustering_etcd_endpoints = "localhost:12379"
    config1.clustering_advertised_uri = "tcp://localhost:5683"
    config1.clustering_port = 0
    config1.amqp_port = config1.mqtt_port = config1.http_port = 0
    FileUtils.rm_rf config1.data_dir
    runner1 = LavinMQ::Clustering::EtcdRunner.new(config1, no_route)

    config2 = LavinMQ::Config.new
    config2.data_dir = "/tmp/isr-stepdown2"
    config2.clustering_etcd_endpoints = "localhost:12379"
    config2.clustering_advertised_uri = "tcp://localhost:5684"
    config2.clustering_port = 0
    config2.amqp_port = config2.mqtt_port = config2.http_port = 0
    FileUtils.rm_rf config2.data_dir
    runner2 = LavinMQ::Clustering::EtcdRunner.new(config2, no_route)

    etcd = LavinMQ::Etcd.new("localhost:12379")
    leader1 = Channel(Nil).new
    spawn(name: "elect listen spec") do
      etcd.elect_listen("lavinmq/leader") do |value|
        # The leader appends its client ports to its advertised URI
        leader1.send nil if value.try &.starts_with?("#{config1.clustering_advertised_uri}?")
      end
    rescue SpecExit
    end
    service1 = SpecService.new { }
    runner1.bind
    spawn(name: "stepdown ctrl1") do
      runner1.run(service1)
    rescue SpecExit
    end
    leader1.receive # runner1 is leader

    served2 = false
    stepped_down = Channel(Int32).new(1)
    service2 = SpecService.new { served2 = true }
    runner2.bind
    spawn(name: "stepdown ctrl2") do
      runner2.run(service2)
    rescue ex : SpecExit
      stepped_down.send ex.code
    end
    # runner2's campaign key, named after its lease, shows it has queued its candidacy
    wait_for { etcd.get("lavinmq/leader/#{runner2.id.to_s(16)}") == LavinMQ::Clustering::Runner.advertised_uri(config2) }

    # runner2 falls out of the ISR (e.g. lagging replication) while its
    # candidacy stays queued; the leader then dies.
    etcd.put("lavinmq/isr", runner1.id.to_s(36))
    runner1.shutdown(service1)

    # Winning the election out of the ISR means it lacks confirmed data:
    # it must step down instead of serving.
    select
    when code = stepped_down.receive
      code.should eq 3
    when timeout(10.seconds)
      fail "out-of-ISR election winner did not step down"
    end
    served2.should be_false
  ensure
    (runner2.shutdown(service2) if runner2 && service2) rescue nil # closes the replication client, its lease is gone
    FileUtils.rm_rf "/tmp/isr-stepdown1"
    FileUtils.rm_rf "/tmp/isr-stepdown2"
  end

  it "stops serving when its lease expires, and leads again without exiting" do
    with_datadir do |data_dir|
      config = lease_spec_config(data_dir, 5686, ttl: 3) # keepalive every second
      runner = LavinMQ::Clustering::EtcdRunner.new(config, no_route)
      demoted = Channel(Nil).new(1)
      fenced_at_demote = nil
      open_at_demote = false
      served = Channel(Nil).new(2)
      service = SpecService.new { served.send nil }
      service.on_stop = -> do
        # Nothing more confirmed while the broker closes
        fenced_at_demote = runner.@replicator.get.try &.fenced?
        # Closed once the broker is, which writes files until then, and the
        # next term's replication client trusts the stored checksums
        open_at_demote = !runner.@replicator.get.nil?
        demoted.send nil
      end
      done = Channel(Int32?).new(1)
      runner.bind
      spawn(name: "lease expiry runner") do
        runner.run(service)
        done.send nil
      rescue ex : SpecExit
        done.send ex.code
      end
      select
      when served.receive
      when timeout(10.seconds)
        fail "wasn't elected"
      end
      LavinMQ::Etcd.new("localhost:12379").lease_revoke(runner.id)
      select
      when demoted.receive
        fenced_at_demote.should be_true
        open_at_demote.should be_true
        wait_for { runner.@replicator.get.nil? }
      when code = done.receive
        fail "exited with #{code.inspect} instead of stopping to serve"
      when timeout(10.seconds)
        fail "didn't stop serving when its lease expired"
      end
      select
      when served.receive
      when code = done.receive
        fail "exited with #{code.inspect} instead of leading again"
      when timeout(10.seconds)
        fail "wasn't elected again"
      end
      runner.shutdown(service)
      select
      when code = done.receive
        code.should be_nil
      when timeout(5.seconds)
        fail "run didn't return after stop"
      end
    end
  end

  # Nothing can be confirmed while the coordinator rejects its ISR writes,
  # e.g. after its election key was deleted, so it hands over
  it "stops serving when its replication is fenced while its lease lives" do
    with_datadir do |data_dir|
      config = lease_spec_config(data_dir, 5698)
      etcd = LavinMQ::Etcd.new(config.clustering_etcd_endpoints)
      coordinator = StaleOnDemandCoordinator.new(etcd, config.clustering_etcd_prefix)
      runner = UnmonitoredRunner.new(config, etcd, coordinator, no_route)
      demoted = Channel(Nil).new(1)
      served = Channel(LavinMQ::Clustering::Replication::Server).new(1)
      service = SpecService.new { |replicator| served.send replicator.as(LavinMQ::Clustering::Replication::Server) }
      service.on_stop = -> { demoted.send nil }
      runner.bind
      spawn(name: "fenced runner") do
        runner.run(service)
      rescue SpecExit
      end
      replicator = select
      when r = served.receive
        r
      when timeout(10.seconds)
        fail "wasn't elected"
      end
      coordinator.stale = true
      expect_raises(LavinMQ::Clustering::Coordinator::StaleLeadership) { replicator.flush_isr }
      select
      when demoted.receive
      when timeout(10.seconds)
        fail "kept serving with fenced replication"
      end
    ensure
      runner.shutdown(service) if runner && service
    end
  end

  # Revoking the lost lease retries while etcd is unavailable, which is when
  # leases are lost, and a node that isn't the leader must not keep serving
  it "stops serving when its lease expires, also while the lease can't be revoked" do
    with_datadir do |data_dir|
      config = lease_spec_config(data_dir, 5696, ttl: 3) # keepalive every second
      etcd = HangingRevokeEtcd.new("localhost:12379")
      runner = UnmonitoredRunner.new(config, etcd, LavinMQ::Clustering::EtcdCoordinator.new(etcd, config.clustering_etcd_prefix), no_route)
      demoted = Channel(Nil).new(1)
      served = Channel(Nil).new(2)
      service = SpecService.new { served.send nil }
      service.on_stop = -> { demoted.send nil }
      runner.bind
      spawn(name: "hanging revoke runner") do
        runner.run(service)
      rescue SpecExit
      end
      select
      when served.receive
      when timeout(10.seconds)
        fail "wasn't elected"
      end
      LavinMQ::Etcd.new("localhost:12379").lease_revoke(runner.id)
      select
      when demoted.receive
      when timeout(10.seconds)
        fail "kept serving while revoking the lost lease"
      end
    ensure
      etcd.try &.gate.close
      (runner.shutdown(service) if runner && service) rescue nil # the lease is gone
    end
  end

  it "stops without exiting while waiting to be in sync" do
    with_datadir do |data_dir|
      config = LavinMQ::Config.new
      config.data_dir = data_dir
      config.clustering_etcd_endpoints = "localhost:12379"
      config.clustering_advertised_uri = "tcp://localhost:5685"
      config.clustering_port = 0
      runner = LavinMQ::Clustering::EtcdRunner.new(config, no_route)
      LavinMQ::Etcd.new("localhost:12379").put("lavinmq/isr", (runner.id + 1).to_s(36))
      done = Channel(Int32?).new(1)
      service = SpecService.new { fail "served while not in sync" }
      runner.bind
      spawn(name: "not in sync runner") do
        runner.run(service)
        done.send nil
      rescue ex : SpecExit
        done.send ex.code
      end
      sleep 0.5.seconds # waiting to be in sync
      runner.shutdown(service)
      select
      when code = done.receive
        code.should be_nil
      when timeout(5.seconds)
        fail "run didn't return after stop"
      end
    end
  end

  it "stops without exiting while campaigning to lead" do
    with_datadir do |data_dir|
      # Another node leads, so this one's campaign blocks
      etcd = LavinMQ::Etcd.new("localhost:12379")
      leader_lease = etcd.lease_grant(ttl: 10)
      etcd.election_campaign("lavinmq/leader", "tcp://localhost:5699", leader_lease.id)
      config = LavinMQ::Config.new
      config.data_dir = data_dir
      config.clustering_etcd_endpoints = "localhost:12379"
      config.clustering_advertised_uri = "tcp://localhost:5698"
      config.clustering_port = 0
      runner = UnmonitoredRunner.new(config, etcd, LavinMQ::Clustering::EtcdCoordinator.new(etcd, config.clustering_etcd_prefix), no_route)
      done = Channel(Int32?).new(1)
      service = SpecService.new { fail "served while another node leads" }
      runner.bind
      spawn(name: "campaigning runner") do
        runner.run(service)
        done.send nil
      rescue ex : SpecExit
        done.send ex.code
      end
      sleep 0.5.seconds # campaigning
      runner.shutdown(service)
      select
      when code = done.receive
        code.should be_nil
      when timeout(5.seconds)
        fail "run didn't return after stop"
      end
    ensure
      leader_lease.try &.release
    end
  end

  # Followers read it once they see a leader, and a watch for it started
  # after the leader wrote it would wait forever
  it "writes the clustering secret before it campaigns" do
    with_datadir do |data_dir|
      etcd = LavinMQ::Etcd.new("localhost:12379")
      # Another node leads, so this one's campaign blocks
      leader_lease = etcd.lease_grant(ttl: 10)
      etcd.election_campaign("lavinmq/leader", "tcp://localhost:5699", leader_lease.id)
      config = LavinMQ::Config.new
      config.data_dir = data_dir
      config.clustering_etcd_endpoints = "localhost:12379"
      config.clustering_advertised_uri = "tcp://localhost:5697"
      config.clustering_port = 0
      runner = UnmonitoredRunner.new(config, etcd, LavinMQ::Clustering::EtcdCoordinator.new(etcd, config.clustering_etcd_prefix), no_route)
      served = Channel(Nil).new(1)
      service = SpecService.new { served.send nil }
      runner.bind
      spawn(name: "campaigning runner") do
        runner.run(service)
      rescue SpecExit
      end
      begin
        sleep 0.5.seconds # campaigning
        etcd.get("lavinmq/clustering_secret").should_not be_nil
      ensure
        # Lets it win, so that it can be stopped
        leader_lease.release
        select
        when served.receive
        when timeout(5.seconds)
        end
        runner.shutdown(service)
      end
    end
  end

  it "stops reporting the replication client's metrics once it leads" do
    with_datadir do |data_dir|
      config = LavinMQ::Config.new
      config.data_dir = data_dir
      config.clustering_etcd_endpoints = "localhost:12379"
      config.clustering_advertised_uri = "tcp://localhost:5686"
      config.clustering_port = 0
      etcd = LavinMQ::Etcd.new(config.clustering_etcd_endpoints)
      runner = UnmonitoredRunner.new(config, etcd, LavinMQ::Clustering::EtcdCoordinator.new(etcd, config.clustering_etcd_prefix), no_route)
      client = LavinMQ::Clustering::Replication::Client.new(config, runner.id, "secret")
      runner.following_for_spec(client)
      metrics = Channel(String).new(1)
      service = SpecService.new do
        metrics.send(String.build { |io| LavinMQ::HTTP::PrometheusWriter.open(io, "lavinmq") { |w| runner.write_metrics(w) } })
      end
      runner.bind
      spawn(name: "promoted runner") do
        runner.run(service)
      rescue SpecExit
      end
      begin
        select
        when body = metrics.receive
          body.should_not contain "cluster_received_bytes_total"
        when timeout(5.seconds)
          fail "runner was not elected leader"
        end
      ensure
        runner.shutdown(service)
      end
    end
  end

  # Client connections then wait for this node to serve, see ClientListeners
  it "stops forwarding before it serves" do
    with_datadir do |data_dir|
      config = LavinMQ::Config.new
      config.data_dir = data_dir
      config.clustering_etcd_endpoints = "localhost:12379"
      config.clustering_advertised_uri = "tcp://localhost:5687"
      config.clustering_port = 0
      etcd = LavinMQ::Etcd.new(config.clustering_etcd_endpoints)
      route = RecordingRoute.new
      runner = UnmonitoredRunner.new(config, etcd, LavinMQ::Clustering::EtcdCoordinator.new(etcd, config.clustering_etcd_prefix), route)
      client = LavinMQ::Clustering::Replication::Client.new(config, runner.id, "secret")
      runner.following_for_spec(client)
      served = Channel(Bool).new(1)
      service = SpecService.new { served.send route.held? }
      runner.bind
      spawn(name: "promoted runner") do
        runner.run(service)
      rescue SpecExit
      end
      begin
        select
        when told = served.receive
          told.should be_true
        when timeout(5.seconds)
          fail "runner was not elected leader"
        end
      ensure
        runner.shutdown(service)
      end
    end
  end

  # The lease watcher found no replicator to fence, so it must not confirm
  it "fences a replicator made after leadership was lost" do
    with_datadir do |data_dir|
      config = LavinMQ::Config.new
      config.data_dir = data_dir
      config.clustering_etcd_endpoints = "localhost:12379"
      config.clustering_advertised_uri = "tcp://localhost:5689"
      config.clustering_port = 0
      etcd = LavinMQ::Etcd.new(config.clustering_etcd_endpoints)
      runner = UnmonitoredRunner.new(config, etcd, LavinMQ::Clustering::EtcdCoordinator.new(etcd, config.clustering_etcd_prefix), no_route)
      lost = Channel(Nil).new
      lost.close
      fenced = false
      service = SpecService.new { |r| fenced = r.as(LavinMQ::Clustering::Replication::Server).fenced? }
      replicator = runner.start_serving_public(service, lost)
      fenced.should be_true
      replicator.close
    end
  end

  # So that the PROXY headers of the connections they forward are trusted
  it "accepts followers once the broker has started, before it serves clients" do
    with_datadir do |data_dir|
      config = LavinMQ::Config.new
      config.data_dir = data_dir
      config.clustering_etcd_endpoints = "localhost:12379"
      config.clustering_advertised_uri = "tcp://localhost:5688"
      config.clustering_bind = "127.0.0.1"
      config.clustering_port = free_port
      etcd = LavinMQ::Etcd.new(config.clustering_etcd_endpoints)
      runner = UnmonitoredRunner.new(config, etcd, LavinMQ::Clustering::EtcdCoordinator.new(etcd, config.clustering_etcd_prefix), no_route)
      authenticated = Channel(UInt8?).new(1)
      started = nil
      service = SpecService.new { |replicator| started = replicator }
      service.on_finish_startup = -> do
        password = started.as(LavinMQ::Clustering::Replication::Server).password
        socket = TCPSocket.new("127.0.0.1", config.clustering_port)
        socket.read_timeout = 5.seconds
        socket.write LavinMQ::Clustering::StartV2
        socket.write_byte password.bytesize.to_u8
        socket.write password.to_slice
        authenticated.send socket.read_byte
        socket.close
      end
      runner.bind
      spawn(name: "promoted runner") do
        runner.run(service)
      rescue SpecExit
      end
      begin
        select
        when response = authenticated.receive
          response.should eq 0u8
        when timeout(10.seconds)
          fail "runner was not elected leader, or didn't accept the follower"
        end
      ensure
        runner.shutdown(service)
      end
    end
  end

  it "does not reject its own URI while leadership is validating ISR" do
    with_datadir do |data_dir|
      config = LavinMQ::Config.new
      config.data_dir = data_dir
      config.clustering_advertised_uri = "tcp://localhost:5685"
      config.clustering_port = 0
      etcd = SelfLeaderEtcd.new(config.clustering_advertised_uri.not_nil!("advertised URI not set"))
      coordinator = LavinMQ::Clustering::EtcdCoordinator.new(etcd, config.clustering_etcd_prefix)
      runner = SelfLeaderRunner.new(config, etcd, coordinator, no_route)
      done = Channel(Exception?).new(1)
      elected = BoolChannel.new(false)

      spawn(name: "self leader follower monitor spec") do
        runner.follow_leader_public(elected)
        done.send nil
      rescue ex
        done.send ex
      end

      etcd.observed.receive
      elected.set(true)

      select
      when ex = done.receive
        ex.should be_nil
      when timeout(500.milliseconds)
        fail "follower monitor kept waiting after this node won the election"
      end
    end
  end

  # A short term can end before its monitor sees this node's own URI, the
  # next term has a monitor of its own
  it "doesn't follow from a follower monitor of a term that has ended" do
    with_datadir do |data_dir|
      config = LavinMQ::Config.new
      config.data_dir = data_dir
      own_uri = config.clustering_advertised_uri = "tcp://localhost:5688"
      config.clustering_port = 0
      etcd = ScriptedEtcd.new
      runner = SelfLeaderRunner.new(config, etcd, LavinMQ::Clustering::EtcdCoordinator.new(etcd, config.clustering_etcd_prefix), no_route)
      elected = BoolChannel.new(false)
      elected.set(true) # this node was elected in that term
      [own_uri, "tcp://127.0.0.1:1"].each do |leader|
        done = Channel(Exception?).new(1)
        spawn(name: "follower monitor of an ended term") do
          runner.follow_leader_public(elected)
          done.send nil
        rescue ex
          done.send ex
        end
        etcd.leaders.send leader
        select
        when ex = done.receive
          ex.should be_nil
        when timeout(5.seconds)
          fail "follower monitor of an ended term kept following"
        end
        runner.replication_client.should be_nil
      end
    end
  end

  describe "lease loss" do
    it "exits when its lease expires while following the leader" do
      with_leader_and_candidate("lease-follow", candidate_ttl: 3) do |_leader, candidate, etcd|
        # Like a keepalive that hit "etcdserver: no leader" on 2.10.x: the
        # lease is gone while the node follows as if nothing happened
        etcd.lease_revoke(candidate.id)
        exit_code(candidate, within: 5.seconds).should eq 3
      end
    end

    it "exits once when it steps down for not being in the ISR" do
      with_leader_and_candidate("lease-isr") do |leader, candidate, etcd|
        etcd.put("lavinmq/isr", leader.id.to_s(36))
        leader.shutdown(leader.service)
        exit_code(candidate, within: 5.seconds).should eq 3
        # Stepping down releases the lease, which the lease watcher mustn't
        # take for a lost lease
        exit_code(candidate, within: 1.second).should be_nil
        # The stopped leader lost its leadership, the candidate never led
        wait_for { leader.leader_lost_hook_ran? }
        candidate.leader_lost_hook_ran?.should be_false
      end
    end

    it "exits when the leader loses its lease while draining the broker" do
      with_leader_and_candidate("lease-drain") do |leader, _, etcd|
        leader.service.on_close = -> do
          etcd.lease_revoke(leader.id)
          exit_code(leader, within: 12.seconds).should eq 3
          nil
        end
        leader.shutdown(leader.service)
      end
    end

    it "does not exit when a follower is stopped" do
      with_leader_and_candidate("lease-stop") do |_leader, candidate, _etcd|
        candidate.shutdown(candidate.service)
        exit_code(candidate, within: 1.second).should be_nil
        candidate.leader_lost_hook_ran?.should be_false
      end
    end

    # It would stop serving and follow again once the startup stops
    it "exits when its lease expires while its startup hangs" do
      with_datadir do |data_dir|
        runner = ExitRecordingRunner.new(lease_spec_config(data_dir, 5690, ttl: 3), no_route)
        runner.demotion_timeout = 1.second
        started = Channel(Nil).new
        service = SpecService.new do
          started.send nil
          sleep # like a startup stuck in flush_isr
        end
        runner.bind
        spawn(name: "lease startup runner") do
          runner.run(service)
        end
        begin
          select
          when started.receive
          when timeout(5.seconds)
            fail "runner was not elected leader"
          end
          LavinMQ::Etcd.new("localhost:12379").lease_revoke(runner.id)
          exit_code(runner, within: 5.seconds).should eq 3
        ensure
          runner.shutdown(service) rescue nil
        end
      end
    end

    it "exits when its lease expires while it makes its replication server" do
      with_datadir do |data_dir|
        config = lease_spec_config(data_dir, 5691, ttl: 3)
        etcd = LavinMQ::Etcd.new(config.clustering_etcd_endpoints)
        coordinator = HangingPasswordCoordinator.new(etcd, config.clustering_etcd_prefix)
        runner = ExitRecordingRunner.new(config, etcd, coordinator, no_route)
        runner.demotion_timeout = 1.second
        service = SpecService.new { }
        runner.bind
        spawn(name: "hanging replicator runner") { runner.run(service) }
        begin
          select
          when coordinator.reading_password.receive?
          when timeout(5.seconds)
            fail "runner was not elected leader"
          end
          LavinMQ::Etcd.new("localhost:12379").lease_revoke(runner.id)
          exit_code(runner, within: 5.seconds).should eq 3
        ensure
          runner.shutdown(service) rescue nil
        end
      end
    end

    it "fences its replication as soon as its lease expires during its startup" do
      with_datadir do |data_dir|
        runner = ExitRecordingRunner.new(lease_spec_config(data_dir, 5692, ttl: 3), no_route)
        started = Channel(LavinMQ::Clustering::Replication::Server).new(1)
        proceed = Channel(Nil).new
        service = SpecService.new do |replicator|
          started.send replicator.as(LavinMQ::Clustering::Replication::Server)
          proceed.receive?
        end
        runner.bind
        spawn(name: "fenced startup runner") do
          runner.run(service)
        end
        begin
          replicator = select
          when r = started.receive
            r
          when timeout(5.seconds)
            fail "runner was not elected leader"
          end
          LavinMQ::Etcd.new("localhost:12379").lease_revoke(runner.id)
          wait_for { replicator.fenced? }
          expect_raises(LavinMQ::Clustering::Coordinator::StaleLeadership) { replicator.wait_for_followers }
        ensure
          proceed.close
          runner.shutdown(service) rescue nil
        end
      end
    end
  end

  # A replication client takes over checksums.sha1 when it's made
  it "makes no replication client in a term that ended while it waited for the secret" do
    with_datadir do |data_dir|
      config = LavinMQ::Config.new
      config.data_dir = data_dir
      config.clustering_advertised_uri = "tcp://localhost:5689"
      config.clustering_port = 0
      checksums = File.join(data_dir, "checksums.sha1")
      File.write(checksums, "#{Digest::SHA1.digest("a").hexstring} 1 *a\n")
      etcd = SecretlessEtcd.new
      runner = SelfLeaderRunner.new(config, etcd, LavinMQ::Clustering::EtcdCoordinator.new(etcd, config.clustering_etcd_prefix), no_route)
      elected = BoolChannel.new(false)
      done = Channel(Exception?).new(1)
      spawn(name: "follower monitor waiting for the secret") do
        runner.follow_leader_public(elected)
        done.send nil
      rescue ex
        done.send ex
      end
      etcd.leaders.send "tcp://127.0.0.1:1"
      etcd.watching.receive
      elected.set(true) # this node was elected meanwhile
      etcd.secret.send "secret"
      select
      when ex = done.receive
        ex.should be_nil
      when timeout(5.seconds)
        fail "follower monitor didn't return"
      end
      runner.replication_client.should be_nil
      File.read(checksums).should_not be_empty
    end
  end

  it "makes no replication client once stopped while it waited for the secret" do
    with_datadir do |data_dir|
      config = LavinMQ::Config.new
      config.data_dir = data_dir
      config.clustering_advertised_uri = "tcp://localhost:5689"
      config.clustering_port = 0
      etcd = SecretlessEtcd.new
      runner = SelfLeaderRunner.new(config, etcd, LavinMQ::Clustering::EtcdCoordinator.new(etcd, config.clustering_etcd_prefix), no_route)
      done = Channel(Exception?).new(1)
      spawn(name: "follower monitor waiting for the secret") do
        runner.follow_leader_public(BoolChannel.new(false))
        done.send nil
      rescue ex
        done.send ex
      end
      etcd.leaders.send "tcp://127.0.0.1:1"
      etcd.watching.receive
      runner.shutdown(SpecService.new { })
      etcd.secret.send "secret"
      select
      when ex = done.receive
        ex.should be_nil
      when timeout(5.seconds)
        fail "follower monitor didn't return"
      end
      runner.replication_client.should be_nil
    end
  end

  it "doesn't become leader if it's stopped before it starts" do
    with_datadir do |data_dir|
      config = lease_spec_config(data_dir, 5687)
      hook_ran = File.join(data_dir, "leader_elected")
      config.clustering_on_leader_elected = "touch #{hook_ran}"
      runner = LavinMQ::Clustering::EtcdRunner.new(config, no_route)
      LavinMQ::Etcd.new(config.clustering_etcd_endpoints).put("lavinmq/isr", (runner.id + 1).to_s(36))
      started = Channel(Nil).new
      service = SpecService.new { started.close }
      runner.bind
      runner.shutdown(service)

      returned = Channel(Nil).new
      spawn(name: "stopped runner") do
        runner.run(service)
        returned.close
      rescue SpecExit
      end

      select
      when returned.receive?
      when started.receive?
        fail "a stopped node became leader"
      when timeout(5.seconds)
        fail "EtcdRunner#run didn't return"
      end

      # The lease is released, so another node can win the election at once
      etcd = LavinMQ::Etcd.new(config.clustering_etcd_endpoints)
      lease = etcd.lease_grant(5)
      elected = Channel(Nil).new
      spawn { etcd.election_campaign("lavinmq/leader", "spec", lease.id); elected.close }
      select
      when elected.receive?
      when timeout(1.seconds)
        fail "the leader election wasn't released"
      end
      File.exists?(hook_ran).should be_false
    end
  end

  it "will release lease on shutdown", tags: "slow" do
    with_datadir do |data_dir|
      with_clustered_launcher_config(data_dir) do |config|
        launcher = LavinMQ::Launcher.new(config)

        election_done = Channel(Nil).new
        etcd = LavinMQ::Etcd.new(config.clustering_etcd_endpoints)
        spawn do
          etcd.elect_listen("lavinmq/leader") { election_done.close }
        rescue SpecExit
        end

        spawn do
          launcher.run
        rescue SpecExit
        end

        # Wait until our "launcher" is leader
        election_done.receive?

        # The spec gets a lease to use in an election campaign
        lease = etcd.lease_grant(5)
        begin
          # graceful stop...
          spawn { launcher.shutdown }

          # Let the spec campaign for leadership...
          elected = Channel(Nil).new
          spawn do
            etcd.election_campaign("lavinmq/leader", "spec", lease.id)
            elected.close
          end

          # ... and verify spec is elected
          select
          when elected.receive?
          when timeout(1.seconds)
            fail("election campaign did not finish in time, leadership not released on launcher stop?")
          end
        ensure
          lease.release
        end
      end
    end
  end

  it "creates the data dir and keeps its clustering id across restarts" do
    with_datadir do |data_dir|
      config = LavinMQ::Config.new
      config.data_dir = File.join(data_dir, "new")
      id = LavinMQ::Clustering::EtcdRunner.new(config, no_route).id
      File.read(File.join(config.data_dir, ".clustering_id")).should eq id.to_s(36)
      File.exists?(File.join(config.data_dir, ".clustering_id.tmp")).should be_false
      LavinMQ::Clustering::EtcdRunner.new(config, no_route).id.should eq id
    end
  end

  it "grants its lease with the configured TTL" do
    with_datadir do |data_dir|
      config = LavinMQ::Config.new
      config.data_dir = data_dir
      config.clustering_etcd_endpoints = "localhost:12379"
      config.clustering_advertised_uri = "tcp://localhost:5681"
      config.clustering_port = 0
      config.clustering_etcd_lease_ttl = 30
      runner = LavinMQ::Clustering::EtcdRunner.new(config, no_route)
      lease_id = File.read(File.join(data_dir, ".clustering_id")).to_i(36)

      elected = Channel(Nil).new
      etcd = LavinMQ::Etcd.new(config.clustering_etcd_endpoints)
      spawn do
        etcd.elect_listen("lavinmq/leader") { |value| elected.close if value.try &.starts_with?("#{config.clustering_advertised_uri}?") }
      rescue SpecExit
      end
      service = SpecService.new { }
      runner.bind
      spawn do
        runner.run(service)
      rescue SpecExit
      end
      begin
        select
        when elected.receive?
        when timeout(5.seconds)
          fail("runner was not elected leader")
        end
        etcd.lease_ttl(lease_id).should be > 10
      ensure
        runner.shutdown(service)
      end
    end
  end

  it "doesn't start once the builtin backend has taken the cluster over" do
    with_datadir do |data_dir|
      config = LavinMQ::Config.new
      config.data_dir = data_dir
      config.clustering_etcd_endpoints = "localhost:12379"
      config.clustering_advertised_uri = "tcp://localhost:5681"
      config.clustering_port = 0
      config.clustering_etcd_prefix = "migrated-#{Random::Secure.hex(4)}"
      LavinMQ::Etcd.new(config.clustering_etcd_endpoints).put("#{config.clustering_etcd_prefix}/isr", LavinMQ::Clustering::MIGRATED_ETCD_ISR)
      runner = LavinMQ::Clustering::EtcdRunner.new(config, no_route)
      service = SpecService.new { fail "led with the ISR from before the migration" }
      runner.bind
      expect_raises(SpecExit) { runner.run(service) }.code.should eq 1
    ensure
      runner.shutdown(service) if runner && service
    end
  end

  it "doesn't start with a data dir that has the builtin backend's log" do
    with_datadir do |data_dir|
      config = LavinMQ::Config.new
      config.data_dir = data_dir
      config.clustering_etcd_endpoints = "localhost:12379"
      config.clustering_advertised_uri = "tcp://localhost:5681"
      config.clustering_port = 0
      storage = LavinMQ::Clustering::Raft::Storage.new(data_dir)
      storage.save(storage.load_or_create.copy_with(term: 2i64, snapshot_index: 5i64, snapshot_term: 2i64, snapshot_isr: Set{1}))
      runner = LavinMQ::Clustering::EtcdRunner.new(config, no_route)
      service = SpecService.new { fail "led with a builtin backend log in the data dir" }
      runner.bind
      expect_raises(SpecExit) { runner.run(service) }.code.should eq 1
    ensure
      runner.shutdown(service) if runner && service
    end
  end

  it "starts with a data dir whose builtin backend state has no log yet" do
    with_datadir do |data_dir|
      config = LavinMQ::Config.new
      config.data_dir = data_dir
      config.clustering_etcd_endpoints = "localhost:12379"
      config.clustering_advertised_uri = "tcp://localhost:5681"
      config.clustering_port = 0
      LavinMQ::Clustering::Raft::Storage.new(data_dir).load_or_create
      runner = LavinMQ::Clustering::EtcdRunner.new(config, no_route)
      led = Channel(Nil).new
      service = SpecService.new { led.close }
      runner.bind
      spawn do
        runner.run(service)
      rescue SpecExit
      end
      begin
        select
        when led.receive?
        when timeout(5.seconds) then fail "didn't lead"
        end
      ensure
        runner.shutdown(service)
      end
    end
  end

  # The replication client shares checksums.sha1 with the replication server,
  # one that never listened has nothing to write to it
  it "keeps the replication checksums when stopped while waiting to be in sync" do
    with_datadir do |data_dir|
      with_clustered_launcher_config(data_dir) do |config|
        launcher = LavinMQ::Launcher.new(config)
        id = File.read(File.join(data_dir, ".clustering_id")).to_i(36)
        LavinMQ::Etcd.new(config.clustering_etcd_endpoints).put("lavinmq/isr", (id + 1).to_s(36))
        checksums_path = File.join(data_dir, "checksums.sha1")
        File.write(checksums_path, "#{Digest::SHA1.digest("a").hexstring} 1 *a\n")
        run_done = Channel(Nil).new
        spawn do
          launcher.run
          run_done.close
        rescue SpecExit
        end
        sleep 0.5.seconds # waiting to be in sync
        launcher.shutdown
        select
        when run_done.receive?
        when timeout(5.seconds)
          fail("Launcher#run didn't return after stop")
        end
        File.read(checksums_path).should_not be_empty
      end
    end
  end

  it "leaves the exit to the main fiber when stopping a leader", tags: "slow" do
    with_datadir do |data_dir|
      with_clustered_launcher_config(data_dir) do |config|
        launcher = LavinMQ::Launcher.new(config)
        begin
          run_done = Channel(Nil).new
          spawn do
            launcher.run
            run_done.close
          rescue SpecExit
          end
          # The metrics server is pointed at the leader at the end of startup
          wait_for { launcher.@service.@metrics_server.try { |metrics| metrics.@controller.@server.get } }

          # Exiting from the signal handler while #run still closed the replicator
          # closed the log backend under it, and the leader exited with code 1
          launcher.shutdown_for_spec

          select
          when run_done.receive?
          when timeout(1.second)
            fail("Launcher#run didn't return after shutdown")
          end
        ensure
          launcher.shutdown
        end
      end
    end
  end
end
