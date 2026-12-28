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

private class SelfLeaderRunner < LavinMQ::Clustering::EtcdRunner
  def follow_leader_public(service : LavinMQ::BrokerService = SpecService.new { })
    handle_follow_errors { follow_leader_changes(service) }
  end

  def elect_for_spec : Nil
    @election_won.set(true)
  end
end

# No follower monitor
private class UnmonitoredRunner < LavinMQ::Clustering::EtcdRunner
  def start_serving_public(service : LavinMQ::BrokerService, lost : Channel(Nil))
    start_serving(service, lost)
  end

  private def follow_leader_changes(service)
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

# Blocks ISR writes once *hang* is set, as when etcd accepts requests but doesn't answer
private class HangingCoordinator < LavinMQ::Clustering::EtcdCoordinator
  property? hang = false
  getter hanging = Channel(Nil).new(1)
  getter answer = Channel(Nil).new

  def update_isr(synced_node_ids : Set(Int32)) : Nil
    if hang?
      @hanging.send nil
      @answer.receive?
    end
    super
  end
end

# Accepts a lease revoke but doesn't answer it until *answer* is closed
private class HangingRevokeEtcd < LavinMQ::Etcd
  getter answer = Channel(Nil).new

  def lease_revoke(id) : Nil
    @answer.receive?
    super
  end
end

# Drops the winner from the ISR as it wins the election
private class DroppedFromISRCoordinator < LavinMQ::Clustering::EtcdCoordinator
  def campaign(uri, id) : Nil
    super
    @etcd.put("lavinmq/isr", (id + 1).to_s(36))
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

private def lease_spec_config(data_dir : String, port : Int32, ttl = 10) : LavinMQ::Config
  config = LavinMQ::Config.new
  config.data_dir = data_dir
  config.clustering_etcd_endpoints = SpecEtcd.endpoint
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
      leader = ExitRecordingRunner.new(lease_spec_config(leader_dir, 5686))
      candidate = ExitRecordingRunner.new(lease_spec_config(candidate_dir, 5687, ttl: candidate_ttl))
      begin
        etcd = LavinMQ::Etcd.new(SpecEtcd.endpoint)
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
  config.clustering_etcd_endpoints = SpecEtcd.endpoint
  config.clustering_advertised_uri = "tcp://localhost:5681"
  config.clustering_port = 0
  config.amqp_port = -1
  config.mqtt_port = -1
  config.http_port = -1
  config.metrics_http_port = 0
  config.control_unix_path = File.join(data_dir, "control.sock")
  yield config
end

describe LavinMQ::Clustering::EtcdRunner, tags: "etcd" do
  add_etcd_around_each

  it "will failover", tags: "slow" do
    port1 = unused_port
    port2 = unused_port
    config1 = LavinMQ::Config.new
    config1.data_dir = File.join(LavinMQ::Config.instance.data_dir, "failover1")
    config1.clustering_etcd_endpoints = SpecEtcd.endpoint
    config1.clustering_advertised_uri = "tcp://localhost:#{port1}"
    config1.clustering_port = port1
    config1.amqp_port = config1.mqtt_port = config1.http_port = 0
    runner1 = LavinMQ::Clustering::EtcdRunner.new(config1)

    config2 = LavinMQ::Config.new
    config2.data_dir = File.join(LavinMQ::Config.instance.data_dir, "failover2")
    config2.clustering_etcd_endpoints = SpecEtcd.endpoint
    config2.clustering_advertised_uri = "tcp://localhost:#{port2}"
    config2.clustering_port = port2
    config2.amqp_port = config2.mqtt_port = config2.http_port = 0
    runner2 = LavinMQ::Clustering::EtcdRunner.new(config2)

    listen = Channel(String?).new
    spawn(name: "etcd elect leader spec") do
      etcd = LavinMQ::Etcd.new(SpecEtcd.endpoint)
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
    config1.data_dir = File.join(LavinMQ::Config.instance.data_dir, "isr-stepdown1")
    config1.clustering_etcd_endpoints = SpecEtcd.endpoint
    config1.clustering_advertised_uri = "tcp://localhost:5683"
    config1.clustering_port = 0
    config1.amqp_port = config1.mqtt_port = config1.http_port = 0
    runner1 = LavinMQ::Clustering::EtcdRunner.new(config1)

    config2 = LavinMQ::Config.new
    config2.data_dir = File.join(LavinMQ::Config.instance.data_dir, "isr-stepdown2")
    config2.clustering_etcd_endpoints = SpecEtcd.endpoint
    config2.clustering_advertised_uri = "tcp://localhost:5684"
    config2.clustering_port = 0
    config2.amqp_port = config2.mqtt_port = config2.http_port = 0
    runner2 = LavinMQ::Clustering::EtcdRunner.new(config2)

    etcd = LavinMQ::Etcd.new(SpecEtcd.endpoint)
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
    await(stepped_down, "out-of-ISR election winner did not step down", 10.seconds).should eq 3
    served2.should be_false
  ensure
    (runner2.shutdown(service2) if runner2 && service2) rescue nil # closes the replication client, its lease is gone
  end

  it "fences replication and exits when its lease expires while leading" do
    with_datadir do |data_dir|
      runner = ExitRecordingRunner.new(lease_spec_config(data_dir, 5686, ttl: 3))
      served = Channel(LavinMQ::Clustering::Replication::Server).new(1)
      service = SpecService.new { |replicator| served.send replicator.as(LavinMQ::Clustering::Replication::Server) }
      runner.bind
      spawn(name: "lease expiry runner") { runner.run(service) }
      begin
        replicator = await(served, "wasn't elected", 10.seconds).should_not be_nil
        LavinMQ::Etcd.new(SpecEtcd.endpoint).lease_revoke(runner.id)
        receive_within(runner.exit_codes, 5.seconds).should eq 3
        replicator.fenced?.should be_true
        wait_for { runner.leader_lost_hook_ran? }
      ensure
        runner.shutdown(service) rescue nil
      end
    end
  end

  it "exits when its lease expires while etcd doesn't answer an ISR update" do
    with_datadir do |data_dir|
      config = lease_spec_config(data_dir, 5686, ttl: 3)
      etcd = LavinMQ::Etcd.new(config.clustering_etcd_endpoints)
      coordinator = HangingCoordinator.new(etcd, config.clustering_etcd_prefix)
      runner = ExitRecordingRunner.new(config, etcd, coordinator)
      served = Channel(LavinMQ::Clustering::Replication::Server).new(1)
      service = SpecService.new { |replicator| served.send replicator.as(LavinMQ::Clustering::Replication::Server) }
      runner.bind
      spawn(name: "hanging etcd runner") { runner.run(service) }
      begin
        replicator = await(served, "wasn't elected", 10.seconds).should_not be_nil
        coordinator.hang = true
        spawn(name: "hanging ISR update") { replicator.flush_isr rescue nil }
        await(coordinator.hanging, "the ISR wasn't updated")
        LavinMQ::Etcd.new(SpecEtcd.endpoint).lease_revoke(runner.id)
        receive_within(runner.exit_codes, 5.seconds).should eq 3
        replicator.fenced?.should be_true
        wait_for { runner.leader_lost_hook_ran? }
      ensure
        coordinator.hang = false
        coordinator.answer.close
        runner.shutdown(service) rescue nil
      end
    end
  end

  it "runs the leader_lost hook when it stops while leading" do
    with_datadir do |data_dir|
      runner = ExitRecordingRunner.new(lease_spec_config(data_dir, 5686))
      served = Channel(LavinMQ::Clustering::Replication::Server).new(1)
      service = SpecService.new { |replicator| served.send replicator.as(LavinMQ::Clustering::Replication::Server) }
      runner.bind
      spawn(name: "stopping leader runner") { runner.run(service) }
      begin
        await(served, "wasn't elected", 10.seconds).should_not be_nil
        runner.shutdown(service)
        wait_for { runner.leader_lost_hook_ran? }
        receive_within(runner.exit_codes, 100.milliseconds).should be_nil
      ensure
        runner.shutdown(service) rescue nil
      end
    end
  end

  it "exits when its replication is fenced while its lease lives" do
    with_datadir do |data_dir|
      config = lease_spec_config(data_dir, 5698)
      etcd = LavinMQ::Etcd.new(config.clustering_etcd_endpoints)
      coordinator = StaleOnDemandCoordinator.new(etcd, config.clustering_etcd_prefix)
      runner = ExitRecordingRunner.new(config, etcd, coordinator)
      served = Channel(LavinMQ::Clustering::Replication::Server).new(1)
      service = SpecService.new { |replicator| served.send replicator.as(LavinMQ::Clustering::Replication::Server) }
      runner.bind
      spawn(name: "fenced runner") { runner.run(service) }
      begin
        replicator = await(served, "wasn't elected", 10.seconds).should_not be_nil
        coordinator.stale = true
        expect_raises(LavinMQ::Clustering::Coordinator::StaleLeadership) { replicator.flush_isr }
        receive_within(runner.exit_codes, 5.seconds).should eq 3
        wait_for { runner.leader_lost_hook_ran? }
      ensure
        runner.shutdown(service) rescue nil
      end
    end
  end

  it "exits when its replication is fenced and etcd doesn't answer the lease release" do
    with_datadir do |data_dir|
      config = lease_spec_config(data_dir, 5698, ttl: 30)
      etcd = HangingRevokeEtcd.new(config.clustering_etcd_endpoints)
      coordinator = StaleOnDemandCoordinator.new(etcd, config.clustering_etcd_prefix)
      runner = ExitRecordingRunner.new(config, etcd, coordinator)
      served = Channel(LavinMQ::Clustering::Replication::Server).new(1)
      service = SpecService.new { |replicator| served.send replicator.as(LavinMQ::Clustering::Replication::Server) }
      runner.bind
      spawn(name: "unreleased lease runner") { runner.run(service) }
      begin
        replicator = await(served, "wasn't elected", 10.seconds).should_not be_nil
        coordinator.stale = true
        expect_raises(LavinMQ::Clustering::Coordinator::StaleLeadership) { replicator.flush_isr }
        receive_within(runner.exit_codes, 5.seconds).should eq 3
      ensure
        etcd.answer.close
        runner.shutdown(service) rescue nil
      end
    end
  end

  # Followers read it once they see a leader, and a watch for it started
  # after the leader wrote it would wait forever
  it "writes the clustering secret before it campaigns" do
    with_datadir do |data_dir|
      etcd = LavinMQ::Etcd.new(SpecEtcd.endpoint)
      # Another node leads, so this one's campaign blocks
      leader_lease = etcd.lease_grant(ttl: 10)
      etcd.election_campaign("lavinmq/leader", "tcp://localhost:5699", leader_lease.id)
      config = lease_spec_config(data_dir, 5697)
      runner = UnmonitoredRunner.new(config, etcd, LavinMQ::Clustering::EtcdCoordinator.new(etcd, config.clustering_etcd_prefix))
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

  # The lease watcher found no replicator to fence, so it must not confirm
  it "fences a replicator made after leadership was lost" do
    with_datadir do |data_dir|
      config = lease_spec_config(data_dir, 5689)
      etcd = LavinMQ::Etcd.new(config.clustering_etcd_endpoints)
      runner = UnmonitoredRunner.new(config, etcd, LavinMQ::Clustering::EtcdCoordinator.new(etcd, config.clustering_etcd_prefix))
      lost = Channel(Nil).new
      lost.close
      fenced = false
      service = SpecService.new { |r| fenced = r.as(LavinMQ::Clustering::Replication::Server).fenced? }
      replicator = runner.start_serving_public(service, lost)
      fenced.should be_true
      replicator.close
    end
  end

  it "does not reject its own URI while leadership is validating ISR" do
    with_datadir do |data_dir|
      config = lease_spec_config(data_dir, 5685)
      etcd = SelfLeaderEtcd.new(config.clustering_advertised_uri.not_nil!("advertised URI not set"))
      coordinator = LavinMQ::Clustering::EtcdCoordinator.new(etcd, config.clustering_etcd_prefix)
      runner = SelfLeaderRunner.new(config, etcd, coordinator)
      done = Channel(Exception?).new(1)

      spawn(name: "self leader follower monitor spec") do
        runner.follow_leader_public
        done.send nil
      rescue ex
        done.send ex
      end

      etcd.observed.receive
      runner.elect_for_spec

      await(done, "follower monitor kept waiting after this node won the election", 500.milliseconds).should be_nil
    end
  end

  describe "lease loss" do
    it "exits when its lease expires while following the leader" do
      with_leader_and_candidate("lease-follow", candidate_ttl: 3) do |_leader, candidate, etcd|
        # Like a keepalive that hit "etcdserver: no leader" on 2.10.x: the
        # lease is gone while the node follows as if nothing happened
        etcd.lease_revoke(candidate.id)
        receive_within(candidate.exit_codes, 5.seconds).should eq 3
      end
    end

    it "exits once when it steps down for not being in the ISR" do
      with_leader_and_candidate("lease-isr") do |leader, candidate, etcd|
        etcd.put("lavinmq/isr", leader.id.to_s(36))
        leader.shutdown(leader.service)
        receive_within(candidate.exit_codes, 5.seconds).should eq 3
        # Stepping down releases the lease, which the lease watcher mustn't
        # take for a lost lease
        receive_within(candidate.exit_codes, 1.second).should be_nil
        candidate.leader_lost_hook_ran?.should be_false
      end
    end

    it "exits when it steps down for not being in the ISR and etcd doesn't answer the lease release" do
      with_datadir do |data_dir|
        config = lease_spec_config(data_dir, 5699, ttl: 30)
        etcd = HangingRevokeEtcd.new(config.clustering_etcd_endpoints)
        coordinator = DroppedFromISRCoordinator.new(etcd, config.clustering_etcd_prefix)
        runner = ExitRecordingRunner.new(config, etcd, coordinator)
        runner.bind
        spawn(name: "unreleased lease winner") { runner.run(runner.service) }
        begin
          receive_within(runner.exit_codes, 5.seconds).should eq 3
        ensure
          etcd.answer.close
          runner.shutdown(runner.service) rescue nil
        end
      end
    end

    it "does not exit when a follower is stopped" do
      with_leader_and_candidate("lease-stop") do |_leader, candidate, _etcd|
        candidate.shutdown(candidate.service)
        receive_within(candidate.exit_codes, 1.second).should be_nil
        candidate.leader_lost_hook_ran?.should be_false
      end
    end

    it "fences replication and exits as soon as its lease expires during startup" do
      with_datadir do |data_dir|
        runner = ExitRecordingRunner.new(lease_spec_config(data_dir, 5692, ttl: 3))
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
          replicator = await(started, "runner was not elected leader").should_not be_nil
          LavinMQ::Etcd.new(SpecEtcd.endpoint).lease_revoke(runner.id)
          receive_within(runner.exit_codes, 5.seconds).should eq 3
          replicator.fenced?.should be_true
          expect_raises(LavinMQ::Clustering::Coordinator::StaleLeadership) { replicator.wait_for_followers }
        ensure
          proceed.close
          runner.shutdown(service) rescue nil
        end
      end
    end
  end

  it "doesn't become leader if it's stopped before it starts" do
    with_datadir do |data_dir|
      config = lease_spec_config(data_dir, 5687)
      hook_ran = File.join(data_dir, "leader_elected")
      config.clustering_on_leader_elected = "touch #{hook_ran}"
      runner = LavinMQ::Clustering::EtcdRunner.new(config)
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
      await elected, "the leader election wasn't released", 1.seconds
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
          await elected, "election campaign did not finish in time, leadership not released on launcher stop?", 1.seconds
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
      id = LavinMQ::Clustering::EtcdRunner.new(config).id
      File.read(File.join(config.data_dir, ".clustering_id")).should eq id.to_s(36)
      File.exists?(File.join(config.data_dir, ".clustering_id.tmp")).should be_false
      LavinMQ::Clustering::EtcdRunner.new(config).id.should eq id
    end
  end

  it "grants its lease with the configured TTL" do
    with_datadir do |data_dir|
      config = lease_spec_config(data_dir, 5681)
      config.clustering_etcd_lease_ttl = 30
      runner = LavinMQ::Clustering::EtcdRunner.new(config)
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
        await elected, "runner was not elected leader"
        etcd.lease_ttl(lease_id).should be > 10
      ensure
        runner.shutdown(service)
      end
    end
  end

  it "doesn't start when .raft_state exists in the data dir" do
    with_datadir do |data_dir|
      config = lease_spec_config(data_dir, 5681)
      File.touch(File.join(data_dir, ".raft_state"))
      runner = LavinMQ::Clustering::EtcdRunner.new(config)
      service = SpecService.new { fail "led with a builtin backend state file in the data dir" }
      runner.bind
      expect_raises(SpecExit) { runner.run(service) }.code.should eq 1
    ensure
      runner.shutdown(service) if runner && service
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

          await run_done, "Launcher#run didn't return after shutdown", 1.second
        ensure
          launcher.shutdown
        end
      end
    end
  end
end
