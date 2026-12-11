require "./spec_helper"
require "../src/lavinmq/launcher"

# Without listeners other than the lavinmqctl socket
private def standalone_config(data_dir) : LavinMQ::Config
  config = LavinMQ::Config.new
  config.data_dir = data_dir
  config.data_dir_lock = false
  config.amqp_port = config.amqps_port = config.http_port = config.https_port = -1
  config.mqtt_port = config.mqtts_port = config.metrics_http_port = -1
  config.unix_path = config.http_unix_path = config.mqtt_unix_path = ""
  config.control_unix_path = File.join(data_dir, "control.sock")
  config
end

# Test-only seam: run with the spec's runner instead of the configured one
class LavinMQ::Launcher
  def runner_for_spec=(@runner : LavinMQ::Runner)
    @service.runner = @runner
  end
end

class LavinMQ::BrokerService
  setter runner : LavinMQ::Runner
end

# Calls *on_write* at the broker's first replicated write, which loading a
# new data dir makes
private class FirstWriteServer < LavinMQ::Clustering::Replication::Server
  def initialize(config : LavinMQ::Config, @on_write : Proc(Nil))
    super(config, NullCoordinator.new, 1)
  end

  def replace_file(path : String)
    @on_write.try &.call
    @on_write = nil
    super
  end
end

# Starts *service* with *replicator*
private class ReplicatingService < LavinMQ::BrokerService
  def initialize(@service : LavinMQ::BrokerService, @replicator : LavinMQ::Clustering::Replication::Server?)
    super(*spec_service_args)
  end

  def start(replicator : LavinMQ::Clustering::Replication::Replicator?) : LavinMQ::ClientListeners::Brokers?
    @service.start(@replicator)
  end

  def finish_startup : Nil
    @service.finish_startup
  end

  def stop : Nil
    @service.stop
  end

  def close : Nil
    @service.close
  end
end

# Serves with *replicator*, as a clustering runner does
private class ReplicatingRunner < LavinMQ::StandaloneRunner
  def initialize(@replicator : LavinMQ::Clustering::Replication::Server? = nil)
    super(LavinMQ::ClientListeners.new(LavinMQ::Config.new))
  end

  def run(service : LavinMQ::BrokerService) : Nil
    super(ReplicatingService.new(service, @replicator))
  end

  def shutdown : Nil
    super
  ensure
    @replicator.try &.close
  end
end

# Stops the launcher just before starting to serve, as a shutdown can race
# with a clustering runner's election
private class StoppingRunner < ReplicatingRunner
  def initialize(@stop_launcher : Proc(Nil))
    super()
  end

  def run(service : LavinMQ::BrokerService) : Nil
    @stop_launcher.call
    super
  end
end

# Stops the launcher in a fiber of its own from the broker's startup, when
# the HTTP API asks for the raft cluster, and records whether that closed
# the broker under the startup
private class StoppingMidStartRunner < LavinMQ::StandaloneRunner
  getter closed_under_startup : Bool? = nil

  def initialize(@launcher : LavinMQ::Launcher)
    super(LavinMQ::ClientListeners.new(LavinMQ::Config.new))
  end

  def cluster_admin : LavinMQ::Clustering::ClusterAdmin?
    spawn(name: "launcher spec stop") { @launcher.stop }
    sleep 100.milliseconds
    @closed_under_startup = @launcher.@service.server.try &.closed?
    nil
  end
end

# Runs *launcher* until #run returns, when the process would exit
private def run_until_stopped(launcher : LavinMQ::Launcher) : Nil
  done = Channel(Nil).new
  spawn(name: "launcher spec") do
    launcher.run
  ensure
    done.close
  end
  select
  when done.receive?
  when timeout(10.seconds)
    fail "launcher didn't stop"
  end
end

# Returns from #run once a shutdown starts, as when its lease expires
# meanwhile, and takes a while to stop
private class EarlyReturnRunner < LavinMQ::Runner
  getter? stopped = false
  getter started = Channel(Nil).new
  @stopping = Channel(Nil).new
  @service : LavinMQ::BrokerService?

  def run(service : LavinMQ::BrokerService) : Nil
    @service = service
    service.start(nil)
    service.finish_startup
    @started.close
    @stopping.receive?
  end

  def shutdown : Nil
    @stopping.close
    @service.try &.close
    sleep 200.milliseconds
    @stopped = true
  end

  def cluster_admin : LavinMQ::Clustering::ClusterAdmin?
  end

  def cluster_status : String?
  end

  def write_metrics(writer) : Nil
  end
end

describe LavinMQ::Launcher do
  it "doesn't start serving once stopped" do
    with_datadir do |data_dir|
      config = standalone_config(data_dir)
      launcher = LavinMQ::Launcher.new(config)
      launcher.runner_for_spec = StoppingRunner.new(-> { launcher.stop })
      begin
        run_until_stopped(launcher)
        launcher.@service.server.should be_nil
      ensure
        launcher.@service.server.try &.close # before the data dir is removed
      end
    end
  end

  # It would fail what's still to come, e.g. loading definitions exits 1
  it "closes the broker once a startup that's running when stopped is done" do
    with_datadir do |data_dir|
      launcher = LavinMQ::Launcher.new(standalone_config(data_dir))
      runner = StoppingMidStartRunner.new(launcher)
      launcher.runner_for_spec = runner
      begin
        run_until_stopped(launcher)
        runner.closed_under_startup.should be_false
        launcher.@service.server.should_not(be_nil).closed?.should be_true
        File.exists?(File.join(data_dir, "control.sock")).should be_false
      ensure
        launcher.@service.server.try &.close # before the data dir is removed
      end
    end
  end

  it "closes the broker it was starting when stopped meanwhile" do
    with_datadir do |data_dir|
      config = standalone_config(data_dir)
      launcher = LavinMQ::Launcher.new(config)
      # A shutdown arrives in a fiber of its own while the broker loads
      stop_launcher = -> do
        spawn(name: "launcher spec stop") { launcher.stop }
        Fiber.yield
      end
      launcher.runner_for_spec = ReplicatingRunner.new(FirstWriteServer.new(config, stop_launcher))
      begin
        run_until_stopped(launcher)
        # The process exits once #run has returned, what's open then is never closed
        server = launcher.@service.server.should_not be_nil
        server.closed?.should be_true
      ensure
        launcher.@service.server.try &.close # before the data dir is removed
      end
    end
  end

  it "aborts startup when the AMQP listener can not bind, closing what it bound" do
    blocker = TCPServer.new("127.0.0.1", 0)
    with_datadir do |data_dir|
      launcher : LavinMQ::Launcher? = nil
      config = LavinMQ::Config.new
      config.data_dir = data_dir
      config.data_dir_lock = false
      config.amqp_bind = "127.0.0.1"
      config.amqp_port = blocker.local_address.port
      config.amqps_port = -1
      config.http_port = -1
      config.https_port = -1
      config.mqtt_port = -1
      config.mqtts_port = -1
      config.metrics_http_port = -1
      config.control_unix_path = File.join(data_dir, "control.sock")
      launcher = LavinMQ::Launcher.new(config)

      expect_raises(SpecExit, /Exiting with code 1/) do
        launcher.run
      end
      File.exists?(config.control_unix_path).should be_false
    ensure
      launcher.try &.stop
    end
  ensure
    blocker.try &.close
  end

  it "serves the API over the lavinmqctl socket, and removes it when stopped" do
    with_datadir do |data_dir|
      config = standalone_config(data_dir)
      launcher = LavinMQ::Launcher.new(config)
      done = Channel(Nil).new
      spawn(name: "launcher spec") do
        launcher.run
      ensure
        done.close
      end
      # A 503 until the broker serves
      wait_for do
        HTTP::Client.new(UNIXSocket.new(config.control_unix_path)).get("/api/whoami").status_code == 200
      rescue Socket::Error
        false
      end
      launcher.stop
      select
      when done.receive?
      when timeout(10.seconds)
        fail "launcher didn't stop"
      end
      File.exists?(config.control_unix_path).should be_false
    end
  end

  it "aborts when another process serves the lavinmqctl socket" do
    with_datadir do |data_dir|
      config = standalone_config(data_dir)
      other = UNIXServer.new(config.control_unix_path)
      launcher = LavinMQ::Launcher.new(config)
      expect_raises(SpecExit, /Exiting with code 1/) { launcher.run }
      File.exists?(config.control_unix_path).should be_true # left to the process serving it
    ensure
      other.try &.close
    end
  end

  it "returns from #run only once a shutdown that started has finished" do
    with_datadir do |data_dir|
      launcher = LavinMQ::Launcher.new(standalone_config(data_dir))
      runner = EarlyReturnRunner.new
      launcher.runner_for_spec = runner
      done = Channel(Nil).new
      spawn(name: "launcher run") do
        launcher.run
        done.close
      end
      runner.started.receive?
      spawn(name: "shutdown") { launcher.stop }
      select
      when done.receive?
      when timeout(5.seconds)
        fail "run didn't return"
      end
      runner.stopped?.should be_true
    end
  end

  it "exits when the data directory is locked by another process" do
    with_datadir do |data_dir|
      lock = LavinMQ::DataDirLock.new(data_dir)
      lock.acquire
      config = LavinMQ::Config.new
      config.data_dir = data_dir
      expect_raises(SpecExit, /Exiting with code 1/) do
        LavinMQ::Launcher.new(config)
      end
    ensure
      lock.try &.release
    end
  end

  # What Server.new opened before a replicated write failed couldn't be
  # closed when stopping to serve
  it "exits when it loses leadership while the broker loads" do
    with_datadir do |data_dir|
      config = standalone_config(data_dir)
      launcher = LavinMQ::Launcher.new(config)
      # As when leadership is lost while the broker loads
      stale = LavinMQ::Clustering::Replication::Server.new(config, StaleCoordinator.new, 1)
      launcher.runner_for_spec = ReplicatingRunner.new(stale)
      exited = Channel(Int32?).new(1)
      spawn(name: "launcher spec") do
        launcher.run
        exited.send nil
      rescue ex : SpecExit
        exited.send ex.code
      end
      select
      when code = exited.receive
        code.should eq 3
      when timeout(10.seconds)
        fail "launcher didn't exit"
      end
    ensure
      launcher.try &.stop
    end
  end
end

describe LavinMQ::DataDirLock do
  it "raises when the lock is already held" do
    with_datadir do |data_dir|
      first = LavinMQ::DataDirLock.new(data_dir)
      first.acquire
      expect_raises(LavinMQ::DataDirLock::Error, /Data directory locked by 'PID #{Process.pid}/) do
        LavinMQ::DataDirLock.new(data_dir).acquire
      end
      first.release
      second = LavinMQ::DataDirLock.new(data_dir)
      second.acquire
      second.release
    end
  end
end
