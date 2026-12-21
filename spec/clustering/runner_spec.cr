require "../spec_helper"
require "../../src/lavinmq/launcher"

private def clustering_config(data_dir : String) : LavinMQ::Config
  config = LavinMQ::Config.new
  config.data_dir = data_dir
  config.clustering = true
  config.clustering_bind = "127.0.0.1"
  config.clustering_port = unused_port
  config.clustering_advertised_uri = "tcp://127.0.0.1:#{config.clustering_port}"
  config.clustering_secret = "runner-spec"
  config
end

# A raft cluster of real launchers in this process, one per data dir, each
# voter needed for a quorum when there are two
private def raft_launcher_configs(dirs : Enumerable(String)) : Array(LavinMQ::Config)
  configs = dirs.map do |dir|
    config = clustering_config(dir)
    config.clustering_backend = LavinMQ::ClusteringBackend::Builtin
    config.clustering_election_timeout = 300
    config.clustering_heartbeat_interval = 50
    config.amqp_bind = config.http_bind = config.mqtt_bind = "127.0.0.1"
    config.amqp_port = config.mqtt_port = 0
    config.http_port = -1
    config.amqps_port = config.https_port = config.mqtts_port = -1
    config.unix_path = config.http_unix_path = config.mqtt_unix_path = ""
    config.control_unix_path = File.join(dir, "control.sock")
    config.metrics_http_bind = "127.0.0.1"
    config.metrics_http_port = unused_port
    config
  end.to_a
  configs
end

private def form_cluster(launchers)
  leader, follower = launchers.map { |l| l.@runner.as(LavinMQ::Clustering::RaftRunner) }
  leader.bootstrap_cluster(false).should be_nil
  wait_for { leader.raft_node.serving? }
  address = leader.raft_node.status.should_not(be_nil).address
  path = launchers[1].@config.control_unix_path
  wait_for { File.exists?(path) }
  client = HTTP::Client.new(UNIXSocket.new(path))
  response = client.post("/api/cluster/join?address=#{address}&timeout=10")
  response.status_code.should eq(204), response.body
  leader.raft_node.status.should_not(be_nil).membership.should_not(be_nil).voters.should contain follower.id
ensure
  client.try &.close
end

private def run_launcher(launcher : LavinMQ::Launcher, exited : Channel(Nil)) : Nil
  spawn(name: "raft launcher spec") do
    launcher.run
  rescue ex : SpecExit
    STDERR.puts "launcher exited with #{ex.code}"
  ensure
    exited.send nil
  end
end

private def stop_launchers(launchers, exited) : Nil
  launchers.reverse_each &.shutdown
  launchers.size.times do
    select
    when exited.receive
    when timeout(10.seconds) then break
    end
  end
end

private def metrics_of(config : LavinMQ::Config) : String
  HTTP::Client.get("http://127.0.0.1:#{config.metrics_http_port}/metrics").body
rescue
  ""
end

describe LavinMQ::Clustering::Runner do
  it "runs a single node raft cluster from the launcher", tags: "slow" do
    with_datadir do |data_dir|
      config = clustering_config(data_dir)
      config.clustering_backend = LavinMQ::ClusteringBackend::Builtin
      config.clustering_election_timeout = 300
      config.clustering_heartbeat_interval = 50
      config.amqp_bind = "127.0.0.1"
      config.amqp_port = unused_port
      config.amqps_port = config.https_port = config.mqtts_port = -1
      config.http_port = config.mqtt_port = 0
      config.metrics_http_port = -1
      config.unix_path = config.http_unix_path = config.mqtt_unix_path = ""
      config.control_unix_path = File.join(data_dir, "control.sock")
      launcher = LavinMQ::Launcher.new(config)
      stopped = Channel(Nil).new
      spawn(name: "raft launcher spec") do
        launcher.run
      rescue SpecExit
      ensure
        stopped.close
      end
      wait_for { File.exists?(config.control_unix_path) }
      client = HTTP::Client.new(UNIXSocket.new(config.control_unix_path))
      client.post("/api/cluster/bootstrap").status_code.should eq 204
      client.post("/api/cluster/bootstrap").status_code.should eq 409
      client.close
      # The port is bound from the start, it serves AMQP once this node leads
      wait_for(10.seconds) do
        AMQP::Client.new(host: "127.0.0.1", port: config.amqp_port).connect.close
        true
      rescue AMQP::Client::Error | IO::Error
        false
      end
      File.exists?(File.join(data_dir, ".raft_state")).should be_true
      launcher.shutdown
      await stopped, "launcher didn't stop"
    end
  end

  it "follows a leader while the launcher holds the data dir lock", tags: "slow" do
    with_datadir do |leader_dir|
      with_datadir do |follower_dir|
        configs = raft_launcher_configs({leader_dir, follower_dir})
        configs.each &.data_dir_lock = true
        launchers = configs.map { |c| LavinMQ::Launcher.new(c) }
        exited = Channel(Nil).new(2)
        launchers.each { |l| run_launcher(l, exited) }
        form_cluster(launchers)
        # The replication client would wait forever for the lock its own
        # launcher holds, and never report
        wait_for(10.seconds) do
          body = metrics_of(configs[1])
          body.includes?("lavinmq_cluster_received_bytes_total") && body.includes?("lavinmq_clustering_peer_connected")
        end
      ensure
        # Before the data dirs are removed, closing writes to them
        stop_launchers(launchers, exited) if launchers && exited
      end
    end
  end
end
