require "log/spec"
require "./spec_helper"
require "./support/openssl_keylog"
require "../src/lavinmq/config"
require "../src/lavinmq/launcher"
require "../src/stdlib/openssl_on_server_name"

# Test-only seam: drive the real SIGHUP reload path without raising the signal.
# A reopened method can call the private `reload_server` because it's in the class.
class LavinMQ::Launcher
  def reload!
    reload_server
  end

  # Starting the service creates the server, but also binds listeners
  def server=(server : LavinMQ::Server)
    @service.server = server
  end
end

class LavinMQ::BrokerService
  setter server : LavinMQ::Server?
end

# Returns the path of a 0600 password file, delete it when done.
private def clustering_password_file(secret = "secret") : String
  path = File.tempfile("clustering_password", &.print(secret)).path
  File.chmod(path, 0o600)
  path
end

# Counts the data dir syncs a reload does, see Config#sync_data_dir_after_enabled
# Kept on the class, as #reload rebuilds the config from a fresh instance
class LavinMQ::Config
  class_getter spec_data_dir_syncs = Atomic(Int32).new(0)

  private def sync_data_dir : Nil
    previous_def
    @@spec_data_dir_syncs.add(1)
  end
end

private def fiber_count
  count = 0
  Fiber.each { count += 1 }
  count
end

describe LavinMQ::Config do
  describe "clustering advertised addresses" do
    it "advertises the hostname when bound to all interfaces" do
      {"::", "0.0.0.0"}.each do |bind|
        config = LavinMQ::Config.new
        config.clustering_bind = bind
        config.clustering_advertised_uri_or_default.should eq "tcp://#{System.hostname}:5679"
        config.clustering_advertised_address.should eq "#{System.hostname}:5679"
      end
    end

    it "brackets an IPv6 bind address" do
      config = LavinMQ::Config.new
      config.clustering_bind = "fd00::5"
      config.clustering_advertised_uri_or_default.should eq "tcp://[fd00::5]:5679"
      config.clustering_advertised_address.should eq "[fd00::5]:5679"
    end
  end

  it "should remember the config file path" do
    config_file = File.tempfile do |file|
      file.print <<-CONFIG
        [main]
        log_level = fatal
        data_dir = /tmp/lavinmq-spec
        [mgmt]
        [amqp]
        CONFIG
    end
    config = LavinMQ::Config.new
    argv = ["-c", config_file.path]
    config.parse(argv)
    config.config_file.should eq config_file.path
    config.data_dir.should eq "/tmp/lavinmq-spec"
    config.log_level.to_s.should eq "Fatal"
  end

  it "defaults the control socket path to /tmp/lavinmqctl.sock" do
    LavinMQ::Config.new.control_unix_path.should eq "/tmp/lavinmqctl.sock"
  end

  it "should prioritize CLI arguments over other arguments" do
    config_file = File.tempfile do |file|
      file.print <<-CONFIG
        [main]
        log_level = fatal
        data_dir = /tmp/lavinmq-ini
        CONFIG
    end
    ENV["LAVINMQ_DATADIR"] = "/tmp/lavinmq-env"
    config = LavinMQ::Config.new
    argv = ["-c", config_file.path, "-D", "/tmp/lavinmq-cli"]
    config.parse(argv)
    config.data_dir.should eq "/tmp/lavinmq-cli"
  ensure
    ENV.delete("LAVINMQ_DATADIR")
  end

  it "should prioritize ENV arguments over INI arguments" do
    config_file = File.tempfile do |file|
      file.print <<-CONFIG
        [main]
        data_dir = /tmp/lavinmq-ini
        CONFIG
    end
    ENV["LAVINMQ_DATADIR"] = "/tmp/lavinmq-env"
    config = LavinMQ::Config.new
    argv = ["-c", config_file.path]
    config.parse(argv)
    config.data_dir.should eq "/tmp/lavinmq-env"
  ensure
    ENV.delete("LAVINMQ_DATADIR")
  end

  it "should reload config with new log level" do
    config_file = File.tempfile("lavinmq-config", ".ini")
    begin
      File.write(config_file.path, <<-CONFIG
        [main]
        log_level = info
        CONFIG
      )
      config = LavinMQ::Config.new
      argv = ["-c", config_file.path]
      config.parse(argv)
      config.log_level.should eq ::Log::Severity::Info

      # Update config file with new log level
      File.write(config_file.path, <<-CONFIG
        [main]
        log_level = debug
        CONFIG
      )
      config.reload
      config.log_level.should eq ::Log::Severity::Debug
    ensure
      File.delete(config_file.path) if File.exists?(config_file.path)
      # Reset log level to default for other specs
      Log.setup(:fatal)
    end
  end

  it "closes the previous log backend on reload" do
    config_file = File.tempfile("lavinmq-config", ".ini")
    log_file = File.tempfile("lavinmq-reload", ".log")
    begin
      File.write(config_file.path, <<-CONFIG
        [main]
        log_level = fatal
        log_file = #{log_file.path}
        CONFIG
      )
      config = LavinMQ::Config.new
      config.parse(["-c", config_file.path])
      fibers_before = fiber_count
      3.times { config.reload }
      # <= since fibers left by other specs may exit meanwhile
      wait_for { fiber_count <= fibers_before }
    ensure
      File.delete(config_file.path) if File.exists?(config_file.path)
      log_file.delete
      Log.setup(:fatal)
    end
  end

  it "Can parse all INI arguments" do
    password_file = clustering_password_file("ini-secret")
    config_file = File.tempfile do |file|
      file.print <<-CONFIG
          [main]
          data_dir = /tmp/lavinmq-test
          log_level = debug
          log_file = /tmp/lavinmq-test.log
          stats_interval = 10000
          stats_log_size = 240
          set_timestamp = true
          socket_buffer_size = 32768
          tcp_nodelay = false
          segment_size = 16777216
          sync = false
          syncfs_threshold = 8
          tcp_keepalive = 120:20:5
          tcp_recv_buffer_size = 65536
          tcp_send_buffer_size = 65536
          tcp_send_timeout = 30
          memory_pressure_gc_max_pause = 10
          memory_pressure_gc_min_reclaim = 134217728
          log_exchange = true
          free_disk_min = 1073741824
          free_disk_warn = 5368709120
          max_deleted_definitions = 16384
          consumer_timeout = 3600
          consumer_timeout_loop_interval = 120
          auth_backends = oauth,local
          default_consumer_prefetch = 1000
          default_password_hash = +pHuxkR9fCyrrwXjOD4BP4XbzO3l8LJr8YkThMgJ0yVHFRE+
          default_user = admin
          default_user_only_loopback = false
          data_dir_lock = false
          tls_cert = /etc/lavinmq/cert.pem
          tls_ciphers = ECDHE-RSA-AES256-GCM-SHA384
          tls_ciphersuites = TLS_AES_128_GCM_SHA256
          tls_prefer_server_ciphers = true
          tls_key = /etc/lavinmq/key.pem
          tls_min_version = 1.3
          tls_keylog_file = /tmp/keylog.txt
          metrics_http_bind = 0.0.0.0
          metrics_http_port = 9090
          control_unix_path = /tmp/lavinmqctl-ini.sock

          [amqp]
          bind = 0.0.0.0
          port = 5673
          tls_port = 5674
          unix_path = /tmp/lavinmq.sock
          tcp_proxy_protocol = 1
          proxy_protocol_trusted_sources = 10.0.0.1
          heartbeat = 600
          frame_max = 262144
          channel_max = 4096
          max_message_size = 268435456
          amqp_systemd_socket_name = custom-amqp.socket

          [mqtt]
          bind = 0.0.0.0
          port = 1884
          tls_port = 8884
          unix_path = /tmp/mqtt.sock
          permission_check_enabled = true
          max_packet_size = 536870910
          max_inflight_messages = 100
          default_vhost = /mqtt
          client_id_validation = username

          [mgmt]
          bind = 0.0.0.0
          port = 15673
          tls_port = 15674
          unix_path = /tmp/mgmt.sock
          http_systemd_socket_name = custom-http.socket

          [experimental]
          yield_each_received_bytes = 262144
          yield_each_delivered_bytes = 2097152

          [clustering]
          enabled = true
          bind = 0.0.0.0
          port = 5680
          backend = builtin
          etcd_endpoints = localhost:2380,localhost:2381
          etcd_prefix = test-lavinmq
          election_timeout = 2000
          heartbeat_interval = 400
          password_file = #{password_file}
          etcd_lease_ttl = 30
          max_unsynced_actions = 16384
          advertised_uri = lavinmq://localhost:5680
          on_leader_elected = echo "Leader elected"
          on_leader_lost = echo "Leader lost"
        CONFIG
    end
    config = LavinMQ::Config.new
    argv = ["-c", config_file.path]
    config.parse(argv)

    # Main section
    config.data_dir.should eq "/tmp/lavinmq-test"
    config.log_level.should eq ::Log::Severity::Debug
    config.log_file.should eq "/tmp/lavinmq-test.log"
    config.stats_interval.should eq 10000
    config.stats_log_size.should eq 240
    config.set_timestamp?.should be_true
    config.socket_buffer_size.should eq 32768
    config.tcp_nodelay?.should be_false
    config.segment_size.should eq 16777216
    config.sync?.should be_false
    config.syncfs_threshold.should eq 8
    config.tcp_keepalive.should eq({120, 20, 5})
    config.tcp_recv_buffer_size.should eq 65536
    config.tcp_send_buffer_size.should eq 65536
    config.tcp_send_timeout.should eq 30
    config.memory_pressure_gc_max_pause.should eq 10
    config.memory_pressure_gc_min_reclaim.should eq 134217728
    config.log_exchange?.should be_true
    config.free_disk_min.should eq 1073741824
    config.free_disk_warn.should eq 5368709120
    config.max_deleted_definitions.should eq 16384
    config.consumer_timeout.should eq 3600
    config.consumer_timeout_loop_interval.should eq 120
    config.auth_backends.should eq ["oauth", "local"]
    config.default_consumer_prefetch.should eq 1000
    config.default_user.should eq "admin"
    config.default_user_only_loopback?.should be_false
    config.data_dir_lock?.should be_false
    config.tls_cert_path.should eq "/etc/lavinmq/cert.pem"
    config.tls_ciphers.should eq "ECDHE-RSA-AES256-GCM-SHA384"
    config.tls_ciphersuites.should eq "TLS_AES_128_GCM_SHA256"
    config.tls_prefer_server_ciphers?.should be_true
    config.tls_key_path.should eq "/etc/lavinmq/key.pem"
    config.tls_min_version.should eq "1.3"
    config.tls_keylog_file.should eq "/tmp/keylog.txt"
    config.metrics_http_bind.should eq "0.0.0.0"
    config.metrics_http_port.should eq 9090
    config.control_unix_path.should eq "/tmp/lavinmqctl-ini.sock"

    # AMQP section
    config.amqp_bind.should eq "0.0.0.0"
    config.amqp_port.should eq 5673
    config.amqps_port.should eq 5674
    config.unix_path.should eq "/tmp/lavinmq.sock"
    config.tcp_proxy_protocol?.should be_true
    config.proxy_protocol_trusted_sources[0].matches?("10.0.0.1").should be_true
    config.heartbeat.should eq 600
    config.frame_max.should eq 262144
    config.channel_max.should eq 4096
    config.max_message_size.should eq 268435456
    config.amqp_systemd_socket_name.should eq "custom-amqp.socket"

    # MQTT section
    config.mqtt_bind.should eq "0.0.0.0"
    config.mqtt_port.should eq 1884
    config.mqtts_port.should eq 8884
    config.mqtt_unix_path.should eq "/tmp/mqtt.sock"
    config.mqtt_permission_check_enabled?.should be_true
    config.mqtt_max_packet_size.should eq 536870910
    config.max_inflight_messages.should eq 100
    config.default_mqtt_vhost.should eq "/mqtt"
    config.mqtt_client_id_validation.should eq LavinMQ::MQTT::ClientIdValidation::Username

    # MGMT section
    config.http_bind.should eq "0.0.0.0"
    config.http_port.should eq 15673
    config.https_port.should eq 15674
    config.http_unix_path.should eq "/tmp/mgmt.sock"
    config.http_systemd_socket_name.should eq "custom-http.socket"

    # Experimental section
    config.yield_each_received_bytes.should eq 262144
    config.yield_each_delivered_bytes.should eq 2097152

    # Clustering section
    config.clustering?.should be_true
    config.clustering_bind.should eq "0.0.0.0"
    config.clustering_port.should eq 5680
    config.clustering_backend.should eq LavinMQ::ClusteringBackend::Builtin
    config.clustering_etcd_endpoints.should eq "localhost:2380,localhost:2381"
    config.clustering_etcd_prefix.should eq "test-lavinmq"
    config.clustering_advertised_address.should eq "localhost:5680"
    config.clustering_election_timeout.should eq 2000
    config.clustering_heartbeat_interval.should eq 400
    config.clustering_secret.should eq "ini-secret"
    config.clustering_etcd_lease_ttl.should eq 30
    config.clustering_advertised_uri.should eq "lavinmq://localhost:5680"
    config.clustering_on_leader_elected.should eq "echo \"Leader elected\""
    config.clustering_on_leader_lost.should eq "echo \"Leader lost\""
  ensure
    File.delete?(password_file) if password_file
    # Reset log level to default for other specs
    Log.setup(:fatal)
  end

  it "can parse all CLI argumetns" do
    password_file = clustering_password_file
    config = LavinMQ::Config.new
    argv = [
      "-D", "/tmp/lavinmq-cli",
      "-l", "warn",
      "-b", "192.168.1.1",
      "-p", "5673",
      "--amqp-bind=10.0.0.1",
      "--amqp-unix-path=/tmp/amqp.sock",
      "--amqps-port=5675",
      "--http-bind=172.16.0.1",
      "--http-port=15673",
      "--http-unix-path=/tmp/http.sock",
      "--control-unix-path=/tmp/lavinmqctl-cli.sock",
      "--mqtt-bind=10.0.0.2",
      "--mqtt-port=1884",
      "--mqtts-port=8884",
      "--mqtt-unix-path=/tmp/mqtt.sock",
      "--https-port=15675",
      "--cert=/etc/ssl/cert.pem",
      "--ciphers=ECDHE-RSA-AES256-GCM-SHA384",
      "--ciphersuites=TLS_AES_128_GCM_SHA256",
      "--tls-prefer-server-ciphers=true",
      "--key=/etc/ssl/key.pem",
      "--tls-min-version=1.3",
      "--metrics-http-bind=0.0.0.0",
      "--metrics-http-port=9091",
      "--clustering-on-leader-elected=echo leader",
      "--clustering-on-leader-lost=echo lost",
      "--default-consumer-prefetch=500",
      "--default-user=cliuser",
      "--default-user-only-loopback=false",
      "--no-data-dir-lock",
      "--no-sync",
      "--clustering",
      "--raise-gc-warn",
      "--clustering-advertised-uri=lavinmq://test:5679",
      "--clustering-bind=0.0.0.0",
      "--clustering-backend=builtin",
      "--clustering-etcd-endpoints=etcd1:2379,etcd2:2379",
      "--clustering-etcd-prefix=cli-prefix",
      "--clustering-election-timeout=3000",
      "--clustering-heartbeat-interval=300",
      "--clustering-etcd-lease-ttl=20",
      "--clustering-max-unsynced-actions=4096",
      "--clustering-port=5680",
      "--clustering-password-file=#{password_file}",
    ]
    config.parse(argv)

    config.data_dir.should eq "/tmp/lavinmq-cli"
    config.log_level.should eq ::Log::Severity::Warn
    config.bind.should eq "192.168.1.1"
    config.amqp_port.should eq 5673
    config.amqp_bind.should eq "10.0.0.1"
    config.unix_path.should eq "/tmp/amqp.sock"
    config.amqps_port.should eq 5675
    config.http_bind.should eq "172.16.0.1"
    config.http_port.should eq 15673
    config.http_unix_path.should eq "/tmp/http.sock"
    config.control_unix_path.should eq "/tmp/lavinmqctl-cli.sock"
    config.mqtt_bind.should eq "10.0.0.2"
    config.mqtt_port.should eq 1884
    config.mqtts_port.should eq 8884
    config.mqtt_unix_path.should eq "/tmp/mqtt.sock"
    config.https_port.should eq 15675
    config.tls_cert_path.should eq "/etc/ssl/cert.pem"
    config.tls_ciphers.should eq "ECDHE-RSA-AES256-GCM-SHA384"
    config.tls_ciphersuites.should eq "TLS_AES_128_GCM_SHA256"
    config.tls_prefer_server_ciphers?.should be_true
    config.tls_key_path.should eq "/etc/ssl/key.pem"
    config.tls_min_version.should eq "1.3"
    config.metrics_http_bind.should eq "0.0.0.0"
    config.metrics_http_port.should eq 9091
    config.clustering_on_leader_elected.should eq "echo leader"
    config.clustering_on_leader_lost.should eq "echo lost"
    config.default_consumer_prefetch.should eq 500
    config.default_user.should eq "cliuser"
    config.default_user_only_loopback?.should be_false
    config.data_dir_lock?.should be_false
    config.sync?.should be_false
    config.clustering?.should be_true
    config.raise_gc_warn?.should be_true
    config.clustering_advertised_uri.should eq "lavinmq://test:5679"
    config.clustering_bind.should eq "0.0.0.0"
    config.clustering_backend.should eq LavinMQ::ClusteringBackend::Builtin
    config.clustering_etcd_endpoints.should eq "etcd1:2379,etcd2:2379"
    config.clustering_etcd_prefix.should eq "cli-prefix"
    config.clustering_advertised_address.should eq "test:5679"
    config.clustering_election_timeout.should eq 3000
    config.clustering_heartbeat_interval.should eq 300
    config.clustering_etcd_lease_ttl.should eq 20
    config.clustering_port.should eq 5680
    config.clustering_password_file.should eq password_file
  ensure
    File.delete?(password_file) if password_file
  end

  describe "clustering validation" do
    it "reads the password from password_file" do
      with_datadir do |dir|
        path = File.join(dir, "clustering_password")
        File.write(path, "file-secret\n")
        File.chmod(path, 0o600)
        config = LavinMQ::Config.new(IO::Memory.new)
        config.parse(["--clustering", "--clustering-backend=builtin", "--clustering-bind=0.0.0.0",
                      "--clustering-advertised-uri=tcp://a:5679", "--clustering-password=file-overrides-this",
                      "--clustering-password-file=#{path}"])
        config.clustering_secret.should eq "file-secret"
      end
    end

    it "requires a clustering password" do
      config = LavinMQ::Config.new
      expect_raises(LavinMQ::Config::Error, /password_file/) do
        config.parse(["--clustering", "--clustering-backend=builtin", "--clustering-advertised-uri=tcp://a:5679"])
      end
    end

    it "warns about an election_timeout outside 500 ms to 30 s" do
      {"200" => /below 500 ms/, "60000" => /above 30 s/, "1500" => nil}.each do |timeout, warning|
        io = IO::Memory.new
        config = LavinMQ::Config.new(io)
        config.parse(["--clustering", "--clustering-backend=builtin", "--clustering-advertised-uri=tcp://a:5679",
                      "--clustering-password=secret", "--clustering-heartbeat-interval=50",
                      "--clustering-election-timeout=#{timeout}"])
        if warning
          io.to_s.should match warning
        else
          io.to_s.should_not contain "election_timeout"
        end
      end
    end

    it "rejects malformed cluster ports and unbracketed IPv6 addresses" do
      {"node1:", "node1:abc", "node1:65536", "[::1]:", "::1", "fe80::1:5679"}.each do |address|
        LavinMQ::Config.cluster_address_error(address).should_not be_nil
      end
    end

    it "says a cluster address has no scheme rather than calling it IPv6" do
      LavinMQ::Config.cluster_address_error("tcp://node1:5679").should eq "must be host:port, without a scheme"
    end

    it "defaults to the etcd backend" do
      config = LavinMQ::Config.new
      config.parse(["--clustering"])
      config.clustering_backend.should eq LavinMQ::ClusteringBackend::Etcd
      config.clustering_etcd_endpoints.should eq "localhost:2379"
      config.clustering_etcd_prefix.should eq "lavinmq"
    end
  end

  it "can parse -d/--debug flag for verbose logging" do
    config = LavinMQ::Config.new
    config.parse(["-d"])
    config.log_level.should eq ::Log::Severity::Debug

    config2 = LavinMQ::Config.new
    config2.parse(["--debug"])
    config2.log_level.should eq ::Log::Severity::Debug
  end

  it "can parse all ENV arguments" do
    ENV["LAVINMQ_CONFIGURATION_DIRECTORY"] = "/etc/custom"
    ENV["LAVINMQ_DATADIR"] = "/tmp/lavinmq-env"
    ENV["LAVINMQ_AMQP_PORT"] = "5674"
    ENV["LAVINMQ_AMQP_BIND"] = "10.1.1.1"
    ENV["LAVINMQ_AMQPS_PORT"] = "5676"
    ENV["LAVINMQ_HTTP_BIND"] = "10.2.2.2"
    ENV["LAVINMQ_HTTP_PORT"] = "15674"
    ENV["LAVINMQ_HTTPS_PORT"] = "15676"
    ENV["LAVINMQ_TLS_CERT_PATH"] = "/etc/certs/env-cert.pem"
    ENV["LAVINMQ_TLS_CIPHERS"] = "ENV-CIPHER-SUITE"
    ENV["LAVINMQ_TLS_CIPHERSUITES"] = "TLS_AES_128_GCM_SHA256"
    ENV["LAVINMQ_TLS_PREFER_SERVER_CIPHERS"] = "true"
    ENV["LAVINMQ_TLS_KEY_PATH"] = "/etc/certs/env-key.pem"
    ENV["LAVINMQ_TLS_MIN_VERSION"] = "1.2"
    ENV["LAVINMQ_DEFAULT_CONSUMER_PREFETCH"] = "2000"
    ENV["LAVINMQ_DEFAULT_USER"] = "envuser"
    ENV["LAVINMQ_CLUSTERING"] = "true"
    ENV["LAVINMQ_CLUSTERING_ADVERTISED_URI"] = "lavinmq://env:5679"
    ENV["LAVINMQ_CLUSTERING_BIND"] = "10.3.3.3"
    ENV["LAVINMQ_CLUSTERING_BACKEND"] = "builtin"
    ENV["LAVINMQ_CLUSTERING_ETCD_ENDPOINTS"] = "env-etcd:2379"
    ENV["LAVINMQ_CLUSTERING_ETCD_PREFIX"] = "env-prefix"
    ENV["LAVINMQ_CLUSTERING_PASSWORD_FILE"] = password_file = clustering_password_file("env-secret")
    ENV["LAVINMQ_CLUSTERING_ETCD_LEASE_TTL"] = "15"
    ENV["LAVINMQ_CLUSTERING_MAX_UNSYNCED_ACTIONS"] = "2048"
    ENV["LAVINMQ_CLUSTERING_PORT"] = "5681"
    ENV["LAVINMQ_SYNC"] = "false"
    ENV["LAVINMQ_CONTROL_UNIX_PATH"] = "/tmp/lavinmqctl-env.sock"
    config = LavinMQ::Config.new
    config.parse([] of String)

    config.data_dir.should eq "/tmp/lavinmq-env"
    config.amqp_port.should eq 5674
    config.amqp_bind.should eq "10.1.1.1"
    config.amqps_port.should eq 5676
    config.http_bind.should eq "10.2.2.2"
    config.http_port.should eq 15674
    config.https_port.should eq 15676
    config.tls_cert_path.should eq "/etc/certs/env-cert.pem"
    config.tls_ciphers.should eq "ENV-CIPHER-SUITE"
    config.tls_ciphersuites.should eq "TLS_AES_128_GCM_SHA256"
    config.tls_prefer_server_ciphers?.should be_true
    config.tls_key_path.should eq "/etc/certs/env-key.pem"
    config.tls_min_version.should eq "1.2"
    config.default_consumer_prefetch.should eq 2000
    config.default_user.should eq "envuser"
    config.clustering?.should be_true
    config.clustering_advertised_uri.should eq "lavinmq://env:5679"
    config.clustering_bind.should eq "10.3.3.3"
    config.clustering_backend.should eq LavinMQ::ClusteringBackend::Builtin
    config.clustering_etcd_endpoints.should eq "env-etcd:2379"
    config.clustering_etcd_prefix.should eq "env-prefix"
    config.clustering_secret.should eq "env-secret"
    config.clustering_etcd_lease_ttl.should eq 15
    config.clustering_port.should eq 5681
    config.control_unix_path.should eq "/tmp/lavinmqctl-env.sock"
  ensure
    ENV.delete("LAVINMQ_CONFIGURATION_DIRECTORY")
    ENV.delete("LAVINMQ_DATADIR")
    ENV.delete("LAVINMQ_AMQP_PORT")
    ENV.delete("LAVINMQ_AMQP_BIND")
    ENV.delete("LAVINMQ_AMQPS_PORT")
    ENV.delete("LAVINMQ_HTTP_BIND")
    ENV.delete("LAVINMQ_HTTP_PORT")
    ENV.delete("LAVINMQ_HTTPS_PORT")
    ENV.delete("LAVINMQ_TLS_CERT_PATH")
    ENV.delete("LAVINMQ_TLS_CIPHERS")
    ENV.delete("LAVINMQ_TLS_CIPHERSUITES")
    ENV.delete("LAVINMQ_TLS_PREFER_SERVER_CIPHERS")
    ENV.delete("LAVINMQ_TLS_KEY_PATH")
    ENV.delete("LAVINMQ_TLS_MIN_VERSION")
    ENV.delete("LAVINMQ_DEFAULT_CONSUMER_PREFETCH")
    ENV.delete("LAVINMQ_DEFAULT_USER")
    ENV.delete("LAVINMQ_CLUSTERING")
    ENV.delete("LAVINMQ_CLUSTERING_ADVERTISED_URI")
    ENV.delete("LAVINMQ_CLUSTERING_BIND")
    ENV.delete("LAVINMQ_CLUSTERING_BACKEND")
    ENV.delete("LAVINMQ_CLUSTERING_ETCD_ENDPOINTS")
    ENV.delete("LAVINMQ_CLUSTERING_ETCD_PREFIX")
    ENV.delete("LAVINMQ_CLUSTERING_PASSWORD_FILE")
    File.delete?(password_file) if password_file
    ENV.delete("LAVINMQ_CLUSTERING_ETCD_LEASE_TTL")
    ENV.delete("LAVINMQ_CLUSTERING_MAX_UNSYNCED_ACTIONS")
    ENV.delete("LAVINMQ_CLUSTERING_PORT")
    ENV.delete("LAVINMQ_SYNC")
    ENV.delete("LAVINMQ_CONTROL_UNIX_PATH")
  end

  it "uses systemd STATE_DIRECTORY as default for data_dir" do
    ENV["STATE_DIRECTORY"] = "/var/lib/custom-state"
    config = LavinMQ::Config.new
    config.parse([] of String)
    config.data_dir.should eq "/var/lib/custom-state"
  ensure
    ENV.delete("STATE_DIRECTORY")
  end

  it "STATE_DIRECTORY takes precedence over INI data_dir" do
    config_file = File.tempfile do |file|
      file.print <<-CONFIG
        [main]
        data_dir = /tmp/lavinmq-ini
        CONFIG
    end
    begin
      ENV["STATE_DIRECTORY"] = "/var/lib/custom-state"
      config = LavinMQ::Config.new
      config.parse(["-c", config_file.path])
      config.data_dir.should eq "/var/lib/custom-state"
    ensure
      ENV.delete("STATE_DIRECTORY")
    end
  end

  it "LAVINMQ_DATADIR takes precedence over STATE_DIRECTORY" do
    ENV["STATE_DIRECTORY"] = "/var/lib/custom-state"
    ENV["LAVINMQ_DATADIR"] = "/var/lib/lavinmq-explicit"
    config = LavinMQ::Config.new
    config.parse([] of String)
    config.data_dir.should eq "/var/lib/lavinmq-explicit"
  ensure
    ENV.delete("STATE_DIRECTORY")
    ENV.delete("LAVINMQ_DATADIR")
  end

  it "uses systemd CONFIGURATION_DIRECTORY for config file lookup" do
    config_dir = File.tempname("lavinmq-conf")
    Dir.mkdir_p(config_dir)
    File.write(File.join(config_dir, "lavinmq.ini"), "[main]\nlog_level = fatal\n")
    begin
      ENV["CONFIGURATION_DIRECTORY"] = config_dir
      config = LavinMQ::Config.new
      config.parse([] of String)
      config.config_file.should eq File.join(config_dir, "lavinmq.ini")
    ensure
      ENV.delete("CONFIGURATION_DIRECTORY")
      FileUtils.rm_rf(config_dir)
    end
  end

  it "LAVINMQ_CONFIGURATION_DIRECTORY takes precedence over CONFIGURATION_DIRECTORY" do
    config_dir = File.tempname("lavinmq-conf")
    Dir.mkdir_p(config_dir)
    File.write(File.join(config_dir, "lavinmq.ini"), "[main]\nlog_level = fatal\n")
    systemd_dir = File.tempname("lavinmq-systemd")
    Dir.mkdir_p(systemd_dir)
    File.write(File.join(systemd_dir, "lavinmq.ini"), "[main]\nlog_level = fatal\n")
    begin
      ENV["CONFIGURATION_DIRECTORY"] = systemd_dir
      ENV["LAVINMQ_CONFIGURATION_DIRECTORY"] = config_dir
      config = LavinMQ::Config.new
      config.parse([] of String)
      # config_file should NOT point to the systemd_dir
      config.config_file.should_not contain systemd_dir
    ensure
      ENV.delete("CONFIGURATION_DIRECTORY")
      ENV.delete("LAVINMQ_CONFIGURATION_DIRECTORY")
      FileUtils.rm_rf(config_dir)
      FileUtils.rm_rf(systemd_dir)
    end
  end

  it "accepts deprecated [http] section as alias for [mgmt]" do
    config_file = File.tempfile do |file|
      file.print <<-CONFIG
        [main]
        data_dir = /tmp/lavinmq-spec
        [http]
        port = 15699
        CONFIG
    end
    io = IO::Memory.new
    config = LavinMQ::Config.new(io)
    argv = ["-c", config_file.path]
    config.parse(argv)
    config.http_port.should eq 15699
    io.to_s.should match(/\[http\] is deprecated/)
  end

  it "does not parse config before printing version information" do
    config_dir = File.tempname("lavinmq-conf")
    Dir.mkdir_p(config_dir)
    File.write(File.join(config_dir, "lavinmq.ini"), <<-CONFIG
      [http]
      port = 15699
      CONFIG
    )
    io = IO::Memory.new
    config = LavinMQ::Config.new(io)
    begin
      ENV["LAVINMQ_CONFIGURATION_DIRECTORY"] = config_dir
      ex = expect_raises(SpecExit) { config.parse(["--version"]) }
      ex.code.should eq 0
      io.to_s.should be_empty
    ensure
      ENV.delete("LAVINMQ_CONFIGURATION_DIRECTORY")
      FileUtils.rm_rf(config_dir)
    end
  end

  it "will not parse ini sections that do not exist" do
    config_file = File.tempfile do |file|
      file.print <<-CONFIG
        [invalid_section]
        some_option = value
        CONFIG
    end
    config = LavinMQ::Config.new
    argv = ["-c", config_file.path]
    expect_raises(Exception) { config.parse(argv) }
  end

  it "will not raise error when parseing ini option that does not exist in section" do
    config_file = File.tempfile do |file|
      file.print <<-CONFIG
        [main]
        invalid_option = value
        CONFIG
    end
    config = LavinMQ::Config.new(IO::Memory.new)
    argv = ["-c", config_file.path]
    config.parse(argv)
  end

  it "will not parse cli sections that do not exist" do
    # CLI parser raises an error for invalid options
    config = LavinMQ::Config.new
    argv = ["--nonexistent-flag=value"]
    expect_raises(OptionParser::InvalidOption) { config.parse(argv) }
  end

  it "parses pidfile from config" do
    config_file = File.tempfile do |file|
      file.print <<-CONFIG
        [main]
        log_level = fatal
        data_dir = /tmp/lavinmq-spec
        pidfile = /tmp/lavinmq.pid
        CONFIG
    end
    config = LavinMQ::Config.new
    argv = ["-c", config_file.path]
    config.parse(argv)
    config.pidfile.should eq "/tmp/lavinmq.pid"
  end

  it "should set amqp, http and mqtt bind with -b flag" do
    config = LavinMQ::Config.new
    argv = ["-b", "0.0.0.0"]
    config.parse(argv)
    config.amqp_bind.should eq "0.0.0.0"
    config.http_bind.should eq "0.0.0.0"
    config.mqtt_bind.should eq "0.0.0.0"
  end

  describe "stats_interval" do
    it "accepts sub-second values" do
      config_file = File.tempfile do |file|
        file.print <<-CONFIG
          [main]
          stats_interval = 500
          CONFIG
      end
      config = LavinMQ::Config.new
      config.parse(["-c", config_file.path])
      config.stats_interval.should eq 500
    end

    it "rejects non-positive values" do
      [0, -5000].each do |ms|
        config_file = File.tempfile do |file|
          file.print <<-CONFIG
            [main]
            stats_interval = #{ms}
            CONFIG
        end
        config = LavinMQ::Config.new
        expect_raises(LavinMQ::Config::Error, /stats_interval/) do
          config.parse(["-c", config_file.path])
        end
      end
    end
  end

  describe "tcp_send_timeout" do
    it "defaults to 15 seconds" do
      LavinMQ::Config.new.tcp_send_timeout.should eq 15
    end

    it "rejects zero" do
      config_file = File.tempfile do |file|
        file.print <<-CONFIG
          [main]
          tcp_send_timeout = 0
          CONFIG
      end
      config = LavinMQ::Config.new
      expect_raises(LavinMQ::Config::Error, /tcp_send_timeout/) do
        config.parse(["-c", config_file.path])
      end
    end
  end

  describe "memory_pressure_gc_min_reclaim" do
    it "rejects a negative size" do
      config_file = File.tempfile do |file|
        file.print <<-CONFIG
          [main]
          memory_pressure_gc_min_reclaim = -1
          CONFIG
      end
      config = LavinMQ::Config.new
      expect_raises(LavinMQ::Config::Error, /memory_pressure_gc_min_reclaim/) do
        config.parse(["-c", config_file.path])
      end
    end
  end

  describe "memory_pressure_gc_max_pause" do
    {-1, 101}.each do |value|
      it "rejects #{value}" do
        config_file = File.tempfile do |file|
          file.print <<-CONFIG
            [main]
            memory_pressure_gc_max_pause = #{value}
            CONFIG
        end
        config = LavinMQ::Config.new
        expect_raises(LavinMQ::Config::Error, /memory_pressure_gc_max_pause/) do
          config.parse(["-c", config_file.path])
        end
      end
    end
  end

  describe "auth_backends" do
    it "rejects an unsupported backend" do
      config_file = File.tempfile do |file|
        file.print <<-CONFIG
          [main]
          auth_backends = local,ldap
          CONFIG
      end
      config = LavinMQ::Config.new
      expect_raises(LavinMQ::Config::Error, /auth_backends.*ldap/) do
        config.parse(["-c", config_file.path])
      end
    end
  end

  describe "max_inflight_messages" do
    it "rejects zero" do
      config_file = File.tempfile do |file|
        file.print <<-CONFIG
          [mqtt]
          max_inflight_messages = 0
          CONFIG
      end
      config = LavinMQ::Config.new
      expect_raises(LavinMQ::Config::Error, /max_inflight_messages/) do
        config.parse(["-c", config_file.path])
      end
    end
  end

  describe "clustering_etcd_lease_ttl" do
    it "defaults to 10 seconds" do
      LavinMQ::Config.new.clustering_etcd_lease_ttl.should eq 10
    end

    it "rejects non-positive values" do
      [0, -1].each do |ttl|
        config_file = File.tempfile do |file|
          file.print <<-CONFIG
            [clustering]
            etcd_lease_ttl = #{ttl}
            CONFIG
        end
        config = LavinMQ::Config.new
        expect_raises(LavinMQ::Config::Error, /etcd_lease_ttl/) do
          config.parse(["-c", config_file.path])
        end
      end
    end
  end

  describe "stats_log_size" do
    it "rejects non-positive values" do
      [0, -10].each do |n|
        config_file = File.tempfile do |file|
          file.print <<-CONFIG
            [main]
            stats_log_size = #{n}
            CONFIG
        end
        begin
          config = LavinMQ::Config.new
          expect_raises(LavinMQ::Config::Error, /stats_log_size/) do
            config.parse(["-c", config_file.path])
          end
        ensure
          File.delete?(config_file.path)
        end
      end
    end
  end

  describe "reload" do
    it "syncs the data dir once when sync is enabled again" do
      config_file = File.tempfile("lavinmq-config", ".ini")
      data_dir = File.tempname("lavinmq-data")
      Dir.mkdir_p(data_dir)
      begin
        File.write(config_file.path, "[main]\ndata_dir = #{data_dir}\nsync = false\n")
        config = LavinMQ::Config.new
        config.parse(["-c", config_file.path])
        config.sync?.should be_false
        syncs_before = LavinMQ::Config.spec_data_dir_syncs.get

        config.reload # still disabled
        File.write(config_file.path, "[main]\ndata_dir = #{data_dir}\nsync = true\n")
        config.reload
        config.sync?.should be_true
        LavinMQ::Config.spec_data_dir_syncs.get.should eq syncs_before + 1 # before the reload returns
        config.reload                                                      # already enabled
        LavinMQ::Config.spec_data_dir_syncs.get.should eq syncs_before + 1
      ensure
        File.delete?(config_file.path)
        FileUtils.rm_rf(data_dir)
        Log.setup(:fatal)
      end
    end

    it "keeps the running config when the new config has an invalid value" do
      config_file = File.tempfile("lavinmq-config", ".ini")
      begin
        File.write(config_file.path, "[main]\nstats_interval = 5000\n")
        config = LavinMQ::Config.new
        config.parse(["-c", config_file.path])
        config.stats_interval.should eq 5000

        File.write(config_file.path, "[main]\nstats_interval = 0\n")
        expect_raises(LavinMQ::Config::Error, /stats_interval/) { config.reload }
        config.stats_interval.should eq 5000 # unchanged
      ensure
        File.delete?(config_file.path)
        Log.setup(:fatal)
      end
    end

    it "keeps the running config when the new config has an unknown section" do
      config_file = File.tempfile("lavinmq-config", ".ini")
      begin
        File.write(config_file.path, "[main]\nlog_level = warn\n")
        config = LavinMQ::Config.new
        config.parse(["-c", config_file.path])
        config.log_level.should eq ::Log::Severity::Warn

        File.write(config_file.path, "[bogus]\nfoo = bar\n")
        expect_raises(LavinMQ::Config::Error, /Unknown configuration section/) { config.reload }
        config.log_level.should eq ::Log::Severity::Warn # unchanged
      ensure
        File.delete?(config_file.path)
        Log.setup(:fatal)
      end
    end

    it "keeps the running config when the new config has an unwritable log_file" do
      config_file = File.tempfile("lavinmq-config", ".ini")
      begin
        File.write(config_file.path, "[main]\nlog_level = warn\n")
        config = LavinMQ::Config.new
        config.parse(["-c", config_file.path])
        config.log_level.should eq ::Log::Severity::Warn

        # The parent directory does not exist, so opening the log file fails.
        File.write(config_file.path, "[main]\nlog_level = error\nlog_file = /nonexistent/lavinmq.log\n")
        expect_raises(LavinMQ::Config::Error, /log_file/) { config.reload }
        config.log_level.should eq ::Log::Severity::Warn # unchanged, not half-applied
      ensure
        File.delete?(config_file.path)
        Log.setup(:fatal)
      end
    end

    it "does not half-apply a config when a later value is invalid" do
      config_file = File.tempfile("lavinmq-config", ".ini")
      begin
        File.write(config_file.path, "[main]\nstats_log_size = 120\n")
        config = LavinMQ::Config.new
        config.parse(["-c", config_file.path])
        config.stats_log_size.should eq 120

        # stats_log_size is valid, segment_size is not an integer and raises
        File.write(config_file.path, "[main]\nstats_log_size = 999\nsegment_size = notanumber\n")
        expect_raises(LavinMQ::Config::Error) { config.reload }
        config.stats_log_size.should eq 120 # the valid value was not applied either
      ensure
        File.delete?(config_file.path)
        Log.setup(:fatal)
      end
    end

    it "resets settings removed from the config file to their defaults" do
      config_file = File.tempfile("lavinmq-config", ".ini")
      begin
        File.write(config_file.path, "[main]\nstats_interval = 1000\n[oauth]\naudience = other-api\n")
        config = LavinMQ::Config.new
        config.parse(["-c", config_file.path])
        config.stats_interval.should eq 1000
        config.oauth_audience.should eq "other-api"

        File.write(config_file.path, "[main]\n")
        config.reload
        defaults = LavinMQ::Config.new
        config.stats_interval.should eq defaults.stats_interval
        config.oauth_audience.should be_nil
      ensure
        File.delete?(config_file.path)
        Log.setup(:fatal)
      end
    end

    it "keeps startup-only settings that the config file changes or removes" do
      config_file = File.tempfile("lavinmq-config", ".ini")
      begin
        File.write(config_file.path, "[amqp]\nport = 5673\n[clustering]\netcd_prefix = prod-a\n")
        config = LavinMQ::Config.new
        config.parse(["-c", config_file.path])
        Log.capture("lmq", :warn) do |logs|
          config.reload
          logs.empty
        end

        File.write(config_file.path, "[amqp]\n[clustering]\netcd_prefix = prod-b\n")
        Log.capture("lmq", :warn) do |logs|
          config.reload
          logs.check(:warn, "A restart is required to change 'port' in section [amqp]")
          logs.check(:warn, "A restart is required to change 'etcd_prefix' in section [clustering]")
        end
        config.amqp_port.should eq 5673
        config.clustering_etcd_prefix.should eq "prod-a"
      ensure
        File.delete?(config_file.path)
        Log.setup(:fatal)
      end
    end

    it "keeps command line values over the config file" do
      config_file = File.tempfile("lavinmq-config", ".ini")
      begin
        File.write(config_file.path, "[main]\ndefault_consumer_prefetch = 10\n")
        config = LavinMQ::Config.new
        config.parse(["-c", config_file.path, "--default-consumer-prefetch=20"])
        config.default_consumer_prefetch.should eq 20

        File.write(config_file.path, "[main]\ndefault_consumer_prefetch = 30\n")
        config.reload
        config.default_consumer_prefetch.should eq 20
      ensure
        File.delete?(config_file.path)
        Log.setup(:fatal)
      end
    end

    it "keeps environment values over the config file" do
      config_file = File.tempfile("lavinmq-config", ".ini")
      begin
        ENV["LAVINMQ_DEFAULT_CONSUMER_PREFETCH"] = "20"
        File.write(config_file.path, "[main]\ndefault_consumer_prefetch = 10\n")
        config = LavinMQ::Config.new
        config.parse(["-c", config_file.path])
        config.default_consumer_prefetch.should eq 20

        File.write(config_file.path, "[main]\ndefault_consumer_prefetch = 30\n")
        config.reload
        config.default_consumer_prefetch.should eq 20
      ensure
        ENV.delete("LAVINMQ_DEFAULT_CONSUMER_PREFETCH")
        File.delete?(config_file.path)
        Log.setup(:fatal)
      end
    end

    it "refuses a broken [sni:] section when TLS is configured" do
      config_file = File.tempfile("lavinmq-config", ".ini")
      begin
        File.write(config_file.path, <<-INI)
          [main]
          tls_cert = spec/resources/server_certificate.pem
          tls_key = spec/resources/server_key.pem

          [sni:foobar.localhost]
          tls_cert = spec/resources/no_such_certificate.pem
          INI
        config = LavinMQ::Config.new
        expect_raises(LavinMQ::Config::Error, /SNI host 'foobar.localhost'/) do
          config.parse(["-c", config_file.path])
        end
      ensure
        File.delete?(config_file.path)
      end
    end

    it "warns on a broken [sni:] section when TLS is not configured" do
      config_file = File.tempfile("lavinmq-config", ".ini")
      begin
        File.write(config_file.path, <<-INI)
          [sni:foobar.localhost]
          tls_cert = spec/resources/no_such_certificate.pem
          INI
        io = IO::Memory.new
        config = LavinMQ::Config.new(io)
        # No TLS listener can use the section, so it must not stop startup
        config.parse(["-c", config_file.path])
        io.to_s.should contain "Invalid TLS settings for SNI host 'foobar.localhost'"
        config.sni_manager.get_host("foobar.localhost").should_not be_nil
      ensure
        File.delete?(config_file.path)
      end
    end

    it "applies SNI changes on a successful reload" do
      config_file = File.tempfile("lavinmq-config", ".ini")
      begin
        File.write(config_file.path, <<-INI)
          [sni:foobar.localhost]
          tls_cert = spec/resources/foobar_localhost_certificate.pem
          tls_key = spec/resources/foobar_localhost_key.pem
          INI
        config = LavinMQ::Config.new
        config.parse(["-c", config_file.path])
        config.sni_manager.get_host("foobar.localhost").should_not be_nil
        config.sni_manager.get_host("test.example.com").should be_nil

        File.write(config_file.path, <<-INI)
          [sni:*.example.com]
          tls_cert = spec/resources/wildcard_example_certificate.pem
          tls_key = spec/resources/wildcard_example_key.pem
          INI
        config.reload

        # reload swaps in a fresh SNIManager: the new host resolves, the old one is gone.
        config.sni_manager.get_host("test.example.com").should_not be_nil
        config.sni_manager.get_host("foobar.localhost").should be_nil
      ensure
        File.delete?(config_file.path)
        Log.setup(:fatal)
      end
    end

    it "keeps serving traffic after a failed reload" do
      with_amqp_server do |s|
        config = LavinMQ::Config.instance
        original_config_file = config.config_file
        original_stats_interval = config.stats_interval
        config_file = File.tempfile("lavinmq-config", ".ini")
        begin
          File.write(config_file.path, "[main]\nstats_interval = 0\n")
          config.config_file = config_file.path
          expect_raises(LavinMQ::Config::Error) { config.reload }
          config.stats_interval.should eq original_stats_interval

          # The broker is still healthy: a publish/consume roundtrip works
          with_channel(s) do |ch|
            q = ch.queue
            q.publish_confirm("msg")
            q.get(no_ack: true).try(&.body_io.to_s).should eq "msg"
          end
        ensure
          config.config_file = original_config_file
          File.delete?(config_file.path)
          Log.setup(:fatal)
        end
      end
    end
  end

  describe "tcp_proxy_protocol" do
    {% for value, expected in {"1": true, "yes": true, "2": true, "-1": false, "no": false, "false": false, "0": false} %}
      it "sets tcp_proxy_protocol to {{ expected }} when value is {{ value }}" do
        config_file = File.tempfile do |file|
          file.print <<-CONFIG
                [amqp]
                tcp_proxy_protocol = {{ value }}
              CONFIG
        end
        config = LavinMQ::Config.new
        argv = ["-c", config_file.path]
        config.parse(argv)
        config.tcp_proxy_protocol?.should eq {{ expected }}
      end
    {% end %}
  end

  # [main] parses booleans through parse_value, which downcases first; the
  # [sni:] branch calls true? on the raw value. Anything but all-lowercase
  # silently off under SNI would leave mTLS disabled on a host meant to
  # require client certificates.
  describe "tls_verify_peer under [sni:]" do
    {% for value in ["true", "TRUE", "True", "YES"] %}
      it "is on when the value is {{ value.id }}" do
        config_file = File.tempfile do |file|
          file.print <<-CONFIG
            [sni:foobar.localhost]
            tls_cert = spec/resources/foobar_localhost_certificate.pem
            tls_key = spec/resources/foobar_localhost_key.pem
            tls_verify_peer = {{ value.id }}
            mqtt_tls_verify_peer = {{ value.id }}
            CONFIG
        end
        begin
          config = LavinMQ::Config.new
          config.parse(["-c", config_file.path])
          host = config.sni_manager.get_host("foobar.localhost").should_not be_nil
          host.tls_verify_peer?.should be_true
          host.mqtt_tls_verify_peer.should be_true
        ensure
          File.delete?(config_file.path)
        end
      end
    {% end %}

    {% for value in ["false", "FALSE"] %}
      it "is off when the value is {{ value.id }}" do
        config_file = File.tempfile do |file|
          file.print <<-CONFIG
            [sni:foobar.localhost]
            tls_cert = spec/resources/foobar_localhost_certificate.pem
            tls_key = spec/resources/foobar_localhost_key.pem
            tls_verify_peer = {{ value.id }}
            CONFIG
        end
        begin
          config = LavinMQ::Config.new
          config.parse(["-c", config_file.path])
          host = config.sni_manager.get_host("foobar.localhost").should_not be_nil
          host.tls_verify_peer?.should be_false
        ensure
          File.delete?(config_file.path)
        end
      end
    {% end %}
  end

  # A typo like `yse` used to read as false, so the setting looked enabled
  # in the config while it was off.
  describe "invalid boolean values" do
    it "raises in [main]" do
      config_file = File.tempfile do |file|
        file.print <<-CONFIG
          [main]
          tls_prefer_server_ciphers = yse
          CONFIG
      end
      config = LavinMQ::Config.new(IO::Memory.new)
      expect_raises(LavinMQ::Config::Error, "Invalid boolean value 'yse' for 'tls_prefer_server_ciphers' in section [main]. Accepted values are 1/true/yes/on/y and 0/false/no/off/n") do
        config.parse(["-c", config_file.path])
      end
    ensure
      File.delete?(config_file.path) if config_file
    end

    it "raises in [sni:]" do
      config_file = File.tempfile do |file|
        file.print <<-CONFIG
          [sni:foobar.localhost]
          tls_cert = spec/resources/foobar_localhost_certificate.pem
          tls_key = spec/resources/foobar_localhost_key.pem
          mqtt_tls_verify_peer = oui
          CONFIG
      end
      config = LavinMQ::Config.new(IO::Memory.new)
      expect_raises(LavinMQ::Config::Error, "Invalid boolean value 'oui' for 'mqtt_tls_verify_peer' in section [sni:foobar.localhost]") do
        config.parse(["-c", config_file.path])
      end
    ensure
      File.delete?(config_file.path) if config_file
    end

    it "raises in environment variables" do
      config_file = File.tempfile(&.print(""))
      ENV["LAVINMQ_SYNC"] = "ture"
      config = LavinMQ::Config.new(IO::Memory.new)
      expect_raises(LavinMQ::Config::Error, "Invalid boolean value 'ture' for 'LAVINMQ_SYNC'") do
        config.parse(["-c", config_file.path])
      end
    ensure
      ENV.delete("LAVINMQ_SYNC")
      File.delete?(config_file.path) if config_file
    end

    it "raises on the command line" do
      config_file = File.tempfile(&.print(""))
      config = LavinMQ::Config.new(IO::Memory.new)
      expect_raises(LavinMQ::Config::Error, "Invalid boolean value 'nope' for '--default-user-only-loopback'") do
        config.parse(["-c", config_file.path, "--default-user-only-loopback=nope"])
      end
    ensure
      File.delete?(config_file.path) if config_file
    end

    it "raises on reload and keeps the running config" do
      config_file = File.tempfile do |file|
        file.print <<-CONFIG
          [main]
          tcp_nodelay = false
          CONFIG
      end
      config = LavinMQ::Config.new(IO::Memory.new)
      config.parse(["-c", config_file.path])
      File.write(config_file.path, "[main]\ntcp_nodelay = garbage\n")
      expect_raises(LavinMQ::Config::Error, "Invalid boolean value 'garbage' for 'tcp_nodelay' in section [main]") do
        config.reload
      end
      config.tcp_nodelay?.should be_false
    ensure
      File.delete?(config_file.path) if config_file
    end

    it "accepts the documented spellings in any case" do
      config_file = File.tempfile do |file|
        file.print <<-CONFIG
          [main]
          data_dir_lock = Off
          tls_prefer_server_ciphers = YES
          CONFIG
      end
      config = LavinMQ::Config.new(IO::Memory.new)
      config.parse(["-c", config_file.path])
      config.data_dir_lock?.should be_false
      config.tls_prefer_server_ciphers?.should be_true
    ensure
      File.delete?(config_file.path) if config_file
    end
  end
end

# Connect a TLS client requesting *servername* to a one-shot server using
# *server_ctx*, and return the CN of the certificate the server presented.
private def served_cn(server_ctx : OpenSSL::SSL::Context::Server, servername : String) : String?
  tcp_server = TCPServer.new("127.0.0.1", 0)
  port = tcp_server.local_address.port
  spawn do
    if client = tcp_server.accept?
      begin
        OpenSSL::SSL::Socket::Server.new(client, server_ctx, sync_close: true).close
      rescue
        # ignore handshake errors, the client assertion will surface them
      ensure
        client.close rescue nil
      end
    end
  end
  Fiber.yield
  tcp_client = TCPSocket.new("127.0.0.1", port)
  client_ctx = OpenSSL::SSL::Context::Client.new
  client_ctx.verify_mode = OpenSSL::SSL::VerifyMode::NONE
  ssl_client = OpenSSL::SSL::Socket::Client.new(tcp_client, client_ctx, hostname: servername)
  cn = ssl_client.peer_certificate.try(&.subject.to_a.to_h["CN"]?)
  ssl_client.close
  tcp_client.close
  cn
ensure
  tcp_server.try &.close
end

private def negotiated_cipher(server_ctx : OpenSSL::SSL::Context::Server, servername = "localhost") : String?
  tcp_server = TCPServer.new("127.0.0.1", 0)
  port = tcp_server.local_address.port
  spawn do
    if client = tcp_server.accept?
      begin
        OpenSSL::SSL::Socket::Server.new(client, server_ctx, sync_close: true).close
      rescue
        # ignore handshake errors, the client assertion will surface them
      ensure
        client.close rescue nil
      end
    end
  end
  Fiber.yield
  tcp_client = TCPSocket.new("127.0.0.1", port)
  client_ctx = OpenSSL::SSL::Context::Client.new
  client_ctx.verify_mode = OpenSSL::SSL::VerifyMode::NONE
  ssl_client = OpenSSL::SSL::Socket::Client.new(tcp_client, client_ctx, hostname: servername)
  cipher = ssl_client.cipher
  ssl_client.close
  tcp_client.close
  cipher
ensure
  tcp_server.try &.close
end

private def with_launcher(ini : String, &)
  data_dir = File.tempname("lavinmq", "reload-spec")
  Dir.mkdir_p data_dir
  config_file = File.tempfile("lavinmq", ".ini")
  begin
    File.write(config_file.path, ini)
    # Passed like a real deployment would, not set in code, as #reload
    # rebuilds the config from the file, environment and arguments
    ENV["LAVINMQ_DATADIR"] = data_dir
    config = LavinMQ::Config.new
    config.parse(["-c", config_file.path, "--no-data-dir-lock"])
    yield LavinMQ::Launcher.new(config), config, config_file
  ensure
    ENV.delete("LAVINMQ_DATADIR")
    config_file.delete
    FileUtils.rm_rf data_dir
  end
end

# Launcher reloads the config. BrokerService applies supported TLS and SNI
# changes and warns when a restart is required.
describe LavinMQ::Launcher do
  describe "config reload" do
    it "serves the configured SNI certificate, and a rotated one after reload" do
      with_launcher(<<-INI) do |launcher, _config, config_file|
        [main]
        tls_cert = spec/resources/server_certificate.pem
        tls_key = spec/resources/server_key.pem

        [sni:foobar.localhost]
        tls_cert = spec/resources/foobar_localhost_certificate.pem
        tls_key = spec/resources/foobar_localhost_key.pem
        INI
        amqp_ctx = launcher.@service.@amqp_tls_context.not_nil!("AMQP TLS context not set")
        served_cn(amqp_ctx, "foobar.localhost").should eq "foobar.localhost"
        served_cn(amqp_ctx, "other.example.com").should eq "anders" # default cert

        # Rotate the SNI host's certificate and reload.
        File.write(config_file.path, <<-INI)
          [main]
          tls_cert = spec/resources/server_certificate.pem
          tls_key = spec/resources/server_key.pem

          [sni:foobar.localhost]
          tls_cert = spec/resources/server_certificate.pem
          tls_key = spec/resources/server_key.pem
          INI
        launcher.reload!
        amqp_ctx = launcher.@service.@amqp_tls_context.not_nil!("AMQP TLS context not set")
        served_cn(amqp_ctx, "foobar.localhost").should eq "anders"
      end
    end

    it "serves a per-host certificate for an SNI host added on reload" do
      with_launcher(<<-INI) do |launcher, _config, config_file|
        [main]
        tls_cert = spec/resources/server_certificate.pem
        tls_key = spec/resources/server_key.pem
        INI
        amqp_ctx = launcher.@service.@amqp_tls_context.not_nil!("AMQP TLS context not set")
        served_cn(amqp_ctx, "foobar.localhost").should eq "anders" # default cert, no SNI host yet

        # Add an SNI host and reload, as a SIGHUP would.
        File.write(config_file.path, <<-INI)
          [main]
          tls_cert = spec/resources/server_certificate.pem
          tls_key = spec/resources/server_key.pem

          [sni:foobar.localhost]
          tls_cert = spec/resources/foobar_localhost_certificate.pem
          tls_key = spec/resources/foobar_localhost_key.pem
          INI
        launcher.reload!
        amqp_ctx = launcher.@service.@amqp_tls_context.not_nil!("AMQP TLS context not set")
        served_cn(amqp_ctx, "foobar.localhost").should eq "foobar.localhost"
      end
    end

    it "applies and clears tls_prefer_server_ciphers on reload" do
      with_launcher(<<-INI) do |launcher, _config, config_file|
        [main]
        tls_cert = spec/resources/server_certificate.pem
        tls_key = spec/resources/server_key.pem
        tls_prefer_server_ciphers = true
        INI
        amqp_ctx = launcher.@service.@amqp_tls_context.not_nil!("AMQP TLS context not set")
        amqp_ctx.options.includes?(OpenSSL::SSL::Options::CIPHER_SERVER_PREFERENCE).should be_true

        File.write(config_file.path, <<-INI)
          [main]
          tls_cert = spec/resources/server_certificate.pem
          tls_key = spec/resources/server_key.pem
          tls_prefer_server_ciphers = false
          INI
        launcher.reload!
        reloaded = launcher.@service.@amqp_tls_context.not_nil!("AMQP TLS context not set")
        reloaded.options.includes?(OpenSSL::SSL::Options::CIPHER_SERVER_PREFERENCE).should be_false
        # Replaced, not changed, as handshakes on the Forward thread may be using it
        amqp_ctx.options.includes?(OpenSSL::SSL::Options::CIPHER_SERVER_PREFERENCE).should be_true
        listeners = launcher.@service.@client_listeners
        listeners.@tls_contexts[LavinMQ::ClientListeners::Kind::AMQP].should be reloaded
      end
    end

    it "applies tls_ciphersuites, also after reload" do
      with_launcher(<<-INI) do |launcher, _config, config_file|
        [main]
        tls_cert = spec/resources/server_certificate.pem
        tls_key = spec/resources/server_key.pem
        tls_min_version = 1.3
        tls_ciphersuites = TLS_AES_128_GCM_SHA256
        INI
        amqp_ctx = launcher.@service.@amqp_tls_context.not_nil!("AMQP TLS context not set")
        negotiated_cipher(amqp_ctx).should eq "TLS_AES_128_GCM_SHA256"

        File.write(config_file.path, <<-INI)
          [main]
          tls_cert = spec/resources/server_certificate.pem
          tls_key = spec/resources/server_key.pem
          tls_min_version = 1.3
          tls_ciphersuites = TLS_AES_256_GCM_SHA384
          INI
        launcher.reload!
        reloaded = launcher.@service.@amqp_tls_context.not_nil!("AMQP TLS context not set")
        negotiated_cipher(reloaded).should eq "TLS_AES_256_GCM_SHA384"
        negotiated_cipher(amqp_ctx).should eq "TLS_AES_128_GCM_SHA256"
      end
    end

    it "applies auth_backends changes to the running server's auth chain" do
      with_launcher("[main]\nauth_backends = local\n") do |launcher, config, config_file|
        server = LavinMQ::Server.new(config)
        launcher.server = server
        chain = server.authenticator.as(LavinMQ::Auth::Chain)
        chain.oauth_authenticator.should be_nil

        File.write(config_file.path, <<-INI)
          [main]
          auth_backends = local,oauth
          [oauth]
          issuer = http://127.0.0.1:1
          INI
        launcher.reload!
        oauth = chain.oauth_authenticator.should_not be_nil

        # An invalid config is rejected as a whole, the chain is unchanged
        File.write(config_file.path, <<-INI)
          [main]
          auth_backends = local,ldap
          [oauth]
          issuer = http://127.0.0.1:1
          INI
        launcher.reload!
        chain.oauth_authenticator.should be oauth

        File.write(config_file.path, "[main]\nauth_backends = local\n")
        launcher.reload!
        chain.oauth_authenticator.should be_nil
        chain.backends.size.should eq 1
      ensure
        server.try &.close
      end
    end

    it "applies the listener's cipher settings to SNI hosts' handshakes" do
      with_launcher(<<-INI) do |launcher, _config, _config_file|
        [main]
        tls_cert = spec/resources/server_certificate.pem
        tls_key = spec/resources/server_key.pem
        tls_min_version = 1.3
        tls_ciphersuites = TLS_AES_256_GCM_SHA384

        [sni:foobar.localhost]
        tls_cert = spec/resources/foobar_localhost_certificate.pem
        tls_key = spec/resources/foobar_localhost_key.pem
        INI
        amqp_ctx = launcher.@service.@amqp_tls_context.not_nil!("AMQP TLS context not set")
        # The host gets its own certificate, the listener's cipher settings
        served_cn(amqp_ctx, "foobar.localhost").should eq "foobar.localhost"
        negotiated_cipher(amqp_ctx, "foobar.localhost").should eq "TLS_AES_256_GCM_SHA384"
      end
    end

    it "loads the key from the certificate file when a per-protocol key override is empty" do
      combined = File.tempfile("combined-cert", ".pem")
      File.write(combined.path, File.read("spec/resources/foobar_localhost_certificate.pem") +
                                File.read("spec/resources/foobar_localhost_key.pem"))
      with_launcher(<<-INI) do |launcher, _config, _config_file|
        [main]
        tls_cert = spec/resources/server_certificate.pem
        tls_key = spec/resources/server_key.pem

        [sni:foobar.localhost]
        tls_cert = #{combined.path}
        tls_key = spec/resources/server_key.pem
        amqp_tls_key =
        mqtt_tls_key =
        http_tls_key =
        INI
        amqp_ctx = launcher.@service.@amqp_tls_context.not_nil!("AMQP TLS context not set")
        # The empty overrides keep the host's tls_key out of the contexts, so
        # the key is read from the combined certificate file.
        served_cn(amqp_ctx, "foobar.localhost").should eq "foobar.localhost"
      end
    ensure
      combined.try &.delete
    end

    it "refuses to start when an SNI host's certificate can't be read" do
      expect_raises(LavinMQ::Config::Error, /SNI host 'foobar.localhost'/) do
        with_launcher(<<-INI) { }
          [main]
          tls_cert = spec/resources/server_certificate.pem
          tls_key = spec/resources/server_key.pem

          [sni:foobar.localhost]
          tls_cert = spec/resources/no_such_certificate.pem
          INI
      end
    end

    it "keeps the running configuration when a reload brings an unreadable SNI certificate" do
      with_launcher(<<-INI) do |launcher, _config, config_file|
        [main]
        tls_cert = spec/resources/server_certificate.pem
        tls_key = spec/resources/server_key.pem

        [sni:foobar.localhost]
        tls_cert = spec/resources/foobar_localhost_certificate.pem
        tls_key = spec/resources/foobar_localhost_key.pem
        INI
        amqp_ctx = launcher.@service.@amqp_tls_context.not_nil!("AMQP TLS context not set")
        served_cn(amqp_ctx, "foobar.localhost").should eq "foobar.localhost"

        File.write(config_file.path, <<-INI)
          [main]
          tls_cert = spec/resources/server_certificate.pem
          tls_key = spec/resources/server_key.pem

          [sni:foobar.localhost]
          tls_cert = spec/resources/no_such_certificate.pem
          INI
        launcher.reload!
        # The invalid reload is refused as a whole; the old certificate still serves
        served_cn(amqp_ctx, "foobar.localhost").should eq "foobar.localhost"
      end
    end

    it "warns that enabling TLS requires a restart" do
      with_launcher("[main]\nstats_interval = 5000\n") do |launcher, _config, config_file|
        launcher.@service.@amqp_tls_context.should be_nil
        File.write(config_file.path, <<-INI)
          [main]
          tls_cert = spec/resources/server_certificate.pem
          tls_key = spec/resources/server_key.pem
          INI
        Log.capture("lmq.launcher", :warn) do |logs|
          launcher.reload!
          logs.check(:warn, /Enabling TLS requires a restart/)
        end
        launcher.@service.@amqp_tls_context.should be_nil
      end
    end

    it "warns that disabling TLS requires a restart" do
      with_launcher(<<-INI) do |launcher, _config, config_file|
        [main]
        tls_cert = spec/resources/server_certificate.pem
        tls_key = spec/resources/server_key.pem
        INI
        launcher.@service.@amqp_tls_context.should_not be_nil
        File.write(config_file.path, "[main]\ntls_cert =\n")
        Log.capture("lmq.launcher", :warn) do |logs|
          launcher.reload!
          logs.check(:warn, /Disabling TLS requires a restart/)
        end
      end
    end

    it "closes old listener and SNI keylog files on reload" do
      keylog1 = File.tempname("reload-keylog-1", ".txt")
      keylog2 = File.tempname("reload-keylog-2", ".txt")
      sni_keylog1 = File.tempname("reload-sni-keylog-1", ".txt")
      sni_keylog2 = File.tempname("reload-sni-keylog-2", ".txt")
      with_launcher(<<-INI) do |launcher, config, config_file|
        [main]
        tls_cert = spec/resources/server_certificate.pem
        tls_key = spec/resources/server_key.pem
        tls_keylog_file = #{keylog1}

        [sni:foobar.localhost]
        tls_cert = spec/resources/foobar_localhost_certificate.pem
        tls_key = spec/resources/foobar_localhost_key.pem
        tls_keylog_file = #{sni_keylog1}
        INI
        old_amqp = launcher.@service.@amqp_tls_context.should_not be_nil
        old_mqtt = launcher.@service.@mqtt_tls_context.should_not be_nil
        old_http = launcher.@service.@http_tls_context.should_not be_nil
        old_sni_host = config.sni_manager.get_host("foobar.localhost").should_not be_nil
        old_sni_amqp = old_sni_host.amqp_tls_context
        old_sni_mqtt = old_sni_host.mqtt_tls_context
        old_sni_http = old_sni_host.http_tls_context

        old_files = {old_amqp, old_mqtt, old_http, old_sni_amqp, old_sni_mqtt, old_sni_http}.map do |ctx|
          OpenSSL::SSL::Context::Server.spec_keylog_file(ctx).should_not be_nil
        end

        served_cn(old_amqp, "other.example.com").should eq "anders"
        served_cn(old_amqp, "foobar.localhost").should eq "foobar.localhost"
        File.read(keylog1).should contain("CLIENT_HANDSHAKE_TRAFFIC_SECRET")
        File.read(sni_keylog1).should contain("CLIENT_HANDSHAKE_TRAFFIC_SECRET")

        File.write(config_file.path, <<-INI)
          [main]
          tls_cert = spec/resources/server_certificate.pem
          tls_key = spec/resources/server_key.pem
          tls_keylog_file = #{keylog2}

          [sni:foobar.localhost]
          tls_cert = spec/resources/foobar_localhost_certificate.pem
          tls_key = spec/resources/foobar_localhost_key.pem
          tls_keylog_file = #{sni_keylog2}
          INI
        launcher.reload!

        old_files.each(&.closed?.should(be_true))
        {old_amqp, old_mqtt, old_http, old_sni_amqp, old_sni_mqtt, old_sni_http}.each do |ctx|
          OpenSSL::SSL::Context::Server.spec_keylog_file(ctx).should be_nil
        end

        # Handshake using an old context still succeeds after its keylog closed
        served_cn(old_amqp, "other.example.com").should eq "anders"

        new_amqp = launcher.@service.@amqp_tls_context.should_not be_nil
        new_amqp.should_not be old_amqp
        new_sni_host = config.sni_manager.get_host("foobar.localhost").should_not be_nil
        new_files = {
          new_amqp,
          launcher.@service.@mqtt_tls_context.should_not(be_nil),
          launcher.@service.@http_tls_context.should_not(be_nil),
          new_sni_host.amqp_tls_context,
          new_sni_host.mqtt_tls_context,
          new_sni_host.http_tls_context,
        }.map { |ctx| OpenSSL::SSL::Context::Server.spec_keylog_file(ctx).should_not be_nil }

        served_cn(new_amqp, "other.example.com").should eq "anders"
        served_cn(new_amqp, "foobar.localhost").should eq "foobar.localhost"
        File.read(keylog2).should contain("CLIENT_HANDSHAKE_TRAFFIC_SECRET")
        File.read(sni_keylog2).should contain("CLIENT_HANDSHAKE_TRAFFIC_SECRET")

        # Disabling keylog on reload closes the files without leaving entries
        File.write(config_file.path, <<-INI)
          [main]
          tls_cert = spec/resources/server_certificate.pem
          tls_key = spec/resources/server_key.pem

          [sni:foobar.localhost]
          tls_cert = spec/resources/foobar_localhost_certificate.pem
          tls_key = spec/resources/foobar_localhost_key.pem
          INI
        launcher.reload!

        new_files.each(&.closed?.should(be_true))
        launcher.@service.close
      end
    ensure
      {keylog1, keylog2, sni_keylog1, sni_keylog2}.each { |p| p.try { |path| File.delete?(path) } }
    end

    it "reloads TLS contexts and keylog safely while forwarded handshakes run" do
      keylog = File.tempname("reload-forward-keylog", ".txt")
      leader = TCPServer.new("127.0.0.1", 0)
      spawn do
        while upstream = leader.accept?
          spawn { upstream.close rescue nil }
        end
      end
      amqp_port = unused_port
      amqps_port = unused_port
      ini_for = ->(cert : String, key : String) do
        <<-INI
          [main]
          tls_cert = #{cert}
          tls_key = #{key}
          tls_keylog_file = #{keylog}

          [amqp]
          bind = 127.0.0.1
          port = #{amqp_port}
          tls_port = #{amqps_port}
          unix_path =

          [mqtt]
          port = -1
          tls_port = -1
          unix_path =

          [mgmt]
          port = -1
          tls_port = -1
          unix_path =

          [sni:foobar.localhost]
          tls_cert = spec/resources/foobar_localhost_certificate.pem
          tls_key = spec/resources/foobar_localhost_key.pem
          tls_keylog_file = #{keylog}
          INI
      end
      with_launcher(ini_for.call("spec/resources/server_certificate.pem", "spec/resources/server_key.pem")) do |launcher, config, config_file|
        listeners = launcher.@service.@client_listeners
        target = LavinMQ::Clustering::Replication::Client::Leader.new(
          "127.0.0.1", 5679, {"amqp" => leader.local_address.port}
        )
        listeners.trust(target, true)
        listeners.forward(target)
        listeners.bind(
          launcher.@service.@amqp_tls_context,
          launcher.@service.@mqtt_tls_context,
          launcher.@service.@http_tls_context
        )

        client_ctx = OpenSSL::SSL::Context::Client.new
        client_ctx.verify_mode = OpenSSL::SSL::VerifyMode::NONE
        clients_done = Channel(Exception?).new(1)
        Fiber::ExecutionContext::Isolated.new("spec-tls-clients") do
          30.times do |i|
            hostname = i.even? ? "other.example.com" : "foobar.localhost"
            ssl = OpenSSL::SSL::Socket::Client.new(
              TCPSocket.new("127.0.0.1", amqps_port), client_ctx, sync_close: true, hostname: hostname
            )
            cn = ssl.peer_certificate.try(&.subject.to_a.to_h["CN"]?)
            raise "Missing CN" unless cn
            if hostname == "foobar.localhost"
              raise "Unexpected SNI CN: #{cn}" unless cn == "foobar.localhost"
            elsif cn != "anders" && cn != "foobar.localhost"
              raise "Unexpected default CN: #{cn}"
            end
            ssl.close
          end
          clients_done.send nil
        rescue ex
          clients_done.send ex
        end

        certs = [
          {"spec/resources/foobar_localhost_certificate.pem", "spec/resources/foobar_localhost_key.pem"},
          {"spec/resources/server_certificate.pem", "spec/resources/server_key.pem"},
        ]
        20.times do |i|
          cert, key = certs[i % 2]
          File.write(config_file.path, ini_for.call(cert, key))
          launcher.reload!
          Fiber.yield
        end

        if ex = clients_done.receive
          raise ex
        end
        File.read(keylog).should contain("CLIENT_HANDSHAKE_TRAFFIC_SECRET")
        sni_host = config.sni_manager.get_host("foobar.localhost").should_not be_nil
        sni_keylog = OpenSSL::SSL::Context::Server.spec_keylog_file(sni_host.amqp_tls_context).should_not be_nil
        launcher.@service.close
        sni_keylog.closed?.should be_true
      ensure
        launcher.@service.close
      end
    ensure
      leader.try &.close
      keylog.try { |p| File.delete?(p) }
    end
  end
end

describe LavinMQ::LogBackend do
  it "closes the log file it opened but not a given io" do
    log_file = File.tempfile("lavinmq-backend", ".log")
    file_backend = LavinMQ::LogBackend.new(log_file.path, formatter: ::Log::ShortFormat)
    io = IO::Memory.new
    io_backend = LavinMQ::LogBackend.new(io)
    file_backend.close
    io_backend.close
    file_backend.io.closed?.should be_true
    io.closed?.should be_false
  ensure
    log_file.try &.delete
  end

  it "drops entries from fibers blocked in logging when closed" do
    reader, writer = IO.pipe
    backend = LavinMQ::LogBackend.new(io: writer)
    entry = ::Log::Entry.new("lmq.spec", :info, "entry", ::Log::Metadata.empty, nil)
    error = nil
    done = false
    spawn do
      # The pipe fills and the dispatcher blocks, then its buffer fills and this fiber blocks in send
      6000.times { backend.dispatch(entry) }
    rescue ex
      error = ex
    ensure
      done = true
    end
    Fiber.yield
    done.should be_false
    spawn { reader.each_line { }; reader.close }
    backend.close
    wait_for { done }
    error.should be_nil
  ensure
    writer.try &.close
  end
end
