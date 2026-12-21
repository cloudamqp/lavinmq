# Fail fast with a clear message when the etcd binary isn't installed,
# instead of each etcd spec burning its connect-retry loop before failing.
def ensure_etcd_in_path!
  return if Process.find_executable("etcd")
  raise "etcd binary not found in PATH, required by etcd-tagged specs. " \
        "Install etcd or exclude these specs with --tag=~etcd"
end

# Faster Raft timing for single member clusters; with more members, a stalled member would trigger elections
ETCD_SPEC_TIMING_FLAGS = {"--heartbeat-interval=25", "--election-timeout=250"}

# A port nothing listens on, for a process that can't be given port 0, or for a
# port to bind again after closing it. Picked below the ports the OS gives out
# for port 0, so that no other spec gets it in between.
def unused_port : Int32
  loop do
    port = UnusedPorts.next
    TCPServer.new("127.0.0.1", port).close
    return port
  rescue Socket::BindError
  end
end

# `make test` gives each of its processes a share of the examples with
# SPEC_SPLIT=index%count. Each takes the same share of the ports, so that no two
# of them pick the same port before either has bound it. A process goes through
# its ports in order, so it doesn't pick one twice either.
module UnusedPorts
  private SPLIT = ENV["SPEC_SPLIT"]?.try(&.match(/^(\d+)%(\d+)$/)).try { |m| {m[1].to_i, m[2].to_i} } || {0, 1}
  private SIZE  = 20_000 // SPLIT[1]
  private FIRST = 10_000 + SPLIT[0] * SIZE
  @@cursor = Atomic(Int32).new(rand(SIZE))

  def self.next : Int32
    FIRST + @@cursor.add(1) % SIZE
  end
end

module SpecEtcd
  # Where the etcd that `with_etcd` runs listens
  class_property endpoint = ""
end

def with_etcd(&)
  ensure_etcd_in_path!
  data_dir = File.tempname("etcd", "spec")
  port = unused_port
  p = Process.new("etcd", {
    "--data-dir=#{data_dir}",
    "--logger=zap",
    "--log-level=error",
    "--unsafe-no-fsync=true",
    "--force-new-cluster=true",
    *ETCD_SPEC_TIMING_FLAGS,
    "--listen-peer-urls=http://127.0.0.1:#{unused_port}",
    "--listen-client-urls=http://127.0.0.1:#{port}",
    "--advertise-client-urls=http://127.0.0.1:#{port}",
  }, output: STDOUT, error: STDERR)

  begin
    client = HTTP::Client.new("127.0.0.1", port)
    i = 0
    loop do
      sleep 0.02.seconds
      response = client.get("/version")
      if response.status.ok?
        next if response.body.includes? "not_decided"
        break
      end
    rescue e : IO::Error
      client.close
      i += 1
      raise "Can't connect to etcd on port #{port}. Giving up after 100 tries. (#{e.message})" if i >= 100
      next
    end
    client.close
    SpecEtcd.endpoint = "localhost:#{port}"
    yield
  ensure
    p.terminate(graceful: false) rescue nil
    FileUtils.rm_rf data_dir
    i = 0
    until p.terminated?
      break if (i &+= 1) > 200
      sleep 10.milliseconds
    end
  end
end

macro add_etcd_around_each
  around_each do |spec|
    with_etcd { spec.run }
  end
end
