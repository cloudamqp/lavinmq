require "spec"
require "../src/lavinmq/etcd"
require "../src/lavinmq/clustering/etcd_coordinator"
require "file_utils"
require "http/client"
require "./spec_helper"

describe LavinMQ::Etcd, tags: "etcd" do
  it "can put and get" do
    cluster = EtcdCluster.new(1)
    cluster.run do
      etcd = LavinMQ::Etcd.new(cluster.endpoints)
      etcd.del("foo")
      etcd.put("foo", "bar").should be_nil
      etcd.get("foo").should eq "bar"
      etcd.put("foo", "bar2").should eq "bar"
    end
  end

  describe "#put_or_get" do
    it "should set and return value if key is non-existent", tags: "slow" do
      cluster = EtcdCluster.new(1)
      cluster.run do
        etcd = LavinMQ::Etcd.new(cluster.endpoints)
        etcd.del("foo")
        etcd.put_or_get("foo", "bar").should eq "bar"
        etcd.get("foo").should eq "bar"
      end
    end

    it "should get existing value if key exists", tags: "slow" do
      cluster = EtcdCluster.new(1)
      cluster.run do
        etcd = LavinMQ::Etcd.new(cluster.endpoints)
        etcd.put("foo", "bar")
        etcd.put_or_get("foo", "baz").should eq "bar"
        etcd.get("foo").should eq "bar"
      end
    end
  end

  it "can watch", tags: "slow" do
    cluster = EtcdCluster.new(1)
    cluster.run do
      etcd = LavinMQ::Etcd.new(cluster.endpoints)
      w = Channel(String?).new(1)
      spawn(name: "etcd watch spec") do
        etcd.get("foo").should be_nil
        w.send nil
        etcd.watch("foo") do |val|
          w.send val
        end
      rescue SpecExit
        # expect this when etcd nodes are terminated
      end
      w.receive # sync
      sleep 50.milliseconds
      etcd.put "foo", "bar"
      w.receive.should eq "bar"
      etcd.put "foo", "rab"
      w.receive.should eq "rab"
      etcd.del "foo"
      w.receive.should be_nil
    end
  end

  it "can elect leader", tags: "slow" do
    cluster = EtcdCluster.new(1)
    cluster.run do
      etcd = LavinMQ::Etcd.new(cluster.endpoints)
      leader = Channel(String?).new
      key = "foo/#{rand}"
      spawn(name: "etcd elect leader spec") do
        etcd.elect_listen(key) do |value|
          leader.send value
        end
      rescue SpecExit
        # expect this when etcd nodes are terminated
      end
      # 2s, what etcd rounded shorter TTLs up to with its default election timeout
      lease = etcd.elect(key, "bar", 2)
      leader.receive.should eq "bar"
      spawn(name: "elect other leader spec") do
        etcd.elect(key, "bar2", 1)
      rescue SpecExit
        # expect this when etcd nodes are terminated
      end
      select
      when new = leader.receive
        fail "should not lose the leadership to #{new}"
      when timeout(2.seconds)
      end
      lease.release
    end
  end

  it "will lose lease when loosing quorum", tags: "slow" do
    cluster = EtcdCluster.new
    cluster.run do |etcds|
      etcd = LavinMQ::Etcd.new(cluster.endpoints)
      key = "foo/#{rand}"
      lease = etcd.elect(key, "bar", ttl: 1)
      etcds.first(2).each &.terminate(graceful: false)

      expect_raises(LavinMQ::Etcd::Lease::Expired) do
        lease.wait(20.seconds)
      end
    end
  end

  it "signals expired channel when all lease is revoked", tags: "slow" do
    cluster = EtcdCluster.new(1)
    cluster.run do
      etcd = LavinMQ::Etcd.new(cluster.endpoints)
      key = "foo/#{rand}"
      # The keepalive after ttl/3 finds the lease revoked before it could expire
      lease = etcd.elect(key, "bar", ttl: 3)

      etcd.lease_revoke(lease.id)

      select
      when err = lease.expired.receive?
        err.should be_a(LavinMQ::Etcd::Error)
      when timeout(20.seconds)
        fail "lease.expired channel never signaled"
      end
    end
  end

  # Losing the etcd leader means keepalives fail until the other two members
  # have elected a new one. Losing a follower can break the connection a
  # keepalive uses, without an election. The lease must survive both.
  {"leader", "follower"}.each do |role|
    it "will not lose leadership when only one etcd node is lost (the etcd #{role})", tags: "slow" do
      cluster = EtcdCluster.new
      cluster.run do |etcds|
        etcd = LavinMQ::Etcd.new(cluster.endpoints)
        key = "foo/#{rand}"
        lease = etcd.elect(key, "bar", ttl: 5)
        victim = cluster.leader_index
        victim = (victim + 1) % etcds.size if role == "follower"
        etcds[victim].terminate(graceful: false)

        lease.wait(8.seconds) # longer than the 5 s TTL, so the lease must have been renewed
      end
    end
  end

  # A frozen (or partitioned) etcd leader accepts packets but never answers, so
  # the local member holds a forwarded keepalive until etcd's request timeout
  # (~7 s), longer than the lease has left. The other members elect a new
  # leader within ~2 s, which extends every lease.
  it "keeps the lease when the etcd leader stops answering", tags: "slow" do
    cluster = EtcdCluster.new
    cluster.run do |etcds|
      victim = cluster.leader_index
      member = (victim + 1) % etcds.size
      # Only the local member, like a LavinMQ node
      etcd = LavinMQ::Etcd.new(cluster.endpoint(member))
      ttl = 8
      granted = Time.instant
      lease = etcd.elect("foo/#{rand}", "bar", ttl: ttl)
      # The first keepalive goes out TTL/3 after the grant; stop the leader just
      # before, so it lands in the ~1 s before the others notice. Its retry, TTL/3
      # later, must reach a new leader, so etcd gets ~TTL/3 to elect one.
      sleep(granted + (ttl / 3).seconds - 0.3.seconds - Time.instant)
      etcds[victim].signal(Signal::STOP)
      begin
        lease.wait((ttl + 1).seconds) # longer than the TTL, so the lease must have been renewed
      ensure
        etcds[victim].signal(Signal::CONT)
      end
    end
  end

  # A restart within the old lease's TTL waits it out, and etcd counts the new
  # lease's TTL from the grant after the wait, not from the first attempt
  it "keeps a lease granted after waiting out the previous one", tags: "slow" do
    cluster = EtcdCluster.new(1)
    cluster.run do
      id = rand(Int32::MAX)
      # Like a crashed node's lease: granted, then no more keepalives
      HTTP::Client.post("http://#{cluster.endpoint(0)}/v3/lease/grant", body: %({"TTL":"3","ID":#{id}}))
      etcd = LavinMQ::Etcd.new(cluster.endpoints)
      lease = etcd.lease_grant(3, id) # waits ~5 s for the old one to expire
      lease.wait(1.second)
    ensure
      lease.try &.release
    end
  end

  it "raises LeaseNotFound when using an invalid lease", tags: "slow" do
    cluster = EtcdCluster.new(1)
    cluster.run do
      etcd = LavinMQ::Etcd.new(cluster.endpoints)
      expect_raises(LavinMQ::Etcd::LeaseNotFound) do
        etcd.election_campaign("test/leader", "node1", lease: 999999i64)
      end
    end
  end

  it "rejects ISR updates from a stale election holder" do
    cluster = EtcdCluster.new(1)
    cluster.run do
      prefix = "lavinmq/#{rand}"
      isr_key = "#{prefix}/isr"
      stale_etcd = LavinMQ::Etcd.new(cluster.endpoints)
      current_etcd = LavinMQ::Etcd.new(cluster.endpoints)
      begin
        config = LavinMQ::Config.new
        config.clustering = true
        config.clustering_etcd_prefix = prefix

        # The stale node wins first and arms its coordinator via campaign.
        stale_lease = sl = stale_etcd.lease_grant(10)
        stale_coordinator = LavinMQ::Clustering::EtcdCoordinator.new(stale_etcd, config.clustering_etcd_prefix)
        stale_coordinator.campaign("node-a", sl.id)
        stale_coordinator.update_isr(Set{1, 2})
        stale_etcd.get(isr_key).should eq "1,2"

        # The current node campaigns on the same election; it blocks until the
        # stale lease is released, then wins and arms its own coordinator.
        current_coordinator = LavinMQ::Clustering::EtcdCoordinator.new(current_etcd, config.clustering_etcd_prefix)
        current_lease = cl = current_etcd.lease_grant(10)
        elected = Channel(Nil).new(1)
        spawn(name: "stale ISR election spec") do
          current_coordinator.campaign("node-b", cl.id)
          elected.send nil
        rescue
          elected.close
        end
        sl.release

        select
        when elected.receive
        when timeout(5.seconds)
          fail "new election holder did not win after stale lease was released"
        end

        # The stale coordinator's election key is gone, so its fenced ISR write
        # is rejected and the ISR the current node will write is left intact.
        # As a Coordinator::StaleLeadership, so the replication server fences
        expect_raises(LavinMQ::Clustering::Coordinator::StaleLeadership) do
          stale_coordinator.update_isr(Set{1})
        end
        stale_etcd.get(isr_key).should eq "1,2"

        current_coordinator.update_isr(Set{2})
        stale_etcd.get(isr_key).should eq "2"
      ensure
        stale_lease.try { |lease| lease.release rescue nil }
        current_lease.try { |lease| lease.release rescue nil }
      end
    end
  end

  it "rejects a fenced write from an earlier process that campaigns again on the same lease id" do
    cluster = EtcdCluster.new(1)
    cluster.run do
      etcd = LavinMQ::Etcd.new(cluster.endpoints)
      key = "test/#{rand}"
      id = rand(Int32::MAX)

      old = etcd.election_campaign(key, "node-a", etcd.lease_grant(10, id).id)
      etcd.lease_revoke(id)
      current = etcd.election_campaign(key, "node-b", etcd.lease_grant(10).id)
      etcd.lease_grant(10, id)
      spawn { etcd.election_campaign(key, "node-a", id) rescue nil }
      until etcd.get(old.key) # the same lease id has its campaign key again
        sleep 10.milliseconds
      end
      etcd.put_if_election_leader("#{key}/isr", "1,2", current)

      expect_raises(LavinMQ::Etcd::StaleLeadership) do
        etcd.put_if_election_leader("#{key}/isr", "1", old)
      end
      etcd.get("#{key}/isr").should eq "1,2"
    end
  end

  pending "learns new cluster endpoints" do
    cluster = EtcdCluster.new
    cluster.run do
      etcd = LavinMQ::Etcd.new(cluster.endpoints.split(",").first)
      etcd.get("foo") # have to do a connection to be able to learn about new endpoints
      endpoints = etcd.endpoints
      endpoints.size.should eq 3
      endpoints.each &.should start_with "127.0.0.1:23"
    end
  end

  describe "basic auth and TLS support" do
    it "maintains backwards compatibility with endpoints getter" do
      etcd = LavinMQ::Etcd.new("http://user:pass@127.0.0.1:2379,localhost:2380")
      endpoints = etcd.endpoints
      endpoints.should eq ["127.0.0.1:2379", "localhost:2380"]
    end

    it "handles traditional host:port format" do
      etcd = LavinMQ::Etcd.new("127.0.0.1:2379,localhost:2380")
      endpoints = etcd.endpoints
      endpoints.should eq ["127.0.0.1:2379", "localhost:2380"]
    end

    it "uses default port when not specified" do
      etcd = LavinMQ::Etcd.new("127.0.0.1")
      endpoints = etcd.endpoints
      endpoints.should eq ["127.0.0.1:2379"]
    end

    it "supports HTTPS endpoints with auth" do
      etcd = LavinMQ::Etcd.new("https://user:pass@etcd.example.com:2379")
      endpoints = etcd.endpoints
      endpoints.should eq ["etcd.example.com:2379"]
    end

    it "supports mixed HTTP/HTTPS endpoints" do
      etcd = LavinMQ::Etcd.new("https://user:pass@secure.etcd.com:2379,http://insecure.etcd.com:2380,127.0.0.1:2381")
      endpoints = etcd.endpoints
      endpoints.should eq ["secure.etcd.com:2379", "insecure.etcd.com:2380", "127.0.0.1:2381"]
    end

    it "uses default port for HTTPS URLs" do
      etcd = LavinMQ::Etcd.new("https://user:pass@etcd.example.com")
      endpoints = etcd.endpoints
      endpoints.should eq ["etcd.example.com:2379"]
    end
  end
end

describe LavinMQ::Etcd do
  it "grants the lease when the old one is in its last second" do
    etcd = LastSecondEtcd.new("127.0.0.1:1")
    lease = etcd.lease_grant(10, 7)
    lease.id.should eq 7
    etcd.grants.should eq 2
  ensure
    lease.try &.release
  end
end

describe LavinMQ::Etcd::Lease do
  it "revokes the lease before signaling expiry on release" do
    etcd = RecordingEtcd.new("127.0.0.1:1")
    lease = etcd.lease = LavinMQ::Etcd::Lease.grant(etcd, 1i64, 10)
    lease.release
    etcd.expired_before_revoke.should be_false
    expect_raises(LavinMQ::Etcd::Lease::Expired) { lease.wait(5.seconds) }
  end

  it "revokes on every release, and counts a lease already gone as released" do
    etcd = RecordingEtcd.new("127.0.0.1:1")
    lease = etcd.lease = LavinMQ::Etcd::Lease.grant(etcd, 1i64, 10)
    lease.release
    etcd.revoke_error = LavinMQ::Etcd::LeaseNotFound.new("etcdserver: requested lease not found")
    lease.release
    etcd.revokes.should eq 2
  end

  it "signals expiry when the revoke fails" do
    etcd = RecordingEtcd.new("127.0.0.1:1", revoke_error: LavinMQ::Etcd::Error.new("etcd unreachable"))
    lease = etcd.lease = LavinMQ::Etcd::Lease.grant(etcd, 1i64, 10)
    expect_raises(LavinMQ::Etcd::Error, "etcd unreachable") { lease.release }
    expect_raises(LavinMQ::Etcd::Lease::Expired) { lease.wait(5.seconds) }
  end

  # "no leader" during an etcd leader election, EOF while the etcd member
  # restarts (the gateway's error, raised as IO::EOFError)
  {LavinMQ::Etcd::NoLeader.new("etcdserver: no leader"), IO::EOFError.new("error reading from server: EOF")}.each do |error|
    it "keeps the lease through a transient #{error.class}" do
      failed = Atomic(Bool).new(false)
      etcd = RecordingEtcd.new("127.0.0.1:1", keepalive: ->(_id : Int64) do
        raise error unless failed.swap(true)
        3
      end)
      lease = LavinMQ::Etcd::Lease.grant(etcd, 1i64, 3)
      lease.wait(4.seconds) # keepalives every second, the first one fails
    ensure
      lease.try &.release
    end
  end

  it "expires locally when no keepalive succeeds within the TTL" do
    # Like a keepalive stuck in Etcd#with_tcp's retry loop while etcd has no quorum
    stuck = Channel(Nil).new
    etcd = RecordingEtcd.new("127.0.0.1:1", keepalive: ->(_id : Int64) { stuck.receive?; 3 })
    started = Time.instant
    lease = LavinMQ::Etcd::Lease.grant(etcd, 1i64, 3)
    expect_raises(LavinMQ::Etcd::Lease::Expired, "No keepalive succeeded within the lease TTL") { lease.wait(6.seconds) }
    (Time.instant - started).should be >= 2.5.seconds
  ensure
    lease.try &.release
    stuck.try &.close
  end

  # Like a keepalive the local etcd member forwards to an etcd leader that
  # stopped answering: the request is retried before the TTL runs out.
  it "keeps the lease through a keepalive that gets no answer" do
    keepalives = Atomic(Int32).new(0)
    unanswered = Channel(Nil).new
    server = HTTP::Server.new do |ctx|
      ctx.response.content_type = "application/json"
      unanswered.receive? if keepalives.add(1) == 0
      ctx.response.print %({"result":{"ID":"1","TTL":"3"}})
    end
    address = server.bind_tcp("127.0.0.1", 0)
    spawn(name: "fake etcd") { server.listen }
    etcd = LavinMQ::Etcd.new("127.0.0.1:#{address.port}")
    lease = LavinMQ::Etcd::Lease.grant(etcd, 1i64, 3)
    lease.wait(5.seconds) # longer than the 3 s TTL
    keepalives.get.should be > 1
  ensure
    lease.try &.release
    unanswered.try &.close
    server.try &.close
  end

  # etcd counts the TTL from the grant it answered, not from the first attempt
  # that Etcd#with_tcp retried
  it "keeps a lease whose grant succeeded after retrying for longer than the TTL" do
    started = Time.instant
    server = HTTP::Server.new do |ctx|
      ctx.response.content_type = "application/json"
      case ctx.request.path
      when "/v3/lease/grant"
        if Time.instant - started < 3.5.seconds
          ctx.response.status_code = 503
          ctx.response.print %({"error":"etcdserver: request timed out"})
        else
          ctx.response.print %({"ID":"1","TTL":"3"})
        end
      when "/v3/lease/keepalive"
        ctx.response.print %({"result":{"ID":"1","TTL":"3"}})
      else
        ctx.response.print "{}"
      end
    end
    address = server.bind_tcp("127.0.0.1", 0)
    spawn(name: "fake etcd") { server.listen }
    etcd = LavinMQ::Etcd.new("127.0.0.1:#{address.port}")
    lease = etcd.lease_grant(3, 1)
    lease.wait(1.second) # raised at once when the deadline counted from the first attempt
  ensure
    lease.try &.release
    server.try &.close
  end

  # The keepalive loop gives up too, with the last error, not only Lease#wait
  it "stops sending keepalives and signals expiry when they still fail at the deadline" do
    etcd = RecordingEtcd.new("127.0.0.1:1", keepalive: ->(_id : Int64) : Int32 do
      raise LavinMQ::Etcd::NoLeader.new("etcdserver: no leader")
    end)
    lease = LavinMQ::Etcd::Lease.grant(etcd, 1i64, 1)
    select
    when err = lease.expired.receive?
      err.should be_a(LavinMQ::Etcd::NoLeader)
    when timeout(3.seconds)
      fail "the keepalive loop kept retrying past the deadline"
    end
  ensure
    lease.try &.release
  end

  it "schedules the next keepalive from when the previous one was sent" do
    sent = Channel(Time::Instant).new(2)
    etcd = RecordingEtcd.new("127.0.0.1:1", keepalive: ->(_id : Int64) do
      sent.send(Time.instant) rescue nil
      sleep 0.6.seconds # a slow answer
      3
    end)
    lease = LavinMQ::Etcd::Lease.grant(etcd, 1i64, 3)
    first = sent.receive
    # A third of the TTL is 1 s, counted from the answer it would be 1.6 s
    (sent.receive - first).should be_close(1.second, 0.3.seconds)
  ensure
    sent.try &.close
    lease.try &.release
  end

  it "expires when etcd reports the lease gone" do
    etcd = RecordingEtcd.new("127.0.0.1:1")
    lease = LavinMQ::Etcd::Lease.grant(etcd, 1i64, 3)
    # Within the TTL, so the local deadline can't be what ends it
    ex = expect_raises(LavinMQ::Etcd::Lease::Expired) { lease.wait(2.seconds) }
    ex.cause.should be_a(LavinMQ::Etcd::LeaseNotFound)
  end
end

class EtcdCluster
  @client_ports : Array(Int32)
  @peer_ports : Array(Int32)

  def initialize(nodes = 3)
    @client_ports = Array.new(nodes) { unused_port }
    @peer_ports = Array.new(nodes) { unused_port }
    @data_dir = File.tempname("etcd", "spec")
  end

  def endpoints
    @client_ports.join(",") { |p| "127.0.0.1:#{p}" }
  end

  def endpoint(i)
    "127.0.0.1:#{@client_ports[i]}"
  end

  # The current etcd leader, as an index into the processes that #run yields
  def leader_index : Int32
    @client_ports.each_with_index do |p, i|
      json = JSON.parse(HTTP::Client.post("http://127.0.0.1:#{p}/v3/maintenance/status", body: "{}").body)
      return i if json.dig?("header", "member_id") == json["leader"]?
    end
    raise "No etcd leader"
  end

  def run(&)
    etcds = start
    begin
      wait_until_online
      yield etcds
    ensure
      stop(etcds)
    end
  end

  def start : Array(Process)
    ensure_etcd_in_path!
    # One member at a time, as a peer that isn't serving yet stalls a starting member's bootstrap check for 1s
    Array.new(@peer_ports.size) do |i|
      start_process(i).tap { wait_until_serving_peers(@peer_ports[i]) }
    end
  end

  # The peer port serves once the member has started, the client port only with a quorum
  private def wait_until_serving_peers(port)
    client = HTTP::Client.new("127.0.0.1", port)
    client.read_timeout = 1.second
    100.times do
      sleep 20.milliseconds
      client.get("/version")
      break
    rescue IO::Error
      client.close
    end
  ensure
    client.try &.close
  end

  def start_process(node_number)
    client_port = @client_ports[node_number]
    peer_port = @peer_ports[node_number]
    initial_cluster = @peer_ports.map_with_index { |p, i| "l#{i}=http://127.0.0.1:#{p}" }.join(",")
    data_dir = File.join(@data_dir, "l#{node_number}.etcd")
    FileUtils.rm_rf data_dir
    args = [
      "--name=l#{node_number}",
      "--data-dir=#{data_dir}",
      "--listen-peer-urls=http://127.0.0.1:#{peer_port}",
      "--listen-client-urls=http://127.0.0.1:#{client_port}",
      "--advertise-client-urls=http://127.0.0.1:#{client_port}",
      "--initial-advertise-peer-urls=http://127.0.0.1:#{peer_port}",
      "--initial-cluster", initial_cluster,
      "--logger=zap",
      "--log-level=error",
      "--unsafe-no-fsync=true",
    ]
    args.concat(ETCD_SPEC_TIMING_FLAGS) if @peer_ports.size == 1
    Process.new("etcd", args, output: STDOUT, error: STDERR)
  end

  def stop(etcds)
    etcds.each { |p| p.terminate(graceful: false) if p.exists? }
    FileUtils.rm_rf @data_dir
  end

  private def wait_until_online(retries = 3)
    @client_ports.each_with_index do |port, idx|
      i = 0
      client = HTTP::Client.new("127.0.0.1", port)
      loop do
        sleep 20.milliseconds
        response = client.get("/version")
        if response.status.ok?
          next if response.body.includes? "not_decided"
          break
        end
      rescue e : Exception
        i += 1
        if i >= 100
          retries -= 1
          raise "Etcd on port #{port} not up? (#{e.message})" if retries == 0

          start_process(idx)
          wait_until_online(retries)
        end
        next
      end
    end
  end
end

# Etcd stand-in that never connects and records whether the lease had already
# signaled expiry when the revoke was sent. Keepalives report the lease gone,
# unless a *keepalive* is given.
private class RecordingEtcd < LavinMQ::Etcd
  property lease : LavinMQ::Etcd::Lease?
  getter expired_before_revoke : Bool?
  getter revokes = 0
  property revoke_error : Exception?

  def initialize(endpoints, @revoke_error : Exception? = nil, @keepalive : Proc(Int64, Int32)? = nil)
    super(endpoints)
  end

  def lease_revoke(id) : Nil
    @revokes += 1
    @expired_before_revoke = @lease.try &.expired.closed?
    @revoke_error.try { |ex| raise ex }
  end

  def lease_keepalive(id, timeout : Time::Span? = nil) : {Int32, Time::Instant}
    if keepalive = @keepalive
      sent = Time.instant
      return {keepalive.call(id.to_i64), sent}
    end
    raise LavinMQ::Etcd::LeaseNotFound.new("stand-in")
  end
end

# Etcd stand-in where the old lease is in its last second: the first grant
# fails, and timetolive leaves out the TTL of 0
private class LastSecondEtcd < LavinMQ::Etcd
  getter grants = 0

  private def post_timed(path, body, read_timeout : Time::Span? = nil) : {JSON::Any, Time::Instant}
    json = case path
           when "/v3/lease/grant"
             @grants += 1
             raise LavinMQ::Etcd::LeaseAlreadyExists.new("lease already exists") if @grants == 1
             JSON.parse(%({"ID":"7","TTL":"10"}))
           when "/v3/lease/timetolive"
             JSON.parse(%({"ID":"7","grantedTTL":"10"}))
           else
             JSON.parse("{}")
           end
    {json, Time.instant}
  end
end
