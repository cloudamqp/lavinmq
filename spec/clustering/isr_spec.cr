require "../spec_helper"
require "../../src/lavinmq/clustering/server"
require "../../src/lavinmq/clustering/client"
require "lz4"

# Records the ISR sets the Server writes, so specs can assert ISR membership
# changes without a real etcd. Can be made to fail (coordinator unreachable)
# to assert that publish confirms stall until the ISR write succeeds.
class SpyCoordinator < LavinMQ::Clustering::Coordinator
  @lock = Mutex.new
  @failing = false
  @failed_updates = 0
  getter isr_updates = Array(Set(Int32)).new

  def update_isr(synced_node_ids : Set(Int32)) : Nil
    @lock.synchronize do
      if @failing
        @failed_updates += 1
        raise Error.new("coordinator unavailable (spec)")
      end
      @isr_updates << synced_node_ids.dup
    end
  end

  def failing=(value : Bool)
    @lock.synchronize { @failing = value }
  end

  def failed_updates : Int32
    @lock.synchronize { @failed_updates }
  end

  def password : String
    "isr-spec-secret"
  end

  def last_isr : Set(Int32)?
    @lock.synchronize { @isr_updates.last? }
  end

  class Error < Exception; end
end

# Drives the clustering handshake + two full-sync passes (requesting no files)
# so the follower reaches the Synced state on the leader.
private def sync_follower(server, port, id : Int32) : TCPSocket
  sync_follower_stream(server, port, id, LavinMQ::Clustering::Start).first
end

private def sync_follower_stream(server, port, id : Int32, header)
  io = TCPSocket.new("localhost", port)
  io.write header
  io.write_bytes server.password.bytesize.to_u8, IO::ByteFormat::LittleEndian
  io.write server.password.to_slice
  io.read_byte # password-accepted byte
  io.write_bytes id, IO::ByteFormat::LittleEndian
  io.flush
  lz4 = Compress::LZ4::Reader.new(io)
  sha1_size = Digest::SHA1.new.digest_size
  2.times do |pass|
    loop do
      len = lz4.read_bytes Int32, IO::ByteFormat::LittleEndian
      break if len.zero?
      lz4.skip len
      lz4.skip sha1_size
    end
    io.write_bytes 0i32 # request no files
    io.write_byte(0u8) if pass.zero? && header == LavinMQ::Clustering::StartV3
    io.flush
  end
  {io, lz4}
rescue ex
  io.try &.close
  raise ex
end

private def append_during_sync(server, path, data)
  appended = Channel(Nil).new
  spawn do
    offset = File.size(path)
    File.open(path, "a", &.print(data))
    server.append_bytes(path, data.to_slice, offset)
    server.wait_for_followers
    appended.close
  end
  select
  when appended.receive?
  when timeout(2.seconds)
    fail "Follower disk flush blocked a publish"
  end
end

# Hold the follower's disk flushes independently of network timing.
private class JoiningClient < ClusteringSpecHelper::TestClient
  getter syncing = Channel(Nil).new(2)
  getter proceed = Channel(Nil).new

  private def sync_data_dir : Nil
    @syncing.send(nil)
    @proceed.receive?
    super
  end
end

describe LavinMQ::Clustering::Server do
  it "aborts the join if a segment registered by path cannot be read" do
    config = LavinMQ::Config.instance
    coordinator = SpyCoordinator.new
    coordinator.update_isr(Set{0, 7})
    server = LavinMQ::Clustering::Server.new(config, coordinator, 0)
    # EISDIR fails the read even as root.
    path = File.join(config.data_dir, "msgs.0000000001")
    Dir.mkdir_p(path)
    server.register_file(path)
    listener = TCPServer.new("localhost", 0)
    spawn server.listen(listener)
    expect_raises(IO::EOFError) do
      sync_follower_stream(server, listener.local_address.port, 7, LavinMQ::Clustering::StartV3)
    end
    coordinator.last_isr.should eq Set{0}
    server.all_followers.should be_empty
  ensure
    server.try &.close
    listener.try &.close
    Dir.delete?(path) if path
  end

  it "drops a joiner that stalls after the final transfer within the streaming ack timeout" do
    coordinator = SpyCoordinator.new
    server = LavinMQ::Clustering::Server.new(LavinMQ::Config.instance, coordinator, 0, ack_timeout: 100.milliseconds)
    listener = TCPServer.new("localhost", 0)
    spawn server.listen(listener)
    io, stream = sync_follower_stream(server, listener.local_address.port, 7, LavinMQ::Clustering::StartV3)
    io.read_timeout = 2.seconds
    length = stream.read_bytes(Int32, IO::ByteFormat::LittleEndian)
    stream.read_string(length).should eq "$."
    stream.read_bytes(Int64, IO::ByteFormat::LittleEndian).should eq 0
    io.read_byte.should be_nil
    coordinator.last_isr.should eq Set{0}
    server.all_followers.should be_empty
  ensure
    io.try &.close
    server.try &.close
    listener.try &.close
  end

  {2, 3}.each do |version|
    it "streams writes during a v#{version} follower's disk flushes and fences them before admission" do
      with_datadir do |dir|
        coordinator = SpyCoordinator.new
        config = LavinMQ::Config.instance
        server = LavinMQ::Clustering::Server.new(config, coordinator, 0)
        path = File.join(config.data_dir, "queued")
        File.write(path, "a")
        server.register_file(path)
        listener = TCPServer.new("localhost", 0)
        port = listener.local_address.port
        spawn server.listen(listener)
        follower = config.dup
        follower.data_dir = dir
        follower.metrics_http_port = -1
        client = JoiningClient.new(follower, 7, server.password, proxy: false)
        client.protocol_version = version
        done = Channel(Nil).new
        spawn do
          client.follow("localhost", port)
        ensure
          done.close
        end
        copy = File.join(dir, "queued")
        marker = File.join(dir, ".replica-boot")
        if version == 3
          client.syncing.receive
          coordinator.last_isr.should eq Set{0}
          File.read(marker).should eq LavinMQ::Clustering::SYNCING
          append_during_sync(server, path, "b")
          client.proceed.send(nil)
        end
        client.syncing.receive
        File.read(copy).should eq(version == 3 ? "ab" : "a")
        File.read(marker).should eq LavinMQ::Clustering::SYNCING
        coordinator.last_isr.should eq Set{0}
        append_during_sync(server, path, "c")
        client.proceed.send(nil)

        # The snapshot is complete. Intervening writes still need a sync.
        client.syncing.receive
        File.read(copy).should eq(version == 3 ? "abc" : "ac")
        File.read(marker).should eq LavinMQ::Clustering::BOOT_ID
        coordinator.last_isr.should eq Set{0}
        client.proceed.send(nil)
        wait_for { coordinator.last_isr == Set{0, 7} }
        append_during_sync(server, path, "d")
        File.read(copy).should eq(version == 3 ? "abcd" : "acd")
      ensure
        client.try &.proceed.close
        client.try &.close
        done.try &.receive?
        server.try &.close
        listener.try &.close
      end
    end
  end

  it "waits for the follower to finish full sync before admitting it to the ISR" do
    coordinator = SpyCoordinator.new
    coordinator.update_isr(Set{0, 7}) # a caught-up disconnect can leave the old id listed
    server = LavinMQ::Clustering::Server.new(LavinMQ::Config.instance, coordinator, 0)
    listener = TCPServer.new("localhost", 0)
    spawn server.listen(listener)
    io, stream = sync_follower_stream(server, listener.local_address.port, 7, LavinMQ::Clustering::StartV2)
    io.read_timeout = 2.seconds
    # The first stream record can only be acknowledged after the follower
    # has completed both passes, synced its data and stamped its local marker.
    length = stream.read_bytes(Int32, IO::ByteFormat::LittleEndian)
    stream.read_string(length).should eq "$."
    stream.read_bytes(Int64, IO::ByteFormat::LittleEndian).should eq 0
    coordinator.last_isr.try(&.includes?(7)).should_not be_true
    io.write_bytes (length + 12).to_i64, IO::ByteFormat::LittleEndian
    io.flush
    wait_for { coordinator.last_isr.try &.includes?(7) }
  ensure
    io.try &.close
    server.try &.close
    listener.try &.close
  end

  describe "ISR maintenance on follower disconnect" do
    it "removes a follower that was behind from the ISR immediately, before the next write" do
      data_dir = LavinMQ::Config.instance.data_dir
      Dir.mkdir_p(data_dir)
      coordinator = SpyCoordinator.new
      server = LavinMQ::Clustering::Server.new(LavinMQ::Config.instance, coordinator, 0)
      tcp_server = TCPServer.new("localhost", 0)
      spawn(server.listen(tcp_server), name: "isr behind spec")

      follower_id = 7
      client_io = sync_follower(server, tcp_server.local_address.port, follower_id)
      wait_for { server.followers.any? &.id.== follower_id }
      coordinator.last_isr.try(&.includes?(follower_id)).should be_true # joined the ISR

      # Replicate data the raw follower never acks → it falls behind.
      server.append_bytes(File.join(data_dir, "lag"), "x".to_slice, 0i64)
      wait_for { server.followers.find(&.id.== follower_id).try { |f| f.lag_in_bytes > 0 } }

      client_io.close # drop while behind; no further replication write follows

      wait_for { coordinator.last_isr.try { |s| !s.includes?(follower_id) } }
      isr = coordinator.last_isr.should_not be_nil
      isr.includes?(follower_id).should be_false
    ensure
      client_io.try &.close
      server.try &.close
      tcp_server.try &.close
      FileUtils.rm_rf LavinMQ::Config.instance.data_dir
    end

    it "keeps a caught-up follower in the ISR after it disconnects (valid failover candidate)" do
      data_dir = LavinMQ::Config.instance.data_dir
      Dir.mkdir_p(data_dir)
      coordinator = SpyCoordinator.new
      server = LavinMQ::Clustering::Server.new(LavinMQ::Config.instance, coordinator, 0)
      tcp_server = TCPServer.new("localhost", 0)
      spawn(server.listen(tcp_server), name: "isr caught-up spec")

      follower_id = 9
      client_io = sync_follower(server, tcp_server.local_address.port, follower_id)
      wait_for { server.followers.any? &.id.== follower_id }
      server.followers.find!(&.id.== follower_id).lag_in_bytes.should eq 0

      client_io.close                      # drop while fully caught up; no writes in flight
      wait_for { server.followers.empty? } # leader noticed the disconnect

      # No eager flush: the ISR still lists the follower (it has everything
      # confirmed so far and is a valid candidate). It is only removed before
      # the next replicated durable operation or publish confirm (see the
      # specs below).
      isr = coordinator.last_isr.should_not be_nil
      isr.includes?(follower_id).should be_true
    ensure
      client_io.try &.close
      server.try &.close
      tcp_server.try &.close
      FileUtils.rm_rf LavinMQ::Config.instance.data_dir
    end
  end

  describe "join failures" do
    # Regression: if the join's ISR commit raised after mark_synced!, the
    # follower used to stay in @followers as Synced with no ack_loop running —
    # a zombie that every wait_for_confirm (publish confirms, definition
    # fences) blocked on forever. It must be removed like any other
    # disconnect.
    it "drops a follower whose join failed at the ISR commit, instead of leaving a zombie" do
      data_dir = LavinMQ::Config.instance.data_dir
      Dir.mkdir_p(data_dir)
      coordinator = SpyCoordinator.new
      server = LavinMQ::Clustering::Server.new(LavinMQ::Config.instance, coordinator, 0)
      tcp_server = TCPServer.new("localhost", 0)
      spawn(server.listen(tcp_server), name: "isr join failure spec")

      coordinator.failing = true # the join's ISR commit will raise after mark_synced!
      follower_id = 3
      client_io = sync_follower(server, tcp_server.local_address.port, follower_id)

      wait_for { server.all_followers.empty? }

      coordinator.failing = false
      # The next durable operation must commit an ISR without the follower
      # and must not hang waiting for an ack that can never come.
      server.append_bytes(File.join(data_dir, "file"), "x".to_slice, 0i64)
      done = Channel(Nil).new(1)
      spawn(name: "wait_for_followers join failure spec") do
        server.wait_for_followers
        done.send nil
      end
      select
      when done.receive
      when timeout(5.seconds)
        fail "wait_for_followers hung after the failed join"
      end
      coordinator.last_isr.try(&.includes?(follower_id)).should be_false
    ensure
      client_io.try &.close
      server.try &.close
      tcp_server.try &.close
      FileUtils.rm_rf LavinMQ::Config.instance.data_dir
    end
  end

  describe "durable operations against the ISR" do
    it "commits a dirty ISR before a replicated durable operation returns" do
      data_dir = LavinMQ::Config.instance.data_dir
      Dir.mkdir_p(data_dir)
      coordinator = SpyCoordinator.new
      server = LavinMQ::Clustering::Server.new(LavinMQ::Config.instance, coordinator, 0)
      tcp_server = TCPServer.new("localhost", 0)
      spawn(server.listen(tcp_server), name: "isr durable op spec")

      follower_id = 9
      client_io = sync_follower(server, tcp_server.local_address.port, follower_id)
      wait_for { server.followers.any? &.id.== follower_id }

      client_io.close # caught-up disconnect: stays in the ISR, marks it dirty
      wait_for { server.followers.empty? }
      isr = coordinator.last_isr.should_not be_nil
      isr.includes?(follower_id).should be_true

      # Durable operations that don't go through the Persister (queue/exchange
      # declares appending to definitions.amqp, users.json replaces, segment
      # deletes) must commit the shrunken ISR before they return — and thus
      # before they are acknowledged to any client — otherwise a leader crash
      # could elect the disconnected follower without the acknowledged change.
      server.append_bytes(File.join(data_dir, "definitions.amqp"), "frame".to_slice, 0i64)
      isr = coordinator.last_isr.should_not be_nil
      isr.includes?(follower_id).should be_false
    ensure
      client_io.try &.close
      server.try &.close
      tcp_server.try &.close
      FileUtils.rm_rf LavinMQ::Config.instance.data_dir
    end
  end

  describe "definition changes against follower acks" do
    it "holds a durable queue declare until in-sync followers ack it" do
      data_dir = LavinMQ::Config.instance.data_dir
      Dir.mkdir_p(data_dir)
      coordinator = SpyCoordinator.new
      server = LavinMQ::Clustering::Server.new(LavinMQ::Config.instance, coordinator, 0)
      tcp_server = TCPServer.new("localhost", 0)
      spawn(server.listen(tcp_server), name: "isr declare fence spec")

      follower_id = 5
      client_io = sync_follower(server, tcp_server.local_address.port, follower_id)
      wait_for { server.followers.any? &.id.== follower_id }

      with_amqp_server(replicator: server) do |s|
        with_channel(s) do |ch|
          declared = Channel(Nil).new(1)
          spawn(name: "declare queue spec") do
            ch.queue("definition_fence", durable: true)
            declared.send nil
          rescue
            declared.close
          end

          # The declare's definition is replicated but the raw follower never
          # acks; the Declare-Ok must be held back, like a publish confirm.
          wait_for { server.followers.find(&.id.== follower_id).try { |f| f.lag_in_bytes > 0 } }
          select
          when declared.receive
            fail "Declare-Ok delivered before the follower acked the definition"
          when timeout(300.milliseconds)
          end

          # Ack everything outstanding; the declare must now complete.
          follower = server.followers.find!(&.id.== follower_id)
          client_io.write_bytes follower.lag_in_bytes, IO::ByteFormat::LittleEndian
          select
          when declared.receive
          when timeout(5.seconds)
            fail "Declare-Ok never delivered after the follower acked"
          end
          isr = coordinator.last_isr.should_not be_nil
          isr.includes?(follower_id).should be_true
        end
      end
    ensure
      client_io.try &.close
      server.try &.close
      tcp_server.try &.close
      FileUtils.rm_rf LavinMQ::Config.instance.data_dir
    end

    it "completes a declare by evicting a follower that never acks, after committing its ISR removal" do
      data_dir = LavinMQ::Config.instance.data_dir
      Dir.mkdir_p(data_dir)
      coordinator = SpyCoordinator.new
      # Shorter than the production ack deadline, to evict the follower sooner
      server = LavinMQ::Clustering::Server.new(LavinMQ::Config.instance, coordinator, 0,
        ack_timeout: 500.milliseconds)
      tcp_server = TCPServer.new("localhost", 0)
      spawn(server.listen(tcp_server), name: "isr declare evict spec")

      follower_id = 5
      client_io = sync_follower(server, tcp_server.local_address.port, follower_id)
      wait_for { server.followers.any? &.id.== follower_id }

      with_amqp_server(replicator: server) do |s|
        # Ack what the startup replicated, so the ack deadline starts with the declare's bytes
        server.followers.find(&.id.== follower_id).try do |follower|
          client_io.write_bytes follower.lag_in_bytes, IO::ByteFormat::LittleEndian
        end
        with_channel(s) do |ch|
          declared = Channel(Nil).new(1)
          spawn(name: "declare queue spec") do
            ch.queue("definition_fence_evict", durable: true)
            declared.send nil
          rescue
            declared.close
          end

          # The follower never acks: after the ack deadline it is dropped and
          # its ISR removal committed, and only then may the declare complete
          # — the remaining failover candidates all have the definition.
          select
          when declared.receive
          when timeout(10.seconds)
            fail "Declare-Ok never delivered after the silent follower was evicted"
          end
          isr = coordinator.last_isr.should_not be_nil
          isr.includes?(follower_id).should be_false
        end
      end
    ensure
      client_io.try &.close
      server.try &.close
      tcp_server.try &.close
      FileUtils.rm_rf LavinMQ::Config.instance.data_dir
    end
  end

  describe "publish confirms against the ISR" do
    it "flushes a dirty ISR before delivering a publish confirm" do
      data_dir = LavinMQ::Config.instance.data_dir
      Dir.mkdir_p(data_dir)
      coordinator = SpyCoordinator.new
      server = LavinMQ::Clustering::Server.new(LavinMQ::Config.instance, coordinator, 0)
      tcp_server = TCPServer.new("localhost", 0)
      spawn(server.listen(tcp_server), name: "isr confirm flush spec")

      follower_id = 9
      client_io = sync_follower(server, tcp_server.local_address.port, follower_id)
      wait_for { server.followers.any? &.id.== follower_id }

      client_io.close # caught-up disconnect: stays in the ISR, marks it dirty
      wait_for { server.followers.empty? }
      isr = coordinator.last_isr.should_not be_nil
      isr.includes?(follower_id).should be_true

      # The confirm itself must commit the shrunken ISR first: everything
      # confirmed from here on is missing on the disconnected follower, so it
      # may not be listed as a failover candidate anymore.
      with_amqp_server(replicator: server) do |s|
        with_channel(s) do |ch|
          q = ch.queue("isr_confirm_flush", durable: true)
          q.publish_confirm("m", props: AMQP::Client::Properties.new(delivery_mode: 2_u8)).should be_true
        end
      end
      isr = coordinator.last_isr.should_not be_nil
      isr.includes?(follower_id).should be_false
    ensure
      client_io.try &.close
      server.try &.close
      tcp_server.try &.close
      FileUtils.rm_rf LavinMQ::Config.instance.data_dir
    end

    it "flushes a dirty ISR before delivering a publish confirm when sync is disabled" do
      LavinMQ::Config.instance.sync = false
      data_dir = LavinMQ::Config.instance.data_dir
      Dir.mkdir_p(data_dir)
      coordinator = SpyCoordinator.new
      server = LavinMQ::Clustering::Server.new(LavinMQ::Config.instance, coordinator, 0)
      tcp_server = TCPServer.new("localhost", 0)
      spawn(server.listen(tcp_server), name: "isr no-sync confirm flush spec")

      follower_id = 9
      client_io = sync_follower(server, tcp_server.local_address.port, follower_id)
      wait_for { server.followers.any? &.id.== follower_id }

      client_io.close # caught-up disconnect: stays in the ISR, marks it dirty
      wait_for { server.followers.empty? }
      isr = coordinator.last_isr.should_not be_nil
      isr.includes?(follower_id).should be_true

      with_amqp_server(replicator: server) do |s|
        with_channel(s) do |ch|
          q = ch.queue("isr_no_sync_confirm_flush", durable: true)
          q.publish_confirm("m", props: AMQP::Client::Properties.new(delivery_mode: 2_u8)).should be_true
        end
      end
      isr = coordinator.last_isr.should_not be_nil
      isr.includes?(follower_id).should be_false
    ensure
      client_io.try &.close
      server.try &.close
      tcp_server.try &.close
      FileUtils.rm_rf LavinMQ::Config.instance.data_dir
    end

    it "waits for in-sync follower acks before confirming when sync is disabled" do
      LavinMQ::Config.instance.sync = false
      data_dir = LavinMQ::Config.instance.data_dir
      Dir.mkdir_p(data_dir)
      coordinator = SpyCoordinator.new
      server = LavinMQ::Clustering::Server.new(LavinMQ::Config.instance, coordinator, 0)
      tcp_server = TCPServer.new("localhost", 0)
      spawn(server.listen(tcp_server), name: "isr no-sync confirm ack spec")

      follower_id = 8
      client_io = nil.as(TCPSocket?)
      with_amqp_server(replicator: server) do |s|
        with_channel(s) do |ch|
          ch.confirm_select
          q = ch.queue("isr_no_sync_confirm_ack", durable: true)
          client_io = sync_follower(server, tcp_server.local_address.port, follower_id)
          wait_for { server.followers.any? &.id.== follower_id }

          q.publish "m", props: AMQP::Client::Properties.new(delivery_mode: 2_u8)
          wait_for { server.followers.find(&.id.== follower_id).try { |f| f.lag_in_bytes > 0 } }

          confirmed = Channel(Bool).new(1)
          spawn(name: "no-sync wait_for_confirms spec") do
            confirmed.send(ch.wait_for_confirms)
          rescue
            confirmed.close
          end

          select
          when confirmed.receive
            fail "confirm delivered before the in-sync follower acked"
          when timeout(300.milliseconds)
          end

          follower = server.followers.find!(&.id.== follower_id)
          client_io.write_bytes follower.lag_in_bytes, IO::ByteFormat::LittleEndian
          select
          when ok = confirmed.receive
            ok.should be_true
          when timeout(5.seconds)
            fail "confirm never delivered after the in-sync follower acked"
          end
        end
      end
    ensure
      client_io.try &.close
      server.try &.close
      tcp_server.try &.close
      FileUtils.rm_rf LavinMQ::Config.instance.data_dir
    end

    it "stalls publish confirms until a dead follower's ISR removal is committed" do
      data_dir = LavinMQ::Config.instance.data_dir
      Dir.mkdir_p(data_dir)
      coordinator = SpyCoordinator.new
      server = LavinMQ::Clustering::Server.new(LavinMQ::Config.instance, coordinator, 0,
        isr_retry_interval: 20.milliseconds)
      tcp_server = TCPServer.new("localhost", 0)
      spawn(server.listen(tcp_server), name: "isr confirm stall spec")

      follower_id = 7
      client_io = nil.as(TCPSocket?)
      with_amqp_server(replicator: server) do |s|
        with_channel(s) do |ch|
          ch.confirm_select
          # Declare before the follower joins: a durable declare also waits
          # for follower acks, and this raw follower never acks anything.
          q = ch.queue("isr_confirm_stall", durable: true)
          client_io = sync_follower(server, tcp_server.local_address.port, follower_id)
          wait_for { server.followers.any? &.id.== follower_id }

          coordinator.failing = true # coordinator becomes unreachable
          q.publish "m", props: AMQP::Client::Properties.new(delivery_mode: 2_u8)
          # The raw follower never acks; once bytes are outstanding, drop it.
          wait_for { server.all_followers.first?.try { |f| f.lag_in_bytes > 0 } }
          client_io.close # dies while behind, with a pending confirm

          confirmed = Channel(Bool).new(1)
          spawn(name: "wait_for_confirms spec") do
            confirmed.send(ch.wait_for_confirms)
          rescue
            confirmed.close
          end

          # The follower may still be a failover candidate, so the confirm must not be delivered
          failed = coordinator.failed_updates
          wait_for { coordinator.failed_updates >= failed + 5 }
          select
          when confirmed.receive
            fail "confirm delivered before the follower's ISR removal was committed"
          when timeout(200.milliseconds)
          end

          coordinator.failing = false # coordinator is back
          select
          when ok = confirmed.receive
            ok.should be_true
          when timeout(5.seconds)
            fail "confirm never delivered after the ISR write succeeded"
          end
          isr = coordinator.last_isr.should_not be_nil
          isr.includes?(follower_id).should be_false
        end
      end
    ensure
      client_io.try &.close
      server.try &.close
      tcp_server.try &.close
      FileUtils.rm_rf LavinMQ::Config.instance.data_dir
    end
  end
end
