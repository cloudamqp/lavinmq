require "../spec_helper"
require "../../src/lavinmq/clustering/replication/server"
require "../../src/lavinmq/clustering/replication/client"
require "lz4"

# Records the ISR sets the Server writes, so specs can assert ISR membership
# changes without a real raft cluster. Can be made to fail (coordinator unreachable)
# to assert that publish confirms stall until the ISR write succeeds.
class SpyCoordinator
  include LavinMQ::Clustering::Coordinator

  @lock = Mutex.new
  @failing = false
  @stale = false
  @failed_updates = 0
  getter isr_updates = Array(Set(Int32)).new

  def update_isr(synced_node_ids : Set(Int32)) : Nil
    @lock.synchronize do
      raise LavinMQ::Clustering::Coordinator::StaleLeadership.new("Not the leader (spec)") if @stale
      if @failing
        @failed_updates += 1
        raise Error.new("coordinator unavailable (spec)")
      end
      @isr_updates << synced_node_ids.dup
    end
  end

  # Not the leader anymore, as the builtin backend reports it
  def stale=(value : Bool)
    @lock.synchronize { @stale = value }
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
  io = TCPSocket.new("localhost", port)
  io.write LavinMQ::Clustering::Start
  io.write_bytes server.password.bytesize.to_u8, IO::ByteFormat::LittleEndian
  io.write server.password.to_slice
  io.read_byte # password-accepted byte
  io.write_bytes id, IO::ByteFormat::LittleEndian
  io.flush
  lz4 = Compress::LZ4::Reader.new(io)
  sha1_size = Digest::SHA1.new.digest_size
  2.times do
    loop do
      len = lz4.read_bytes Int32, IO::ByteFormat::LittleEndian
      break if len.zero?
      lz4.skip len
      lz4.skip sha1_size
    end
    io.write_bytes 0i32 # request no files
    io.flush
  end
  io
end

describe LavinMQ::Clustering::Replication::Server do
  describe "ISR maintenance on follower disconnect" do
    it "removes a follower that was behind from the ISR immediately, before the next write" do
      data_dir = LavinMQ::Config.instance.data_dir
      Dir.mkdir_p(data_dir)
      coordinator = SpyCoordinator.new
      server = LavinMQ::Clustering::Replication::Server.new(LavinMQ::Config.instance, coordinator, 0)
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
      server = LavinMQ::Clustering::Replication::Server.new(LavinMQ::Config.instance, coordinator, 0)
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

  describe "after losing leadership" do
    it "lets the broker's own writes complete once replication is closed" do
      data_dir = LavinMQ::Config.instance.data_dir
      Dir.mkdir_p(data_dir)
      coordinator = SpyCoordinator.new
      coordinator.stale = true
      server = LavinMQ::Clustering::Replication::Server.new(LavinMQ::Config.instance, coordinator, 0)
      path = File.join(data_dir, "file")
      File.write(path, "x")
      # A new server's ISR is dirty, so a replicated write commits it first
      expect_raises(LavinMQ::Clustering::Coordinator::StaleLeadership) { server.replace_file(path) }
      server.close
      # As when the vhosts are closed after stepping down
      server.replace_file(path)
    ensure
      server.try &.close
      FileUtils.rm_rf LavinMQ::Config.instance.data_dir
    end

    it "closes a queue whose delete fails once replication is fenced" do
      Dir.mkdir_p(LavinMQ::Config.instance.data_dir)
      replicator = LavinMQ::Clustering::Replication::Server.new(LavinMQ::Config.instance, SpyCoordinator.new, 0)
      broker = LavinMQ::Server.new(LavinMQ::Config.instance, replicator)
      vhost = broker.vhosts["/"]
      vhost.declare_queue("fenced_delete", true, false)
      q = vhost.queue("fenced_delete")
      replicator.fence
      expect_raises(LavinMQ::Clustering::Coordinator::StaleLeadership) { vhost.delete_queue("fenced_delete") }
      vhost.queue?("fenced_delete").should be_nil
      # VHost#close can't reach it anymore. Left open, its expiry fibers would
      # act on the files a follower then syncs to the same paths.
      q.closed?.should be_true
    ensure
      broker.try &.close
      replicator.try &.close
      FileUtils.rm_rf LavinMQ::Config.instance.data_dir
    end
  end

  describe "closing a fenced broker" do
    it "closes every consumer of a channel whose close fails to delete an auto-delete queue" do
      Dir.mkdir_p(LavinMQ::Config.instance.data_dir)
      replicator = LavinMQ::Clustering::Replication::Server.new(LavinMQ::Config.instance, SpyCoordinator.new, 0)
      broker = LavinMQ::Server.new(LavinMQ::Config.instance, replicator)
      tcp_server = TCPServer.new("localhost", 0)
      broker.amqp_server.serve_for_specs(tcp_server)
      conn = AMQP::Client.new(port: tcp_server.local_address.port).connect
      ch = conn.channel
      ch.prefetch(1)
      # Deleting this queue raises once the channel closes
      ch.queue("fenced_auto_delete", durable: true, auto_delete: true).subscribe(no_ack: false) { }
      # This consumer's deliver loop waits for prefetch capacity
      q = ch.queue("fenced_prefetch", durable: true)
      2.times { q.publish "m" }
      q.subscribe(no_ack: false) { }
      wait_for { broker.vhosts["/"].queue("fenced_prefetch").unacked_count == 1 }
      replicator.fence
      closing = true
      closed = Channel(Nil).new(1)
      spawn(name: "close fenced broker spec") do
        broker.close
        closed.send nil
      end
      select
      when closed.receive
      when timeout(10.seconds)
        fail "closing the broker kept waiting for a consumer"
      end
    ensure
      conn.try &.close rescue nil
      broker.try &.close unless closing
      replicator.try &.close
      FileUtils.rm_rf LavinMQ::Config.instance.data_dir
    end
  end

  describe "closing the broker" do
    # E.g. etcd unreachable on shutdown: committing the ISR without a
    # follower that didn't ack would be retried until the lease expires
    it "doesn't wait on a follower that doesn't ack, nor on the coordinator" do
      data_dir = LavinMQ::Config.instance.data_dir
      Dir.mkdir_p(data_dir)
      coordinator = SpyCoordinator.new
      replicator = LavinMQ::Clustering::Replication::Server.new(LavinMQ::Config.instance, coordinator, 0)
      tcp_server = TCPServer.new("localhost", 0)
      spawn(replicator.listen(tcp_server), name: "isr close spec")
      broker = LavinMQ::Server.new(LavinMQ::Config.instance, replicator)
      client_io = sync_follower(replicator, tcp_server.local_address.port, 7)
      wait_for { replicator.followers.any? &.id.== 7 }
      # The raw follower never acks
      replicator.append_bytes(File.join(data_dir, "lag"), "x".to_slice, 0i64)
      wait_for { replicator.followers.find(&.id.== 7).try { |f| f.lag_in_bytes > 0 } }
      coordinator.failing = true
      closed = Channel(Nil).new(1)
      spawn(name: "close broker spec") do
        broker.close
        closed.send nil
      end
      select
      when closed.receive
      when timeout(10.seconds)
        fail "closing the broker kept waiting"
      end
      coordinator.isr_updates.last.should contain 7 # not taken out on close
    ensure
      coordinator.try &.failing = false
      client_io.try &.close
      replicator.try &.close
      tcp_server.try &.close
      FileUtils.rm_rf LavinMQ::Config.instance.data_dir
    end
  end

  describe "once closed" do
    # E.g. the target of a leadership handover, which must stay in the ISR
    it "doesn't take the followers it disconnects out of the ISR" do
      data_dir = LavinMQ::Config.instance.data_dir
      Dir.mkdir_p(data_dir)
      coordinator = SpyCoordinator.new
      server = LavinMQ::Clustering::Replication::Server.new(LavinMQ::Config.instance, coordinator, 0)
      tcp_server = TCPServer.new("localhost", 0)
      spawn(server.listen(tcp_server), name: "isr closed spec")
      follower_id = 7
      client_io = sync_follower(server, tcp_server.local_address.port, follower_id)
      wait_for { coordinator.last_isr.try &.includes?(follower_id) }
      # Behind, which would take it out of the ISR as it disconnects
      server.append_bytes(File.join(data_dir, "lag"), "x".to_slice, 0i64)
      wait_for { server.followers.find(&.id.== follower_id).try { |f| f.lag_in_bytes > 0 } }

      server.close
      sleep 200.milliseconds # its disconnect handled
      server.fenced?.should be_true
      coordinator.last_isr.should_not(be_nil).should contain follower_id
      expect_raises(LavinMQ::Clustering::Coordinator::StaleLeadership) { server.wait_for_followers }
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
      server = LavinMQ::Clustering::Replication::Server.new(LavinMQ::Config.instance, coordinator, 0)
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
      server = LavinMQ::Clustering::Replication::Server.new(LavinMQ::Config.instance, coordinator, 0)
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
      server = LavinMQ::Clustering::Replication::Server.new(LavinMQ::Config.instance, coordinator, 0)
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
      server = LavinMQ::Clustering::Replication::Server.new(LavinMQ::Config.instance, coordinator, 0,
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
      server = LavinMQ::Clustering::Replication::Server.new(LavinMQ::Config.instance, coordinator, 0)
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
      server = LavinMQ::Clustering::Replication::Server.new(LavinMQ::Config.instance, coordinator, 0)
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
      server = LavinMQ::Clustering::Replication::Server.new(LavinMQ::Config.instance, coordinator, 0)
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
      server = LavinMQ::Clustering::Replication::Server.new(LavinMQ::Config.instance, coordinator, 0,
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

    it "closes a publisher with CONNECTION_FORCED when the ISR write finds leadership lost" do
      data_dir = LavinMQ::Config.instance.data_dir
      Dir.mkdir_p(data_dir)
      coordinator = SpyCoordinator.new
      server = LavinMQ::Clustering::Replication::Server.new(LavinMQ::Config.instance, coordinator, 0)
      tcp_server = TCPServer.new("localhost", 0)
      spawn(server.listen(tcp_server), name: "isr stale leadership spec")

      with_amqp_server(replicator: server) do |s|
        s.vhosts["/"].declare_queue("isr_stale_leadership", true, false)
        follower_id = 9
        client_io = sync_follower(server, tcp_server.local_address.port, follower_id)
        wait_for { server.followers.any? &.id.== follower_id }
        client_io.close # caught-up disconnect: the next write commits the ISR
        wait_for { server.followers.empty? }
        coordinator.stale = true # another node was elected meanwhile

        with_raw_amqp_connection(s) do |io, stream|
          io.write_bytes AMQ::Protocol::Frame::Channel::Open.new(1_u16), IO::ByteFormat::NetworkEndian
          io.flush
          stream.next_frame.as(AMQ::Protocol::Frame::Channel::OpenOk)
          body = "m".to_slice
          io.write_bytes AMQ::Protocol::Frame::Basic::Publish.new(1_u16, 0_u16, "", "isr_stale_leadership", false, false),
            IO::ByteFormat::NetworkEndian
          io.write_bytes AMQ::Protocol::Frame::Header.new(1_u16, 60_u16, 0_u16, body.size.to_u64,
            AMQ::Protocol::Properties.new(delivery_mode: 2_u8)), IO::ByteFormat::NetworkEndian
          io.write_bytes AMQ::Protocol::Frame::BytesBody.new(1_u16, body.size.to_u32, body), IO::ByteFormat::NetworkEndian
          io.flush
          close = stream.next_frame.as(AMQ::Protocol::Frame::Connection::Close)
          close.reply_code.should eq LavinMQ::AMQP::ConnectionReplyCode::CONNECTION_FORCED.value
        end
      end
    ensure
      server.try &.close
      tcp_server.try &.close
      FileUtils.rm_rf LavinMQ::Config.instance.data_dir
    end
  end

  describe "waiting for follower syncfs before ISR" do
    it "waits for a v2 follower to ack the post-full-sync syncfs request" do
      data_dir = LavinMQ::Config.instance.data_dir
      Dir.mkdir_p(data_dir)
      coordinator = SpyCoordinator.new
      server = LavinMQ::Clustering::Replication::Server.new(LavinMQ::Config.instance, coordinator, 0)
      tcp_server = TCPServer.new("localhost", 0)
      spawn(server.listen(tcp_server), name: "isr syncfs gate spec")

      syncfs_record_size = (sizeof(Int32) + 1 + sizeof(Int64)).to_i64

      # First follower drops before acking "$": must never enter ISR
      follower_id = 11
      io, lz4 = sync_follower_v2(server, tcp_server.local_address.port, follower_id)
      read_syncfs_record(lz4)
      wait_for { server.syncing_followers.any? &.id.== follower_id }
      sleep 100.milliseconds
      server.followers.should be_empty
      coordinator.last_isr.should be_nil

      io.close
      wait_for { server.all_followers.empty? }
      coordinator.last_isr.should be_nil

      # Second follower acks "$": enters followers and ISR
      follower_id_2 = 12
      io2, lz4_2 = sync_follower_v2(server, tcp_server.local_address.port, follower_id_2)
      read_syncfs_record(lz4_2)
      wait_for { server.syncing_followers.any? &.id.== follower_id_2 }
      server.followers.should be_empty
      coordinator.last_isr.should be_nil

      io2.write_bytes syncfs_record_size, IO::ByteFormat::LittleEndian
      io2.flush
      wait_for { server.followers.any? &.id.== follower_id_2 }
      coordinator.last_isr.try(&.includes?(follower_id_2)).should be_true
    ensure
      io.try &.close
      io2.try &.close
      server.try &.close
      tcp_server.try &.close
      FileUtils.rm_rf LavinMQ::Config.instance.data_dir
    end

    it "keeps confirming publishes without evicting a follower running a slow post-full-sync syncfs" do
      data_dir = LavinMQ::Config.instance.data_dir
      follower_dir = File.tempname
      Dir.mkdir_p(data_dir)
      Dir.mkdir_p(follower_dir)
      coordinator = SpyCoordinator.new
      server = LavinMQ::Clustering::Replication::Server.new(
        LavinMQ::Config.instance, coordinator, 0,
        ack_timeout: 150.milliseconds, sync_timeout: 5.seconds)
      tcp_server = TCPServer.new("localhost", 0)
      spawn(server.listen(tcp_server), name: "isr slow syncfs spec")

      follower_config = LavinMQ::Config.instance.dup
      follower_config.data_dir = follower_dir
      follower_config.sync = true
      follower_config.metrics_http_port = -1
      client = ClusteringSpecHelper::TestClient.new(follower_config, 13, server.password)
      client.sync_delay = 500.milliseconds
      follower_done = WaitGroup.new(1)

      with_amqp_server(replicator: server) do |s|
        with_channel(s) do |ch|
          q = ch.queue("isr_slow_syncfs", durable: true)
          q.publish_confirm("before", props: AMQP::Client::Properties.new(delivery_mode: 2_u8)).should be_true

          spawn(name: "slow syncfs follower spec") do
            client.follow("localhost", tcp_server.local_address.port)
            follower_done.done
          end

          wait_for { client.syncs_started > 0 }
          server.followers.should be_empty
          coordinator.last_isr.should eq Set{0}

          # Live confirm completes immediately without waiting for the CatchingUp follower's syncfs
          confirm_time = Time.measure do
            q.publish_confirm("during", props: AMQP::Client::Properties.new(delivery_mode: 2_u8)).should be_true
          end
          confirm_time.should be < 300.milliseconds

          # Follower survives past ack_timeout and joins the ISR once syncfs finishes
          wait_for(5.seconds) { server.followers.any? &.id.== 13 }
          coordinator.last_isr.try(&.includes?(13)).should be_true
          wait_for { server.followers.find(&.id.== 13).try(&.lag_in_bytes) == 0 }
        end
      end
    ensure
      client.try &.close
      follower_done.try &.wait
      server.try &.close
      tcp_server.try &.close
      FileUtils.rm_rf follower_dir if follower_dir
      FileUtils.rm_rf LavinMQ::Config.instance.data_dir
    end

    it "doesn't stall appends for sync_timeout when a catching up follower stops reading" do
      data_dir = LavinMQ::Config.instance.data_dir
      Dir.mkdir_p(data_dir)
      server = LavinMQ::Clustering::Replication::Server.new(
        LavinMQ::Config.instance, SpyCoordinator.new, 0,
        ack_timeout: 200.milliseconds, sync_timeout: 10.seconds)
      tcp_server = TCPServer.new("localhost", 0)
      spawn(server.listen(tcp_server), name: "isr wedged follower spec")

      io, lz4 = sync_follower_v2(server, tcp_server.local_address.port, 16)
      read_syncfs_record(lz4)

      # Incompressible, to fill the socket buffers
      bytes = Random.new(1).random_bytes(1024 * 1024)
      path = File.join(data_dir, "file")
      worst = Time::Span.zero
      64.times do |i|
        worst = Math.max(worst, Time.measure { server.append_bytes(path, bytes, i.to_i64 * bytes.size) })
        break if server.all_followers.empty?
      end
      server.all_followers.should be_empty
      worst.should be < 5.seconds
      wait_for(2.seconds) { !server.follower_address?("127.0.0.1") }
    ensure
      io.try &.close
      server.try &.close
      tcp_server.try &.close
      FileUtils.rm_rf LavinMQ::Config.instance.data_dir
    end

    it "holds a follower out of the ISR until it catches up to writes confirmed during syncfs" do
      data_dir = LavinMQ::Config.instance.data_dir
      Dir.mkdir_p(data_dir)
      coordinator = SpyCoordinator.new
      server = LavinMQ::Clustering::Replication::Server.new(LavinMQ::Config.instance, coordinator, 0)
      tcp_server = TCPServer.new("localhost", 0)
      spawn(server.listen(tcp_server), name: "isr barrier spec")

      syncfs_record_size = (sizeof(Int32) + 1 + sizeof(Int64)).to_i64
      follower_id = 14
      io, lz4 = sync_follower_v2(server, tcp_server.local_address.port, follower_id)
      read_syncfs_record(lz4)
      wait_for { server.syncing_followers.any? &.id.== follower_id }

      with_amqp_server(replicator: server) do |s|
        with_channel(s) do |ch|
          q = ch.queue("isr_barrier", durable: true)
          q.publish_confirm("m", props: AMQP::Client::Properties.new(delivery_mode: 2_u8)).should be_true
        end

        wait_for { server.syncing_followers.find(&.id.== follower_id).try { |f| f.lag_in_bytes > syncfs_record_size } }

        # Ack only the initial "$"; writes confirmed during syncfs remain unacked
        io.write_bytes syncfs_record_size, IO::ByteFormat::LittleEndian
        io.flush
        sleep 150.milliseconds
        server.followers.should be_empty
        coordinator.last_isr.should eq Set{0}

        # Acking the remaining backlog releases the follower into the ISR
        remaining = server.syncing_followers.find!(&.id.== follower_id).lag_in_bytes
        io.write_bytes remaining, IO::ByteFormat::LittleEndian
        io.flush
        wait_for { server.followers.any? &.id.== follower_id }
        coordinator.last_isr.try(&.includes?(follower_id)).should be_true
      end
    ensure
      io.try &.close
      server.try &.close
      tcp_server.try &.close
      FileUtils.rm_rf LavinMQ::Config.instance.data_dir
    end

    it "drops a v2 follower cleanly if the ISR commit fails after syncfs ack" do
      data_dir = LavinMQ::Config.instance.data_dir
      Dir.mkdir_p(data_dir)
      coordinator = SpyCoordinator.new
      server = LavinMQ::Clustering::Replication::Server.new(LavinMQ::Config.instance, coordinator, 0)
      tcp_server = TCPServer.new("localhost", 0)
      spawn(server.listen(tcp_server), name: "isr v2 join failure spec")

      syncfs_record_size = (sizeof(Int32) + 1 + sizeof(Int64)).to_i64
      coordinator.failing = true
      follower_id = 15
      io, lz4 = sync_follower_v2(server, tcp_server.local_address.port, follower_id)
      read_syncfs_record(lz4)
      io.write_bytes syncfs_record_size, IO::ByteFormat::LittleEndian
      io.flush

      wait_for { server.all_followers.empty? }

      coordinator.failing = false
      server.append_bytes(File.join(data_dir, "file"), "x".to_slice, 0i64)
      done = Channel(Nil).new(1)
      spawn(name: "wait_for_followers v2 join failure spec") do
        server.wait_for_followers
        done.send nil
      end
      select
      when done.receive
      when timeout(5.seconds)
        fail "wait_for_followers hung after the failed v2 join"
      end
      coordinator.last_isr.try(&.includes?(follower_id)).should be_false
    ensure
      io.try &.close
      server.try &.close
      tcp_server.try &.close
      FileUtils.rm_rf LavinMQ::Config.instance.data_dir
    end
  end
end

private def sync_follower_v2(server, port, id : Int32) : {TCPSocket, Compress::LZ4::Reader}
  io = TCPSocket.new("localhost", port)
  io.read_timeout = 5.seconds
  io.write LavinMQ::Clustering::StartV2
  io.write_bytes server.password.bytesize.to_u8, IO::ByteFormat::LittleEndian
  io.write server.password.to_slice
  io.read_byte # password-accepted byte
  io.write_bytes id, IO::ByteFormat::LittleEndian
  io.flush
  lz4 = Compress::LZ4::Reader.new(io)
  sha1_size = Digest::SHA1.new.digest_size
  2.times do
    loop do
      len = lz4.read_bytes Int32, IO::ByteFormat::LittleEndian
      break if len.zero?
      lz4.skip len
      lz4.skip sha1_size
    end
    io.write_bytes 0i32 # request no files
    io.flush
  end
  {io, lz4}
end

private def read_syncfs_record(lz4 : Compress::LZ4::Reader) : Nil
  len = lz4.read_bytes Int32, IO::ByteFormat::LittleEndian
  lz4.read_string(len).should eq "$"
  lz4.read_bytes(Int64, IO::ByteFormat::LittleEndian).should eq 0i64
end
