require "./spec_helper"

private def queue_dir(s : LavinMQ::Server, queue_name : String) : String
  File.join(s.vhosts["/"].data_dir, Digest::SHA1.hexdigest(queue_name))
end

private def last_sync(s : LavinMQ::Server) : LavinMQ::Persister::SyncRecord
  s.persister.last_sync.should_not be_nil
end

private class RecordingConfirmTarget
  include LavinMQ::Persister::ConfirmTarget
  getter acks = Array(UInt64).new

  def enqueue_confirm_ack(msgid : UInt64) : Nil
    @acks << msgid
  end
end

private class ConfirmReceiver
  include LavinMQ::Persister::ConfirmTarget
  getter confirms = Channel(UInt64).new(1)

  def enqueue_confirm_ack(msgid : UInt64) : Nil
    @confirms.send msgid
  end
end

private class RecordingTarget
  include LavinMQ::Persister::ConfirmTarget

  getter confirmed = Channel(UInt64).new(8)

  def enqueue_confirm_ack(msgid : UInt64) : Nil
    @confirmed.send msgid
  end
end

private class SegmentReplica < NoOpReplicator
  getter events = Sync::Exclusive(Array(Symbol)).new([] of Symbol, :unchecked)

  def initialize(@dir : String)
  end

  def delete_file(path : String)
    @events.lock do |events|
      events << :segment if path.ends_with?("/msgs.0000000001")
      events << :acks if path.ends_with?("/acks.0000000001")
    end
  end

  def request_fsync(paths : Enumerable(String)) : Nil
    @events.lock do |events|
      events << :sync if events.last? == :segment && paths.includes?(@dir)
    end
  end

  def wait_for_followers : Nil
    @events.lock { |events| events << :confirmed if events.last? == :sync }
  end
end

private class FencedAfterReplicator < NoOpReplicator
  property? stale = false

  def wait_for_followers : Nil
    raise LavinMQ::Clustering::Coordinator::StaleLeadership.new("Spec") if stale?
  end
end

private class NoAckReplicator < NoOpReplicator
  def wait_for_acks(timeout : Time::Span) : Bool
    false
  end
end

describe LavinMQ::Persister do
  it "confirms the highest id queued for a target in a batch" do
    with_amqp_server do |s|
      target = RecordingTarget.new
      with_drain_held do |gate|
        s.persister.enqueue_ack(target, 2u64).should be_true
        s.persister.enqueue_ack(target, 1u64).should be_true
        release_drain(gate)
        target.confirmed.receive.should eq 2u64
      end
    end
  end

  it "keeps the highest id in a full confirm mailbox when a lower id is offered" do
    mailbox = Channel(UInt64).new(1)
    LavinMQ::Persister::ConfirmTarget.offer(mailbox, 11u64)
    LavinMQ::Persister::ConfirmTarget.offer(mailbox, 10u64)
    mailbox.receive.should eq 11u64
  end

  it "neither confirms nor reports a sync as done once leadership is lost" do
    with_datadir do |data_dir|
      config = LavinMQ::Config.instance.dup
      config.data_dir = data_dir
      # A new replicator's ISR is dirty, so waiting for the followers writes it
      replicator = LavinMQ::Clustering::Replication::Server.new(config, StaleCoordinator.new, 0)
      persister = LavinMQ::Persister.new(data_dir, replicator)
      target = RecordingConfirmTarget.new
      persister.enqueue_ack(target, 1_u64)
      result = Channel(Exception?).new(1)
      spawn do
        persister.sync
        result.send nil
      rescue ex
        result.send ex
      end
      select
      when ex = result.receive
        ex.should be_a LavinMQ::Clustering::Coordinator::StaleLeadership
      when timeout(5.seconds)
        fail "sync kept waiting for an ISR change that can't happen"
      end
      target.acks.should be_empty
      mfile = MFile.new(File.join(data_dir, "segment"), 4096)
      mfile.write(Bytes.new(8))
      persister.mark_dirty(mfile)
      expect_raises(LavinMQ::Clustering::Coordinator::StaleLeadership) { persister.sync }
      target.acks.should be_empty
      # Dropped unsynced, but the next write has to register it again
      mfile.mark_needs_msync!.should be_false
    ensure
      mfile.try &.close
      persister.try &.close
      replicator.try &.close
    end
  end

  it "syncs the segments of confirmed publishes, not of other publishes" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        plain = ch.queue("plain")
        confirmed = ch.queue("confirmed")
        plain.publish "not confirmed"
        confirmed.publish_confirm "confirmed"
        sync = last_sync(s)
        sync.syncfs.should be_false
        sync.paths.should contain File.join(queue_dir(s, "confirmed"), "msgs.0000000001")
        sync.paths.none?(&.starts_with?(queue_dir(s, "plain"))).should be_true
      end
    end
  end

  it "fsyncs the directory of a newly created segment once" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        q = ch.queue("new_segment")
        q.publish_confirm "first"
        last_sync(s).paths.should contain queue_dir(s, "new_segment")
        q.publish_confirm "second"
        last_sync(s).paths.should_not contain queue_dir(s, "new_segment")
        last_sync(s).paths.should contain File.join(queue_dir(s, "new_segment"), "msgs.0000000001")
      end
    end
  end

  it "fsyncs the vhost directory once with the first confirm after queues are declared" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        3.times { |i| ch.queue("declared#{i}") }
        ch.queue("declared0").publish_confirm "first"
        last_sync(s).paths.count(s.vhosts["/"].data_dir).should eq 1
        ch.queue("declared0").publish_confirm "second"
        last_sync(s).paths.should_not contain s.vhosts["/"].data_dir
      end
    end
  end

  it "doesn't fsync the vhost directory for queues loaded on start" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        ch.queue("loaded").publish_confirm "before restart"
      end
      restart_server(s)
      with_channel(s) do |ch|
        ch.queue("loaded").publish_confirm "after restart"
        last_sync(s).paths.should_not contain s.vhosts["/"].data_dir
      end
    end
  end

  it "fsyncs the directory of a new priority queue's sub stores with the first confirm, not after a restart" do
    with_amqp_server do |s|
      args = AMQP::Client::Arguments.new({"x-max-priority" => 2})
      with_channel(s) do |ch|
        ch.queue("prio", args: args).publish_confirm "before restart"
        last_sync(s).paths.should contain queue_dir(s, "prio")
      end
      restart_server(s)
      with_channel(s) do |ch|
        ch.queue("prio", args: args).publish_confirm "after restart"
        last_sync(s).paths.should_not contain queue_dir(s, "prio")
      end
    end
  end

  it "doesn't fsync the directory of a transient priority queue" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        ch.queue("transient_prio", durable: false, args: AMQP::Client::Arguments.new({"x-max-priority" => 2}))
        ch.queue("confirmed").publish_confirm "first"
        transient_dir = File.join(s.vhosts["/"].data_dir, "transient", Digest::SHA1.hexdigest("transient_prio"))
        last_sync(s).paths.should_not contain transient_dir
      end
    end
  end

  it "doesn't sync the ack files consumers append to" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        q = ch.queue("acked")
        10.times { |i| q.publish "m#{i}" }
        10.times do
          msg = q.get(no_ack: false).should_not be_nil
          msg.ack
        end
        should_eventually(be_true) { s.vhosts["/"].queue("acked").message_count.zero? }
        q.publish_confirm "confirmed"
        last_sync(s).paths.none?(&.includes?("acks.")).should be_true
      end
    end
  end

  it "syncs the whole filesystem on tx commit, so the tx acks are durable too" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        q = ch.queue("tx")
        q.publish "m"
        ch.tx_select
        msg = q.get(no_ack: false).should_not be_nil
        msg.ack
        q.publish "tx publish"
        ch.tx_commit
        last_sync(s).syncfs.should be_true
      end
    end
  end

  it "syncs the whole filesystem when a confirm depends on more files than the threshold" do
    with_amqp_server do |s|
      LavinMQ::Config.instance.syncfs_threshold = 4
      with_channel(s) do |ch|
        x = ch.exchange("many", "fanout")
        (LavinMQ::Config.instance.syncfs_threshold + 1).times do |i|
          ch.queue("many#{i}").bind(x.name, "")
        end
        ch.confirm_select
        x.publish_confirm "to all", ""
        last_sync(s).syncfs.should be_true
      end
    end
  end

  it "syncs the whole data dir instead of exiting when it's out of file descriptors" do
    with_datadir do |data_dir|
      persister = LavinMQ::Persister.new(data_dir)
      target = ConfirmReceiver.new
      # A new segment, whose directory the drain fsyncs by opening it
      segment = MFile.new(File.join(data_dir, "msgs.0000000001"), 1024)
      begin
        segment.write "m".to_slice
        persister.mark_dirty(segment)
        without_free_file_descriptors do
          persister.enqueue_ack(target, 1u64)
          select
          when id = target.confirms.receive
            id.should eq 1u64
          when timeout(2.seconds)
            fail "the publish was never confirmed"
          end
        end
        persister.last_sync.should_not(be_nil).syncfs.should be_true
      ensure
        segment.close
        persister.close
      end
    end
  end

  it "syncs a finished stream segment without waiting for a confirm" do
    with_datadir do |data_dir|
      persister = LavinMQ::Persister.new(data_dir)
      store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil, persister: persister)
      begin
        store.@segments[1u32].take_created! # as if an earlier confirm already synced its directory
        body = "x" * (LavinMQ::Config.instance.segment_size // 4)
        4.times { store.push(LavinMQ::Message.new("", "rk", body)) } # not confirmed, rolls over once
        store.@segments.size.should eq 2
        sync = wait_for { persister.last_sync }
        sync.paths.should contain File.join(data_dir, "msgs.0000000001")
        sync.paths.should contain data_dir # holds the entry of msgs.0000000002
      ensure
        store.close
        persister.close
      end
    end
  end

  it "sets how much of a file is synced once it's synced by the followers too, not when the batch is discarded" do
    with_datadir do |data_dir|
      replicator = FencedAfterReplicator.new
      persister = LavinMQ::Persister.new(data_dir, replicator)
      mfile = MFile.new(File.join(data_dir, "segment"), 4096)
      mfile.write(Bytes.new(8))
      persister.mark_dirty(mfile)
      mfile.write(Bytes.new(8)) # not marked, a record that is still being written
      persister.sync
      mfile.synced_size.should eq 8

      replicator.stale = true
      persister.mark_dirty(mfile)
      expect_raises(LavinMQ::Clustering::Coordinator::StaleLeadership) { persister.sync }
      mfile.synced_size.should eq 8
    ensure
      mfile.try &.close
      persister.try &.close
    end
  end

  it "doesn't count a file as synced by a drain with sync disabled" do
    with_datadir do |data_dir|
      LavinMQ::Config.instance.sync = false
      persister = LavinMQ::Persister.new(data_dir)
      mfile = MFile.new(File.join(data_dir, "segment"), 4096)
      mfile.write(Bytes.new(8))
      persister.mark_dirty(mfile)
      persister.sync
      mfile.synced_size.should eq 0
    ensure
      mfile.try &.close
      persister.try &.close
    end
  end

  describe "#sync_before_close" do
    it "syncs the marked files once the persister is closed" do
      with_datadir do |data_dir|
        persister = LavinMQ::Persister.new(data_dir)
        mfile = MFile.new(File.join(data_dir, "segment"), 4096)
        mfile.write(Bytes.new(8))
        persister.close
        persister.mark_dirty(mfile)
        persister.sync_before_close
        mfile.synced_size.should eq 8
      ensure
        mfile.try &.close
      end
    end

    it "doesn't count them as synced when the followers don't ack" do
      with_datadir do |data_dir|
        persister = LavinMQ::Persister.new(data_dir, NoAckReplicator.new)
        mfile = MFile.new(File.join(data_dir, "segment"), 4096)
        mfile.write(Bytes.new(8))
        persister.close
        persister.@loop_done.receive? # or its final drain can take the file
        persister.mark_dirty(mfile)
        persister.sync_before_close
        mfile.synced_size.should eq 0
      ensure
        mfile.try &.close
      end
    end
  end

  it "leaves finished stream segments to the kernel when sync is disabled" do
    with_datadir do |data_dir|
      LavinMQ::Config.instance.sync = false
      persister = LavinMQ::Persister.new(data_dir)
      store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil, persister: persister)
      begin
        body = "x" * (LavinMQ::Config.instance.segment_size // 4)
        4.times { store.push(LavinMQ::Message.new("", "rk", body)) }
        store.@segments.size.should eq 2
        persister.@pending.lock { |batch| batch.files.empty? && batch.paths.empty? }.should be_true
        persister.last_sync.should be_nil
      ensure
        store.close
        persister.close
      end
    end
  end

  it "stops collecting paths at the threshold and syncs the whole filesystem instead" do
    with_amqp_server do |s|
      LavinMQ::Config.instance.syncfs_threshold = 4
      with_channel(s) do |ch|
        # Transient, so its confirms mark no segment and only the flag can
        # make the drain sync the whole filesystem
        q = ch.queue("confirmed", durable: false)
        q.publish_confirm "first" # syncs what earlier declares marked
        # Never confirmed, like on a server with QoS 0 only
        10.times do |i|
          s.vhosts["/"].declare_queue("prio#{i}", true, false, LavinMQ::AMQP::Table.new({"x-max-priority": 2}))
        end
        s.persister.@pending.lock(&.paths.size).should eq 4
        q.publish_confirm "second"
        last_sync(s).syncfs.should be_true
      end
    end
  end
end

# Declares queue "src", which dead-letters into "dst" after *ttl* ms. The
# block declares "dst", a durable classic queue if it's omitted.
private def declare_dead_lettering(ch, ttl = 1, extra = {} of String => Int32)
  ch.queue("dst")
  declare_src(ch, ttl, extra)
end

private def declare_src(ch, ttl = 1, extra = {} of String => Int32)
  args = AMQP::Client::Arguments.new({
    "x-message-ttl"             => ttl,
    "x-dead-letter-exchange"    => "",
    "x-dead-letter-routing-key" => "dst",
  })
  extra.each { |k, v| args[k] = v }
  ch.queue("src", args: args)
end

private def reject_once_into_retry_queue(q)
  q.subscribe(no_ack: false) do |m|
    if m.properties.headers.try &.has_key?("x-delivery-count")
      m.ack
    else
      m.reject(requeue: true)
    end
  end
end

# The block moves the messages of *segment* to other queues and empties it,
# while the persister's drains are held: the segment has to stay until a
# drain has synced the copies, in *dst_dir*, and only them.
private def expect_kept_until_synced(s : LavinMQ::Server, segment : String, dst_dir : String, &) : Nil
  s.persister.sync # a syncfs, so nothing written before is unmarked
  since = s.persister.syncs.size
  with_drain_held do
    yield
    sleep 50.milliseconds # the sources are deleted right after their copies
    File.exists?(segment).should be_true
  end
  wait_for { !File.exists?(segment) }
  syncs = s.persister.syncs[since..]
  syncs.none?(&.syncfs).should be_true
  syncs.any?(&.paths.any?(&.starts_with?(dst_dir))).should be_true
end

# A rollover syncs the finished segment, for its checkpoint, and its directory
private def expect_only_synced(s : LavinMQ::Server, since : Int, queue : String) : Nil
  syncs = s.persister.syncs[since..]
  syncs.none?(&.syncfs).should be_true
  dir = queue_dir(s, queue)
  syncs.flat_map(&.paths).reject { |path| path == dir || path.starts_with?("#{dir}/msgs.") }.should be_empty
end

private def message_count(s : LavinMQ::Server, queue : String)
  s.vhosts["/"].queue(queue).message_count
end

describe LavinMQ::Persister, "messages the broker moves between queues" do
  it "keeps a segment until a drain has synced its dead-lettered copies" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        src = declare_dead_lettering(ch)
        segment = File.join(queue_dir(s, "src"), "msgs.0000000001")
        expect_kept_until_synced(s, segment, queue_dir(s, "dst")) do
          # Plain publishes: no confirm requests a sync, only the unlink does
          8.times { src.publish "x" * 100_000 }
          wait_for { message_count(s, "dst") == 8 }
        end
      end
    end
  end

  it "keeps a priority queue segment until a drain has synced its copies" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        src = declare_dead_lettering(ch, extra: {"x-max-priority" => 1})
        segment = File.join(queue_dir(s, "src"), "prio.000", "msgs.0000000001")
        expect_kept_until_synced(s, segment, queue_dir(s, "dst")) do
          8.times { src.publish "x" * 100_000 }
          wait_for { message_count(s, "dst") == 8 }
        end
      end
    end
  end

  it "keeps a segment until a drain has synced the messages dead-lettered into a stream" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        ch.queue("dst", args: AMQP::Client::Arguments.new({"x-queue-type" => "stream"}))
        src = declare_src(ch)
        segment = File.join(queue_dir(s, "src"), "msgs.0000000001")
        expect_kept_until_synced(s, segment, queue_dir(s, "dst")) do
          8.times { src.publish "x" * 100_000 }
          wait_for { message_count(s, "dst") == 8 }
        end
      end
    end
  end

  it "keeps a delayed exchange segment until a drain has synced the released messages" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        x = ch.exchange("delayed", "direct", args: AMQP::Client::Arguments.new({"x-delayed-exchange" => true}))
        ch.queue("dst").bind(x.name, "dst")
        props = AMQ::Protocol::Properties.new(headers: AMQP::Client::Arguments.new({"x-delay" => 1}))
        segment = File.join(queue_dir(s, "amq.delayed-delayed"), "msgs.0000000001")
        expect_kept_until_synced(s, segment, queue_dir(s, "dst")) do
          8.times { x.publish "x" * 100_000, "dst", props: props }
          wait_for { message_count(s, "dst") == 8 }
        end
      end
    end
  end

  it "keeps a segment until a drain has synced the messages rejected into the retry queue" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        q = ch.queue("prim", args: AMQP::Client::Arguments.new({"x-delayed-retry-min" => 60_000}))
        segment = File.join(queue_dir(s, "prim"), "msgs.0000000001")
        expect_kept_until_synced(s, segment, queue_dir(s, "amq.retry-prim")) do
          reject_once_into_retry_queue(q)
          8.times { q.publish "x" * 100_000 }
          wait_for { message_count(s, "amq.retry-prim") == 8 }
        end
      end
    end
  end

  it "keeps a retry queue segment until a drain has synced the messages it released" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        q = ch.queue("prim", args: AMQP::Client::Arguments.new({"x-delayed-retry-min" => 500}))
        segment = File.join(queue_dir(s, "amq.retry-prim"), "msgs.0000000001")
        expect_kept_until_synced(s, segment, queue_dir(s, "prim")) do
          reject_once_into_retry_queue(q)
          8.times { q.publish "x" * 100_000 }
          wait_for { message_count(s, "amq.retry-prim") == 8 }
          wait_for(timeout: 5.seconds) { message_count(s, "amq.retry-prim") == 0 }
        end
      end
    end
  end

  it "keeps a retry queue segment until a drain has synced the messages that expired out of it" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        ch.queue("dst")
        q = ch.queue("prim", args: AMQP::Client::Arguments.new({
          "x-delayed-retry-min"       => 60_000,
          "x-message-ttl"             => 500,
          "x-dead-letter-exchange"    => "",
          "x-dead-letter-routing-key" => "dst",
        }))
        segment = File.join(queue_dir(s, "amq.retry-prim"), "msgs.0000000001")
        expect_kept_until_synced(s, segment, queue_dir(s, "dst")) do
          reject_once_into_retry_queue(q)
          8.times { q.publish "x" * 100_000 }
          wait_for(timeout: 5.seconds) { message_count(s, "dst") == 8 }
        end
      end
    end
  end

  it "keeps the segments a purge unlinks until a drain has synced the copies moved out of them" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        src = declare_dead_lettering(ch, ttl: 60_000)
        queue = s.vhosts["/"].queue("src").as(LavinMQ::AMQP::Queue)
        segment = File.join(queue_dir(s, "src"), "msgs.0000000001")
        expect_kept_until_synced(s, segment, queue_dir(s, "dst")) do
          8.times { src.publish "x" * 100_000 }
          wait_for { queue.message_count == 8 }
          ch.basic_get("src", no_ack: false).should_not(be_nil).reject(requeue: false) # dead-lettered
          wait_for { message_count(s, "dst") == 1 }
          queue.purge
        end
      end
    end
  end

  it "removes a deleted queue's directory at once, also when its moved messages aren't synced" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        src = declare_dead_lettering(ch)
        src_dir = queue_dir(s, "src")
        with_drain_held do
          8.times { src.publish "x" * 100_000 }
          wait_for { message_count(s, "dst") == 8 }
          s.vhosts["/"].delete_queue("src")
          Dir.exists?(src_dir).should be_false
          # A segment the deleted queue emptied is still to be unlinked, by its path
          declared = Channel(Nil).new
          spawn { s.vhosts["/"].declare_queue("src", true, false); declared.close }
          sleep 50.milliseconds
          s.vhosts["/"].queue?("src").should be_nil
        end
        wait_for { s.vhosts["/"].queue?("src") }
        ch.queue("src", passive: true).publish_confirm "new"
        File.exists?(File.join(src_dir, "msgs.0000000001")).should be_true
        message_count(s, "src").should eq 1
      end
    end
  end

  it "syncs the messages moved out of a queue soon after the queue is deleted" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        src = declare_dead_lettering(ch)
        s.persister.sync
        since = s.persister.syncs.size
        # Too few to empty a segment, so nothing has requested a drain for them
        2.times { src.publish "x" }
        wait_for { message_count(s, "dst") == 2 }
        s.vhosts["/"].delete_queue("src")
        dst_dir = queue_dir(s, "dst")
        wait_for { s.persister.syncs[since..].any?(&.paths.any?(&.starts_with?(dst_dir))) }
      end
    end
  end

  it "starts a declared queue empty when a crash left the directory of a deleted queue with its name" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        ch.confirm_select
        old = ch.queue("old")
        3.times { old.publish_confirm "left behind" }
        # What a crash between a queue's delete and the removal of its files leaves
        FileUtils.cp_r queue_dir(s, "old"), queue_dir(s, "again")
        ch.queue("again")
        message_count(s, "again").should eq 0
        message_count(s, "old").should eq 3
      end
    end
  end

  it "keeps the messages of a queue that is loaded from the definitions" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        ch.confirm_select
        3.times { ch.queue("kept").publish_confirm "kept" }
      end
      restart_server(s)
      message_count(s, "kept").should eq 3
    end
  end

  it "declares a queue without waiting for the unlinks in other queues' directories" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        src = declare_dead_lettering(ch)
        with_drain_held do
          8.times { src.publish "x" * 100_000 }
          wait_for { message_count(s, "dst") == 8 }
          sleep 50.milliseconds
          File.exists?(File.join(queue_dir(s, "src"), "msgs.0000000001")).should be_true
          declared = Channel(Nil).new
          spawn { s.vhosts["/"].declare_queue("other", true, false); declared.close }
          select
          when declared.receive?
          when timeout(2.seconds)
            fail "the declare waited for another queue's unlink"
          end
        end
      end
    end
  end

  it "loads a queue declared again after a delete only after the old store's emptied segments are unlinked" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        src = declare_dead_lettering(ch)
        segment = File.join(queue_dir(s, "src"), "msgs.0000000001")
        declared = Channel(Nil).new
        s.persister.sync
        with_drain_held do
          8.times { src.publish "x" * 100_000 }
          wait_for { message_count(s, "dst") == 8 }
          sleep 50.milliseconds # the sources are deleted right after their copies
          File.exists?(segment).should be_true
          # Deleted and declared again, as a failed queue is recovered. The new
          # store reuses the directory, so it waits for the old one's unlinks.
          ch.queue_delete("src")
          spawn do
            with_channel(s) { |ch2| declare_src(ch2, ttl: 60_000) }
            declared.send nil
          end
          sleep 50.milliseconds
          select
          when declared.receive then fail "declared before the old store's segments were unlinked"
          when timeout(0.seconds)
          end
        end
        declared.receive
        q = ch.queue("src", passive: true)
        q.publish_confirm "new"
        # The old unlink doesn't take the new store's first segment with it
        s.persister.sync
        File.exists?(segment).should be_true
        q.get(no_ack: true).try(&.body_io.to_s).should eq "new"
      end
    end
  end

  it "syncs only the finished segment before the unlink when the dead-letter exchange routes nowhere" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        src = declare_src(ch) # no "dst"
        s.persister.sync
        since = s.persister.syncs.size
        8.times { src.publish "x" * 100_000 }
        wait_for { !File.exists?(File.join(queue_dir(s, "src"), "msgs.0000000001")) }
        expect_only_synced(s, since, "src")
      end
    end
  end

  it "syncs only the finished segment before the unlink when messages were dead-lettered only into a transient queue" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        ch.queue("dst", durable: false)
        src = declare_src(ch)
        s.persister.sync
        since = s.persister.syncs.size
        8.times { src.publish "x" * 100_000 }
        wait_for { !File.exists?(File.join(queue_dir(s, "src"), "msgs.0000000001")) }
        expect_only_synced(s, since, "src")
      end
    end
  end

  it "unlinks an emptied segment when sync is disabled" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        src = declare_dead_lettering(ch)
        LavinMQ::Config.instance.sync = false
        8.times { src.publish "x" * 100_000 }
        wait_for { !File.exists?(File.join(queue_dir(s, "src"), "msgs.0000000001")) }
      end
    ensure
      LavinMQ::Config.instance.sync = true
    end
  end
end

describe LavinMQ::Persister, "segments the stores have emptied" do
  it "syncs the whole filesystem before the first unlink, the copies of an earlier process aren't marked" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        src = declare_dead_lettering(ch)
        # Plain publishes: no confirm requests a sync, only the segment unlink can
        8.times { src.publish "x" * 100_000 }
        src_segment = File.join(queue_dir(s, "src"), "msgs.0000000001")
        wait_for { !File.exists?(src_segment) }
        s.persister.syncs.any?(&.syncfs).should be_true
      end
    end
  end

  it "syncs the segments the messages were moved to, not the filesystem, before the unlink" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        src = declare_dead_lettering(ch)
        s.persister.sync # a syncfs, nothing is unmarked after it
        8.times { src.publish "x" * 100_000 }
        src_segment = File.join(queue_dir(s, "src"), "msgs.0000000001")
        wait_for { !File.exists?(src_segment) }
        File.exists?("#{src_segment.sub("msgs.", "acks.")}").should be_false
        sync = last_sync(s)
        sync.syncfs.should be_false
        sync.paths.should contain File.join(queue_dir(s, "dst"), "msgs.0000000001")
      end
    end
  end

  it "syncs only the finished segment before the unlink of a segment that consumers emptied" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        q = ch.queue("acked")
        s.persister.sync
        since = s.persister.syncs.size
        8.times { q.publish "x" * 100_000 }
        segment = File.join(queue_dir(s, "acked"), "msgs.0000000001")
        q.subscribe(no_ack: false, &.ack)
        wait_for { !File.exists?(segment) }
        expect_only_synced(s, since, "acked")
      end
    end
  end

  it "syncs the whole filesystem before an unlink after sync was disabled, its drains drop the marks" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        src = declare_dead_lettering(ch, ttl: 60_000)
        s.persister.sync
        LavinMQ::Config.instance.sync = false
        ch.confirm_select
        src.publish_confirm "x" # a drain that skips its sync
        LavinMQ::Config.instance.sync = true
        q = ch.queue("acked")
        8.times { q.publish "x" * 100_000 }
        segment = File.join(queue_dir(s, "acked"), "msgs.0000000001")
        q.subscribe(no_ack: false, &.ack)
        wait_for { !File.exists?(segment) }
        last_sync(s).syncfs.should be_true
      end
    ensure
      LavinMQ::Config.instance.sync = true
    end
  end

  it "retires an MQTT segment without syncing unrelated files or skipping the next AMQP sync" do
    with_datadir do |dir|
      persister = LavinMQ::Persister.new(dir)
      store = LavinMQ::MQTT::SessionMessageStore.new(dir, nil, persister: persister)
      begin
        store.push(LavinMQ::Message.new("mqtt", "a", "first"))
        store.push(LavinMQ::Message.new("mqtt", "a", "x" * LavinMQ::Config.instance.segment_size))
        store.delete(store.shift?.should_not(be_nil).segment_position)
        wait_for { !File.exists?(File.join(dir, "acks.0000000001")) }
        persister.last_sync.should_not(be_nil).paths.should contain dir
        persister.syncs.any?(&.syncfs).should be_false

        segment = MFile.new(File.join(dir, "source"), 4096)
        persister.unlink_after_sync(segment, File.join(dir, "source.meta"), nil)
        wait_for { !File.exists?(segment.path) }
        persister.last_sync.should_not(be_nil).syncfs.should be_true
      ensure
        store.close
        persister.close
      end
    end
  end

  it "keeps the QoS 2 ack until replicas have synced the segment deletion triggered by QoS 1" do
    with_datadir do |dir|
      replica = SegmentReplica.new(dir)
      persister = LavinMQ::Persister.new(dir, replica)
      store = LavinMQ::MQTT::SessionMessageStore.new(dir, replica, persister: persister)
      begin
        first = store.push(LavinMQ::Message.new("mqtt", "a", "first", AMQ::Protocol::Properties.new(delivery_mode: 2u8)))
        second = store.push(LavinMQ::Message.new("mqtt", "a", "second", AMQ::Protocol::Properties.new(delivery_mode: 1u8)))
        last = store.push(LavinMQ::Message.new("mqtt", "a", "x" * LavinMQ::Config.instance.segment_size))
        first.segment.should eq second.segment
        last.segment.should_not eq first.segment
        2.times { store.shift?.should_not be_nil }
        store.delete(first)
        store.mark_delete_dirty(first)
        persister.sync
        store.delete(second)
        persister.sync_marked
        replica.events.lock(&.dup).should eq [:segment, :sync, :confirmed, :acks]
      ensure
        store.close
        persister.close
      end
    end
  end

  it "keeps the handed over segments, and releases #sync_marked, once leadership is lost" do
    with_datadir do |data_dir|
      config = LavinMQ::Config.instance.dup
      config.data_dir = data_dir
      replicator = LavinMQ::Clustering::Replication::Server.new(config, StaleCoordinator.new, 0)
      persister = LavinMQ::Persister.new(data_dir, replicator)
      dir = File.join(data_dir, "q")
      Dir.mkdir(dir)
      segment = MFile.new(File.join(dir, "msgs.0000000001"), 4096)
      segment.write(Bytes.new(8))
      persister.unlink_after_sync(segment, File.join(dir, "meta.0000000001"), nil)
      done = Channel(Nil).new(1)
      spawn do
        persister.sync_marked
        persister.flush_unlinks(dir)
        done.send nil
      end
      select
      when done.receive
      when timeout(5.seconds)
        fail "waited for an unlink that a lost leadership leaves to the full sync"
      end
      # What it was emptied into may not have reached the new leader
      File.exists?(segment.path).should be_true
    ensure
      persister.try &.close
      replicator.try &.close
    end
  end

  it "unmaps an unlinked segment and deletes its meta file even if replicating the delete fails" do
    with_datadir do |data_dir|
      persister = LavinMQ::Persister.new(data_dir, StaleDeleteReplicator.new)
      dir = File.join(data_dir, "q")
      Dir.mkdir(dir)
      segment = MFile.new(File.join(dir, "msgs.0000000001"), 4096)
      segment.write(Bytes.new(8))
      meta = File.join(dir, "meta.0000000001")
      File.write(meta, "1")
      persister.unlink_after_sync(segment, meta, nil)
      persister.sync_marked
      # Left mapped, the deleted segment would keep its disk blocks allocated
      segment.closed?.should be_true
      File.exists?(meta).should be_false
    ensure
      persister.try &.close
    end
  end

  it "has unlinked the handed over segments when #sync_marked returns" do
    with_datadir do |data_dir|
      persister = LavinMQ::Persister.new(data_dir)
      Dir.mkdir(File.join(data_dir, "q"))
      store = LavinMQ::MessageStore.new(File.join(data_dir, "q"), nil, persister: persister)
      begin
        msg_size = LavinMQ::Config.instance.segment_size.to_u64 // 2 + 1
        msg = LavinMQ::Message.new(RoughTime.unix_ms, "e", "k",
          AMQ::Protocol::Properties.new, msg_size, IO::Memory.new("a" * msg_size))
        3.times { store.push(msg) }
        env = store.shift?.should_not be_nil
        store.delete(env.segment_position)
        store.@segments.has_key?(1u32).should be_false
        persister.sync_marked
        File.exists?(File.join(data_dir, "q", "msgs.0000000001")).should be_false
        File.exists?(File.join(data_dir, "q", "acks.0000000001")).should be_false
      ensure
        store.close
        persister.close
      end
    end
  end

  it "loads a store only after the segments another instance emptied in its directory are unlinked" do
    with_datadir do |data_dir|
      persister = LavinMQ::Persister.new(data_dir)
      msg_dir = File.join(data_dir, "q")
      Dir.mkdir(msg_dir)
      store = LavinMQ::MessageStore.new(msg_dir, nil, persister: persister)
      begin
        msg_size = LavinMQ::Config.instance.segment_size.to_u64 // 2 + 1
        msg = LavinMQ::Message.new(RoughTime.unix_ms, "e", "k",
          AMQ::Protocol::Properties.new, msg_size, IO::Memory.new("a" * msg_size))
        3.times { store.push(msg) }
        env = store.shift?.should_not be_nil
        store.delete(env.segment_position)
        store.close
        store = LavinMQ::MessageStore.new(msg_dir, nil, persister: persister)
        store.@segments.keys.should eq [2u32, 3u32]
        File.exists?(File.join(msg_dir, "msgs.0000000001")).should be_false
        store.size.should eq 2
      ensure
        store.close
        persister.close
      end
    end
  end

  it "unlinks the segments handed over at shutdown, after the final drain" do
    with_datadir do |data_dir|
      persister = LavinMQ::Persister.new(data_dir)
      Dir.mkdir(File.join(data_dir, "q"))
      store = LavinMQ::MessageStore.new(File.join(data_dir, "q"), nil, persister: persister)
      begin
        msg_size = LavinMQ::Config.instance.segment_size.to_u64 // 2 + 1
        msg = LavinMQ::Message.new(RoughTime.unix_ms, "e", "k",
          AMQ::Protocol::Properties.new, msg_size, IO::Memory.new("a" * msg_size))
        3.times { store.push(msg) }
        env = store.shift?.should_not be_nil
        persister.close
        sleep 50.milliseconds # the loop has exited
        store.delete(env.segment_position)
        File.exists?(File.join(data_dir, "q", "msgs.0000000001")).should be_false
      ensure
        store.close
      end
    end
  end
end
