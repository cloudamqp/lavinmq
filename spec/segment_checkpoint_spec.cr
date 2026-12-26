require "./spec_helper"

# Records how each segment is loaded
private class RecordingLoadStore < LavinMQ::MessageStore
  class_getter loads = Array({UInt32, Symbol}).new

  private def read_checkpoint(seg, mfile, checkpoint : LavinMQ::SegmentCheckpoint)
    @@loads << {seg, :checkpoint}
    super
  end

  private def produce_metadata(seg, mfile)
    @@loads << {seg, :read}
    super
  end

  def self.record(dir, replicator = nil, & : LavinMQ::MessageStore ->) : Array({UInt32, Symbol})
    @@loads = Array({UInt32, Symbol}).new
    store = new(dir, replicator)
    begin
      yield store
    ensure
      store.close
    end
    @@loads
  end
end

private class AppendRecorder < NoOpReplicator
  getter appends = Array({String, Int64, Int64}).new

  def append(path : String, pos : Int, length : Int)
    @appends << {File.basename(path), pos.to_i64, length.to_i64}
  end
end

# Counts messages that aren't there
private class OvercountingStore < LavinMQ::MessageStore
  def overcount(seg : UInt32) : Nil
    @segment_msg_count[seg] += 1
    @size += 1
  end
end

private class FailingAppendReplicator < NoOpReplicator
  property? failing = false

  def append(path : String, pos : Int, length : Int)
    raise IO::Error.new("disk full") if failing?
  end
end

private def message(body : String) : LavinMQ::Message
  LavinMQ::Message.new("ex", "rk", body)
end

# Two of them don't fit in a segment
private def large_message : LavinMQ::Message
  message("x" * (LavinMQ::Config.instance.segment_size // 2))
end

private def bodies(store) : Array(String)
  Array.new(store.size) { String.new(store.shift?.should_not(be_nil).message.body) }
end

private def segment(dir, id) : String
  File.join(dir, "msgs.#{id.to_s.rjust(10, '0')}")
end

# As VHost#close does for its queues
private def close_cleanly(store, persister) : Nil
  persister.close
  store.prepare_close
  persister.sync_before_close
  store.close
end

private def with_persister(dir, replicator = nil, &)
  persister = LavinMQ::Persister.new(dir, replicator)
  begin
    yield persister
  ensure
    persister.close
  end
end

describe LavinMQ::SegmentCheckpoint do
  it "is only read back whole and undamaged" do
    checkpoint = LavinMQ::SegmentCheckpoint.new(1u32, 2u32, 3i64, 4i64, 5i64)
    io = IO::Memory.new
    io.write_bytes checkpoint
    bytes = io.to_slice
    bytes.size.should eq LavinMQ::SegmentCheckpoint::BYTESIZE
    LavinMQ::SegmentCheckpoint.from_bytes?(bytes).should eq checkpoint
    LavinMQ::SegmentCheckpoint.from_bytes?(bytes[0, bytes.size - 1]).should be_nil
    bytes.size.times do |i|
      damaged = bytes.dup
      damaged[i] ^= 1
      LavinMQ::SegmentCheckpoint.from_bytes?(damaged).should be_nil
    end
  end

  describe "at a rollover" do
    it "is only written once the finished segment is synced" do
      with_datadir do |dir|
        with_persister(dir) do |persister|
          store = LavinMQ::MessageStore.new(dir, nil, persister: persister)
          sizes = Array(Int64).new
          with_drain_held do
            3.times { store.push(large_message) }
            store.push(message("small"))
            sizes = store.@segments.values.map(&.size)
            last_checkpoint(segment(dir, 1)).should be_nil
          end
          wait_for { {1u32, 2u32}.all? { |seg| store.@segments[seg].synced_size == store.@segments[seg].size } }
          store.push(message("small"))
          {1, 2}.each do |seg|
            checkpoint = last_checkpoint(segment(dir, seg)).should_not be_nil
            checkpoint.count.should eq 1
            checkpoint.msg_bytes.should eq sizes[seg - 1] - 4
          end
          store.@awaiting_checkpoint.should be_empty
          store.close
        end
      end
    end

    it "leaves the segment that is being read to be synced at the next rollover" do
      with_datadir do |dir|
        with_persister(dir) do |persister|
          store = LavinMQ::MessageStore.new(dir, nil, persister: persister)
          with_drain_held do
            store.push(large_message)
            3.times do |i|
              store.push(large_message)
              store.delete(store.shift?.should_not(be_nil).segment_position) if i < 2
            end
            # 1 and 2 were consumed, and 3 is being read
            dirty = persister.@pending.lock(&.files.map { |file| File.basename(file.path) })
            dirty.should be_empty
            store.push(large_message)
            dirty = persister.@pending.lock(&.files.map { |file| File.basename(file.path) })
            dirty.should eq ["msgs.0000000003", "msgs.0000000004"]
          end
          store.close
        end
      end
    end

    it "is written at once when sync is disabled, and replicated as an append" do
      LavinMQ::Config.instance.sync = false
      with_datadir do |dir|
        replicator = AppendRecorder.new
        store = LavinMQ::MessageStore.new(dir, replicator)
        size = store.push(large_message).bytesize.to_i64 + 4
        store.push(large_message)
        replicator.appends[1].should eq({"msgs.0000000001", size, 44})
        store.close
        replicator.appends.last.should eq({"msgs.0000000002", size, 44})
        File.size(segment(dir, 1)).should eq size + 44
      end
    end

    it "isn't written for a non-durable store" do
      LavinMQ::Config.instance.sync = false
      with_datadir do |dir|
        store = LavinMQ::MessageStore.new(dir, nil, durable: false)
        2.times { store.push(large_message) }
        store.@segments.first_value.size.should eq store.@segments.last_value.size
        store.@segment_checkpoint_bytes.values.sum.should eq 0
        store.close
      end
    end
  end

  describe "at a clean close" do
    it "ends every segment, so that none is read at load" do
      with_datadir do |dir|
        with_persister(dir) do |persister|
          store = LavinMQ::MessageStore.new(dir, nil, persister: persister)
          4.times { store.push(large_message) }
          store.push(message("last"))
          sp = store.shift?.should_not(be_nil).segment_position
          bytesize = store.bytesize
          close_cleanly(store, persister)
          loads = RecordingLoadStore.record(dir) do |loaded|
            loaded.size.should eq 5
            loaded.bytesize.should eq bytesize + sp.bytesize
          end
          loads.should eq (1u32..4u32).map { |seg| {seg, :checkpoint} }
          # Nothing was written since, so they still end with it
          sizes = (1..4).map { |seg| File.size(segment(dir, seg)) }
          RecordingLoadStore.record(dir) { }.should eq loads
          (1..4).map { |seg| File.size(segment(dir, seg)) }.should eq sizes
        end
      end
    end

    it "isn't written without a sync, or for what is written after the sync" do
      with_datadir do |dir|
        with_persister(dir) do |persister|
          store = LavinMQ::MessageStore.new(dir, nil, persister: persister)
          store.push(message("1"))
          store.close
          last_checkpoint(segment(dir, 1)).should be_nil

          store = LavinMQ::MessageStore.new(dir, nil, persister: persister)
          store.push(message("2"))
          persister.close
          store.prepare_close
          persister.sync_before_close
          store.push(message("3"))
          store.close
          last_checkpoint(segment(dir, 1)).should be_nil
          RecordingLoadStore.record(dir, &.size.should(eq(3))).should eq [{1u32, :read}]
        end
      end
    end

    it "ends the segments of every kind of queue when the broker stops" do
      with_amqp_server do |s|
        queues = {
          "classic"  => {} of String => String | Int32,
          "priority" => {"x-max-priority" => 1},
          "stream"   => {"x-queue-type" => "stream"},
        }
        with_channel(s) do |ch|
          queues.each do |name, args|
            ch.queue(name, args: AMQP::Client::Arguments.new(args)).publish_confirm "confirmed"
            ch.basic_publish "unconfirmed", "", name
          end
          x = ch.exchange("delayed", "topic", args: AMQP::Client::Arguments.new({"x-delayed-exchange" => true}))
          ch.queue("classic").bind(x.name, "#")
          headers = AMQP::Client::Arguments.new({"x-delay" => 300_000})
          x.publish_confirm "delayed", "rk", props: AMQP::Client::Properties.new(headers: headers)
        end
        s.vhosts["/"].declare_queue("empty", true, false)
        s.stop
        paths = Dir.glob(File.join(s.data_dir, "**", "msgs.*")).reject { |path| File.size(path) == 4 }
        paths.size.should eq 4 # the priority queue has one with messages
        paths.each { |path| last_checkpoint(path).should_not be_nil }
        restart_server(s)
        queues.each_key { |name| s.vhosts["/"].queue(name).message_count.should eq 2 }
      end
    end
  end

  it "is skipped by readers when messages follow it, and isn't counted in the bytes" do
    LavinMQ::Config.instance.sync = false
    with_datadir do |dir|
      3.times do |i|
        store = LavinMQ::MessageStore.new(dir, nil)
        store.push(message("#{i}a"))
        store.push(message("#{i}b"))
        store.close
      end
      expected = %w[0a 0b 1a 1b 2a 2b]
      File.size(segment(dir, 1)).should be > 4 + 3 * 44

      store = LavinMQ::MessageStore.new(dir, nil)
      store.size.should eq 6
      store.first?.should_not(be_nil).message.body.should eq "0a".to_slice
      envs = Array.new(6) { store.shift?.should_not be_nil }
      envs.map { |env| String.new(env.message.body) }.should eq expected
      store.bytesize.should eq 0
      store.first?.should be_nil
      store.shift?.should be_nil
      store.delete(envs[2].segment_position)
      store.close

      # The same without the last checkpoint, when the segment is read
      File.open(segment(dir, 1), "r+") { |f| f.truncate(f.size - 44) }
      store = LavinMQ::MessageStore.new(dir, nil)
      store.bytesize.should eq envs[0].segment_position.bytesize * 5
      bodies(store).should eq expected - ["1a"]
      store.bytesize.should eq 0
      store.close
    end
  end

  it "isn't found in the body of a message" do
    with_datadir do |dir|
      io = IO::Memory.new
      io.write_bytes LavinMQ::SegmentCheckpoint.new(1000u32, 4u32)
      store = LavinMQ::MessageStore.new(dir, nil)
      store.push(message("first"))
      props = AMQ::Protocol::Properties.new
      store.push(LavinMQ::Message.new(RoughTime.unix_ms, "ex", "rk", props, io.size.to_u64, IO::Memory.new(io.to_slice)))
      store.close
      loads = RecordingLoadStore.record(dir) do |loaded|
        loaded.size.should eq 2
        loaded.shift?.should_not be_nil
        loaded.shift?.should_not(be_nil).message.body.should eq io.to_slice
      end
      loads.should eq [{1u32, :read}]
    end
  end

  it "is added at load to a finished segment that had to be read" do
    with_datadir do |dir|
      store = LavinMQ::MessageStore.new(dir, nil)
      3.times { store.push(large_message) }
      store.close
      replicator = AppendRecorder.new
      size = File.size(segment(dir, 1))
      RecordingLoadStore.record(dir, replicator) do |loaded|
        # The new mapping is the one that's read from
        loaded.@rfile.should be loaded.@segments.first_value
        loaded.shift?.should_not be_nil
      end.should eq [{1u32, :read}, {2u32, :read}, {3u32, :read}]
      replicator.appends.should eq [{"msgs.0000000001", size, 44}, {"msgs.0000000002", size, 44}]
      RecordingLoadStore.record(dir, &.size.should(eq(3))).should eq [{1u32, :checkpoint}, {2u32, :checkpoint}, {3u32, :read}]
    end
  end

  it "replaces what's after a damaged message in a finished segment" do
    with_datadir do |dir|
      store = LavinMQ::MessageStore.new(dir, nil)
      kept = store.push(message("kept"))
      damaged = store.push(message("damaged"))
      store.push(message("lost"))
      2.times { store.push(large_message) }
      store.@segments.size.should eq 2
      store.close
      write_at(segment(dir, 1), damaged.position + damaged.bytesize - 5, 'X'.ord.to_u8)

      RecordingLoadStore.record(dir) do |loaded|
        loaded.failed?.should be_false
        loaded.size.should eq 2
        String.new(loaded.shift?.should_not(be_nil).message.body).should eq "kept"
        loaded.shift?.should_not(be_nil).segment_position.segment.should eq 2
      end
      File.size(segment(dir, 1)).should eq 4 + kept.bytesize + 44
      RecordingLoadStore.record(dir, &.size.should(eq(2))).first.should eq({1u32, :checkpoint})
    end
  end

  it "is replaced after the messages it counts turned out not to be there" do
    with_datadir do |dir|
      store = LavinMQ::MessageStore.new(dir, nil)
      sps = Array.new(3) { store.push(message("m")) }
      2.times { store.push(large_message) }
      store.close
      append_checkpoint(segment(dir, 1), 5u32, sps.sum(&.bytesize))
      store = LavinMQ::MessageStore.new(dir, nil)
      count = 0
      while store.shift? # recounts at the end, nothing is acked
        count += 1
      end
      store.size.should eq 0
      store.close
      count.should eq store.@segment_msg_count.values.sum
      last_checkpoint(segment(dir, 1)).should_not(be_nil).count.should eq store.@segment_msg_count[1u32]
    end
  end

  it "isn't in the way of deleting a segment whose messages are all acked" do
    LavinMQ::Config.instance.sync = false
    with_datadir do |dir|
      store = LavinMQ::MessageStore.new(dir, nil)
      3.times { store.push(large_message) }
      store.close
      store = LavinMQ::MessageStore.new(dir, nil)
      while env = store.shift?
        store.delete(env.segment_position)
      end
      store.@segments.keys.should eq [3u32]
      store.@segment_checkpoint_bytes.keys.should eq [3u32]
      store.close
    end
  end

  it "truncates a finished segment whose first message is damaged" do
    with_datadir do |dir|
      store = LavinMQ::MessageStore.new(dir, nil)
      damaged = store.push(message("damaged"))
      2.times { store.push(large_message) }
      store.close
      write_at(segment(dir, 1), damaged.position + damaged.bytesize - 5, 'X'.ord.to_u8)
      2.times do
        store = LavinMQ::MessageStore.new(dir, nil)
        store.failed?.should be_false
        store.size.should eq 1
        File.size(segment(dir, 1)).should eq 4
        store.close
      end
    end
  end

  it "is dropped when a crash left it half written" do
    with_datadir do |dir|
      store = LavinMQ::MessageStore.new(dir, nil)
      store.push(message("first"))
      2.times { store.push(large_message) }
      store.close
      sizes = {1, 2}.map { |seg| File.size(segment(dir, seg)) }
      {1, 2}.each do |seg|
        File.open(segment(dir, seg), "a") do |f|
          f.write_bytes LavinMQ::SegmentCheckpoint::MARKER
          f.write Bytes.new(LavinMQ::SegmentCheckpoint::BYTESIZE - 8)
        end
      end
      store = LavinMQ::MessageStore.new(dir, nil)
      store.size.should eq 3
      last_checkpoint(segment(dir, 1)).should_not be_nil
      File.size(segment(dir, 1)).should eq sizes[0] + LavinMQ::SegmentCheckpoint::BYTESIZE
      store.@wfile.size.should eq sizes[1]
      store.close
    end
  end

  it "is skipped when it's damaged but has messages after it" do
    LavinMQ::Config.instance.sync = false
    with_datadir do |dir|
      store = LavinMQ::MessageStore.new(dir, nil)
      store.push(message("before"))
      pos = store.@wfile.size
      store.close
      store = LavinMQ::MessageStore.new(dir, nil)
      store.push(message("after"))
      store.close
      write_at(segment(dir, 1), pos + 20, 0xffu8)
      File.open(segment(dir, 1), "r+") { |f| f.truncate(f.size - 44) }
      store = LavinMQ::MessageStore.new(dir, nil)
      bodies(store).should eq %w[before after]
      store.close
    end
  end

  it "stays last in a segment that is finished without new messages" do
    LavinMQ::Config.instance.sync = false
    with_datadir do |dir|
      store = LavinMQ::MessageStore.new(dir, nil)
      store.push(large_message)
      store.close
      size = File.size(segment(dir, 1))
      store = LavinMQ::MessageStore.new(dir, nil)
      store.push(large_message)
      store.@segments.size.should eq 2
      File.size(segment(dir, 1)).should eq size
      last_checkpoint(segment(dir, 1)).should_not be_nil
      store.close
    end
  end

  it "waits for the sync of a segment that is recounted before it" do
    with_datadir do |dir|
      with_persister(dir) do |persister|
        store = OvercountingStore.new(dir, nil, persister: persister)
        with_drain_held do
          3.times { store.push(large_message) }
          store.overcount(1u32)
          while store.shift?
          end
          store.@segment_msg_count[1u32].should eq 1
          last_checkpoint(segment(dir, 1)).should be_nil
          store.@awaiting_checkpoint.should contain 1u32
        end
        close_cleanly(store, persister)
        last_checkpoint(segment(dir, 1)).should_not(be_nil).count.should eq 1
      end
    end
  end

  it "fits in a last segment that is larger than the segment size" do
    with_datadir do |dir|
      store = LavinMQ::MessageStore.new(dir, nil)
      store.push(message("x" * LavinMQ::Config.instance.segment_size))
      store.close
      with_persister(dir) do |persister|
        store = LavinMQ::MessageStore.new(dir, nil, persister: persister)
        close_cleanly(store, persister)
      end
      last_checkpoint(segment(dir, store.@wfile_id)).should_not be_nil
    end
  end

  it "doesn't stop the store from closing when it can't be written" do
    LavinMQ::Config.instance.sync = false
    with_datadir do |dir|
      replicator = FailingAppendReplicator.new
      store = LavinMQ::MessageStore.new(dir, replicator)
      store.push(message("m"))
      replicator.failing = true
      store.close
      store.@wfile.closed?.should be_true
    end
  end

  it "doesn't need another sync at a clean stop when everything is synced" do
    with_datadir do |dir|
      with_persister(dir) do |persister|
        store = LavinMQ::MessageStore.new(dir, nil, persister: persister)
        store.push(message("m"))
        persister.mark_dirty(store.@wfile)
        persister.sync
        store.prepare_close
        persister.@pending.lock(&.files.empty?).should be_true
        store.close
        last_checkpoint(segment(dir, 1)).should_not be_nil
      end
    end
  end
end
