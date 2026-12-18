require "../spec_helper"

alias PacketIdLog = LavinMQ::MQTT::PacketIdLog

# Lets a spec fail the directory fsync that follows a rename
module LavinMQ::FileSystem
  class_property? fail_fsync_dir = false

  def self.fsync_dir(path : String) : Nil
    raise IO::Error.new("injected fsync_dir failure") if fail_fsync_dir?
    previous_def
  end
end

private def with_log_path(&)
  dir = File.tempname("packet_id_log")
  Dir.mkdir_p(dir)
  yield File.join(dir, "packet_ids.log")
ensure
  FileUtils.rm_rf(dir) if dir
end

describe LavinMQ::MQTT::PacketIdLog do
  it "reopens at the same offset while the previous mapping still awaits a sync" do
    with_log_path do |path|
      persister = LavinMQ::Persister.new(File.dirname(path))
      log = PacketIdLog.new(path, nil, persister)
      log.publish_received(7u16)
      log.release_mapping
      log.publish_sent(7u16, LavinMQ::SegmentPosition.new(1u32, 4u32, 0u32))
      persister.drain_soon
      wait_for { persister.last_sync.try &.paths.includes?(path) }
      log.close
      recovered = PacketIdLog.new(path, nil, nil)
      recovered.awaiting_pubrel.should eq Set{7u16}
      recovered.publish_sent.keys.should eq [7u16]
    ensure
      recovered.try &.close
      log.try &.close
      persister.try &.close
    end
  end

  it "refuses to append to a log truncated while offline" do
    with_log_path do |path|
      log = PacketIdLog.new(path, nil, nil)
      log.publish_received(7u16)
      log.release_mapping
      File.open(path, "r+", &.truncate(PacketIdLog::HEADER_SIZE))
      expect_raises(PacketIdLog::Error) { log.pubrel_received(7u16) }
      log.awaiting_pubrel.should eq Set{7u16}
      File.size(path).should eq PacketIdLog::HEADER_SIZE
      log.close
    end
  end

  it "reloads held ids in both directions" do
    with_log_path do |path|
      log = PacketIdLog.new(path, nil, nil)
      log.publish_received(1u16)
      log.publish_received(2u16)
      log.pubrel_received(1u16)
      log.publish_sent(1u16, LavinMQ::SegmentPosition.new(3u32, 40u32, 0u32))
      log.publish_sent(9u16, LavinMQ::SegmentPosition.new(3u32, 80u32, 0u32))
      log.pubcomp_received(9u16)
      log.close

      log = PacketIdLog.new(path, nil, nil)
      log.awaiting_pubrel.should eq Set{2u16}
      log.publish_sent.keys.should eq [1u16]
      sp = log.publish_sent[1u16].sp
      {sp.segment, sp.position}.should eq({3u32, 40u32})
      log.close
    end
  end

  it "keeps the same id held inbound and outbound apart" do
    with_log_path do |path|
      log = PacketIdLog.new(path, nil, nil)
      log.publish_received(5u16)
      log.publish_sent(5u16, LavinMQ::SegmentPosition.new(1u32, 4u32, 0u32))
      log.pubrel_received(5u16)
      log.close
      log = PacketIdLog.new(path, nil, nil)
      log.awaiting_pubrel.should be_empty
      log.publish_sent.has_key?(5u16).should be_true
      log.close
    end
  end

  # Torn inside the packet id, and inside a PublishSent's segment position
  {Bytes[PacketIdLog::State::PublishSent.value, 2u8],
   Bytes[PacketIdLog::State::PublishSent.value, 2u8, 0u8, 3u8, 0u8]}.each do |tail|
    it "loads up to a torn tail of #{tail.size} bytes and truncates it" do
      with_log_path do |path|
        log = PacketIdLog.new(path, nil, nil)
        log.publish_received(1u16)
        log.close
        size = File.size(path)
        File.open(path, "a", &.write(tail))
        log = PacketIdLog.new(path, nil, nil)
        log.awaiting_pubrel.should eq Set{1u16}
        log.publish_sent.should be_empty
        log.close # an open log's file is capacity-sized
        File.size(path).should eq size
      end
    end
  end

  # After a crash the file is capacity-sized, so a record whose state byte
  # survived but not the rest reads as a whole record of zeros
  {PacketIdLog::State::PublishReceived, PacketIdLog::State::PublishSent}.each do |state|
    it "drops a torn #{state} record that a capacity-sized file pads with zeros" do
      with_log_path do |path|
        log = PacketIdLog.new(path, nil, nil)
        log.publish_received(1u16)
        log.close
        File.open(path, "a", &.write(Bytes[state.value]))
        File.open(path, "r+", &.truncate(PacketIdLog::MIN_CAPACITY))
        log = PacketIdLog.new(path, nil, nil)
        log.awaiting_pubrel.should eq Set{1u16}
        log.publish_sent.should be_empty
        log.close
      end
    end
  end

  {"missing header", "missing record", "invalid state", "bad checksum", "bad final checksum"}.each do |fault|
    it "preserves a damaged log (#{fault}) for inspection" do
      with_log_path do |path|
        log = PacketIdLog.new(path, nil, nil)
        3.times { |i| log.publish_received((i + 1).to_u16) }
        log.close
        bytes = File.read(path).to_slice.dup
        case fault
        when "missing header"     then bytes[0, 4].fill(0u8)
        when "missing record"     then bytes[8, 4].fill(0u8)
        when "invalid state"      then bytes[8] = 0xffu8
        when "bad checksum"       then bytes[11] ^= 1u8
        when "bad final checksum" then bytes[15] ^= 1u8
        end
        File.write(path, bytes)
        expect_raises(PacketIdLog::Error) { PacketIdLog.new(path, nil, nil) }
        File.read(path).to_slice.should eq bytes
      end
    end
  end

  it "recreates the file when the header is missing or invalid" do
    with_log_path do |path|
      File.write(path, "xy")
      log = PacketIdLog.new(path, nil, nil)
      log.awaiting_pubrel.should be_empty
      log.publish_received(1u16)
      log.close
      PacketIdLog.new(path, nil, nil).awaiting_pubrel.should eq Set{1u16}
    end
  end

  it "writes the documented little-endian layout" do
    with_log_path do |path|
      log = PacketIdLog.new(path, nil, nil)
      File.exists?(path).should be_false # created by the first record
      log.publish_received(9u16)
      log.publish_sent(5u16, LavinMQ::SegmentPosition.new(3u32, 40u32, 0u32))
      log.close
      File.read(path).to_slice.should eq Bytes[3, 0, 0, 0, 5, 9, 0, 140, 3, 5, 0, 3, 0, 0, 0, 40, 0, 0, 0, 173]
    end
  end

  it "upgrades a version 1 log without trusting unproven receipts" do
    with_log_path do |path|
      File.write(path, Bytes[1, 0, 0, 0, 1, 9, 0, 136, 3, 5, 0, 3, 0, 0, 0, 40, 0, 0, 0, 173])
      log = PacketIdLog.new(path, nil, nil)
      log.awaiting_pubrel.should be_empty
      log.publish_received(7u16)
      log.close
      log = PacketIdLog.new(path, nil, nil)
      log.awaiting_pubrel.should eq Set{7u16}
      log.publish_sent.keys.should eq [5u16]
      log.close
    end
  end

  it "preserves version 2 receipts and outbound ids when adding a QoS 1 batch" do
    with_log_path do |path|
      File.write(path, Bytes[2, 0, 0, 0, 5, 9, 0, 140, 3, 5, 0, 3, 0, 0, 0, 40, 0, 0, 0, 173])
      log = PacketIdLog.new(path, nil, nil)
      # Force a compaction in front of the batch.
      1900.times do
        log.publish_received(1u16)
        log.pubrel_received(1u16)
      end
      log.publish_sent(128) do |i|
        {(i + 10).to_u16, LavinMQ::SegmentPosition.new(4u32, i.to_u32, 0u32), 1u8}
      end
      log.close
      log = PacketIdLog.new(path, nil, nil)
      log.awaiting_pubrel.should eq Set{9u16}
      log.publish_sent.size.should eq 129
      log.publish_sent[5u16].state.publish_sent?.should be_true
      log.publish_sent[137u16].state.publish_sent_qos1?.should be_true
      log.close
    end
  end

  it "compacts to the live set when the file is full" do
    with_log_path do |path|
      log = PacketIdLog.new(path, nil, nil)
      log.publish_received(7u16)
      log.publish_sent(8u16, LavinMQ::SegmentPosition.new(6u32, 123u32, 0u32))
      log.publish_sent(9u16, LavinMQ::SegmentPosition.new(6u32, 222u32, 0u32), 1u8)
      # Twice what fits, so it compacts more than once
      (PacketIdLog::MIN_CAPACITY // (2 * PacketIdLog::RECORD_SIZE) * 2).times do |i|
        id = (100 + i % 50).to_u16
        log.publish_received(id)
        log.pubrel_received(id)
      end
      log.close
      # Less than was appended, so compaction dropped the released ids
      File.size(path).should be < PacketIdLog::MIN_CAPACITY * 2
      log = PacketIdLog.new(path, nil, nil)
      log.awaiting_pubrel.should eq Set{7u16}
      log.publish_sent[9u16].state.publish_sent_qos1?.should be_true
      sp = log.publish_sent[8u16].sp
      {sp.segment, sp.position}.should eq({6u32, 123u32})
      log.close
    end
  end

  it "grows the capacity of a log that keeps filling, up to MAX_CAPACITY" do
    with_log_path do |path|
      log = PacketIdLog.new(path, nil, nil)
      capacities = [] of Int64
      # Fast enough to grow to MAX_CAPACITY, and enough records to fill it twice
      (PacketIdLog::MAX_CAPACITY // PacketIdLog::RECORD_SIZE * 2).times do |i|
        id = (1 + i % 50).to_u16
        i.even? ? log.publish_received(id) : log.pubrel_received(id)
        capacity = log.@mfile.should_not(be_nil).capacity
        capacities << capacity unless capacities.last? == capacity
      end
      capacities.first.should eq PacketIdLog::MIN_CAPACITY
      capacities.last.should eq PacketIdLog::MAX_CAPACITY
      capacities.max.should eq PacketIdLog::MAX_CAPACITY
      log.close
    end
  end

  describe ".next_capacity" do
    min = PacketIdLog::MIN_CAPACITY
    max = PacketIdLog::MAX_CAPACITY
    interval = PacketIdLog::COMPACTION_INTERVAL

    it "keeps a slow log at MIN_CAPACITY" do
      PacketIdLog.next_capacity(min, interval * 2).should eq min
    end

    # 1600 bytes/s, which the old one-second doubling never grew
    it "grows a moderate-rate log to fill in about COMPACTION_INTERVAL" do
      capacity = PacketIdLog.next_capacity(min, (min // 1600).seconds)
      capacity.should be >= 1600 * interval.total_seconds
      capacity.should be < 2 * 1600 * interval.total_seconds
    end

    it "caps a fast log at MAX_CAPACITY" do
      PacketIdLog.next_capacity(min, 1.millisecond).should eq max
      PacketIdLog.next_capacity(min, Time::Span.zero).should eq max
    end

    it "shrinks a log whose rate dropped" do
      PacketIdLog.next_capacity(max, interval * 64).should eq min
    end
  end

  # Invariant guard: the renamed file replaces the full old one even though the
  # directory fsync failed, so appends never go to the unlinked file.
  it "appends to the file at its path after a compaction fails past the rename" do
    with_log_path do |path|
      log = PacketIdLog.new(path, nil, nil)
      log.publish_received(7u16)
      mfile = log.@mfile.should_not be_nil
      while mfile.size + PacketIdLog::RECORD_SIZE <= mfile.capacity
        log.pubrel_received(100u16)
      end
      LavinMQ::FileSystem.fail_fsync_dir = true
      begin
        expect_raises(PacketIdLog::Error) { log.publish_received(8u16) }
      ensure
        LavinMQ::FileSystem.fail_fsync_dir = false
      end
      log.publish_received(9u16)
      log.close
      PacketIdLog.new(path, nil, nil).awaiting_pubrel.should eq Set{7u16, 9u16}
    end
  end

  it "loads a crashed log's capacity-sized file and appends after its last record" do
    with_log_path do |path|
      log = PacketIdLog.new(path, nil, nil)
      log.publish_received(1u16)
      crashed = File.join(File.dirname(path), "crashed.log")
      # Not closed, so not truncated: the shape a crash leaves
      File.copy(path, crashed)
      log.close
      File.size(crashed).should eq PacketIdLog::MIN_CAPACITY
      log = PacketIdLog.new(crashed, nil, nil)
      log.awaiting_pubrel.should eq Set{1u16}
      log.publish_received(2u16)
      log.close
      File.read(crashed).to_slice.should eq Bytes[3, 0, 0, 0, 5, 1, 0, 132, 5, 2, 0, 135]
    end
  end

  it "does not read a record torn at a page boundary of a crashed log" do
    with_log_path do |path|
      log = PacketIdLog.new(path, nil, nil)
      log.publish_received(1u16)
      crashed = File.join(File.dirname(path), "crashed.log")
      File.copy(path, crashed)
      log.close
      # A record whose last bytes were on a page that never reached the disk
      File.open(crashed, "r+") do |f|
        f.pos = PacketIdLog::HEADER_SIZE + PacketIdLog::RECORD_SIZE
        f.write Bytes[PacketIdLog::State::PublishReceived.value, 0x34u8]
      end
      PacketIdLog.new(crashed, nil, nil).awaiting_pubrel.should eq Set{1u16}
    end
  end

  it "does not create its file once closed" do
    with_log_path do |path|
      log = PacketIdLog.new(path, nil, nil)
      log.close
      expect_raises(PacketIdLog::Error) { log.publish_received(1u16) }
      File.exists?(path).should be_false
    end
  end
end
