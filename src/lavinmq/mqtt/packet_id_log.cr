require "digest/sha1"
require "../filesystem"
require "../mfile"
require "../persister"
require "../segment_position"

module LavinMQ::MQTT
  # The session lock covers appends, compaction and the live packet IDs.
  # The queue's ack file records payload removal for both QoS 1 and QoS 2.
  class PacketIdLog
    enum Action : UInt8
      Receive     = 1
      Release     = 2
      PublishQoS2 = 3
      Complete    = 4
      PublishQoS1 = 5
      Routed      = 6
    end

    # Fixed-size journal records: segment, position, packet id, action.
    # The last byte checks for a torn append into a zero-filled mapping.
    RECORD_SIZE  = 12
    MIN_CAPACITY = 64 * 1024

    # Four bytes leave room for a whole number of records in 64 KiB.
    HEADER          = "MQP2"
    PREVIOUS_HEADER = "MQP1"

    # A provisional receipt uses the eight bytes otherwise occupied by
    # a segment position. Zero means the boot could not be identified.
    BOOT_ID = FileSystem.boot_id.try { |id| IO::ByteFormat::LittleEndian.decode(UInt64, Digest::SHA1.digest(id)) } || 0u64

    @file : MFile?
    @length = 0i64
    @closed = false

    def initialize(@path : String, @replicator : Clustering::Replicator?, @persister : Persister?, *, @boot_id = BOOT_ID)
    end

    # Read-only until we know the format. A newer broker may have live
    # exchanges we cannot interpret. Preserve those files for recovery.
    def load(ids : PacketIds) : Nil
      return unless File.exists?(@path)
      return if File.size(@path).zero?
      rewrite = MFile.open(@path) { |file| restore(file, ids) }
      if rewrite
        compact(ids)
        release_mapping
      else
        @replicator.try &.register_file(@path)
      end
      @persister.try &.mark_recovered
    end

    def release_mapping : Nil
      file = @file || return
      @length = file.size
      @replicator.try &.register_file(@path)
      @file = nil
      file.close
    end

    def close : Nil
      @closed = true
      release_mapping
    end

    private def open : MFile
      raise IO::Error.new("Closed packet ID journal") if @closed
      if (File.info?(@path).try(&.size) || 0) != @length
        raise IO::Error.new("Packet ID journal changed while offline: #{@path}")
      end
      file = MFile.new(@path, MIN_CAPACITY)
      @replicator.try &.register_file(file)
      file
    end

    def append(ids : PacketIds, action : Action, id : UInt16, sp : SegmentPosition? = nil) : Nil
      file = @file ||= open
      file = compact(ids) if file.size + RECORD_SIZE > file.capacity
      offset = file.size
      file.write(HEADER.to_slice) if offset.zero?
      write(file, action, id, sp)
      @replicator.try &.append(file.path, offset, file.size - offset)
      @persister.try &.mark_dirty(file)
    end

    private def write(file, action, id, sp = nil)
      # Advance the mapped file's size once, at a record boundary, so a
      # follower taking a snapshot never sees half a record.
      buffer = uninitialized UInt8[RECORD_SIZE]
      bytes = buffer.to_slice
      format = IO::ByteFormat::LittleEndian
      if action.routed?
        format.encode(@boot_id, bytes)
      else
        format.encode(sp.try(&.segment) || 0u32, bytes)
        format.encode(sp.try(&.position) || 0u32, bytes + 4)
      end
      format.encode(id, bytes + 8)
      bytes[10] = action.value
      bytes[11] = check_byte(bytes)
      file.write(bytes)
    end

    private def check_byte(bytes : Bytes) : UInt8
      sum = 0u8
      11.times { |i| sum = (sum &* 31u8) ^ bytes[i] }
      sum.zero? ? 0xffu8 : sum
    end

    # The original journal used the same records without a header.
    # An unknown version must never be treated as an old record.
    private def header_size(data : Bytes) : Int32
      if data.size >= HEADER.bytesize
        header = data[0, HEADER.bytesize]
        return HEADER.bytesize if header == HEADER.to_slice || header == PREVIOUS_HEADER.to_slice
      end
      versioned = data.size >= 3 && data[0, 3] == "MQP".to_slice
      return 0 if !versioned && valid_record?(data)
      raise IO::Error.new("Unknown packet ID journal format in #{@path}")
    end

    # Discard only an interrupted final append. Skipping an invalid
    # record in the middle could silently free a live packet ID.
    private def restore(file : MFile, ids : PacketIds) : Bool
      data = file.to_slice
      return true if data.all?(&.zero?)
      pos = header_size(data)
      rewrite = data[0, pos] != HEADER.to_slice
      format = IO::ByteFormat::LittleEndian
      while pos < data.size
        bytes = data + pos
        unless valid_record?(bytes)
          # A full record always ends in a nonzero check byte.
          break if bytes.size < RECORD_SIZE || (bytes + (RECORD_SIZE - 1)).all?(&.zero?)
          raise IO::Error.new("Corrupt packet ID journal #{@path} at #{pos}")
        end
        id = format.decode(UInt16, bytes + 8)
        action = Action.from_value?(bytes[10])
        raise IO::Error.new("Invalid packet ID record #{@path} at #{pos}") if id.zero? || !action
        if action.routed? && !same_boot?(bytes)
          # Only a later Receive proves that routing was durable. Drop
          # uncertain records also from future snapshots of this journal.
          rewrite = true
        else
          segment = format.decode(UInt32, bytes)
          position = format.decode(UInt32, bytes + 4)
          ids.restore(action, id, SegmentPosition.new(segment, position, 0u32))
        end
        pos += RECORD_SIZE
      end
      @length = pos.to_i64
      rewrite || pos < data.size
    end

    private def same_boot?(bytes : Bytes) : Bool
      !@boot_id.zero? && IO::ByteFormat::LittleEndian.decode(UInt64, bytes) == @boot_id
    end

    private def valid_record?(bytes : Bytes) : Bool
      bytes.size >= RECORD_SIZE && bytes[11] == check_byte(bytes)
    end

    # Leave room for at least as many new entries as we just copied.
    private def compact(ids : PacketIds) : MFile
      capacity = Math.max(MIN_CAPACITY, HEADER.bytesize + (ids.size + 1) * RECORD_SIZE * 2)
      tmp = "#{@path}.tmp"
      File.delete?(tmp)
      file = MFile.new(tmp, capacity)
      begin
        file.write(HEADER.to_slice)
        ids.each_record { |action, id, sp| write(file, action, id, sp) }
        FileSystem.durable_rename(file, @path)
      ensure
        # A directory sync can fail after rename. The old mapping then
        # names an unlinked file and must never receive another append.
        if file.path == @path
          previous, @file = @file, file
          @persister.try &.mark_dirty(File.dirname(@path))
          @replicator.try &.replace_file(file)
          previous.try &.close(truncate_to_size: false)
        else
          file.close(truncate_to_size: false)
        end
      end
      file
    end
  end
end
