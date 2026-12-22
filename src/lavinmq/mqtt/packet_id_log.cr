require "../filesystem"
require "../mfile"
require "../segment_position"
require "../persister"
require "../clustering/replication/replicator"
require "../error"
require "../rough_time"

module LavinMQ
  module MQTT
    class PacketIdLog
      Log = LavinMQ::Log.for("packetidlog")

      # IO::Error would make the client treat a disk failure as a socket failure.
      class Error < LavinMQ::Error; end

      SCHEMA_VERSION = 1u32
      HEADER_SIZE    =    4
      # A nonzero check byte detects a zero-filled tail after a partial write.
      RECORD_SIZE       =  4
      PUBLISH_SENT_SIZE = 12

      MIN_CAPACITY = 16 * 1024
      MAX_CAPACITY = 1024 * 1024
      # Size the log for this interval at the last measured write rate.
      COMPACTION_INTERVAL = 60.seconds

      enum State : UInt8
        PublishReceived = 1
        PubrelReceived  = 2
        PublishSent     = 3
        PubcompReceived = 4
      end

      getter awaiting_pubrel = Set(UInt16).new
      getter publish_sent = Hash(UInt16, SegmentPosition).new
      @lock = Mutex.new
      @mfile : MFile? = nil
      @closed = false
      @capacity = MIN_CAPACITY
      @compacted_at : Time::Instant? = nil
      @compacted_size = 0i64

      # With read_file disabled, the first append replaces any existing log.
      def initialize(@path : String, @replicator : Clustering::Replication::Replicator?, @persister : Persister?, read_file = true)
        if read_file && File.exists?(@path)
          load
          # Even a log with no live ids may contain an unsynced release.
          @persister.try &.mark_recovered
          release_mapping
        end
      end

      def publish_received(id : UInt16) : Nil
        append(State::PublishReceived, id) { @awaiting_pubrel << id }
      end

      def pubrel_received(id : UInt16) : Nil
        append(State::PubrelReceived, id) { @awaiting_pubrel.delete(id) }
      end

      def publish_sent(id : UInt16, sp : SegmentPosition) : Nil
        append(State::PublishSent, id, sp) { @publish_sent[id] = sp }
      end

      def pubcomp_received(id : UInt16) : Nil
        append(State::PubcompReceived, id) { @publish_sent.delete(id) }
      end

      # Pending syncs can use the path after the mapping closes.
      def release_mapping : Nil
        @lock.synchronize { @mfile.try &.close }
      rescue ex : IO::Error | RuntimeError
        Log.warn(exception: ex) { "Could not release mapping for #{@path}" }
      end

      def close : Nil
        @lock.synchronize do
          @closed = true
          @mfile.try &.close
        end
      end

      def delete : Nil
        @lock.synchronize do
          @closed = true
          if mfile = @mfile
            mfile.delete(raise_on_missing: false)
            mfile.close
          end
          File.delete?(@path)
        end
        @replicator.try &.delete_file(@path)
      end

      # Update the live ids only after the write succeeds and before compaction can run.
      private def append(state : State, id : UInt16, sp : SegmentPosition? = nil, & : ->) : Nil
        @lock.synchronize do
          buf = uninitialized UInt8[PUBLISH_SENT_SIZE]
          bytes = encode(buf.to_slice, state, id, sp)
          raise IO::Error.new("closed") if @closed
          mfile = @mfile || compact
          mfile = reopen(mfile) if mfile.closed?
          begin
            mfile.write bytes
          rescue IO::EOFError
            mfile = compact
            mfile.write bytes
          end
          yield
          @replicator.try &.append(mfile.path, mfile.size - bytes.size, bytes.size)
          @persister.try &.mark_dirty(mfile)
        end
      rescue ex : IO::Error | RuntimeError
        raise Error.new("#{@path}: #{ex.message}", cause: ex)
      end

      private def reopen(previous : MFile) : MFile
        size = File.size(@path)
        # A release that could not truncate leaves the log at its mapped capacity.
        if size == previous.capacity && size > previous.size
          File.open(@path, "r+", &.truncate(previous.size))
          size = previous.size
        end
        # A writable mapping would hide a missing or truncated log.
        raise IO::Error.new("packet id log changed size while idle") if size != previous.size
        mfile = map(@path, previous.capacity)
        begin
          @replicator.try &.register_file(mfile)
          @mfile = mfile
        rescue ex
          mfile.close
          raise ex
        end
      end

      private def encode(buf : Bytes, state : State, id : UInt16, sp : SegmentPosition?) : Bytes
        buf[0] = state.value
        IO::ByteFormat::LittleEndian.encode(id, buf[1, 2])
        len = RECORD_SIZE
        if sp
          IO::ByteFormat::LittleEndian.encode(sp.segment, buf[3, 4])
          IO::ByteFormat::LittleEndian.encode(sp.position, buf[7, 4])
          len = PUBLISH_SENT_SIZE
        end
        buf[len - 1] = check_byte(buf[0, len - 1])
        buf[0, len]
      end

      private def check_byte(bytes : Bytes) : UInt8
        x = 0u8
        bytes.each { |b| x ^= b }
        0x80u8 | (x & 0x7Fu8)
      end

      # Sync the live ids before the rename so a crash leaves one complete log.
      private def compact : MFile
        live = HEADER_SIZE + @awaiting_pubrel.size * RECORD_SIZE + @publish_sent.size * PUBLISH_SENT_SIZE
        tmp_path = "#{@path}.tmp"
        FileSystem.mkdir_p(File.dirname(@path)) unless @mfile
        File.delete?(tmp_path)
        now = RoughTime.instant
        @capacity = MIN_CAPACITY
        if (old = @mfile) && (at = @compacted_at)
          @capacity = self.class.next_capacity(old.size - @compacted_size, now - at)
        end
        @compacted_at = now
        mfile = map(tmp_path, Math.max(@capacity, 2 * live + PUBLISH_SENT_SIZE))
        begin
          write_live(mfile)
          @compacted_size = mfile.size
          FileSystem.durable_rename(mfile, @path)
        rescue ex
          if mfile.path == @path
            # The rename succeeded. The old log no longer has a path.
            adopt(mfile)
          else
            mfile.close(truncate_to_size: false)
            File.delete?(tmp_path)
          end
          raise ex
        end
        adopt(mfile)
      end

      def self.next_capacity(appended : Int, elapsed : Time::Span) : Int32
        return MAX_CAPACITY if elapsed <= Time::Span.zero
        wanted = appended * (COMPACTION_INTERVAL / elapsed)
        return MAX_CAPACITY if wanted >= MAX_CAPACITY
        Math.pw2ceil(Math.max(wanted.to_i, MIN_CAPACITY))
      end

      private def adopt(mfile : MFile) : MFile
        @replicator.try &.replace_file(mfile)
        # The path now belongs to the new log.
        @mfile.try &.close(truncate_to_size: false)
        @mfile = mfile
      end

      private def write_live(mfile : MFile) : Nil
        buf = uninitialized UInt8[PUBLISH_SENT_SIZE]
        IO::ByteFormat::LittleEndian.encode(SCHEMA_VERSION, buf.to_slice[0, HEADER_SIZE])
        mfile.write buf.to_slice[0, HEADER_SIZE]
        @awaiting_pubrel.each { |id| mfile.write encode(buf.to_slice, State::PublishReceived, id, nil) }
        @publish_sent.each { |id, sp| mfile.write encode(buf.to_slice, State::PublishSent, id, sp) }
      end

      # Page-sized folios limit the cost of a small sync.
      private def map(path : String, capacity : Int) : MFile
        mfile = MFile.new(path, capacity)
        mfile.advise(MFile::Advice::Random)
        mfile
      end

      # A crash can leave zeroes up to the mapped capacity.
      private def load : Nil
        check_schema_version
        mfile = map(@path, MIN_CAPACITY)
        @mfile = mfile
        valid = scan(mfile.to_slice)
        if valid && mfile.to_slice[valid..].all?(&.zero?)
          mfile.resize(valid)
          @replicator.try &.replace_file(mfile)
        else
          # Remove the torn tail so a later append cannot expose stale records.
          compact
        end
      end

      # Check before mapping so an unknown version stays intact.
      private def check_schema_version : Nil
        version = File.open(@path) do |f|
          f.read_bytes(UInt32, IO::ByteFormat::LittleEndian) rescue 0u32
        end
        return if version.zero? || version == SCHEMA_VERSION
        raise Error.new("#{@path}: unknown schema version #{version}")
      rescue ex : IO::Error
        raise Error.new("#{@path}: #{ex.message}", cause: ex)
      end

      private def scan(bytes : Bytes) : Int32?
        return if bytes.size < HEADER_SIZE
        version = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[0, HEADER_SIZE])
        return unless version == SCHEMA_VERSION
        pos = HEADER_SIZE
        while pos < bytes.size
          state = State.from_value?(bytes[pos]) || break
          len = state.publish_sent? ? PUBLISH_SENT_SIZE : RECORD_SIZE
          break if pos + len > bytes.size
          break unless bytes[pos + len - 1] == check_byte(bytes[pos, len - 1])
          id = IO::ByteFormat::LittleEndian.decode(UInt16, bytes[pos + 1, 2])
          break if id.zero?
          case state
          in .publish_received? then @awaiting_pubrel << id
          in .pubrel_received?  then @awaiting_pubrel.delete(id)
          in .publish_sent?
            segment = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[pos + 3, 4])
            position = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[pos + 7, 4])
            @publish_sent[id] = SegmentPosition.new(segment, position, 0u32)
          in .pubcomp_received? then @publish_sent.delete(id)
          end
          pos += len
        end
        pos
      end
    end
  end
end
