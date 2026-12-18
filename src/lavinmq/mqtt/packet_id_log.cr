require "../filesystem"
require "../mfile"
require "../segment_position"
require "../persister"
require "../clustering/replicator"
require "../error"
require "../rough_time"

module LavinMQ
  module MQTT
    # A durable session logs outbound packet ids and inbound QoS 2 ids. Each
    # record names the packet that changed the state. Compaction rewrites
    # only the ids still in use.
    class PacketIdLog
      Log = LavinMQ::Log.for("packetidlog")

      # Not an IO::Error, so a disk failure is not mistaken for a socket one
      class Error < LavinMQ::Error; end

      SCHEMA_VERSION = 3u32
      HEADER_SIZE    =    4
      # Each record ends in a check byte, never zero, so a record torn at a
      # page boundary (its tail still the zeros of a sparse file) is not read
      # as a valid one with a truncated id
      RECORD_SIZE       =  4
      PUBLISH_SENT_SIZE = 12
      # Capacity of a new file, and the floor of a compacted one. A page
      # multiple, and room for a few thousand records between compactions.
      MIN_CAPACITY = 16 * 1024
      MAX_CAPACITY = 1024 * 1024
      # A compacted log is sized to fill in about this long at the rate the
      # old one filled, so the compactions' fsyncs scale with the rate summed
      # over all sessions, not with the number of sessions
      COMPACTION_INTERVAL = 60.seconds

      enum State : UInt8
        PublishPending = 1 # legacy, written before routing was durable
        PubrelReceived = 2
        # Written before the send: the subscriber may hold the id from here
        PublishSent     = 3
        PubcompReceived = 4
        PublishReceived = 5 # inbound, durable until PUBREL
        PublishSentQos1 = 6

        def valid_for?(version : UInt32) : Bool
          return version >= 3 if publish_sent_qos1?
          return version >= 2 if publish_received?
          true
        end

        def sent? : Bool
          publish_sent? || publish_sent_qos1?
        end
      end

      record Sent, sp : SegmentPosition, state : State

      getter awaiting_pubrel = Set(UInt16).new
      getter publish_sent = Hash(UInt16, Sent).new
      @lock = Mutex.new
      # Map on the first append so idle sessions need no file or mapping.
      @mfile : MFile? = nil
      @closed = false
      @capacity = MIN_CAPACITY
      @compacted_at : Time::Instant? = nil
      @compacted_size = 0i64

      # Without `read_file`, a file at `path` is not read, and the first append
      # replaces it with the empty live view
      def initialize(@path : String, @replicator : Clustering::Replicator?, @persister : Persister?, read_file = true)
        if read_file && File.exists?(@path)
          load
          # A duplicate PUBLISH can depend on any of the previous process's
          # destination files. A log with no live ids may have an unsynced release.
          @persister.try &.mark_recovered
          release_mapping
        end
      end

      def created? : Bool
        !@mfile.nil?
      end

      def publish_received(id : UInt16) : Nil
        append(State::PublishReceived, id) { @awaiting_pubrel << id }
      end

      def pubrel_received(id : UInt16) : Nil
        append(State::PubrelReceived, id) { @awaiting_pubrel.delete(id) }
      end

      def publish_sent(id : UInt16, sp : SegmentPosition, qos = 2u8) : Nil
        publish_sent(1) { {id, sp, qos} }
      end

      # A delivery batch is contiguous in the log. Replicate it as one
      # append and tell the persister only after the last record.
      def publish_sent(count : Int, & : Int32 -> {UInt16, SegmentPosition, UInt8}) : Nil
        append_bytes(count * PUBLISH_SENT_SIZE) do |file|
          buf = uninitialized UInt8[PUBLISH_SENT_SIZE]
          count.times do |i|
            id, sp, qos = yield i
            state = qos == 1u8 ? State::PublishSentQos1 : State::PublishSent
            file.write encode(buf.to_slice, state, id, sp)
            @publish_sent[id] = Sent.new(sp, state)
          end
        end
      end

      # The message store records the deletion. Recovery discards a QoS 1
      # id whose message is gone, so PUBACK needs no second disk record.
      def forget_qos1(id : UInt16) : Nil
        @lock.synchronize { @publish_sent.delete(id) }
      end

      def pubcomp_received(id : UInt16) : Nil
        append(State::PubcompReceived, id) { @publish_sent.delete(id) }
      end

      # Offline sessions keep their live ids and the logical file size. A
      # pending MFile#fsync can sync by path, and full sync reads by path too.
      def release_mapping : Nil
        @lock.synchronize { @mfile.try &.close }
      rescue ex : IO::Error | RuntimeError
        Log.warn(exception: ex) { "Could not release mapping for #{@path}" }
      end

      # Compaction runs inside append, under the lock, and never calls close,
      # so taking the lock here cannot deadlock. MFile#close truncates the
      # file to its logical size.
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

      # The live view changes under the lock, after the write, so memory and
      # disk cannot disagree and compaction never iterates a changing collection.
      private def append(state : State, id : UInt16, & : ->) : Nil
        append_bytes(RECORD_SIZE) do |file|
          buf = uninitialized UInt8[RECORD_SIZE]
          file.write encode(buf.to_slice, state, id, nil)
          yield
        end
      end

      private def append_bytes(size : Int, & : MFile ->) : Nil
        @lock.synchronize do
          raise IO::Error.new("closed") if @closed
          mfile = @mfile || compact
          mfile = reopen(mfile) if mfile.closed?
          mfile = compact if mfile.size + size > mfile.capacity
          offset = mfile.size
          yield mfile
          @replicator.try &.append(mfile.path, offset, size)
          @persister.try &.mark_dirty(mfile)
        end
      rescue ex : IO::Error | RuntimeError
        raise Error.new("#{@path}: #{ex.message}", cause: ex)
      end

      # MFile#close truncates to the logical end. Reopening must preserve that
      # offset and register the new mapping before replicating another append.
      private def reopen(previous : MFile) : MFile
        # A writable MFile would create a missing file and grow a short one.
        raise IO::Error.new("packet id log changed size while idle") if File.size(@path) != previous.size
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

      # Write the live ids to a temporary file and sync it before replacing
      # the log. A crash leaves either the old or the new file intact.
      # This also creates the first log and repairs a torn tail on recovery.
      # The fsyncs block the scheduler thread during compaction. Using the
      # persister here would require waiting for a confirm before the rename.
      private def compact : MFile
        live = HEADER_SIZE + @awaiting_pubrel.size * RECORD_SIZE + @publish_sent.size * PUBLISH_SENT_SIZE
        tmp_path = "#{@path}.tmp"
        # The session's directory is created when it first needs a file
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
            # Only the directory fsync failed: the old file is unlinked, so
            # appending to it would lose records on restart
            adopt(mfile)
          else
            mfile.close(truncate_to_size: false)
            File.delete?(tmp_path)
          end
          raise ex
        end
        adopt(mfile)
      end

      # Power of two, so a steady rate settles on one capacity
      def self.next_capacity(appended : Int, elapsed : Time::Span) : Int32
        return MAX_CAPACITY if elapsed <= Time::Span.zero
        wanted = appended * (COMPACTION_INTERVAL / elapsed)
        return MAX_CAPACITY if wanted >= MAX_CAPACITY
        Math.pw2ceil(Math.max(wanted.to_i, MIN_CAPACITY))
      end

      private def adopt(mfile : MFile) : MFile
        # Also registers it, and the follower appends after this content
        @replicator.try &.replace_file(mfile)
        # Not truncated: the path is the new file's now
        @mfile.try &.close(truncate_to_size: false)
        @mfile = mfile
      end

      private def write_live(mfile : MFile) : Nil
        buf = uninitialized UInt8[PUBLISH_SENT_SIZE]
        IO::ByteFormat::LittleEndian.encode(SCHEMA_VERSION, buf.to_slice[0, HEADER_SIZE])
        mfile.write buf.to_slice[0, HEADER_SIZE]
        @awaiting_pubrel.each { |id| mfile.write encode(buf.to_slice, State::PublishReceived, id, nil) }
        @publish_sent.each { |id, sent| mfile.write encode(buf.to_slice, sent.state, id, sent.sp) }
      end

      # Use page-sized folios so syncing a small append doesn't rewrite a
      # large folio. See MessageStore#open_ack_file.
      private def map(path : String, capacity : Int) : MFile
        mfile = MFile.new(path, capacity)
        mfile.advise(MFile::Advice::Random)
        mfile
      end

      # After a crash a mapped file can still contain zero padding.
      # Never compact past an ambiguous record and lose later live ids.
      private def load : Nil
        version = check_schema_version
        mfile = map(@path, MIN_CAPACITY)
        @mfile = mfile
        bytes = mfile.to_slice
        valid = scan(bytes)
        padding = valid && bytes[valid..].all?(&.zero?)
        unless padding || torn_tail?(bytes, valid)
          mfile.close # also undoes any extension made by map
          raise Error.new("#{@path}: corrupt packet id log at byte #{valid || 0}")
        end
        if version == SCHEMA_VERSION && valid && padding
          mfile.resize(valid)
          # Connected followers get the valid content only this way
          @replicator.try &.replace_file(mfile)
        else
          # Upgrade older logs before writing new record types. Also
          # repair an unusable header or a partially written tail.
          compact
        end
      end

      # A torn final record has a known type and no check byte. Its
      # missing suffix may read as zeros up to the file's mapped capacity.
      private def torn_tail?(bytes : Bytes, pos : Int32?) : Bool
        return bytes.size < HEADER_SIZE || bytes.all?(&.zero?) unless pos
        state = State.from_value?(bytes[pos]) || return false
        size = state.sent? ? PUBLISH_SENT_SIZE : RECORD_SIZE
        check = pos + size - 1
        check >= bytes.size || bytes[check..].all?(&.zero?)
      end

      # An unknown version may contain live ids. Fail the session before
      # mapping the file so a downgrade leaves the log untouched.
      private def check_schema_version : UInt32
        version = File.open(@path) do |f|
          f.read_bytes(UInt32, IO::ByteFormat::LittleEndian) rescue 0u32
        end
        return version if version <= SCHEMA_VERSION
        raise Error.new("#{@path}: unknown schema version #{version}")
      rescue ex : IO::Error
        raise Error.new("#{@path}: #{ex.message}", cause: ex)
      end

      # Returns the end of the last whole record, or nil for an unusable header
      private def scan(bytes : Bytes) : Int32?
        return if bytes.size < HEADER_SIZE
        version = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[0, HEADER_SIZE])
        # Zero: a file whose header never became durable
        return if version.zero?
        pos = HEADER_SIZE
        while pos < bytes.size
          state = State.from_value?(bytes[pos]) || break
          break unless state.valid_for?(version)
          len = state.sent? ? PUBLISH_SENT_SIZE : RECORD_SIZE
          break if pos + len > bytes.size
          break unless bytes[pos + len - 1] == check_byte(bytes[pos, len - 1])
          id = IO::ByteFormat::LittleEndian.decode(UInt16, bytes[pos + 1, 2])
          # Never written [MQTT-2.3.1-1]: a torn record with a zeroed id
          break if id.zero?
          case state
          # A legacy pending id could have reached disk ahead of its
          # destinations, even when the kernel boot id is unchanged.
          in .publish_pending?  then @awaiting_pubrel.delete(id)
          in .publish_received? then @awaiting_pubrel << id
          in .pubrel_received?  then @awaiting_pubrel.delete(id)
          in .publish_sent?, .publish_sent_qos1?
            segment = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[pos + 3, 4])
            position = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[pos + 7, 4])
            @publish_sent[id] = Sent.new(SegmentPosition.new(segment, position, 0u32), state)
          in .pubcomp_received? then @publish_sent.delete(id)
          end
          pos += len
        end
        pos
      end
    end
  end
end
