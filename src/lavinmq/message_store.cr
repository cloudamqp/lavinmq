require "./mfile"
require "./filesystem"
require "./segment_position"
require "./segment_checkpoint"
require "./rate_limiter"
require "log"
require "file_utils"
require "./clustering/replication/server"
require "./persister"
require "./bool_channel"
require "./rough_time"
require "./message_store/requeued_store"

module LavinMQ
  # Message store
  # This handles writing msgs to segments on disk
  # Keeping a list of deleted messages in memory and on disk
  # You can shift through the message store, but not requeue msgs
  # That has to be handled at another layer
  # Writes messages to segments on disk
  # Messages are refered to as SegmentPositions
  # Deleted messages are written to acks.#{segment}
  class MessageStore
    PURGE_YIELD_INTERVAL = 16_384
    Log                  = LavinMQ::Log.for "message_store"
    @segments = Hash(UInt32, MFile).new
    @deleted = Hash(UInt32, Array(UInt32)).new
    @segment_msg_count = Hash(UInt32, UInt32).new(0u32)
    # Segments written by an older version, whose messages have no CRC and
    # whose metadata is in a file of its own. Empty once they're deleted, as
    # nothing is written to them, see #roll_v4_write_segment.
    @v4_segments = Set(UInt32).new
    # The bytes of a segment that are checkpoints, see #msg_bytes
    @segment_checkpoint_bytes = Hash(UInt32, UInt32).new(0u32)
    # Finished segments that get a checkpoint once they're synced
    @awaiting_checkpoint = Deque(UInt32).new
    # Finished segments that had to be read, see #checkpoint_scanned_segments
    @scanned_segments = Array(UInt32).new
    # The size of the segment being written when it got its last checkpoint
    @wfile_checkpointed_at = 0i64
    @requeued : RequeuedStore = PublishOrderedRequeuedStore.new
    @closed = false
    # Set when data can't be read, at load or later. Nothing is read from or
    # written to the store after that, only acks: it has to be deleted.
    @failed = Atomic(Bool).new(false)
    # When the reader moved into @rfile, see #read_fast?
    @rfile_since : Time::Instant = RoughTime.instant
    # Set once a publish to this store is synced, see #readahead_for_writes
    @synced_writes = false
    getter closed
    getter bytesize = 0u64
    getter size = 0u32
    getter empty = BoolChannel.new(true)

    def initialize(@msg_dir : String, replicator : Clustering::Replication::Replicator?, durable : Bool = true,
                   metadata : ::Log::Metadata = ::Log::Metadata.empty, persister : Persister? = nil)
      @log = Logger.new(Log, metadata)
      @durable = durable
      # Non-durable queues unlink their files at creation, so they cannot be
      # replicated by reading from disk. Skip replication entirely for them.
      @replicator = durable ? replicator : nil
      @persister = durable ? persister : nil
      @acks = Hash(UInt32, MFile).new { |acks, seg| acks[seg] = open_ack_file(seg) }
      # Another instance can have emptied segments in the same directory,
      # e.g. the store of a deleted queue that is declared again
      @persister.try &.flush_unlinks(@msg_dir)
      close_on_error do
        load_segments_from_disk
        load_acks_from_disk
      end
      @wfile_id = @segments.last_key
      @wfile = @segments.last_value
      @rfile_id = @segments.first_key
      @rfile = @segments.first_value
      close_on_error do
        load_stats_from_segments unless failed?
        finish_load unless failed?
        readahead_for_writes(@wfile)
        @empty.set empty?
      end
    end

    private def finish_load : Nil
      prune_orphaned_acks
      roll_v4_write_segment
      delete_unused_segments
      checkpoint_scanned_segments
    end

    # Whether the messages in the segment end with a CRC
    private def crc?(seg : UInt32) : Bool
      !@v4_segments.includes?(seg)
    end

    # True if the store has data it can't read. Reads and writes raise.
    def failed? : Bool
      @failed.get(:relaxed)
    end

    # Data can't be loaded or read. The store stays open with its files as
    # they are, so that what is delivered can still be acked.
    private def mark_failed : Nil
      @failed.set(true, :relaxed)
    end

    # Nothing is read from a closed store, or one with data it can't read
    private def check_readable(mfile : MFile = @rfile) : Nil
      raise ClosedError.new if @closed
      raise UnreadableError.new(mfile) if failed?
    end

    # The error for a read that failed. The store is only failed if it was on
    # data that can't be decoded: another error can pass, or be fixed by the
    # recount of a restart, and mustn't need a delete of all the messages.
    private def read_failed(mfile : MFile, cause : Exception) : Error
      return Error.new(mfile, cause: cause) unless undecodable?(cause)
      mark_failed
      UnreadableError.new(mfile, cause: cause)
    end

    private def undecodable?(ex : Exception) : Bool
      case ex
      when NoMessage
        false
      when OverflowError, IndexError, ArgumentError, IO::EOFError, AMQ::Protocol::Error
        true
      else
        false
      end
    end

    # Unmaps the segments and ack files opened before a failure while
    # loading, the caller gets no store to close. Doesn't call #close, which
    # subclasses override to close what they set up after super.
    private def close_on_error(&)
      yield
    rescue ex
      close_store
      raise ex
    end

    def push(msg) : SegmentPosition
      raise ClosedError.new if @closed
      sp = write_to_disk(msg)
      was_empty = @size.zero?
      @bytesize += sp.bytesize
      @size += 1
      @empty.set false if was_empty
      sp
    end

    def requeue(sp : SegmentPosition)
      raise ClosedError.new if @closed
      was_empty = @size.zero?
      @requeued.insert(sp)
      @bytesize += sp.bytesize
      @size += 1
      @empty.set false if was_empty
    end

    def first? : Envelope?
      check_readable
      if sp = @requeued.first?
        seg = @segments[sp.segment]
        begin
          msg = BytesMessage.from_bytes(seg.to_slice + sp.position, crc?(sp.segment))
          return Envelope.new(sp, msg, redelivered: true, segment: seg)
        rescue ex
          raise read_failed(seg, ex)
        end
      end

      loop do
        seg = @rfile_id
        rfile = @rfile
        pos = rfile.pos.to_u32
        if pos == rfile.size # EOF?
          select_next_read_segment && next
          return if @size.zero?
          recount_from_segments
          return
        end
        next if skip_not_ready(rfile, seg, pos)
        msg = BytesMessage.from_bytes(rfile.to_slice + pos, crc?(seg))
        raise NoMessage.new("Message at segment #{seg} pos #{pos} has zero timestamp") if msg.timestamp.zero?
        sp = SegmentPosition.make(seg, pos, msg)
        return Envelope.new(sp, msg, redelivered: false, segment: rfile)
      rescue ex : IndexError
        # A message that runs past the end of its segment was half written,
        # the rest of the segment is skipped
        @log.warn(exception: ex) { "Msg file size does not match expected value, moving on to next segment" }
        select_next_read_segment && next
        return if @size.zero?
        raise read_failed(@rfile, ex)
      rescue ex
        @log.error(exception: ex) { "first? failed: #{state_snapshot}" }
        raise read_failed(@rfile, ex)
      end
    end

    # Skips what's at *pos* if it's a checkpoint or an acked message
    private def skip_not_ready(rfile : MFile, seg : UInt32, pos : UInt32) : Bool
      if SegmentCheckpoint.at?(rfile, pos)
        rfile.skip(SegmentCheckpoint::BYTESIZE)
      elsif deleted?(seg, pos)
        BytesMessage.skip(rfile, crc?(seg))
      else
        return false
      end
      true
    end

    # Shifts the next message, under `lock`, and yields it outside the lock with
    # its segment kept mapped until the block returns, even if the segment is
    # deleted or the store closed meanwhile. For deliveries, which can be
    # suspended in a socket write. Returns false if there was no message.
    def shift_with_lease?(lock : Mutex, consumer = nil, & : Envelope -> _) : Bool
      env = lock.synchronize { shift?(consumer).try &.lease } || return false
      begin
        yield env
      ensure
        env.release
      end
      true
    end

    # The envelope points into the segment, so it's only valid while the lock
    # guarding the store is held, see #shift_with_lease? for using it outside it
    def shift?(consumer = nil) : Envelope? # ameba:disable Metrics/CyclomaticComplexity
      check_readable
      if sp = @requeued.shift?
        begin
          segment = @segments[sp.segment]
          msg = BytesMessage.from_bytes(segment.to_slice + sp.position, crc?(sp.segment))
          @bytesize -= sp.bytesize
          @size -= 1
          @empty.set true if @size.zero?
          return Envelope.new(sp, msg, redelivered: true, segment: segment)
        rescue ex
          # sp has already been removed from @requeued; drop its accounting too
          # so @size/@bytesize don't leak when the segment is gone or the
          # payload can't be parsed. Without this, future shift? calls can hit
          # EOF with @size > 0 because the requeued entry can never be re-read.
          @bytesize -= sp.bytesize
          @size -= 1
          @empty.set true if @size.zero?
          raise read_failed(@segments[sp.segment]? || @rfile, ex)
        end
      end

      loop do
        rfile = @rfile
        seg = @rfile_id
        pos = rfile.pos.to_u32
        if pos == rfile.size # EOF?
          select_next_read_segment && next
          return if @size.zero?
          recount_from_segments
          return
        end
        next if skip_not_ready(rfile, seg, pos)
        msg = BytesMessage.from_bytes(rfile.to_slice + pos, crc?(seg))
        raise NoMessage.new("Message at segment #{seg} pos #{pos} has zero timestamp") if msg.timestamp.zero?
        sp = SegmentPosition.make(seg, pos, msg)
        rfile.seek(sp.bytesize, IO::Seek::Current)
        @bytesize -= sp.bytesize
        @size -= 1
        @empty.set true if @size.zero?
        return Envelope.new(sp, msg, redelivered: false, segment: rfile)
      rescue ex : IndexError
        # See #first?
        @log.warn(exception: ex) { "Msg file size does not match expected value, moving on to next segment" }
        select_next_read_segment && next
        return if @size.zero?
        raise read_failed(@rfile, ex)
      rescue ex
        @log.error(exception: ex) { "shift? failed: #{state_snapshot}" }
        raise read_failed(@rfile, ex)
      end
    end

    def [](sp : SegmentPosition) : BytesMessage
      raise ClosedError.new if @closed
      segment = @segments[sp.segment]
      begin
        BytesMessage.from_bytes(segment.to_slice + sp.position, crc?(sp.segment))
      rescue ex
        raise read_failed(segment, ex)
      end
    end

    # Like `#[]`, as an envelope, with the segment position made from the message
    def envelope(sp : SegmentPosition, redelivered = false) : Envelope
      raise ClosedError.new if @closed
      segment = @segments[sp.segment]
      begin
        msg = BytesMessage.from_bytes(segment.to_slice + sp.position, crc?(sp.segment))
        Envelope.new(SegmentPosition.make(sp.segment, sp.position, msg), msg, redelivered: redelivered, segment: segment)
      rescue ex
        raise read_failed(segment, ex)
      end
    end

    def delete(sp) : Nil
      raise ClosedError.new if @closed
      # A message routed outside the lock can have its segment purged meanwhile,
      # and @acks would otherwise create an ack file for the deleted segment
      segment = @segments[sp.segment]? || return
      afile = nil
      begin
        # The first ack of a segment opens its ack file, which can fail too
        afile = @acks[sp.segment]
        ack_offset = afile.size.to_i64
        afile.write_bytes sp.position
        ack_written = true
        @replicator.try &.append_value(afile.path, sp.position, ack_offset)

        # if all msgs in a segment are deleted then delete the segment
        return if sp.segment == @wfile_id # don't try to delete a segment we still write to
        ack_count = afile.size // sizeof(UInt32)
        msg_count = @segment_msg_count[sp.segment]
        if ack_count == msg_count
          @log.debug { "Deleting segment #{sp.segment} (delete sp): #{state_snapshot}" }
          select_next_read_segment if sp.segment == @rfile_id
          unlink_segment(sp.segment)
          forget_segment(sp.segment)
        end
      rescue ex
        raise PartialDeleteError.new(afile || segment, cause: ex) if ack_written
        raise Error.new(afile || segment, cause: ex)
      end
    end

    protected def delete_ready(env : Envelope) : Nil
      delete(env.segment_position)
    end

    # Deletes all "ready" messages (not unacked)
    def purge(max_count : Int = UInt32::MAX) : UInt32
      purge(max_count) { }
    end

    # Yields the position of each purged message
    def purge(max_count : Int = UInt32::MAX, & : SegmentPosition ->) : UInt32
      raise ClosedError.new if @closed
      count = 0u32
      while count < max_count && (env = shift?)
        sp = env.segment_position
        delete_ready(env)
        yield sp
        count += 1
        break if count >= max_count
        Fiber.yield if (count % PURGE_YIELD_INTERVAL).zero?
      end
      count
    end

    def purge_all
      purge_all { }
    end

    # Calls on_requeued with each requeued message: the only purged messages
    # that can have been delivered before
    def purge_all(&on_requeued : SegmentPosition ->)
      # Drain @requeued, acking each entry so it doesn't come back after a restart
      while sp = @requeued.shift?
        @size -= 1
        @bytesize -= sp.bytesize
        delete(sp) if @segments.has_key?(sp.segment)
        on_requeued.call(sp)
      end

      # Delete all segments except the current rfile and wfile
      @segments.reject! do |seg_id, file|
        next false if seg_id == @rfile_id || seg_id == @wfile_id

        # Only decrement @size for unread segments. Read segments don't
        # contribute to @size: their msgs are either acked, in-flight, or
        # were drained from @requeued above.
        if (msg_count = @segment_msg_count.delete(seg_id)) && seg_id > @rfile_id
          # msg_count is every msg ever written to the segment, acked ones
          # included, while @size only counts the ready ones. Never take off
          # more than @size holds: which msgs are ready is the subclass's to
          # decide, and a purge must not underflow the counter here, outside
          # the rescue below.
          acked = @acks[seg_id]?.try { |f| (f.size // sizeof(UInt32)).to_u32 } || 0u32
          ready = acked < msg_count ? msg_count - acked : 0u32
          @size -= Math.min(ready, @size)
        end
        meta_path = v4_meta_file(seg_id, file)
        forget_segment(seg_id)
        unlink_files(file, @acks.delete(seg_id), meta_path)
        true
      end

      # Purge @rfile and @wfile. Swallow any inconsistency between @size and the
      # on-disk segments — purge_all's postcondition is an empty store, so we
      # force the counters to zero below regardless of how the read stops. An
      # ack that can't be written is raised: the message would come back.
      loop do
        env = begin
          shift?
        rescue ex : IO::EOFError | Error
          @log.warn(exception: ex) { "purge_all: store state out of sync with segments, resetting counters" }
          nil
        end
        break unless env
        delete(env.segment_position)
      end

      # The msgs are gone, so their counts in the meta files are too
      delete_v4_meta_files

      @bytesize = 0_u64
      @size = 0_u32
      @empty.set true
    end

    private def delete_v4_meta_files : Nil
      @segments.each do |seg, file|
        meta = v4_meta_file(seg, file)
        next unless meta && File.exists?(meta)
        @replicator.try &.delete_file(meta)
        File.delete?(meta)
      end
    end

    def delete
      @closed = true
      @empty.close
      # Not left to the persister like an emptied segment: a queue's delete
      # is durable in the definitions before its store is deleted, so its
      # files have nothing left to recover. The messages moved out of them
      # are only in their destinations now, so those are synced soon.
      @persister.try &.drain_soon
      @segments.reject! { |seg, f| delete_file(f, v4_meta_file(seg, f)); true }
      @acks.reject! { |_, f| delete_file(f); true }
      FileUtils.rm_rf @msg_dir
    end

    # Messages moved out of a segment (dead-lettered, delayed, retried) can be
    # unsynced in their destinations, and the unlink must not become durable
    # first, so the persister unlinks the files, after its next sync. A
    # non-durable store has none, and no copy to wait for.
    private def unlink_segment(seg_id : UInt32) : Nil
      if segment = @segments.delete(seg_id)
        unlink_files(segment, @acks.delete(seg_id), v4_meta_file(seg_id, segment))
      elsif acks = @acks.delete(seg_id)
        delete_file(acks)
      end
    end

    # What is kept about a segment that is deleted
    private def forget_segment(seg : UInt32) : Nil
      @segment_msg_count.delete(seg)
      @deleted.delete(seg)
      @v4_segments.delete(seg)
      @segment_checkpoint_bytes.delete(seg)
    end

    private def unlink_files(segment : MFile, acks : MFile?, meta_path : String?) : Nil
      if persister = @persister
        persister.unlink_after_sync(segment, meta_path, acks)
      else
        # The segment first, see Persister#perform
        delete_file(segment, meta_path)
        acks.try { |file| delete_file(file) }
      end
    end

    # Segment files are the source of truth: count their msgs and replace the
    # metadata that was wrong, as a load does without it
    private def recount_from_segments : Nil
      @log.warn { "#{@size} msgs counted but none left to read, recounting from the segment files" }
      @segments.each do |seg, mfile|
        read_pos = mfile.pos
        count = @segment_msg_count[seg]
        count_messages(seg, mfile)
        raise Error.new(mfile) if failed? # a corrupt segment
        mfile.pos = read_pos
        checkpoint_miscounted(seg) if count != @segment_msg_count[seg]
      end
      readahead_for_writes(@wfile) # count_messages left it advised for random access
      # count_messages adds the msgs that aren't acked to the counters, as at
      # load, but all of them have been read
      @size = 0u32
      @bytesize = 0u64
      @empty.set true
      # Segments whose msgs turned out to all be acked
      delete_unused_segments
      checkpoint_scanned_segments
    end

    private def delete_file(file : MFile, meta_path : String? = nil)
      file.delete(raise_on_missing: false)
      if replicator = @replicator
        replicator.delete_file(meta_path) if meta_path
        replicator.delete_file(file.path)
      end
    ensure
      # Even if replicating the delete raised, see Persister#delete_file
      File.delete?(meta_path) if meta_path
      # A delivery may still be reading from the mapping, see Envelope#lease
      file.close
    end

    # Unmaps the pages of the segment being written, for when nothing will
    # read it soon. Writing keeps them mapped until the segment is full,
    # which for an idle queue can be never. They stay in the page cache, dirty
    # ones too, so a later read or msync still finds them.
    def release_idle_pages : Nil
      return if @closed || @wfile.closed?
      @wfile.dontneed
    end

    def empty?
      @size.zero?
    end

    def close : Nil
      return if @closed
      begin
        checkpoint_synced_segments
      ensure
        close_store
      end
    end

    # Marks the segments that are to get a checkpoint when the store closes, so
    # that the next sync covers them. What's written after it isn't synced, and
    # then the segment written to gets none.
    def prepare_close : Nil
      persister = @persister || return
      return if @closed || failed?
      @awaiting_checkpoint.each do |seg|
        @segments[seg]?.try { |mfile| persister.mark_dirty(mfile) unless synced?(mfile) }
      end
      persister.mark_dirty(@wfile) if wfile_needs_checkpoint? && !synced?(@wfile)
    end

    private def checkpoint_synced_segments : Nil
      return if failed? || !@durable
      @awaiting_checkpoint.each do |seg|
        mfile = @segments[seg]? || next
        append_checkpoint(seg, mfile) if synced?(mfile)
      end
      @awaiting_checkpoint.clear
      append_checkpoint(@wfile_id, @wfile) if wfile_needs_checkpoint? && synced?(@wfile)
    rescue ex : IO::Error | Clustering::Coordinator::StaleLeadership
      # The next start only has to read more, so the rest is still closed
      @log.error(exception: ex) { "Failed to write segment checkpoints" }
    end

    private def close_store : Nil
      return if @closed
      @closed = true
      @empty.close
      # A delivery may still be reading from a segment, e.g. a basic.get that
      # isn't waited for like consumers are, MFile#close only unmaps it once
      # the delivery releases it (see Envelope#lease)
      if replicator = @replicator
        @segments.each_value do |segment|
          replicator.register_file segment.path
          segment.close
        end
        @acks.each_value do |ackfile|
          replicator.register_file ackfile.path
          ackfile.close
        end
      else
        @segments.each_value &.close
        @acks.each_value &.close
      end
    end

    # Called without the queue's lock (HTTP API, stats), so @size and
    # @bytesize can change in between the reads
    def avg_bytesize : UInt32
      size = @size
      return 0u32 if size.zero?
      Math.min(@bytesize // size, UInt32::MAX).to_u32
    end

    private def state_snapshot : String
      String.build do |io|
        io << "store_closed=" << @closed
        io << " rfile_id=" << @rfile_id
        io << " rfile=" << @rfile.path << "(closed=" << @rfile.closed? << " pos=" << @rfile.pos << " size=" << @rfile.size << ")"
        io << " wfile_id=" << @wfile_id
        io << " segments=" << @segments.keys
        io << " size=" << @size
      end
    end

    private def select_next_read_segment : MFile?
      # Nothing follows the segment being written. A consumer that has caught
      # up with the publisher gets here on every take, so this must not scan
      # the segments or drop the pages the publisher is about to write
      return if @rfile_id == @wfile_id
      prev_id = @rfile_id
      # Expect @segments to be ordered
      if id = @segments.each_key.find { |sid| sid > @rfile_id }
        @rfile.dontneed unless @rfile.closed?
        rfile = @segments[id]
        # Not the segment being written, it's read as it's written and cached
        if id != @wfile_id && read_fast?(@rfile, @rfile_since)
          rfile.advise(MFile::Advice::Sequential)
        end
        @rfile_id = id
        @rfile = rfile
        @rfile_since = RoughTime.instant
        @log.debug { "select_next_read_segment: #{prev_id} -> #{id}, segments=#{@segments.keys}" }
        rfile
      else
        @log.debug { "select_next_read_segment: no segment > #{prev_id}, segments=#{@segments.keys}, rfile_closed=#{@rfile.closed?}" }
        nil
      end
    end

    private def write_to_disk(msg) : SegmentPosition
      msg = msg.with_crc if msg.is_a?(BytesMessage) # it can be from a v4 segment
      # Its publishers are refused before this, see Queue#publish_internal
      raise UnreadableError.new(@wfile) if failed?
      write_pending_checkpoints unless @awaiting_checkpoint.empty?
      wfile = @wfile
      if wfile.capacity < wfile.size + msg.bytesize + SegmentCheckpoint::BYTESIZE
        wfile = open_new_segment(msg.bytesize)
      end
      wfile_id = @wfile_id
      sp = SegmentPosition.make(wfile_id, wfile.size.to_u32, msg)
      write_message(wfile, msg)
      @replicator.try &.append(wfile.path, sp.position, wfile.size - sp.position)
      # After the replication dispatch, so the fsync request the persister
      # sends followers comes after this append in the stream
      if (msg.needs_sync? || msg.moved?) && (persister = @persister)
        persister.mark_dirty(wfile)
      end
      random_access_for_sync(wfile) if !@synced_writes && synced?(msg)
      @segment_msg_count[wfile_id] += 1
      sp
    end

    # A message whose body can't be read is removed, so that half of it isn't
    # left for the next one to be written after
    private def write_message(wfile : MFile, msg) : Nil
      pos = wfile.size
      wfile.write_bytes msg
    rescue ex
      wfile.erase(pos) if pos && !wfile.closed?
      raise ex
    end

    private def synced?(msg) : Bool
      (msg.needs_sync? || msg.synced_by_commit?) && @durable && Config.instance.sync?
    end

    # The segment being written is mapped with readahead, which caches it in
    # large folios and halves the CPU time of writing it. But an msync writes
    # whole folios, so a confirm would write up to 128 KiB for a small
    # message. Once a publish to the store is synced, its write segments are
    # mapped without readahead and a sync only writes the pages that changed.
    private def readahead_for_writes(wfile : MFile) : Nil
      wfile.advise(MFile::Advice::Normal) unless @synced_writes
    end

    private def random_access_for_sync(wfile : MFile) : Nil
      @synced_writes = true
      wfile.advise(MFile::Advice::Random)
    end

    # Segments are mapped without readahead. Readahead on a page fault caches
    # up to the readahead window (4 MiB on btrfs, 128 KiB on ext4/XFS) around
    # it: for a slow reader the part it hasn't reached yet, kept for as long
    # as the queue is read, which with many queues adds up to gigabytes.
    # Fast readers get readahead back, see #read_fast?, and so does loading
    # at startup, see #load_stats_from_segments. The segment being written
    # is the exception, see #readahead_for_writes.
    private def open_segment(path : String, capacity : Int? = nil) : MFile
      mfile = MFile.new(path, capacity)
      mfile.advise(MFile::Advice::Random)
      mfile
    end

    # The last segment isn't full, so it's mapped with room to write to. Unless
    # it ends with a checkpoint it's read through to count its messages
    # (see #load_stats_from_segments): fetch it in one readahead instead of
    # a page fault at a time. A segment a crash left at its capacity is
    # sparse past its data, so the readahead is bounded by what's allocated.
    # Only on Linux: APFS allocates a segment's whole capacity on its first
    # msync, so there the bound doesn't hold, and the readahead made stops
    # and starts after a crash slower on macOS.
    private def open_last_segment(path : String) : MFile
      # Also with room for a checkpoint if it's larger than that
      capacity = Math.max(Config.instance.segment_size.to_i64, File.size(path) + SegmentCheckpoint::BYTESIZE)
      mfile = open_segment(path, capacity)
      {% if flag?(:linux) %}
        length = Math.min(mfile.size, mfile.allocated_size)
        unless length.zero? || SegmentCheckpoint.last?(mfile)
          mfile.advise(MFile::Advice::WillNeed, length: length)
        end
      {% end %}
      mfile
    end

    # A reader that got through its previous segment at least this fast gets
    # readahead for its next one. A slower reader isn't waiting on the disk,
    # so readahead wouldn't speed it up. Reading a segment a page per fault,
    # without readahead, is faster than this even on slow disks, so a reader
    # that is held back by the disk still gets it.
    READAHEAD_MIN_BYTES_PER_SECOND = 1024 * 1024

    private def read_fast?(segment : MFile, since : Time::Instant) : Bool
      segment.size >= READAHEAD_MIN_BYTES_PER_SECOND * (RoughTime.instant - since).total_seconds
    end

    # Called for a segment that was just written to, for the last time
    private def unmap_finished_segment(seg : UInt32, mfile : MFile) : Nil
      mfile.dontneed unless mfile == @rfile
    end

    private def open_new_segment(next_msg_size = 0) : MFile
      finished_id, finished = @wfile_id, @wfile
      needs_checkpoint = @durable && wfile_needs_checkpoint?
      if needs_checkpoint
        finished.truncate(Math.min(finished.capacity, finished.size + SegmentCheckpoint::BYTESIZE))
      elsif crc?(finished_id)
        finished.truncate(finished.size)
      else
        write_metadata_file(finished_id, finished)
        @persister.try &.mark_dirty(meta_file_name(finished))
        finished.truncate(finished.size)
      end
      finished.advise(MFile::Advice::Random) unless @synced_writes
      unmap_finished_segment(finished_id, finished)
      next_id = finished_id + 1
      # Room for the message and a checkpoint before and after it
      capacity = Math.max(Config.instance.segment_size, 4 + next_msg_size + 2 * SegmentCheckpoint::BYTESIZE)
      wfile = create_segment(next_id, capacity)
      readahead_for_writes(wfile)
      @awaiting_checkpoint << finished_id if needs_checkpoint
      @wfile_checkpointed_at = 0i64
      @wfile_id = next_id
      @wfile = @segments[next_id] = wfile
      delete_unused_segments
      sync_finished_segments
      write_pending_checkpoints
      wfile
    end

    private def sync_finished_segments : Nil
      persister = @persister || return
      @awaiting_checkpoint.each do |seg|
        next if seg == @wfile_id - 1 && defer_sync?(seg)
        mfile = @segments[seg]? || next
        persister.sync_soon(mfile) unless synced?(mfile)
      end
    end

    # A consumer that keeps up soon empties the segment, which deletes it, and
    # syncing pages that are mapped for reading interrupts every CPU. If the
    # segment is still there at the next rollover it's synced then.
    private def defer_sync?(seg : UInt32) : Bool
      seg == @rfile_id
    end

    # Whether everything in the segment is durable, here and on the in-sync
    # followers
    private def synced?(mfile : MFile) : Bool
      !Config.instance.sync? || mfile.synced_size >= mfile.size
    end

    # Not if it has no messages, or none after its last checkpoint
    private def wfile_needs_checkpoint? : Bool
      @wfile.size > 4 && @wfile.size != @wfile_checkpointed_at && crc?(@wfile_id)
    end

    # Finished segments are synced in the background, and then get their
    # checkpoint with the next write to the store or when it's closed
    private def write_pending_checkpoints : Nil
      while seg = @awaiting_checkpoint.first?
        if mfile = @segments[seg]?
          return unless synced?(mfile)
          append_checkpoint(seg, mfile)
          unmap_finished_segment(seg, mfile)
        end
        @awaiting_checkpoint.shift
      end
    end

    # What's in the segment must be synced before this, see SegmentCheckpoint
    private def append_checkpoint(seg : UInt32, mfile : MFile) : Nil
      pos = mfile.size
      return if mfile.capacity < pos + SegmentCheckpoint::BYTESIZE
      mfile.write_bytes checkpoint(seg)
      @segment_checkpoint_bytes[seg] += SegmentCheckpoint::BYTESIZE.to_u32
      @wfile_checkpointed_at = mfile.size if seg == @wfile_id
      @replicator.try &.append(mfile.path, pos, SegmentCheckpoint::BYTESIZE)
    end

    private def checkpoint(seg : UInt32) : SegmentCheckpoint
      SegmentCheckpoint.new(@segment_msg_count[seg], msg_bytes(seg))
    end

    # The bytes of the messages in the segment, acked ones included
    private def msg_bytes(seg : UInt32) : UInt32
      (@segments[seg].size - 4 - @segment_checkpoint_bytes[seg]).to_u32
    end

    # Its last checkpoint is wrong, so it needs another one. One that's still
    # to get its first gets that once it's synced.
    private def checkpoint_miscounted(seg : UInt32) : Nil
      if seg == @wfile_id
        @wfile_checkpointed_at = 0i64
      elsif crc?(seg) && !@awaiting_checkpoint.includes?(seg)
        @scanned_segments << seg
      end
    end

    # Finished segments that had to be read are given a checkpoint, so they
    # don't have to be read again. They're mapped read only and without room
    # for one, so they're mapped again. One that no message was left in is only
    # truncated.
    private def checkpoint_scanned_segments : Nil
      return unless @durable
      while seg = @scanned_segments.shift?
        scanned = @segments[seg]? || next
        next if scanned.capacity == 4
        size = scanned.size
        capacity = size == 4 ? size : size + SegmentCheckpoint::BYTESIZE
        mfile = open_segment(scanned.path, capacity)
        mfile.resize(size)
        mfile.truncate(capacity) # what the scan dropped
        mfile.pos = scanned.pos
        @segments[seg] = mfile
        @rfile = mfile if seg == @rfile_id
        scanned.close(truncate_to_size: false)
        @replicator.try &.register_file(mfile)
        mfile.fsync if Config.instance.sync?
        append_checkpoint(seg, mfile)
        unmap_finished_segment(seg, mfile)
      end
    end

    # Messages are only written in the current format, so a v4 segment that
    # isn't full gets no more of them
    private def roll_v4_write_segment : Nil
      return if crc?(@wfile_id)
      if @wfile.size == 4 # no messages, only the version tells the formats apart
        @wfile.write_at(0, SchemaVersion::VERSIONS[:message])
        @v4_segments.delete(@wfile_id)
        @replicator.try &.replace_file(@wfile)
      else
        open_new_segment
      end
    end

    # A new segment holding only the schema version
    private def create_segment(seg : UInt32, capacity = Config.instance.segment_size) : MFile
      path = segment_path(seg)
      mfile = open_segment(path, capacity)
      version = SchemaVersion::VERSIONS[:message]
      mfile.write_bytes version
      mfile.pos = 4
      @replicator.try &.register_file mfile
      @replicator.try &.append_value path, version, 0i64
      mfile.delete unless @durable # mark as deleted if non-durable
      mfile
    end

    private def segment_path(seg : UInt32) : String
      File.join(@msg_dir, "msgs.#{seg.to_s.rjust(10, '0')}")
    end

    private def write_metadata_file(seg : UInt32, wfile : MFile)
      metafile = meta_file_name(wfile)
      @log.debug { "Write message segment meta file #{metafile}" }
      File.open(metafile, "w") do |f|
        f.buffer_size = 4096
        write_metadata(f, seg)
        @replicator.try &.register_file(f)
      end
      @replicator.try &.replace_file metafile
    end

    private def write_metadata(io, seg)
      io.write_bytes @segment_msg_count[seg]
    end

    private def open_ack_file(id) : MFile
      path = File.join(@msg_dir, "acks.#{id.to_s.rjust(10, '0')}")
      capacity = Config.instance.segment_size // BytesMessage::MIN_BYTESIZE * 4 + 4
      mfile = MFile.new(path, capacity, writeonly: true)
      # Page sized folios, so a sync doesn't rewrite up to 128 KiB of acks
      # for each 4 byte append (see #open_segment). A page fault
      # still covers 1024 acks, so it's cheap enough to always do.
      mfile.advise(MFile::Advice::Random)
      mfile.delete unless @durable # mark as deleted if non-durable
      @replicator.try &.register_file mfile
      mfile
    end

    private def load_acks_from_disk : Nil
      count = 0u32
      Dir.each_child(@msg_dir) do |f|
        if f.starts_with?("tmp.acks.")
          stale = File.join(@msg_dir, f)
          @log.debug { "Deleting stale ack rewrite tempfile: #{stale}" }
          File.delete?(stale)
          next
        end
        next unless f.starts_with?("acks.")
        seg = f[5, 10].to_u32
        path = File.join(@msg_dir, f)

        # The ack file is orphaned if there is no corresponding msg file
        msgs_path = segment_path(seg)
        unless File.exists?(msgs_path)
          @log.warn { "Deleting orphaned ack file: #{path}" }
          File.delete(path)
          @replicator.try &.delete_file(path)
          next
        end

        # We must replicate the files even if the store is closed
        if @closed
          @replicator.try &.register_file path
        else
          acked = Array(UInt32).new
          File.open(path, "a+") do |file|
            loop do
              pos = UInt32.from_io(file, IO::ByteFormat::SystemEndian)
              if pos.zero? # pos 0 doesn't exists (first valid is 4), must be a sparse file
                file.truncate(file.pos - 4)
                break
              end
              acked << pos
            rescue IO::EOFError
              break
            end
            @replicator.try &.register_file(file)
          end
          @acks[seg] = open_ack_file(seg)
          @deleted[seg] = acked.sort! unless acked.empty?
        end
        count += 1
        Fiber.yield
      end
      @log.debug { "Loaded #{count} ack files" }
    rescue File::NotFoundError
      # msg_dir does not exist, nothing to load
    end

    # A crash can leave a 0-byte segment, which can't be mapped without a capacity
    private def open_segment_at_load(path : String, last : Bool) : MFile
      last || File.size(path).zero? ? open_last_segment(path) : open_segment(path)
    end

    private def delete_empty_segment(seg : UInt32, file : MFile) : Nil
      delete_file(file, meta_file_name(file)) # its version is lost, it can be a v4 segment
    end

    private def load_segments_from_disk : Nil
      ids = Array(UInt32).new
      Dir.each_child(@msg_dir) do |f|
        if f.starts_with?("msgs.") && f.size == 15
          ids << f[5, 10].to_u32
        end
      end
      ids.sort!
      if ids.empty?
        @segments[1_u32] = create_segment(1_u32)
        return
      end
      last_idx = ids.size - 1
      ids.each_with_index do |seg, idx|
        path = segment_path(seg)
        file = open_segment_at_load(path, idx == last_idx)
        @replicator.try &.register_file file
        file.delete unless @durable # mark files for non-durable queues for deletion

        begin
          version = SchemaVersion.verify(file, :message)
          @v4_segments << seg if version == SchemaVersion::MESSAGE_V4
        rescue IO::EOFError
          # delete empty file, it will be recreated if it's needed
          @log.warn { "Empty file at #{path}, deleting it" }
          delete_empty_segment(seg, file)
          # One segment must exist, and the last one takes the writes
          if idx == 0 || idx == last_idx
            seg = recreated_segment_id(seg)
            file = create_segment(seg)
          else
            @segments.delete seg
            next
          end
        rescue ex
          @log.error { "Could not initialize segment #{seg}: #{ex.message}" }
          @segments[seg] = file
          mark_failed
        end
        file.pos = 4
        @segments[seg] = file
        Fiber.yield
      end
    end

    # No gap in the ids, a stream finds a segment's first offset from the one before it
    private def recreated_segment_id(seg : UInt32) : UInt32
      @segments.last_key?.try(&.succ) || seg
    end

    # Populate bytesize, size and segment_msg_count
    private def load_stats_from_segments : Nil
      counter = 0
      is_long_queue = @segments.size > 255
      if is_long_queue
        @log.info { "Loading #{@segments.size} segments" }
      else
        @log.debug { "Loading #{@segments.size} segments" }
      end
      log_limiter = RateLimiter.new(2.seconds)
      @segments.each do |seg, mfile|
        load_segment_stats(seg, mfile)
        break if failed? # a corrupt segment

        counter &+= 1
        if is_long_queue
          log_limiter.do { @log.info { "Loaded #{counter}/#{@segments.size} segments, #{@size} messages" } }
        else
          @log.debug { "Loaded #{counter}/#{@segments.size} segments, #{@size} messages" } if counter % 128 == 0
        end
      end
      @log.info { "Loaded #{counter} segments, #{@size} messages" }
    end

    private def load_segment_stats(seg : UInt32, mfile : MFile) : Nil
      if crc?(seg)
        if checkpoint = SegmentCheckpoint.last?(mfile)
          return with_readahead_for_acked(seg, mfile) { read_checkpoint(seg, mfile, checkpoint) }
        end
      elsif File.exists?(meta_file_name(mfile))
        return with_readahead_for_acked(seg, mfile) { read_metadata_file(seg, mfile) }
      end
      count_messages_at_load(seg, mfile)
    rescue MetadataError
      count_messages_at_load(seg, mfile)
    end

    private def count_messages_at_load(seg : UInt32, mfile : MFile) : Nil
      count_messages(seg, mfile)
      @scanned_segments << seg if crc?(seg) && seg != @wfile_id
    end

    # Skipping the acked messages reads the segment in order. Without readahead
    # (see #open_segment) that would fault it in a page at a time.
    private def with_readahead_for_acked(seg : UInt32, mfile : MFile, &) : Nil
      if @deleted.has_key?(seg)
        with_advice(mfile, MFile::Advice::Sequential) { yield }
      else
        yield
      end
    end

    # Reads a segment through to count its messages, with readahead. The
    # last segment was fetched when it was opened (see #open_last_segment),
    # but only as far as it's allocated, which on a compressing filesystem is
    # less than its data, so it's read ahead here too.
    private def count_messages(seg, mfile)
      with_advice(mfile, MFile::Advice::Sequential) { produce_metadata(seg, mfile) }
      return if failed? # a corrupt segment
      write_metadata_file(seg, mfile) unless crc?(seg) || seg == @segments.last_key
    end

    # Advises *mfile* for the block, then back to random access (see
    # #open_segment), also when the block raises. A segment a corrupt record
    # closed is unmapped, so it's left alone.
    private def with_advice(mfile : MFile, advice : MFile::Advice, &)
      mfile.advise(advice)
      yield
    ensure
      mfile.advise(MFile::Advice::Random) unless mfile.closed?
    end

    # Overridden by specs to see how a segment is advised and cached as its
    # load starts (AdviceOnLoadStore in spec/message_store_spec.cr)
    private def read_checkpoint(seg, mfile, checkpoint : SegmentCheckpoint)
      read_checkpoint_fields(checkpoint, seg)
      @segment_checkpoint_bytes[seg] = (mfile.size - 4 - checkpoint.msg_bytes).to_u32
      add_stats(seg, mfile, checkpoint.count, "Checkpoint of #{mfile.path}")
      @wfile_checkpointed_at = mfile.size if seg == @wfile_id
      checkpoint_miscounted(seg) if checkpoint_outdated?(seg, checkpoint)
    end

    private def read_checkpoint_fields(checkpoint : SegmentCheckpoint, seg : UInt32)
      # Used in subclasses of MessageStore to read additional metadata fields
    end

    # Overridden by streams, whose offsets can change
    private def checkpoint_outdated?(seg : UInt32, checkpoint : SegmentCheckpoint) : Bool
      false
    end

    # Overridden by specs, like #read_checkpoint
    private def read_metadata_file(seg, mfile)
      metafile = meta_file_name(mfile)
      count = File.open(metafile) do |file|
        msg_count = file.read_bytes(UInt32)
        @replicator.try &.register_file(file)
        read_extra_metadata_fields(file, seg)
        msg_count
      end
      add_stats(seg, mfile, count, "Metadata file #{metafile}")
    rescue ex : File::NotFoundError | MetadataError
      raise ex
    rescue ex
      @log.error(exception: ex) { "Metadata file #{metafile} is incorrect" }
      raise MetadataError.new("Metadata file #{metafile} is incorrect", cause: ex)
    end

    # Adds the messages that aren't acked of a segment with *count* messages
    private def add_stats(seg : UInt32, mfile : MFile, count : UInt32, source : String) : Nil
      @segment_msg_count[seg] = count
      bytesize = msg_bytes(seg).to_i64
      @deleted[seg]?.try &.each do |pos|
        mfile.pos = pos
        bs = BytesMessage.skip(mfile, crc?(seg))
        # don't allow underflow
        bytesize = bs < bytesize ? bytesize - bs : 0i64
        count -= 1 if count > 0
      end
      # Every msg is at least MIN_BYTESIZE, so the msgs left in the segment have
      # to fit in the bytes the acked msgs don't take up. If they don't, the
      # metadata counts msgs that the segment doesn't hold.
      if count.to_u64 * BytesMessage::MIN_BYTESIZE > bytesize
        raise MetadataError.new("#{source} counts #{count} msgs left in #{bytesize} bytes")
      end
      mfile.pos = 4
      mfile.dontneed
      @bytesize += bytesize
      @size += count
      @log.debug { "Reading count from #{source}: #{count}" }
    rescue ex : MetadataError
      @log.error { ex.message }
      raise ex
    rescue ex
      @log.error(exception: ex) { "#{source} is incorrect" }
      raise MetadataError.new("#{source} is incorrect", cause: ex)
    end

    private def read_extra_metadata_fields(file : File, seg : UInt32)
      # Used in subclasses of MessageStore to read additional metadata fields
    end

    # Removes ack positions referencing data past the reconstructed segment size.
    # Such orphaned acks can survive an unclean shutdown when kernel page-cache
    # flushes the acks file but not the corresponding msgs file, and would
    # otherwise cause shift? to skip over brand-new messages as if acked.
    private def prune_orphaned_acks : Nil
      # Snapshot keys — prune_orphaned_acks_for_segment mutates @deleted.
      @deleted.keys.each do |seg|
        next unless positions = @deleted[seg]?
        next unless mfile = @segments[seg]?
        prune_orphaned_acks_for_segment(seg, mfile, positions)
      end
    end

    private def prune_orphaned_acks_for_segment(seg : UInt32, mfile : MFile, positions : Array(UInt32)) : Nil
      data_end = mfile.size.to_u32
      valid = positions.select { |p| p < data_end }
      orphan_count = positions.size - valid.size
      return if orphan_count.zero?

      @log.warn do
        "Msgs/acks files for segment #{seg} are out of sync (possibly because of " \
        "an unclean shutdown). Removing #{orphan_count} orphaned ack position(s)."
      end

      if valid.empty?
        @deleted.delete(seg)
      else
        @deleted[seg] = valid
      end

      rewrite_ack_file(seg, valid)
    end

    private def rewrite_ack_file(seg : UInt32, positions : Array(UInt32)) : Nil
      return unless @durable

      basename = "acks.#{seg.to_s.rjust(10, '0')}"
      final_path = File.join(@msg_dir, basename)
      tmp_path = File.join(@msg_dir, "tmp.#{basename}")

      File.open(tmp_path, "w") do |f|
        positions.each { |p| f.write_bytes(p, IO::ByteFormat::SystemEndian) }
      end

      # Unmap the old file before renaming so mmap stops pinning the old inode.
      if old = @acks.delete(seg)
        old.close(truncate_to_size: false)
      end

      FileSystem.durable_rename(tmp_path, final_path)

      # Ship the rewritten (short) file to followers before reopening, so
      # ReplaceAction captures the post-rename file size rather than the
      # capacity-sized file produced by open_ack_file's ftruncate.
      @replicator.try &.replace_file(final_path)
      @acks[seg] = open_ack_file(seg)
    end

    # Overridden by specs, like #read_metadata_file
    private def produce_metadata(seg, mfile)
      count = 0u32
      checkpoint_bytes = 0u32
      crc = crc?(seg)
      mfile.pos = 4
      loop do
        pos = mfile.pos
        ts = IO::ByteFormat::SystemEndian.decode(Int64, mfile.to_slice(pos, 8))
        break end_of_messages(seg, mfile, pos) if ts.zero?
        if ts == SegmentCheckpoint::MARKER
          if unfinished_checkpoint?(mfile, pos)
            drop_unfinished_checkpoint(seg, mfile, pos)
            break
          end
          checkpoint_bytes += mfile.skip(SegmentCheckpoint::BYTESIZE)
          next
        end
        bytesize = BytesMessage.skip(mfile, crc)
        if crc && !MessageCRC.valid?(mfile.to_slice(pos, bytesize))
          drop_corrupt_messages(seg, mfile, pos)
          break
        end
        count += 1
        next if deleted?(seg, pos)
        @bytesize += bytesize
        @size += 1
      rescue IO::EOFError
        # EOF at a record boundary is the normal end of an intact segment;
        # anything before it is an incomplete record to drop.
        if pos && pos < mfile.size
          drop_incomplete_message(seg, mfile, pos)
          @replicator.try &.replace_file(mfile) # followers append at their own end
        end
        break
      rescue ex : OverflowError | AMQ::Protocol::Error::FrameDecode
        @log.error { "Could not initialize segment: Failed to read segment #{seg} at pos #{mfile.pos}. #{ex}" }
        mark_failed
        return count
      end
      mfile.pos = 4
      mfile.dontneed
      Fiber.yield
      @segment_msg_count[seg] = count
      @segment_checkpoint_bytes[seg] = checkpoint_bytes
      @log.debug { "Manually counted #{count} msgs from #{mfile.path}" }
    end

    # A zero timestamp at *pos* ends the messages of a segment: either the rest
    # of the file is zero, or a crash cut off the message that was being
    # written there, as its timestamp is written last (see Message#to_io).
    private def end_of_messages(seg : UInt32, mfile : MFile, pos : Int64) : Nil
      if unfinished_message?(mfile, pos)
        drop_incomplete_message(seg, mfile, pos)
      else
        mfile.resize(pos)
      end
    end

    # A message that isn't as it was written ends the messages of its segment:
    # its length can't be trusted, so what follows it can't be found.
    private def drop_corrupt_messages(seg : UInt32, mfile : MFile, pos : Int64) : Nil
      last = mfile.to_slice(pos, mfile.size - pos).rindex { |byte| !byte.zero? } || -1
      @log.error { "CRC mismatch in segment #{seg} at pos #{pos}, dropping the last #{last + 1} bytes of its messages" }
      cut_segment(seg, mfile, pos)
      @replicator.try &.replace_file(mfile) # followers append at their own end
    end

    private def drop_incomplete_message(seg : UInt32, mfile : MFile, pos : Int64) : Nil
      @log.warn { "Dropping incomplete trailing message in segment #{seg} at pos #{pos}" }
      cut_segment(seg, mfile, pos)
    end

    # A crash can leave half a checkpoint last in a segment. One that's damaged
    # but has something after it is skipped, as the messages have their own CRCs.
    private def unfinished_checkpoint?(mfile : MFile, pos : Int64) : Bool
      rest = mfile.to_slice(pos, mfile.size - pos)
      return false if SegmentCheckpoint.from_bytes?(rest)
      rest.size < SegmentCheckpoint::BYTESIZE || rest[SegmentCheckpoint::BYTESIZE..].all?(&.zero?)
    end

    private def drop_unfinished_checkpoint(seg : UInt32, mfile : MFile, pos : Int64) : Nil
      @log.warn { "Dropping incomplete checkpoint in segment #{seg} at pos #{pos}" }
      cut_segment(seg, mfile, pos)
      @replicator.try &.replace_file(mfile) # followers append at their own end
    end

    # In the segment that's written to, what's left of the message is zeroed.
    # Else a shorter message written over it would leave its tail in the
    # file, to be loaded as a message after the next crash. The other
    # segments are mapped read only, and nothing more is written to them.
    private def cut_segment(seg : UInt32, mfile : MFile, pos : Int64) : Nil
      seg == @segments.last_key ? mfile.erase(pos) : mfile.resize(pos)
    end

    # The first byte that isn't zero in a message without a timestamp is in
    # the length of its exchange name or routing key, in its property flags
    # or in its body size. They're written in that order and before anything
    # else, so they tell if a message was being written. Without any of them
    # the message is all zero and nothing needs to be zeroed.
    private def unfinished_message?(mfile : MFile, pos : Int64) : Bool
      length = Math.min(BytesMessage::MIN_BYTESIZE.to_i64, mfile.size - pos)
      mfile.to_slice(pos, length).any? { |byte| !byte.zero? }
    end

    private def delete_unused_segments : Nil
      return if failed? # its segments aren't counted
      current_seg = @segments.last_key
      @segments.reject! do |seg, mfile|
        next if seg == current_seg # don't the delete the segment still being written to

        if (acks = @acks[seg]?) && @segment_msg_count[seg] <= (acks.size // sizeof(UInt32))
          @log.debug { "Deleting unused segment #{seg}: #{state_snapshot}" }
          select_next_read_segment if seg == @rfile_id
          meta_path = v4_meta_file(seg, mfile)
          forget_segment(seg)
          unlink_files(mfile, @acks.delete(seg), meta_path)
          true
        else
          false
        end
      end
    end

    private def deleted?(seg, pos) : Bool
      if del = @deleted[seg]?
        del.bsearch { |dpos| dpos >= pos } == pos
      else
        false
      end
    end

    # The metadata of a v5 segment is in the segment, see SegmentCheckpoint
    private def v4_meta_file(seg : UInt32, mfile : MFile) : String?
      meta_file_name(mfile) unless crc?(seg)
    end

    private def meta_file_name(mfile : MFile) : String
      meta_file_name(mfile.path)
    end

    private def meta_file_name(path : String) : String
      # We assume the path ends with "msgs.<10 chars>"
      raw = path.to_slice

      # This is basically the same as using sub("msgs.", "meta.") but with #sub
      # the first occurrence of "msgs." would be replaced, not the last one.
      # This also requires only one allocation.
      String.build(path.size) do |io|
        io.write raw[0, raw.size - 15]
        io.write "meta.".to_slice
        io.write raw[-10..]
      end
    end

    class ClosedError < ::Channel::ClosedError; end

    class MetadataError < Exception; end

    # Counted but not there: the counters are ahead of the segments
    class NoMessage < IndexError; end

    class Error < Exception
      def initialize(mfile : MFile, cause = nil)
        super("path=#{mfile.path} pos=#{mfile.pos} size=#{mfile.size}", cause: cause)
      end
    end

    # The store already wrote the ack. A retry would count the deletion twice.
    class PartialDeleteError < Error; end

    # From a store with data it can't read, which stays failed until it's deleted
    class UnreadableError < Error
      # What an operator can do about it, for a `kind` such as "queue"
      def self.advice(kind : String) : String
        "Delete the #{kind} to remove it, or fail over to a node with a good copy"
      end
    end
  end
end
