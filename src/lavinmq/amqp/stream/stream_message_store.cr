require "./stream"
require "./consumer_offsets"
require "./stream_offset"
require "./stream_cursor"

module LavinMQ::AMQP
  class StreamMessageStore < MessageStore
    getter new_messages = ::Channel(Bool).new
    # Signalled when the next max-age expiry may have moved: a new segment was
    # opened or max-age changed. Closed with the store.
    getter expiry_changed = ::Channel(Nil).new(1)
    property max_length : Int64?
    property max_length_bytes : Int64?
    property max_age : (Time::Span | Time::MonthSpan)?
    getter last_offset : Int64
    @segment_last_ts = Hash(UInt32, Int64).new(0i64) # used for max-age
    @segment_first_offset = Hash(UInt32, Int64).new  # segment_id => offset of first msg
    @segment_first_ts = Hash(UInt32, Int64).new      # segment_id => ts of first msg
    @stored_first_offset = Hash(UInt32, Int64).new   # segment_id => offset in the checkpoint it starts with
    @dropped_segment_end = Hash(UInt32, Int64).new   # empty segment dropped at load => offset after its last msg
    @consumer_offsets : ConsumerOffsets
    @segment_readers = Hash(UInt32, UInt32).new # segment_id => consumers positioned in it
    # segment_id => position of every 64th message, so an offset lookup needn't scan from the segment start
    @offset_index = Hash(UInt32, Array(UInt32)).new
    OFFSET_INDEX_INTERVAL = 64
    # Segment, position and count of the last lookup, so requeues in delivery order only scan forward
    @offset_cursor = {0u32, 0u32, 0i64}

    def initialize(*args, **kwargs)
      super
      # A store that failed to load isn't counted, so its last offset isn't
      # known and nothing is dropped from it. Nothing is published to it either.
      @last_offset = failed? ? 0i64 : get_last_offset
      @consumer_offsets = ConsumerOffsets.new(@msg_dir, Config.instance.segment_size, @replicator)
      unless failed?
        roll_v4_write_segment
        store_offset_after_dropped_segment
        store_first_offset if @last_offset > 0
        checkpoint_scanned_segments
      end
      drop_overflow
    end

    def close : Nil
      super
      @expiry_changed.close
      @consumer_offsets.close
    end

    def delete
      super
      @consumer_offsets.delete
    end

    # A rollover needs the last offset, so it's left to #initialize
    private def finish_load : Nil
    end

    private def get_last_offset : Int64
      offset = @segment_first_offset.last_value
      # to_i64 first: when the trailing segment was opened but has no messages
      # yet (4-byte schema header only) @segment_msg_count is 0_u32 and the
      # subtraction would underflow UInt32. -1 here means "one before this
      # segment's first offset", which is the last assigned offset.
      offset += @segment_msg_count.last_value.to_i64 - 1
      offset
    end

    # Resolves `offset` to the {offset, segment, position} to start reading at
    def find_offset(offset : StreamOffset::Any) : Tuple(Int64, UInt32, UInt32)
      raise ClosedError.new if @closed
      return last_offset_seg_pos if failed? || @size.zero? # nothing can be read
      case offset
      in StreamOffset::First     then offset_at(@segments.first_key, 4u32)
      in StreamOffset::Last      then offset_at(@segments.last_key, 4u32)
      in StreamOffset::Next      then last_offset_seg_pos
      in StreamOffset::Timestamp then find_offset_in_segments(offset.time)
      in StreamOffset::FromEnd   then find_offset_from_end(offset.count)
      in StreamOffset::Absolute
        offset.value > @last_offset ? last_offset_seg_pos : find_offset_in_segments(offset.value)
      end
    end

    # A cursor at `start`, or at the offset stored for `stored_offset_tag` if
    # there is one, see StreamCursor
    def cursor(start : StreamOffset::Any, filter : ConsumerFilter? = nil,
               stored_offset_tag : String? = nil) : StreamCursor
      raise ClosedError.new if @closed
      if stored_offset_tag && (stored = last_offset_by_consumer_tag(stored_offset_tag))
        start = StreamOffset::Absolute.new(stored)
      end
      offset, segment, pos = find_offset(start)
      StreamCursor.new(self, offset, segment, pos, filter)
    end

    private def pin(cursor : StreamCursor) : Nil
      return if cursor.pinned?
      cursor.pinned = true
      seg = cursor.segment
      @segment_readers[seg] = (@segment_readers[seg]? || 0u32) + 1
    end

    # Readahead for a fast consumer reading a full segment, segments are
    # otherwise mapped without it (see MessageStore#open_segment).
    # Normal rather than sequential advice: several consumers can read the
    # same segment, and the kernel evicts pages read through a sequential
    # mapping early, possibly before the next consumer has read them.
    private def read_ahead(mfile : MFile) : Nil
      mfile.advise(MFile::Advice::Normal) unless mfile == @wfile
    end

    def unpin(cursor : StreamCursor) : Nil
      return unless cursor.pinned?
      cursor.pinned = false
      release_segment(cursor.segment)
    end

    private def release_segment(seg : UInt32) : Nil
      count = @segment_readers[seg]? || return
      if count > 1
        @segment_readers[seg] = count - 1
      else
        @segment_readers.delete(seg)
        unmap_if_unused(seg)
      end
    end

    # Drops a segment's pages from memory once no consumer is reading from it.
    # The active write segment is kept mapped.
    def unmap_if_unused(seg : UInt32) : Nil
      return if @closed
      return if @segment_readers.has_key?(seg)
      mfile = @segments[seg]? || return
      return if mfile == @wfile
      mfile.dontneed
      @offset_index.delete(seg)
    end

    # Scans from the nearest indexed position or the last lookup before `pos`
    private def offset_at(seg, pos, retried = false) : Tuple(Int64, UInt32, UInt32)
      return {@last_offset, seg, pos} if @size.zero?
      mfile = @segments[seg]
      index = @offset_index.put_if_absent(seg) { [4u32] }
      i = (index.bsearch_index { |p| p > pos } || index.size) - 1
      count = i.to_i64 * OFFSET_INDEX_INTERVAL
      mfile.pos = index[i]
      cursor_seg, cursor_pos, cursor_count = @offset_cursor
      if cursor_seg == seg && index[i] < cursor_pos && cursor_pos <= pos
        mfile.pos = cursor_pos
        count = cursor_count
      end
      while mfile.pos < pos
        if SegmentCheckpoint.at?(mfile, mfile.pos)
          mfile.skip(SegmentCheckpoint::BYTESIZE)
          next
        end
        BytesMessage.skip(mfile, crc?(seg))
        count += 1
        index << mfile.pos.to_u32 if count == index.size * OFFSET_INDEX_INTERVAL
      end
      @offset_cursor = {seg, pos, count}
      {@segment_first_offset[seg] + count, seg, pos}
    rescue ex : IndexError # first segment can be empty if message size >= segment size
      return offset_at(seg + 1, 4_u32, true) unless retried
      raise ex
    end

    private def last_offset_seg_pos
      {@last_offset + 1, @segments.last_key, @segments.last_value.size.to_u32}
    end

    private def find_offset_from_end(count : Int64) : Tuple(Int64, UInt32, UInt32)
      first_offset, _seg, _pos = offset_at(@segments.first_key, 4u32)
      target_offset = @last_offset - count + 1
      target_offset = first_offset if target_offset < first_offset
      find_offset_in_segments(target_offset)
    end

    private def find_offset_in_segments(offset : Int | Time) : Tuple(Int64, UInt32, UInt32)
      segment = offset_index_lookup(offset)
      pos = 4u32
      msg_offset = @segment_first_offset[segment] || 0i64
      @segments[segment]?.try { |mfile| read_ahead(mfile) }
      loop do
        rfile = @segments[segment]?
        while rfile.nil? || pos == rfile.size # a loop as a segment can be empty
          unmap_if_unused(segment)
          if segment = @segments.each_key.find { |sid| sid > segment }
            rfile = @segments[segment]
            read_ahead(rfile)
            pos = 4u32
            msg_offset = @segment_first_offset[segment]
          else
            return last_offset_seg_pos
          end
        end
        if SegmentCheckpoint.at?(rfile, pos)
          pos += SegmentCheckpoint::BYTESIZE
          next
        end
        msg = BytesMessage.from_bytes(rfile.to_slice + pos, crc?(segment))

        case offset
        in Int  then break if offset <= msg_offset
        in Time then break if offset <= Time.unix_ms(msg.timestamp)
        end
        msg_offset += 1
        pos += msg.bytesize.to_u32
      rescue ex
        raise rfile ? read_failed(rfile, ex) : ex
      end
      {msg_offset, segment, pos}
    end

    private def offset_index_lookup(offset) : UInt32
      seg = @segments.first_key
      case offset
      when Int
        @segment_first_offset.each do |seg_id, first_seg_offset|
          break if first_seg_offset > offset
          seg = seg_id
        end
      when Time
        @segment_first_ts.each do |seg_id, first_seg_ts|
          break if Time.unix_ms(first_seg_ts) > offset
          seg = seg_id
        end
      end
      seg
    end

    def last_offset_by_consumer_tag(consumer_tag)
      @consumer_offsets.last_offset_by_tag(consumer_tag)
    end

    def store_consumer_offset(consumer_tag : String, new_offset : Int64)
      raise ClosedError.new if @closed
      @consumer_offsets.store(consumer_tag, new_offset) { lowest_offset_in_stream }
    end

    def cleanup_consumer_offsets
      @consumer_offsets.cleanup { lowest_offset_in_stream }
    end

    # Lowest offset still retained in the stream, used to discard consumer
    # offsets that have fallen out of the stream during cleanup.
    private def lowest_offset_in_stream : Int64
      offset_at(@segments.first_key, 4u32).first
    end

    # The next message for `cursor`, requeued messages first. Steps one message
    # at a time, nil if it didn't match the cursor's filter.
    def shift?(cursor : StreamCursor) : Envelope?
      check_readable(@wfile)
      return if cursor.closed?

      if env = shift_requeued(cursor)
        return env
      end

      return if cursor.offset > @last_offset
      pin(cursor)
      rfile = @segments[cursor.segment]? || next_segment(cursor) || return
      # A loop as a segment can be empty, e.g. one recreated at load
      loop do
        if cursor.pos == rfile.size # EOF
          return if rfile == @wfile
          rfile = next_segment(cursor) || return
        elsif SegmentCheckpoint.at?(rfile, cursor.pos)
          cursor.skip_checkpoint
        else
          break
        end
      end
      begin
        msg = BytesMessage.from_bytes(rfile.to_slice + cursor.pos, crc?(cursor.segment))
        sp = SegmentPosition.new(cursor.segment, cursor.pos, msg.bytesize.to_u32)
        current_offset = cursor.offset
        cursor.advance(sp.bytesize)
        return unless cursor.match?(msg.properties.headers)
        msg.properties.headers = add_offset_header(msg.properties.headers, current_offset)
        Envelope.new(sp, msg, redelivered: false, segment: rfile)
      rescue ex
        raise read_failed(rfile, ex)
      end
    end

    private def shift_requeued(cursor) : Envelope?
      while sp = cursor.requeued.shift?
        if segment = @segments[sp.segment]? # segment might have expired since requeued
          begin
            msg = BytesMessage.from_bytes(segment.to_slice + sp.position, crc?(sp.segment))
            offset, _, _ = offset_at(sp.segment, sp.position)
            unmap_if_unused(sp.segment) if cursor.requeued.none? { |r| r.segment == sp.segment }
            msg.properties.headers = add_offset_header(msg.properties.headers, offset)
            return Envelope.new(sp, msg, redelivered: true, segment: segment)
          rescue ex
            raise read_failed(segment, ex)
          end
        end
      end
    end

    def next_segment_id(segment) : UInt32?
      @segments.each_key.find { |sid| sid > segment }
    end

    private def next_segment(cursor) : MFile?
      if seg_id = next_segment_id(cursor.segment)
        fast = @segments[cursor.segment]?.try { |prev| read_fast?(prev, cursor.segment_since) }
        unpin(cursor)
        # From the segment's first offset, as retention may have dropped the
        # segment the cursor was in
        cursor.enter(seg_id, @segment_first_offset[seg_id])
        pin(cursor)
        @segments[seg_id].tap { |mfile| read_ahead(mfile) if fast }
      end
    end

    def push(msg) : SegmentPosition
      raise ClosedError.new if @closed
      sp = write_to_disk(msg)
      @last_offset += 1
      @bytesize += sp.bytesize
      @size += 1
      @segment_last_ts[sp.segment] = msg.timestamp
      sp
    end

    # Streams don't use the inherited @rfile, so unmap unless a consumer is reading it
    private def unmap_finished_segment(seg : UInt32, mfile : MFile) : Nil
      mfile.dontneed unless @segment_readers.has_key?(seg)
    end

    # Acks don't delete the segments of a stream
    private def defer_sync?(seg : UInt32) : Bool
      false
    end

    private def open_new_segment(next_msg_size = 0) : MFile
      super.tap do
        @expiry_changed.try_send?(nil)
        drop_overflow
        @segment_first_offset[@segments.last_key] = @last_offset + 1
        @segment_first_ts[@segments.last_key] = RoughTime.unix_ms
        store_first_offset
      end
    end

    # A segment starts with a checkpoint for the offset of its first message.
    # Else it's only known from the segments before it, which retention can drop
    # before this one gets a checkpoint at its end.
    private def store_first_offset : Nil
      append_checkpoint(@wfile_id, @wfile) if @wfile.size == 4
    end

    private def checkpoint(seg : UInt32) : SegmentCheckpoint
      SegmentCheckpoint.new(@segment_msg_count[seg], msg_bytes(seg),
        @segment_first_offset[seg], @segment_first_ts[seg], @segment_last_ts[seg])
    end

    private def write_metadata(io, seg)
      super
      io.write_bytes @segment_first_offset[seg]
      io.write_bytes @segment_first_ts[seg]
      io.write_bytes @segment_last_ts[seg]
    end

    # Nothing is dropped from a store with data it can't read: its segments
    # aren't counted
    def drop_overflow
      return if @closed || failed?
      drop_overflow_by_length
      drop_overflow_by_age
      cleanup_consumer_offsets
    end

    def drop_expired : Nil
      return if @closed || failed?
      cleanup_consumer_offsets if drop_overflow_by_age
    end

    # When the oldest segment expires, nil if no segment can be dropped
    # (no max-age, or only the write segment is left)
    def next_expiry : Time?
      return if failed? # nothing is dropped from it, see #drop_expired
      max_age = @max_age || return
      @segments.each do |seg_id, mfile|
        return if mfile == @wfile
        return Time.unix_ms(@segment_last_ts[seg_id]) + max_age
      end
    end

    # Only drops a segment if what remains still meets the limit, so the
    # stream always keeps at least max-length messages/max-length-bytes bytes
    private def drop_overflow_by_length : Bool
      dropped = false
      if max_length = @max_length
        dropped |= drop_segments_while do |seg_id|
          @size.to_i64 - @segment_msg_count[seg_id] >= max_length
        end
      end
      if max_bytes = @max_length_bytes
        dropped |= drop_segments_while do |seg_id|
          @bytesize.to_i64 - msg_bytes(seg_id) >= max_bytes
        end
      end
      dropped
    end

    private def drop_overflow_by_age : Bool
      max_age = @max_age || return false
      min_ts = RoughTime.utc - max_age
      drop_segments_while do |seg_id|
        Time.unix_ms(@segment_last_ts[seg_id]) < min_ts
      end
    end

    # Returns true if any segment was dropped
    private def drop_segments_while(& : UInt32 -> Bool) : Bool
      size_before = @segments.size
      @segments.reject! do |seg_id, mfile|
        should_drop = yield seg_id
        break unless should_drop
        next if mfile == @wfile # never delete the last active segment
        @size -= @segment_msg_count[seg_id]
        @segment_last_ts.delete(seg_id)
        @segment_first_offset.delete(seg_id)
        @segment_first_ts.delete(seg_id)
        @offset_index.delete(seg_id)
        @offset_cursor = {0u32, 0u32, 0i64} if @offset_cursor[0] == seg_id
        @bytesize -= msg_bytes(seg_id)
        meta_path = v4_meta_file(seg_id, mfile)
        forget_segment(seg_id)
        delete_file(mfile, meta_path)
        true
      end
      @segments.size != size_before
    end

    def purge(max_count : Int = UInt32::MAX) : UInt32
      raise ClosedError.new if @closed
      start_size = @size
      count = 0u32
      drop_segments_while do |seg_id|
        max_count >= (count += @segment_msg_count[seg_id])
      end
      start_size - @size
    end

    def delete(sp) : Nil
      raise "Only full segments should be deleted"
    end

    private def add_offset_header(headers, offset : Int64) : AMQP::Table
      if headers
        headers["x-stream-offset"] = offset
        headers
      else
        AMQP::Table.new({"x-stream-offset": offset})
      end
    end

    private def produce_metadata(seg, mfile)
      super
      pos = 4u32
      if SegmentCheckpoint.at?(mfile, pos)
        checkpoint = SegmentCheckpoint.from_bytes?(mfile.to_slice + pos)
        checkpoint.try { |cp| @stored_first_offset[seg] = cp.first_offset }
      end
      if empty? || @segment_msg_count[seg].zero?
        # Whole queue empty, or this trailing segment was opened but no message
        # was written before shutdown — don't parse a msg out of an empty file.
        @segment_first_offset[seg] = first_offset_from_previous(seg)
        @segment_first_ts[seg] = RoughTime.unix_ms
        @segment_last_ts[seg] = RoughTime.unix_ms
      else
        while SegmentCheckpoint.at?(mfile, pos)
          pos += SegmentCheckpoint::BYTESIZE
        end
        msg = BytesMessage.from_bytes(mfile.to_slice + pos, crc?(seg))
        @segment_first_offset[seg] = first_offset_from_previous(seg)
        @segment_first_ts[seg] = msg.timestamp
        # NOTE: scan_last_ts re-scans the segment even though super already did.
        # This path only runs when metadata files are missing, so the cost is acceptable.
        @segment_last_ts[seg] = scan_last_ts(seg, mfile)
      end
    end

    # The meta file of an empty v4 segment still tells where the next segment's offsets start
    private def delete_empty_segment(seg : UInt32, file : MFile) : Nil
      File.open(meta_file_name(file)) do |meta|
        count = meta.read_bytes(UInt32)
        @dropped_segment_end[seg] = meta.read_bytes(Int64) + count
      end
    rescue File::NotFoundError | IO::EOFError
    ensure
      super
    end

    # From the segment before *seg*, also when that one was dropped as empty at load
    private def first_offset_from_previous(seg : UInt32) : Int64
      if first = @segment_first_offset[seg - 1]?
        return first + (@segment_msg_count[seg - 1]? || 0u32)
      end
      loaded = @segment_first_offset.each_key.select(&.<(seg)).max?
      loaded_end = loaded ? @segment_first_offset[loaded] + (@segment_msg_count[loaded]? || 0u32) : 1i64
      if (offset = @stored_first_offset[seg]?) && offset >= loaded_end
        return offset
      end
      # A meta file isn't synced when it's written, so a power loss can zero-fill it too
      if (offset = @dropped_segment_end[seg - 1]?) && offset >= loaded_end
        return offset
      end
      @log.warn { "No segment, checkpoint or meta file before segment #{seg}, the offsets from it on have moved" } if loaded
      loaded_end
    end

    # The offset after a dropped segment is stored in the segment that a rollover opens
    private def store_offset_after_dropped_segment : Nil
      return if @closed || @size.zero? || @segments.size == 1 || @segments.has_key?(@segments.last_key - 1)
      open_new_segment
    end

    private def read_checkpoint_fields(checkpoint : SegmentCheckpoint, seg : UInt32)
      if checkpoint.count.zero?
        @segment_first_ts[seg] = @segment_last_ts[seg] = RoughTime.unix_ms
      else
        @segment_first_ts[seg] = checkpoint.first_ts
        @segment_last_ts[seg] = checkpoint.last_ts
      end
      @segment_first_offset[seg] = first_offset_from_stored(seg, checkpoint.first_offset)
    end

    # Its offsets moved if messages before it were lost
    private def checkpoint_outdated?(seg : UInt32, checkpoint : SegmentCheckpoint) : Bool
      checkpoint.first_offset != @segment_first_offset[seg]
    end

    private def read_extra_metadata_fields(file : File, seg : UInt32)
      stored_offset = file.read_bytes(Int64)
      @segment_first_ts[seg] = file.read_bytes(Int64)

      begin
        @segment_last_ts[seg] = file.read_bytes(Int64)
      rescue IO::EOFError
        # Old metadata format without last_ts, scan segment to find it
        @log.warn { "Metadata for segment #{seg} is missing last_ts, scanning segment to determine it" }
        mfile = @segments[seg]
        # Read through, without readahead it would fault a page at a time
        @segment_last_ts[seg] = with_advice(mfile, MFile::Advice::Sequential) { scan_last_ts(seg, mfile) }
        write_metadata_file(seg, mfile)
      end

      @segment_first_offset[seg] = first_offset_from_stored(seg, stored_offset)
    end

    # Validate and fix (possibly) incorrect offsets from existing metadata
    private def first_offset_from_stored(seg : UInt32, stored_offset : Int64) : Int64
      if seg == 1u32
        1i64 # First segment always starts at offset 1
      elsif prev_first = @segment_first_offset[seg - 1]?
        prev_first + @segment_msg_count[seg - 1]
      else
        stored_offset # No previous segment info, use stored value
      end
    end

    # Streams never ack individual messages, so any ack files are leftovers
    private def load_acks_from_disk : Nil
      return if @closed
      Dir.each_child(@msg_dir) do |f|
        next unless f.starts_with?("acks.") || f.starts_with?("tmp.acks.")
        path = File.join(@msg_dir, f)
        @log.info { "Deleting ack file not used by streams: #{path}" }
        File.delete?(path)
        @replicator.try &.delete_file(path)
      end
    rescue File::NotFoundError
      # msg_dir does not exist, nothing to load
    end

    private def prune_orphaned_acks : Nil
    end

    private def delete_unused_segments : Nil
    end

    private def scan_last_ts(seg, mfile) : Int64
      last_ts = 0i64
      mfile.pos = 4
      while mfile.pos < mfile.size
        if SegmentCheckpoint.at?(mfile, mfile.pos)
          mfile.skip(SegmentCheckpoint::BYTESIZE)
          next
        end
        last_ts = IO::ByteFormat::SystemEndian.decode(Int64, mfile.to_slice(mfile.pos, 8))
        BytesMessage.skip(mfile, crc?(seg))
      end
      last_ts
    end
  end
end
