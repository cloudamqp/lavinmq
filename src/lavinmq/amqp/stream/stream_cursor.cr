require "../../segment_position"
require "../../rough_time"
require "./filters/consumer_filter"

module LavinMQ::AMQP
  # A read position in a stream, created by StreamMessageStore#cursor and
  # read with StreamMessageStore#shift?. The store pins the cursor's segment
  # from the first shift until #close, see StreamMessageStore#unmap_if_unused.
  #
  # Must only be used under the lock guarding the store, except for reading
  # #offset and #caught_up?, which may be stale without it.
  class StreamCursor
    getter offset : Int64
    getter segment : UInt32
    getter pos : UInt32
    getter segment_since = RoughTime.instant # when it moved into its segment
    getter requeued = Deque(SegmentPosition).new
    property? pinned = false
    getter? closed = false
    getter? track_offset : Bool = false
    @pending_offsets = Deque({SegmentPosition, Int64}).new
    @last_stored_offset : Int64? = nil

    def initialize(@store : StreamMessageStore, @offset : Int64, @segment : UInt32, @pos : UInt32,
                   @filter : ConsumerFilter? = nil, @track_offset : Bool = false)
    end

    # Returns whether there were no requeued messages before
    def requeue(sp : SegmentPosition) : Bool
      was_empty = @requeued.empty?
      @requeued.push(sp)
      was_empty
    end

    def track_pending(sp : SegmentPosition, offset : Int64) : Nil
      return unless @track_offset
      @pending_offsets.push({sp, offset})
    end

    def ensure_pending(sp : SegmentPosition, offset : Int64) : Nil
      return unless @track_offset
      return if @pending_offsets.any? { |p_sp, _| p_sp == sp }
      idx = @pending_offsets.bsearch_index { |_, p_off| p_off > offset } || @pending_offsets.size
      @pending_offsets.insert(idx, {sp, offset})
    end

    def discard_pending(sp : SegmentPosition) : Nil
      return unless @track_offset
      return if @pending_offsets.empty?
      if @pending_offsets.first[0] == sp
        @pending_offsets.shift
      elsif idx = @pending_offsets.index { |p_sp, _| p_sp == sp }
        @pending_offsets.delete_at(idx)
      end
    end

    def ack(sp : SegmentPosition) : Int64?
      return if !@track_offset || @closed
      discard_pending(sp)
      watermark = @pending_offsets.first?.try(&.[1]) || @offset
      return if (last = @last_stored_offset) && watermark <= last
      @last_stored_offset = watermark
      watermark
    end

    def caught_up? : Bool
      @offset > @store.last_offset && @requeued.empty?
    end

    def match?(headers : AMQP::Table?) : Bool
      filter = @filter
      filter.nil? || filter.match?(headers)
    end

    # Releases the pin, a closed cursor reads nothing more
    def close : Nil
      return if @closed
      @closed = true
      @pending_offsets.clear
      @store.unpin(self)
    end

    # Steps past the message at the current position, used by the store
    def advance(bytesize : UInt32) : Nil
      @pos += bytesize
      @offset += 1
    end

    # Moves to the start of `segment`, whose first message has `offset`, used
    # by the store
    def enter(segment : UInt32, offset : Int64) : Nil
      @segment = segment
      @offset = offset
      @pos = 4u32
      @segment_since = RoughTime.instant
    end
  end
end
