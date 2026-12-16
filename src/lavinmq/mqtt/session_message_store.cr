require "../message_store"

module LavinMQ::MQTT
  class SessionMessageStore < LavinMQ::MessageStore
    def track_acks : Nil
      return if @durable_acks
      @durable_acks = true
      @persister.try &.mark_dirty(@wfile)
    end

    # Only called at startup, while @deleted still describes every position
    # removed on disk. A retired segment is also proof of acknowledgement.
    def released?(sp : SegmentPosition) : Bool
      raise UnreadableError.new(@wfile) if failed?
      return true if deleted?(sp.segment, sp.position)
      unless segment = @segments[sp.segment]?
        return true if sp.segment < @wfile_id
        raise UnreadableError.new(@wfile)
      end
      if sp.position < 4 || sp.position >= segment.size || self[sp].properties.delivery_mode != 2
        raise UnreadableError.new(segment)
      end
      false
    end

    # Never retry a delete that has already modified the ack file.
    def delete(sp) : Nil
      before = @acks[sp.segment]?.try(&.size) || 0
      super
    rescue ex : Error
      after = @acks[sp.segment]?.try(&.size) || 0
      mark_failed if after != before || !@segments.has_key?(sp.segment)
      raise ex
    end
  end
end
