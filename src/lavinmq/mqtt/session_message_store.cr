require "../message_store"

module LavinMQ::MQTT
  class SessionMessageStore < LavinMQ::MessageStore
    def track_acks : Nil
      return if @durable_acks
      @durable_acks = true
      @persister.try &.mark_dirty(@wfile)
    end

    def delivery_error(cause) : Error
      Error.new(@wfile, cause)
    end

    enum Binding
      Live
      Released
      Corrupt
    end

    # At startup a position ack or a normally retired segment proves
    # settlement. Neither a lost tail nor a read error proves that the
    # subscriber never received the packet. Quarantine ambiguous bindings.
    def binding(sp : SegmentPosition) : Binding
      return Binding::Corrupt if failed? || sp.segment.zero? || sp.position < 4
      unless segment = @segments[sp.segment]?
        return sp.segment < @wfile_id ? Binding::Released : Binding::Corrupt
      end
      return Binding::Corrupt if sp.position >= segment.size
      return Binding::Released if deleted?(sp.segment, sp.position)
      self[sp].properties.delivery_mode == 2 ? Binding::Live : Binding::Corrupt
    end

    # Never retry a delete that has already modified the ack file.
    def delete(sp, sync_ack = @durable_acks) : Nil
      before = @acks[sp.segment]?.try(&.size) || 0
      super
    rescue ex : Error
      after = @acks[sp.segment]?.try(&.size) || 0
      mark_failed if after != before || !@segments.has_key?(sp.segment)
      raise ex
    end
  end
end
