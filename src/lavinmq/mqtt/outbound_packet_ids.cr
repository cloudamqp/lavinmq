require "../segment_position"

module LavinMQ
  module MQTT
    # The session holds the store lock across each transition and the corresponding write.
    class OutboundPacketIds
      enum State : UInt8
        AwaitingPubAck
        AwaitingPubRec
        # Retry the failed delete on resume.
        PendingDelete
        # PUBREC releases the message. PUBCOMP releases the id.
        AwaitingPubComp
        ResendQos1
        ResendQos2
        # An unknown PUBREC reserves an id until PUBCOMP but takes no delivery slot.
        UnknownPubRec

        def in_window? : Bool
          awaiting_pub_ack? || awaiting_pub_rec? || pending_delete? || awaiting_pub_comp?
        end

        def resend? : Bool
          resend_qos1? || resend_qos2?
        end
      end

      record Entry, state : State, sp : SegmentPosition? = nil

      @entries = Hash(UInt16, Entry).new
      @resend = Hash(SegmentPosition, UInt16).new
      getter in_window = 0
      @last_id = 0u16

      def [](id : UInt16) : Entry?
        @entries[id]?
      end

      # The second value indicates whether the delivery reuses an id.
      def reserve(sp : SegmentPosition, qos : UInt8, max_in_window : Int) : {UInt16, Bool}?
        return if @in_window >= max_in_window
        awaiting = qos == 1u8 ? State::AwaitingPubAck : State::AwaitingPubRec
        if !@resend.empty? && (id = @resend.delete(sp))
          set(id, Entry.new(awaiting, sp))
          return {id, true}
        end
        id = free_id || return
        @last_id = id
        set(id, Entry.new(awaiting, sp))
        {id, false}
      end

      def reserved?(id : UInt16, sp : SegmentPosition) : Bool
        entry = @entries[id]?
        !entry.nil? && (entry.state.awaiting_pub_ack? || entry.state.awaiting_pub_rec?) && entry.sp == sp
      end

      def rollback_delivery(id : UInt16, sp : SegmentPosition) : Bool
        return false unless reserved?(id, sp)
        to_resend(id, sp)
        true
      end

      def puback(id : UInt16) : SegmentPosition?
        entry = @entries[id]? || raise Session::ProtocolViolation.new("PUBACK for unknown packet id '#{id}'")
        return if entry.state.resend?
        sp = entry.sp
        unless entry.state.awaiting_pub_ack? && sp
          raise Session::ProtocolViolation.new("PUBACK for packet id '#{id}', which is awaiting a QoS 2 acknowledgement")
        end
        delete(id)
        sp
      end

      def pending_delete(id : UInt16, sp : SegmentPosition) : Nil
        set(id, Entry.new(State::PendingDelete, sp))
      end

      def each_pending_delete(& : UInt16, SegmentPosition ->) : Nil
        @entries.each do |id, entry|
          next unless entry.state.pending_delete? && (sp = entry.sp)
          yield id, sp
        end
      end

      def pubrec_done(id : UInt16) : Nil
        set(id, Entry.new(State::AwaitingPubComp))
      end

      def unknown_pubrec(id : UInt16) : Nil
        set(id, Entry.new(State::UnknownPubRec))
      end

      def delete(id : UInt16) : Nil
        entry = @entries.delete(id) || return
        unindex(id, entry)
      end

      # A failed delete leaves the message available for a retry with its original id.
      def requeue_all(& : SegmentPosition ->) : Nil
        @entries.each do |id, entry|
          next unless entry.state.in_window?
          next unless sp = entry.sp
          to_resend(id, sp)
          yield sp
        end
      end

      def clear : Nil
        @entries.reject! { |_, entry| !entry.state.unknown_pub_rec? }
        @resend.clear
        @in_window = 0
      end

      def each_pubrel(& : UInt16 ->) : Nil
        @entries.each do |id, entry|
          yield id if entry.state.awaiting_pub_comp? || entry.state.unknown_pub_rec?
        end
      end

      # A subscriber may still hold a dropped QoS 2 id. Only PUBCOMP releases it.
      def dropped(sp : SegmentPosition) : UInt16?
        id = @resend[sp]? || return
        qos2 = @entries[id].state.resend_qos2?
        delete(id)
        return unless qos2
        pubrec_done(id)
        id
      end

      # A nil position means the session must resend only PUBREL.
      def restore(id : UInt16, sp : SegmentPosition?) : Nil
        if sp
          set(id, Entry.new(State::ResendQos2, sp))
        else
          set(id, Entry.new(State::AwaitingPubComp))
        end
      end

      def resend_size : Int32
        @resend.size
      end

      def free_id? : Bool
        !free_id.nil?
      end

      # After wraparound, @last_id may be the only free id.
      private def free_id : UInt16?
        id = @last_id
        UInt16::MAX.times do
          id = id == UInt16::MAX ? 1u16 : id + 1u16
          return id unless @entries.has_key?(id)
        end
      end

      private def to_resend(id : UInt16, sp : SegmentPosition) : Nil
        qos1 = @entries[id].state.awaiting_pub_ack?
        set(id, Entry.new(qos1 ? State::ResendQos1 : State::ResendQos2, sp))
      end

      # requeue_all iterates @entries, so replacing an entry must preserve its position.
      private def set(id : UInt16, entry : Entry) : Nil
        if old = @entries[id]?
          unindex(id, old)
        end
        @entries[id] = entry
        @in_window += 1 if entry.state.in_window?
        if entry.state.resend? && (sp = entry.sp)
          @resend[sp] = id
        end
      end

      private def unindex(id : UInt16, entry : Entry) : Nil
        @in_window -= 1 if entry.state.in_window?
        if entry.state.resend? && (sp = entry.sp)
          @resend.delete(sp) if @resend[sp]? == id
        end
      end
    end
  end
end
