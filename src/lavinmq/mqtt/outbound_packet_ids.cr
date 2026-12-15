require "../segment_position"

module LavinMQ
  module MQTT
    # Each outbound packet id has one state. Reserving an id starts the exchange.
    #
    # QoS 1   AwaitingPubAck → PUBACK → free
    # QoS 2   AwaitingPubRec → PUBREC → AwaitingPubComp → PUBCOMP → free
    #
    # On disconnect, a durable session moves unacknowledged messages to
    # ResendQos1 or ResendQos2 so they keep their ids on reconnect.
    # After PUBREC the message is gone. Only PUBREL needs to be resent.
    #
    # The session holds its message store lock across each transition and
    # the corresponding store operation.
    class OutboundPacketIds
      enum State : UInt8
        # PUBLISH sent (or about to be), until PUBACK [MQTT-4.3.2-1]
        AwaitingPubAck
        # PUBLISH sent (or about to be), until PUBREC [MQTT-4.3.3-1]
        AwaitingPubRec
        # PUBREC arrived, but deleting the message failed. Retry on resume.
        PendingDelete
        # The message is gone, the id is held for the PUBREL/PUBCOMP exchange
        AwaitingPubComp
        # Back in the store, to be re-sent under this id [MQTT-4.4.0-1]
        ResendQos1
        ResendQos2
        # We answered an unknown PUBREC with PUBREL. Reserve the id until
        # PUBCOMP, but exclude it from the window because we sent no PUBLISH.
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
      # The id of each message that is to be re-sent, the reverse of its entry
      @resend = Hash(SegmentPosition, UInt16).new
      # Each delivery counts until PUBACK or PUBCOMP, including a failed delete.
      getter in_window = 0
      @last_id = 0u16

      def [](id : UInt16) : Entry?
        @entries[id]?
      end

      # Reuse the original packet id for redeliveries. Otherwise allocate a new one.
      # Returns {packet_id, reusing_packet_id}, or nil if the window is full
      # or all ids are in use.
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

      # Whether `id` still names this delivery of `sp`
      def reserved?(id : UInt16, sp : SegmentPosition) : Bool
        entry = @entries[id]?
        !entry.nil? && (entry.state.awaiting_pub_ack? || entry.state.awaiting_pub_rec?) && entry.sp == sp
      end

      # Keep the id for the next delivery attempt. Return false if a reconnect
      # or acknowledgement already changed the reservation.
      def rollback_delivery(id : UInt16, sp : SegmentPosition) : Bool
        return false unless reserved?(id, sp)
        to_resend(id, sp)
        true
      end

      # Return the message to delete. Ignore a late PUBACK if we already
      # requeued the message. An unknown id or wrong packet type is an error.
      def puback(id : UInt16) : SegmentPosition?
        entry = @entries[id]? || raise ProtocolViolation.new(Protocol::Disconnect::ReasonCode::ProtocolError, "PUBACK for unknown packet id '#{id}'")
        return if entry.state.resend?
        sp = entry.sp
        # A QoS 2 delivery is settled by PUBREC [MQTT-4.3.3-1]
        unless entry.state.awaiting_pub_ack? && sp
          raise ProtocolViolation.new(Protocol::Disconnect::ReasonCode::ProtocolError, "PUBACK for packet id '#{id}', which is awaiting a QoS 2 acknowledgement")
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

      # The message is deleted: the id stays, held until PUBCOMP
      def pubrec_done(id : UInt16) : Nil
        set(id, Entry.new(State::AwaitingPubComp))
      end

      # Holds an id of a PUBREC we have no record of, see `State::UnknownPubRec`
      def unknown_pubrec(id : UInt16) : Nil
        set(id, Entry.new(State::UnknownPubRec))
      end

      # Frees `id`, whatever its state
      def delete(id : UInt16) : Nil
        entry = @entries.delete(id) || return
        unindex(id, entry)
      end

      # A failed delete still has its message. On reconnect, resend it
      # under the original id so the subscriber can repeat PUBREC.
      def requeue_all(& : SegmentPosition ->) : Nil
        @entries.each do |id, entry|
          next unless entry.state.in_window?
          next unless sp = entry.sp
          to_resend(id, sp)
          yield sp
        end
      end

      # Clear the session's deliveries. Unknown PUBRECs reserve ids separately.
      def clear : Nil
        @entries.reject! { |_, entry| !entry.state.unknown_pub_rec? }
        @resend.clear
        @in_window = 0
      end

      # Resend PUBREL for these ids when the client reconnects.
      # Yields each id owed a PUBREL, and whether it is one of an unknown PUBREC
      def each_pubrel(& : UInt16, Bool ->) : Nil
        @entries.each do |id, entry|
          yield id, entry.state.unknown_pub_rec? if entry.state.awaiting_pub_comp? || entry.state.unknown_pub_rec?
        end
      end

      # A limit or purge removed a requeued message. Free a QoS 1 id immediately.
      # For QoS 2 the subscriber may still hold the id, so return it to send
      # PUBREL and keep it reserved until PUBCOMP. [MQTT-4.3.3-2]
      def dropped(sp : SegmentPosition) : UInt16?
        id = @resend[sp]? || return
        qos2 = @entries[id].state.resend_qos2?
        delete(id)
        return unless qos2
        pubrec_done(id)
        id
      end

      # Restore an outstanding QoS 2 delivery. A nil position means the
      # message was deleted at PUBREC or dropped from the queue.
      def restore(id : UInt16, sp : SegmentPosition?) : Nil
        if sp
          set(id, Entry.new(State::ResendQos2, sp))
        else
          set(id, Entry.new(State::AwaitingPubComp))
        end
      end

      # Whether `sp` waits to be resent under the id the client already holds
      def resend?(sp : SegmentPosition) : Bool
        !@resend.empty? && @resend.has_key?(sp)
      end

      def resend_size : Int32
        @resend.size
      end

      def free_id? : Bool
        !free_id.nil?
      end

      # Check all nonzero ids, including @last_id in case it is the only one
      # free. MQTT forbids packet id 0. [MQTT-2.3.1-1]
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

      # Replaces an entry in place, so `requeue_all` can call it while
      # iterating: a delete and insert would move the key under the iteration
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
