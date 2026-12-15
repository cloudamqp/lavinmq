require "../segment_position"

module LavinMQ
  module MQTT
    # The packet ids a session has handed to its subscriber, one state per id,
    # so an id is in exactly one place and every transition is one call.
    #
    # Not thread safe: the session calls it only under its lock, together with
    # the message store operation that goes with each transition.
    class OutboundPacketIds
      enum State : UInt8
        # PUBLISH sent (or about to be), until PUBACK [MQTT-4.3.2-1]
        AwaitingPubAck
        # PUBLISH sent (or about to be), until PUBREC [MQTT-4.3.3-1]
        AwaitingPubRec
        # The message is gone, the id is held for the PUBREL/PUBCOMP exchange
        AwaitingPubComp
        # Back in the store, to be re-sent under this id [MQTT-4.4.0-1]
        ResendQos1
        ResendQos2
        # A PUBREC for an id we had no record of, answered with PUBREL and held
        # until PUBCOMP so it is not reused. Not our delivery, so it does not
        # count towards the window.
        UnknownPubRec

        def in_window? : Bool
          awaiting_pub_ack? || awaiting_pub_rec? || awaiting_pub_comp?
        end

        def resend? : Bool
          resend_qos1? || resend_qos2?
        end
      end

      record Entry, state : State, sp : SegmentPosition? = nil

      @entries = Hash(UInt16, Entry).new
      # The id of each message that is to be re-sent, the reverse of its entry
      @resend = Hash(SegmentPosition, UInt16).new
      # Entries in the window: awaiting PUBACK, PUBREC or PUBCOMP
      getter in_window = 0
      @last_id = 0u16

      def [](id : UInt16) : Entry?
        @entries[id]?
      end

      # Books `sp` for delivery at `qos` (1 or 2): under the id it is to be
      # re-sent under, else a fresh one. The flag tells whether the id is the
      # original one. Nil when the window is full or no id is free.
      def book(sp : SegmentPosition, qos : UInt8, max_in_window : Int) : {UInt16, Bool}?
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
      def booked?(id : UInt16, sp : SegmentPosition) : Bool
        entry = @entries[id]?
        !entry.nil? && entry.state.in_window? && entry.sp == sp
      end

      # A delivery that was not sent goes back to be re-sent under `id`, as the
      # client may hold it. False if it is not ours to roll back any more.
      def unsend(id : UInt16, sp : SegmentPosition) : Bool
        return false unless booked?(id, sp)
        to_resend(id, sp)
        true
      end

      # The PUBACK for `id`: the message to delete, nil for an id owed to a
      # requeued message, which the client acks from an earlier connection.
      # Raises for an unknown id or the wrong packet type.
      def puback(id : UInt16) : SegmentPosition?
        entry = @entries[id]? || raise Session::ProtocolViolation.new("PUBACK for unknown packet id '#{id}'")
        return if entry.state.resend?
        sp = entry.sp
        # A QoS 2 delivery is settled by PUBREC [MQTT-4.3.3-1]
        unless entry.state.awaiting_pub_ack? && sp
          raise Session::ProtocolViolation.new("PUBACK for packet id '#{id}', which is awaiting a QoS 2 acknowledgement")
        end
        delete(id)
        sp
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

      # Every delivery goes back to be re-sent, yielding its message to
      # requeue. Ids awaiting PUBCOMP stay, as do unknown PUBRECs.
      def requeue_all(& : SegmentPosition ->) : Nil
        @entries.each do |id, entry|
          next unless entry.state.awaiting_pub_ack? || entry.state.awaiting_pub_rec?
          next unless sp = entry.sp
          to_resend(id, sp)
          yield sp
        end
      end

      # A clean session keeps nothing between connections [MQTT-3.1.2-6],
      # except the unknown PUBRECs, which are not its deliveries
      def clear : Nil
        @entries.reject! { |_, entry| !entry.state.unknown_pub_rec? }
        @resend.clear
        @in_window = 0
      end

      # Ids that owe the client a PUBREL
      def each_pubrel(& : UInt16 ->) : Nil
        @entries.each do |id, entry|
          yield id if entry.state.awaiting_pub_comp? || entry.state.unknown_pub_rec?
        end
      end

      # A message deleted without being acknowledged (a limit or a purge).
      # The client may hold a QoS 2 id until our PUBREL [MQTT-4.3.3-2], so it
      # is released rather than freed: returns the id that now owes one.
      def dropped(sp : SegmentPosition) : UInt16?
        id = @resend[sp]? || return
        qos2 = @entries[id].state.resend_qos2?
        delete(id)
        return unless qos2
        pubrec_done(id)
        id
      end

      # A recorded QoS 2 delivery, after a restart: `sp` nil when its message
      # was deleted at PUBREC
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

      # Tries each of 1..65535 once, `@last_id` itself last, as it can be the
      # only one left. Packet id 0 is illegal [MQTT-2.3.1-1].
      private def free_id : UInt16?
        id = @last_id
        UInt16::MAX.times do
          id = id == UInt16::MAX ? 1u16 : id + 1u16
          return id unless @entries.has_key?(id)
        end
      end

      private def to_resend(id : UInt16, sp : SegmentPosition) : Nil
        qos2 = @entries[id].state.awaiting_pub_rec?
        set(id, Entry.new(qos2 ? State::ResendQos2 : State::ResendQos1, sp))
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
