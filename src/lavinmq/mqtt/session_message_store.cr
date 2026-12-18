require "../message_store"

module LavinMQ
  module MQTT
    # A session's message store
    class SessionMessageStore < LavinMQ::MessageStore
      def initialize(*args, @durable_acks = false, **opts)
        super(*args, **opts)
      end

      # Sessions never move messages to other queues. Only the segment's
      # own acknowledgements can depend on its deletion order.
      private def unlink_dependency : Persister::UnlinkDependency
        @durable_acks ? Persister::UnlinkDependency::Acknowledgements : Persister::UnlinkDependency::None
      end

      # Consume exactly the head returned by first? without parsing it twice.
      # The caller holds the lock from first? through this call and must
      # release the lease even if persisting or sending the batch fails.
      def shift_leased(env : Envelope) : Envelope
        if env.redelivered
          @requeued.shift?
        else
          @rfile.seek(env.segment_position.bytesize, IO::Seek::Current)
        end
        @bytesize -= env.segment_position.bytesize
        @size -= 1
        @empty.set(true) if @size.zero?
        env.lease
      end

      # A purge or queue limit has already shifted this message. Restore
      # its position and accounting if the ack could not be written.
      protected def delete_ready(env : Envelope) : Nil
        super
      rescue ex : MessageStore::Error
        raise ex if ex.is_a?(MessageStore::PartialDeleteError)
        sp = env.segment_position
        if env.redelivered
          requeue(sp)
        else
          # The store lock covers the shift and delete. Rewind the read
          # cursor so the first delivery won't be marked as a duplicate.
          @rfile.pos = sp.position
          @bytesize += sp.bytesize
          @size += 1
          @empty.set(false) if @size == 1
        end
        raise ex
      end

      # Whether `sp` is still a message in this store. Positions are never
      # reused, so a missing one is a deleted one. Only exact at load: a
      # delete after that is not reflected in `@deleted`.
      def includes?(sp : SegmentPosition) : Bool
        @segments.has_key?(sp.segment) && !deleted?(sp.segment, sp.position)
      end

      # An ack in a retired segment was already marked by unlink_files.
      def mark_delete_dirty(sp : SegmentPosition) : Nil
        if acks = @acks[sp.segment]?
          @persister.try &.mark_dirty(acks)
        end
      end

      # A later QoS 0 or 1 delivery can retire a segment with earlier QoS 2 acks.
      def track_durable_acks : Nil
        @durable_acks = true
      end
    end
  end
end
