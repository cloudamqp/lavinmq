require "../message_store"
require "./packet_ids"

module LavinMQ
  module MQTT
    class SessionMessageStore < LavinMQ::MessageStore
      getter packet_ids : PacketIds
      @journal_path : String?
      getter? journal_failed = false

      def initialize(*args, **kwargs)
        super
        @journal_path = File.join(@msg_dir, "qos2") if @durable
        @packet_ids = load_packet_ids
        return if failed?
        @packet_ids.restore_deliveries do |sp|
          segment = @segments[sp.segment]? || next false
          sp.position < segment.size && !deleted?(sp.segment, sp.position)
        end
      end

      private def load_packet_ids : PacketIds
        PacketIds.new(@journal_path, @replicator, @persister)
      rescue ex : IO::Error | RuntimeError
        @log.error(exception: ex) { "Cannot restore packet IDs, closing session" }
        @journal_failed = true
        mark_failed
        @journal_path.try { |path| @replicator.try &.register_file(path) }
        PacketIds.new(nil, nil, nil)
      end

      # Once the ack is written, another delete could count it twice
      # and retire a segment that still contains live messages.
      def delete(sp) : Nil
        super
      rescue ex : PartialDeleteError
        mark_failed
        raise ex
      end

      protected def delete_ready(env : Envelope) : Nil
        super
      rescue ex : MessageStore::Error
        restore_shift(env) unless failed?
        raise ex
      end

      # Decode each envelope once. A QoS 0 message ends a durable batch
      # and stays at the head of the queue for the next delivery.
      def shift_delivery?(batch : Bool) : Envelope?
        env = shift? || return
        return env unless batch && (env.message.properties.delivery_mode || 0u8).zero?
        restore_shift(env)
        nil
      end

      def reserve_delivery(env : Envelope, qos : UInt8) : {UInt16, Bool}?
        @packet_ids.reserve(env.segment_position, qos)
      rescue ex : IO::Error | RuntimeError
        restore_shift(env)
        raise Error.new(@wfile, cause: ex)
      end

      # The lock still covers the shift. Preserve the DUP bit on retry.
      private def restore_shift(env : Envelope) : Nil
        sp = env.segment_position
        return requeue(sp) if env.redelivered
        @rfile.pos = sp.position
        @bytesize += sp.bytesize
        @size += 1
        @empty.set(false) if @size == 1
      end

      # Sync the ack (or removal of the last segment) before PUBREL or
      # the next durable delivery that can reuse this packet ID.
      def mark_delete_dirty(sp : SegmentPosition) : Nil
        @persister.try do |persister|
          if file = @acks[sp.segment]?
            persister.mark_dirty(file)
          else
            persister.mark_dirty(@msg_dir)
          end
        end
      end

      # A session never moves messages to a different queue. Removing an
      # empty segment now lets the PUBREL sync cover its directory entry.
      private def unlink_files(segment : MFile, acks : MFile?) : Nil
        delete_file(segment, including_meta: true)
        delete_file(acks) if acks
      end

      def close : Nil
        @packet_ids.close
        super
      end

      def delete
        @journal_path.try { |path| @replicator.try &.delete_file(path) }
        super
      end
    end
  end
end
