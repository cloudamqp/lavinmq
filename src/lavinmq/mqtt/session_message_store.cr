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

      # QoS 1 needs its packet id only as long as the message lives. Keep
      # both events in the segment's ack file. An ordinary ack is a position
      # in an Int32-sized segment. The two words of a send have the high bit
      # set so neither can be mistaken for an ack.
      private TAG = 0x8000_0000u32
      @recovered : Hash(SegmentPosition, UInt16)?

      private def map_ack_file(path : String) : AckFile
        return super unless @durable
        AckFile.new(path, 16 * 1024)
      end

      # Most MQTT sessions only ever touch the first page. Grow geometrically
      # instead of allocating a segment's worth of records on the first sync.
      private def ack_file(id, bytes) : AckFile
        old = @acks[id]
        return old if old.size + bytes <= old.capacity || !@durable
        file = AckFile.new(old.path, Math.max(old.capacity * 2, old.size + bytes))
        begin
          # The old mapping left the file padded to its capacity. Expose
          # only the written prefix to a joining follower.
          file.resize(old.size)
          file.ack_count = old.ack_count
          file.advise(MFile::Advice::Random)
          @replicator.try &.register_file(file)
        rescue ex
          file.close(truncate_to_size: false)
          raise ex
        end
        @acks[id] = file
        old.close(truncate_to_size: false)
        file
      end

      private def id_word(pos : UInt32, id : UInt16) : UInt32
        check = (pos ^ (pos >> 16) ^ id) & 0x7fff
        TAG | (check << 16) | id
      end

      private def write_delivery(file, pos, id) : Nil
        file.write_bytes(TAG | pos)
        file.write_bytes(id_word(pos, id))
      end

      # One append and sync request per segment, even when the delivery
      # batch straddles a segment boundary. Retries reuse their original record.
      def record_qos1(batch) : Nil
        i = 0
        while i < batch.size
          seg = batch[i].sp.segment
          file = ack_file(seg, (batch.size - i) * sizeof(UInt64))
          offset = file.size
          while i < batch.size && batch[i].sp.segment == seg
            delivery = batch[i]
            i += 1
            next if delivery.reused
            id = delivery.packet_id || raise "Missing outbound id"
            write_delivery(file, delivery.sp.position, id)
          end
          next if file.size == offset
          @replicator.try &.append(file.path, offset, file.size - offset)
          @persister.try &.mark_dirty(file)
        end
      rescue ex : IO::Error | RuntimeError
        raise PacketIdLog::Error.new("Could not persist QoS 1 deliveries: #{ex.message}", cause: ex)
      end

      private def read_ack(file, seg, pos, acked) : Int32
        sp = SegmentPosition.new(seg, pos & ~TAG, 0u32)
        if pos & TAG == 0
          @recovered.try &.delete(sp)
          return super
        end
        word = file.read_bytes(UInt32)
        if word.zero?
          # A torn final reservation can be followed by sparse padding.
          # Never truncate past a later ack or a live packet id.
          offset = file.pos - 8
          while byte = file.read_byte
            raise PacketIdLog::Error.new("Corrupt delivery at #{file.path}:#{offset}") unless byte.zero?
          end
          return 0
        end
        id = word.to_u16!
        if id.zero? || id_word(sp.position, id) != word
          raise PacketIdLog::Error.new("Invalid QoS 1 delivery in #{file.path} at #{file.pos - 8}")
        end
        @durable_acks = true
        (@recovered ||= Hash(SegmentPosition, UInt16).new)[sp] = id
        sizeof(UInt64)
      end

      # A crash can persist a reservation beyond the end of its segment.
      # Remove it on disk before a new message can reuse the position.
      private def prune_orphaned_acks : Nil
        super
        return unless pending = @recovered
        damaged = Set(UInt32).new
        pending.reject! do |sp, _|
          next false if includes?(sp)
          damaged << sp.segment
          true
        end
        damaged.each { |seg| rewrite_ack_file(seg, @deleted[seg]? || [] of UInt32) }
      end

      private def write_ack_records(file, seg, positions) : Nil
        super
        @recovered.try &.each do |sp, id|
          write_delivery(file, sp.position, id) if sp.segment == seg && includes?(sp)
        end
      end

      def restore_qos1(ids : OutboundPacketIds) : Nil
        return unless pending = @recovered
        @persister.try &.mark_recovered
        pending.each { |sp, id| ids.restore(id, sp, qos1: true) }
        @recovered = nil
      end

      # Consume exactly the head returned by first? without parsing it twice.
      # The caller holds the lock from first? through this call and must
      # release the lease even if persisting or sending the batch fails.
      def shift_leased(env : Envelope) : MFile
        segment = if env.redelivered
                    @requeued.shift?
                    @segments[env.segment_position.segment]
                  else
                    @rfile.seek(env.segment_position.bytesize, IO::Seek::Current)
                    @rfile
                  end
        @bytesize -= env.segment_position.bytesize
        @size -= 1
        @empty.set(true) if @size.zero?
        segment.lease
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
        segment = @segments[sp.segment]? || return false
        sp.position < segment.size && !deleted?(sp.segment, sp.position)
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
