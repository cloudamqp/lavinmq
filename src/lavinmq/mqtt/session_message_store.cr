require "../message_store"

module LavinMQ
  module MQTT
    class SessionMessageStore < LavinMQ::MessageStore
      # Hold the store lock for the shift and release each envelope after use.
      def shift_leased? : Envelope?
        shift?.try &.lease
      end

      protected def delete_ready(env : Envelope) : Nil
        super
      rescue ex : MessageStore::Error
        raise ex if ex.is_a?(MessageStore::PartialDeleteError)
        sp = env.segment_position
        if env.redelivered
          requeue(sp)
        else
          # Requeue would mark the first delivery as a duplicate.
          @rfile.pos = sp.position
          @bytesize += sp.bytesize
          @size += 1
          @empty.set(false) if @size == 1
        end
        raise ex
      end

      # Only valid at startup. @deleted omits later deletions.
      def includes?(sp : SegmentPosition) : Bool
        @segments.has_key?(sp.segment) && !deleted?(sp.segment, sp.position)
      end

      # After the last ack, only a directory sync can persist the segment removal.
      def mark_delete_dirty(sp : SegmentPosition) : Nil
        persister = @persister || return
        if afile = @acks[sp.segment]?
          persister.mark_dirty(afile)
        else
          persister.mark_dirty(@msg_dir)
        end
      end

      # Keep the acks until the leader and in-sync followers persist the segment deletion.
      private def unlink_segment(id : UInt32) : Nil
        persister = @persister || return super
        acks = @acks[id]? || return super
        segment = @segments.delete(id) || return super
        @acks.delete(id)
        begin
          delete_file(segment)
        rescue ex
          persister.mark_dirty(acks)
          persister.mark_dirty(@msg_dir)
          segment.close(truncate_to_size: false)
          acks.close
          @log.error(exception: ex) { "Failed to unlink #{segment.path}, keeping its acknowledgements" }
          return
        end
        persister.unlink_acks_after_sync(acks, meta_file_name(segment))
      end

      private def unlink_files(segment : MFile, acks : MFile?) : Nil
        if (persister = @persister) && acks
          delete_file(segment)
          persister.unlink_acks_after_sync(acks, meta_file_name(segment))
        else
          delete_file(segment, including_meta: true)
          acks.try { |file| delete_file(file) }
        end
      end
    end
  end
end
