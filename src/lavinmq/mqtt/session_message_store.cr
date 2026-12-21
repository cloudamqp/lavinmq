require "../message_store"

module LavinMQ
  module MQTT
    # A session's message store
    class SessionMessageStore < LavinMQ::MessageStore
      # Like `shift_with_lease?`, for a caller that holds several messages at
      # once: call under the store's lock, and `Envelope#release` each one.
      def shift_leased? : Envelope?
        shift?.try &.lease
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

      # Makes the delete of `sp` part of the next persister drain. When the
      # delete emptied the segment, its files were unlinked instead, which
      # only the directory's sync makes durable.
      def mark_delete_dirty(sp : SegmentPosition) : Nil
        persister = @persister || return
        if afile = @acks[sp.segment]?
          persister.mark_dirty(afile)
        else
          persister.mark_dirty(@msg_dir)
        end
      end

      # Only called after every message in the segment has an ack. Delete
      # the segment first, then let the existing persister retire its ack
      # file and metadata once followers have synced the directory too.
      # Otherwise a crash can restore the payload after we sent PUBREL.
      private def unlink_segment(id : UInt32) : Nil
        persister = @persister || return super
        acks = @acks[id]? || return super
        segment = @segments.delete(id) || return super
        @acks.delete(id)
        begin
          delete_file(segment)
        rescue ex
          # The ack was appended and replicated already. Keep the complete
          # ack file for startup recovery rather than retrying the ack.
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
        delete_file(segment, including_meta: true)
        acks.try { |file| delete_file(file) }
      end
    end
  end
end
