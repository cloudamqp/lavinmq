require "./stats"

module LavinMQ::AMQP
  module QueueStats
    include Stats

    macro included
      @unacked_count = Atomic(UInt32).new(0u32)
      @unacked_bytesize = Atomic(UInt64).new(0u64)

      rate_stats(
        {"ack", "deliver", "deliver_no_ack", "deliver_get", "confirm", "get", "get_no_ack", "publish", "redeliver", "reject", "return_unroutable", "dedup"},
        {"message_count", "unacked_count"})

      # Whether the last stats tick found nothing published, delivered or
      # acked since the tick before (see Stats#_stats_idle?). Written by the
      # stats loop, read by the fiber that unmaps idle message stores.
      @idle = Atomic(Bool).new(false)

      def update_rates(interval : Float64 = Config.instance.stats_interval / 1000.0) : Nil
        idle = _stats_idle?
        previous_def
        # Only written when it changes: idle objects must not dirty their cache lines
        @idle.set(idle, :relaxed) unless @idle.get(:relaxed) == idle
      end
    end

    # Whether the stats loop found the queue or session idle while files of
    # its message store may be mapped. Without a consumer nothing else unmaps
    # them, and one that is only published to now and then would keep its
    # write segment mapped. Any mapping counts, also one made by a read that
    # the stats don't see, like a basic.recover. Thread safe.
    def idle_mapped? : Bool
      @idle.get(:relaxed) && @msg_store.mapped?
    end

    # Unmaps the files of the message store if #idle_mapped?. Takes the lock
    # that guards the message store, which can block: not for the stats loop,
    # see VHost#unmap_idle_loop.
    def unmap_if_idle : Nil
      release_idle_memory if idle_mapped?
    end

    # Unmaps the message store's files, which are mapped again when used
    abstract def release_idle_memory : Nil

    def unacked_count
      @unacked_count.get(:relaxed)
    end

    def unacked_bytesize
      @unacked_bytesize.get(:relaxed)
    end

    def queue_stats_details
      unacked_count = unacked_count()
      unacked_bytesize = unacked_bytesize()
      unacked_avg_bytes = unacked_count.zero? ? 0u64 : unacked_bytesize//unacked_count

      {
        unacked:                      unacked_count,
        messages_unacknowledged:      unacked_count,
        unacked_bytes:                unacked_bytesize,
        message_bytes_unacknowledged: unacked_bytesize,
        unacked_avg_bytes:            unacked_avg_bytes,
      }
    end
  end
end
