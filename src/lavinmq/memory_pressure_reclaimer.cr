require "../stdlib/gc"
require "./logger"

module LavinMQ
  # Reacts to systemd memory pressure events by collecting and returning free
  # heap memory to the OS, but only when that's likely to give back a
  # meaningful amount, and at most once per `min_interval`, as each
  # collection stops the world. libgc only unmaps blocks that have been free
  # for more than one collection, so under sustained pressure memory comes
  # back by the second collection.
  #
  # Not thread safe: only called from the single systemd memory pressure
  # monitor thread.
  class MemoryPressureReclaimer
    Log = LavinMQ::Log.for "memory_pressure"

    @last_collect : Time::Instant? = nil

    def initialize(@min_interval : Time::Span = 30.seconds, @min_reclaim_ratio : Float64 = 0.1)
    end

    # Returns true if it collected
    def on_pressure(now : Time::Instant = Time.instant, stats : GC::Stats = GC.stats) : Bool
      if last = @last_collect
        return false if now - last < @min_interval
      end
      return false if stats.free_bytes + stats.bytes_since_gc < stats.heap_size * @min_reclaim_ratio
      @last_collect = now
      started = Time.instant
      LibGC.gcollect_and_unmap
      pause = started.elapsed
      after = GC.stats
      returned = after.unmapped_bytes > stats.unmapped_bytes ? after.unmapped_bytes - stats.unmapped_bytes : 0_u64
      Log.info do
        "Collected on memory pressure in #{pause.total_milliseconds.round(1)} ms, " \
        "returned #{returned.humanize_bytes} to the OS, heap #{after.heap_size.humanize_bytes}"
      end
      true
    end
  end
end
