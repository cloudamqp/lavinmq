require "../stdlib/gc"
require "./logger"
require "./config"

module LavinMQ
  # Reacts to systemd memory pressure events by collecting and returning free
  # heap memory to the OS, but only when at least `memory_pressure_gc_min_reclaim`
  # percent of the heap is reclaimable, and at most once per
  # `memory_pressure_gc_interval`, as each collection stops the world. libgc
  # only unmaps blocks that have been free for more than one collection, so
  # under sustained pressure memory comes back by the second collection.
  #
  # Only called from the single systemd memory pressure monitor thread, so
  # `@last_collect` isn't shared. The limits are read from the config on every
  # event, so a reload applies them. A reload writes them on another thread,
  # but they're aligned Int32s: an event sees the old or the new value, at
  # worst a new interval with the old percentage.
  class MemoryPressureReclaimer
    Log = LavinMQ::Log.for "memory_pressure"

    @last_collect : Time::Instant? = nil

    def initialize(@config : Config = Config.instance)
    end

    # Returns true if it collected
    def on_pressure(now : Time::Instant = Time.instant, stats : GC::Stats = GC.stats) : Bool
      if last = @last_collect
        return false if now - last < @config.memory_pressure_gc_interval.seconds
      end
      min_reclaim_percent = @config.memory_pressure_gc_min_reclaim
      return false if (stats.free_bytes + stats.bytes_since_gc) * 100 < stats.heap_size * min_reclaim_percent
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
