require "systemd"
require "../stdlib/gc"
require "./logger"
require "./config"

module LavinMQ
  # Reacts to systemd memory pressure events by collecting and returning free
  # heap memory to the OS. Each collection stops the world, for longer the
  # bigger the live heap, so after one that paused for P the next waits at
  # least P * 100 / `memory_pressure_gc_max_pause`, keeping these collections
  # to that share of the time. The kernel sends at most one event per pressure
  # window (2 s with systemd's default), so small heaps collect on every event.
  # It only collects when `memory_pressure_gc_min_reclaim` bytes are free or
  # allocated since the last collection. Both libgc and the collector built
  # with `make GC=lavinmq` only unmap blocks that have been free for more than
  # one collection, so memory comes back by the second collection.
  #
  # Only called from the single systemd memory pressure monitor thread, so
  # `@last_collect` and `@last_pause` aren't shared. The settings are read from
  # the config on every event, so a reload applies them. A reload writes them
  # on another thread, but they're aligned integers: an event sees the old or
  # the new value of each.
  class MemoryPressureReclaimer
    Log = LavinMQ::Log.for "memory_pressure"

    @last_collect : Time::Instant? = nil
    @last_pause = Time::Span.zero

    def initialize(@config : Config = Config.instance)
    end

    # Start once at broker startup. The monitor runs for the life of the process.
    def monitor : Nil
      # systemd.cr's own startup line is filtered out with its per-event lines
      watch = ENV["MEMORY_PRESSURE_WATCH"]?
      Log.info { "Monitoring memory pressure on #{watch}" } if watch && watch != "/dev/null"
      SystemD::MemoryPressure.monitor { on_pressure }
    end

    # Returns true if it collected
    def on_pressure(now : Time::Instant = Time.instant, stats : GC::Stats = GC.stats) : Bool
      max_pause = @config.memory_pressure_gc_max_pause
      return false unless max_pause.positive?
      if last = @last_collect
        return false if now - last < @last_pause * 100 / max_pause
      end
      return false if stats.free_bytes + stats.bytes_since_gc < @config.memory_pressure_gc_min_reclaim
      @last_collect = now
      @last_pause = pause = collect
      after = GC.stats
      returned = after.unmapped_bytes > stats.unmapped_bytes ? after.unmapped_bytes - stats.unmapped_bytes : 0_u64
      Log.info do
        "Collected on memory pressure in #{pause.total_milliseconds.round(1)} ms, " \
        "returned #{returned.humanize_bytes} to the OS, heap #{after.heap_size.humanize_bytes}"
      end
      true
    end

    # Returns how long the world was stopped
    protected def collect : Time::Span
      started = Time.instant
      {% if flag?(:gc_none) %}
        # Without libgc: the collector built with `make GC=lavinmq` unmaps in
        # every collection. This also times its sweep, which doesn't stop the
        # world, so the next collection waits a little longer than it has to.
        GC.collect
      {% else %}
        LibGC.gcollect_and_unmap
      {% end %}
      started.elapsed
    end
  end
end
