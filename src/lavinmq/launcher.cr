require "log"
require "file"
require "systemd"
require "../stdlib/io_buffered"
require "../stdlib/fiber"
require "./broker_service"
require "./data_dir_lock"
require "./pidfile"
require "./clustering/etcd_runner"
require "./clustering/raft_runner"
require "./standalone_runner"
require "./memory_pressure_reclaimer"

module LavinMQ
  class Launcher
    Log              = LavinMQ::Log.for "launcher"
    SHUTDOWN_TIMEOUT = 10.seconds
    @shutdown_signal_received = Atomic(Bool).new(false)
    # The signal handler waits for #run before forcing a process exit.
    @run_done = Channel(Nil).new
    @data_dir_lock : DataDirLock?
    @shutdown_started = Atomic(Bool).new(false)
    @shutdown_done = Channel(Nil).new
    @runner : Runner
    @service : BrokerService

    def initialize(@config : Config)
      print_environment_info
      print_max_map_count
      fd_limit = System.maximize_fd_limit
      Log.info { "FD limit: #{fd_limit}" }
      if fd_limit < 1025
        Log.warn { "The file descriptor limit is very low, consider raising it." }
        Log.warn { "You need one for each connection and two for each durable queue, and some more." }
      end
      Dir.mkdir_p @config.data_dir
      acquire_data_dir_lock if @config.data_dir_lock?
      print_data_dir_read_ahead

      @runner = build_runner
      @service = BrokerService.new(@config, @runner)
      setup_signal_traps
      monitor_memory_pressure
      GCPauseRecorder.install
    end

    private def build_runner : Runner
      return StandaloneRunner.new unless @config.clustering?

      Log.info { "Clustering backend: #{@config.clustering_backend_name}" }
      case @config.clustering_backend
      in .etcd?    then Clustering::EtcdRunner.new(@config)
      in .builtin? then Clustering::RaftRunner.new(@config)
      end
    end

    def run
      # Bind the configured listeners before starting the broker or campaigning.
      begin
        @service.bind
        @runner.bind
      rescue ex
        @service.close
        abort "Error: #{ex.message}"
      end

      @runner.run(@service)
      # A runner can return while the shutdown fiber is still closing the
      # broker or storing replication checksums. Keep the data dir locked.
      @shutdown_done.receive? if @shutdown_started.get
      @data_dir_lock.try &.release
    ensure
      @run_done.close
    end

    def shutdown
      return if @shutdown_started.swap(true)
      begin
        Log.warn { "Stopping" }
        SystemD.notify_stopping
        @runner.shutdown(@service)
      ensure
        @shutdown_done.close
      end
    end

    # Exits if another process holds the lock, before the server or the
    # replication client touches the data directory
    private def acquire_data_dir_lock
      lock = DataDirLock.new(@config.data_dir)
      lock.acquire
      @data_dir_lock = lock
    rescue ex : DataDirLock::Error
      abort "Error: #{ex.message}"
    end

    private def print_environment_info
      LavinMQ::BUILD_INFO.each_line do |line|
        Log.info { line }
      end
      {% unless flag?(:release) %}
        Log.warn { "Not built in release mode" }
      {% end %}
      Log.info { "Parallelism: #{Fiber::ExecutionContext.default.capacity}" }
      {% if flag?(:patched_libgc) %}
        Log.info { "libgc #{GC::LIBGC_VERSION}, mark stack growth: #{LibGC.get_grow_mark_stack == 1 ? "on" : "off"}" }
      {% end %}
      Log.info { "PID: #{Process.pid}" }
      # we do this here to have nice consistent logging
      Pidfile.new(@config.pidfile).acquire unless @config.pidfile.empty?
      Log.info { "Config file: #{@config.config_file}" } unless @config.config_file.empty?
      Log.info { "Data directory: #{@config.data_dir}" }
    end

    private def print_max_map_count
      {% if flag?(:linux) %}
        max_map_count = File.read("/proc/sys/vm/max_map_count").to_i
        Log.info { "Max mmap count: #{max_map_count}" }
        if max_map_count < 100_000
          Log.warn { "The max mmap count limit is very low, consider raising it." }
          Log.warn { "The limits should be higher than the maximum of # connections * 2 + # consumer * 2 + # queues * 4" }
          Log.warn { "sysctl -w vm.max_map_count=1000000" }
        end
      {% end %}
    end

    READ_AHEAD_WARN_KB = 1024

    # The first write fault in a new segment reads ahead up to read_ahead_kb
    # of it synchronously, in the publish path, which with a large readahead
    # and a full page cache stalls publishers at every segment rollover.
    private def print_data_dir_read_ahead
      {% if flag?(:linux) %}
        device, read_ahead_kb = data_dir_read_ahead || return
        Log.info { "Data directory read ahead: #{read_ahead_kb} KiB (#{device})" }
        if read_ahead_kb > READ_AHEAD_WARN_KB
          Log.warn { "The read ahead of the data directory's block device is large, it can cause latency spikes on segment rollover." }
          Log.warn { "Consider lowering it, e.g. to the kernel default: echo 128 > /sys/block/#{device}/queue/read_ahead_kb" }
        end
      {% end %}
    end

    # Looks up the block device of the data dir in sysfs, returns its name and
    # read ahead in KiB. Returns nil for file systems without one (tmpfs,
    # overlayfs, NFS, btrfs subvolumes etc.).
    private def data_dir_read_ahead : Tuple(String, Int32)?
      {% if flag?(:linux) %}
        return if LibC.stat(@config.data_dir.check_no_null_byte, out stat) != 0
        dev = stat.st_dev.to_u64
        major = ((dev >> 8) & 0xfff) | ((dev >> 32) & ~0xfff_u64)
        minor = (dev & 0xff) | ((dev >> 12) & ~0xff_u64)
        sys_dev = File.realpath("/sys/dev/block/#{major}:#{minor}")
        # Partitions share the queue of their disk
        sys_dev = File.dirname(sys_dev) if File.exists?(File.join(sys_dev, "partition"))
        {File.basename(sys_dev), File.read(File.join(sys_dev, "queue", "read_ahead_kb")).strip.to_i}
      {% end %}
    rescue ex : File::Error | ArgumentError
      Log.debug { "Could not read data directory read ahead: #{ex.message}" }
      nil
    end

    private def dump_debug_info
      puts "GC"
      ps = GC.prof_stats
      puts "  heap size: #{ps.heap_size.humanize_bytes}"
      puts "  free bytes: #{ps.free_bytes.humanize_bytes}"
      puts "  unmapped bytes: #{ps.unmapped_bytes.humanize_bytes}"
      puts "  allocated since last GC: #{ps.bytes_since_gc.humanize_bytes}"
      puts "  allocated before last GC: #{ps.bytes_before_gc.humanize_bytes}"
      puts "  non garbage collectable bytes: #{ps.non_gc_bytes.humanize_bytes}"
      puts "  garbage collection cycle number: #{ps.gc_no}"
      puts "  marker threads: #{ps.markers_m1}"
      puts "  reclaimed bytes during last GC: #{ps.bytes_reclaimed_since_gc.humanize_bytes}"
      puts "  reclaimed bytes before last GC: #{ps.reclaimed_bytes_before_gc.humanize_bytes}"
      puts "Fibers:"
      total_stack = 0_u64
      Fiber.list do |f|
        if stack = f.stack_used
          total_stack += stack
          puts "  #{f.inspect}: #{stack.humanize_bytes}"
        else
          puts "  #{f.inspect}: running"
        end
      end
      puts "  total stack used (excluding running fibers): #{total_stack.humanize_bytes}"
      IO::BufferPool.all.each do |pool|
        stats = pool.stats
        puts "Buffer pool (#{stats[:buffer_size].humanize_bytes} buffers)"
        puts "  threads: #{stats[:threads]}"
        puts "  available: #{stats[:available]}"
        puts "  allocated: #{stats[:allocated]}"
        puts "  reused: #{stats[:reused]}"
        puts "  released: #{stats[:released]}"
        puts "  dropped: #{stats[:dropped]}"
      end
      STDOUT.flush
    end

    private def run_gc
      STDOUT.puts "Garbage collecting"
      STDOUT.flush
      GC.collect
    end

    private def reload_server
      SystemD.notify_reloading
      if @config.config_file.empty?
        Log.info { "No configuration file to reload" }
      else
        Log.info { "Reloading configuration file '#{@config.config_file}'" }
        reload_config
      end
      SystemD.notify_ready
    end

    private def reload_config
      @config.reload
    rescue ex : Config::Error
      Log.warn { "Invalid configuration, keeping the running configuration: #{ex.message}" }
    else
      @service.reload
    end

    # Let the main fiber exit after #run returns so logging stays available
    # throughout shutdown. A second signal forces an immediate exit.
    private def handle_shutdown_signal
      if @shutdown_signal_received.swap(true)
        log_fibers
        exit 1
      end

      shutdown
      select
      when @run_done.receive?
        return
      when timeout(SHUTDOWN_TIMEOUT)
        Log.warn { "Shutdown didn't finish in #{SHUTDOWN_TIMEOUT.total_seconds}s, exiting" }
      end
      log_fibers
      Fiber.yield
      exit 0
    end

    private def log_fibers
      Log.info { "Fibers: " }
      Fiber.list { |f| Log.info { f.inspect } }
    end

    private def monitor_memory_pressure
      # systemd.cr's own startup line is filtered out with its per-event lines
      watch = ENV["MEMORY_PRESSURE_WATCH"]?
      Log.info { "Monitoring memory pressure on #{watch}" } if watch && watch != "/dev/null"
      reclaimer = MemoryPressureReclaimer.new(@config)
      SystemD::MemoryPressure.monitor { reclaimer.on_pressure }
    end

    private def setup_signal_traps
      Signal::USR1.trap { dump_debug_info }
      Signal::USR2.trap { run_gc }
      Signal::HUP.trap { reload_server }
      Signal::INT.trap { handle_shutdown_signal }
      Signal::TERM.trap { handle_shutdown_signal }
      Signal::SEGV.reset # Let the OS generate a coredump
    end
  end
end
