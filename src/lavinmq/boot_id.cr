require "./filesystem"

module LavinMQ
  # Tells whether the host rebooted since this node last wrote its data
  # directory. Only a reboot (power loss, kernel panic, hard reset) can drop
  # the page cache, and with it the order in which two writes reached the
  # disk; a process crash keeps both writes. Node local: never replicated,
  # and kept over a follower's full sync, see `Clustering::NODE_LOCAL_FILES`.
  module BootId
    FILE   = ".boot_id"
    SOURCE = "/proc/sys/kernel/random/boot_id"

    Log = LavinMQ::Log.for "boot_id"

    @@loading_after_reboot = false

    # True while `load` loads a data directory last written before a reboot
    def self.loading_after_reboot? : Bool
      @@loading_after_reboot
    end

    # Loads `data_dir` in the block, telling whether it was last written
    # before a reboot, then records the current boot. Only once everything is
    # loaded: until then a crash must count as a reboot again.
    def self.load(data_dir : String, & : -> T) : T forall T
      @@loading_after_reboot = rebooted?(data_dir)
      result = begin
        yield
      ensure
        @@loading_after_reboot = false
      end
      store(data_dir)
      result
    end

    # Whether the host rebooted since `store` last ran for `data_dir`. False
    # when that can't be told: no stored id (a new data directory, or one
    # from a release that had no such file) or no boot id (not Linux).
    def self.rebooted?(data_dir : String) : Bool
      current = self.current || return false
      stored = begin
        File.read(File.join(data_dir, FILE)).strip
      rescue File::NotFoundError
        return false
      end
      # An empty or torn file counts as another boot's
      stored != current
    end

    # Records the current boot, once the data directory is consistent with
    # it: after a leader loaded it, or a follower synchronised it
    def self.store(data_dir : String) : Nil
      current = self.current || return
      FileSystem.replace(File.join(data_dir, FILE), &.print(current))
    rescue ex : IO::Error
      # The next start then counts as a reboot, which only costs duplicates
      Log.warn(exception: ex) { "Could not write #{FILE}" }
    end

    private def self.current : String?
      File.read(SOURCE).strip.presence
    rescue IO::Error
      nil
    end
  end
end
