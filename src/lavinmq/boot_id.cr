require "./filesystem"

module LavinMQ
  # Tells whether the host rebooted since this node last wrote its data
  # directory. Only a reboot (power loss, kernel panic, hard reset) can drop
  # the page cache, and with it the order in which two writes reached the
  # disk; a process crash keeps both writes. Node local: never replicated,
  # and kept over a follower's full sync, see `Clustering::NODE_LOCAL_FILES`.
  module BootId
    FILE = ".boot_id"
    # The kernel's boot id. Settable for specs, which run on hosts without one.
    class_property source = "/proc/sys/kernel/random/boot_id"

    Log = LavinMQ::Log.for "boot_id"

    # Loads `data_dir` in the block, telling whether it was last written
    # before a reboot, then records the current boot if the block returns
    # true. Only once everything is recovered: until then a restart must count
    # as a reboot again.
    def self.load(data_dir : String, & : Bool -> Bool) : Nil
      store(data_dir) if yield rebooted?(data_dir)
    end

    # Whether the host rebooted since `store` last ran for `data_dir`. True
    # when that can't be told, which only costs duplicates: no kernel boot id
    # (not Linux), or no readable stored one. A data directory without one
    # holds no packet id log that the stored id has to vouch for, as both
    # came in the same release.
    def self.rebooted?(data_dir : String) : Bool
      current = self.current || return true
      stored = begin
        File.read(File.join(data_dir, FILE)).strip
      rescue IO::Error
        return true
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
      File.read(source).strip.presence
    rescue IO::Error
      nil
    end
  end
end
