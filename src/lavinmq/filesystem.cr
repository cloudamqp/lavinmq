require "./config"
require "./mfile"
require "../stdlib/libc"

module LavinMQ
  # Durable variants of directory entry changes. Data written through a file
  # isn't reachable after a crash until its directory entry is on disk too, so
  # renames and newly created directories fsync the directory they changed.
  # The fsyncs are skipped when `sync` is disabled.
  module FileSystem
    # A process restart preserves the kernel's page cache. A new boot
    # does not. Return nil when we cannot distinguish the two.
    def self.boot_id : String?
      {% if flag?(:linux) %}
        File.read("/proc/sys/kernel/random/boot_id").strip.presence
      {% elsif flag?(:darwin) %}
        buffer = uninitialized UInt8[64]
        size = LibC::SizeT.new(buffer.size)
        return unless LibC.sysctlbyname("kern.bootsessionuuid", buffer.to_unsafe, pointerof(size), nil, 0) == 0
        String.new(buffer.to_unsafe, size.to_i).rstrip('\0').presence
      {% end %}
    rescue IO::Error
      nil
    end

    # Whether `ex` is a failed syscall for lack of a free file descriptor,
    # either in this process (EMFILE) or system wide (ENFILE)
    def self.out_of_file_descriptors?(ex : Exception) : Bool
      ex.is_a?(SystemError) && ex.os_error.in?(Errno::EMFILE, Errno::ENFILE)
    end

    def self.syncfs(fd : Int32) : Nil
      {% if flag?(:linux) %}
        ret, errno = Fiber.syscall do
          {LibC.syncfs(fd), Errno.value}
        end
        raise IO::Error.from_os_error("syncfs", errno) if ret != 0
      {% else %}
        LibC.sync
      {% end %}
    end

    def self.fsync_dir(path : String) : Nil
      return unless Config.instance.sync?
      File.open(path, &.fsync)
    end

    def self.durable_rename(source : String, destination : String) : Nil
      File.open(source, &.fsync) if Config.instance.sync?
      File.rename(source, destination)
      fsync_rename_dirs(source, destination)
    end

    # Renames the open file in place, so the caller can keep using it under
    # its new path
    def self.durable_rename(source : File | MFile, destination : String) : Nil
      source.flush if source.is_a?(File)
      source.fsync if Config.instance.sync?
      source_path = source.path
      source.rename(destination)
      fsync_rename_dirs(source_path, destination)
    end

    # Atomically replaces `path` with what the block writes, via a tmp file
    def self.replace(path : String, & : File ->) : Nil
      tmp_path = "#{path}.tmp"
      begin
        File.open(tmp_path, "w") do |file|
          yield file
          durable_rename(file, path)
        end
      ensure
        File.delete?(tmp_path)
      end
    end

    # Like `Dir.mkdir_p`, but also fsyncs the parent of each created directory
    def self.mkdir_p(path : String) : Nil
      mkdir_p(path) { |parent| fsync_dir(parent) }
    end

    # Like `Dir.mkdir_p`, but yields the parent of each created directory,
    # outermost first, for the caller to make its new entry durable
    def self.mkdir_p(path : String, & : String ->) : Nil
      return if Dir.exists?(path)
      missing = [path]
      parent = File.dirname(path)
      until Dir.exists?(parent)
        missing << parent
        parent = File.dirname(parent)
      end
      missing.reverse_each do |dir|
        begin
          Dir.mkdir(dir)
        rescue File::AlreadyExistsError
          next
        end
        yield File.dirname(dir)
      end
    end

    private def self.fsync_rename_dirs(source : String, destination : String) : Nil
      return unless Config.instance.sync?
      source_dir = File.dirname(source)
      destination_dir = File.dirname(destination)
      fsync_dir(destination_dir)
      fsync_dir(source_dir) unless source_dir == destination_dir
    end
  end
end
