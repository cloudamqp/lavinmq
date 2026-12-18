require "./filesystem"
require "./logger"

{% if flag?(:linux) %}
  lib LibC
    SYNC_FILE_RANGE_WRITE = 2u32
    fun sync_file_range(fd : Int, offset : OffT, nbytes : OffT, flags : UInt) : Int
  end
{% end %}

module LavinMQ
  # Syncs many files with their writeback overlapping instead of one fsync
  # after another
  module FileSync
    DEFAULT_SYNCFS_THRESHOLD = 64

    # Files above which a sync covers the whole filesystem instead. Without a
    # cache flush to save, as on a write-through disk, syncfs only adds writes.
    def self.syncfs_threshold(config : Config, write_through : Bool) : Int32
      config.syncfs_threshold || (write_through ? Int32::MAX : DEFAULT_SYNCFS_THRESHOLD)
    end

    # Whether the disk holding *path* reports write through. False where it
    # can't be found, e.g. on btrfs or overlayfs.
    def self.write_through?(path : String) : Bool
      {% if flag?(:linux) %}
        return false unless LibC.stat(path, out st) == 0
        disk = File.realpath("/sys/dev/block/#{dev_id(st.st_dev)}")
        # A partition has no queue of its own
        {disk, File.dirname(disk)}.each do |dir|
          file = File.join(dir, "queue", "write_cache")
          return File.read(file).strip == "write through" if File.exists?(file)
        end
      {% end %}
      false
    rescue File::Error
      false
    end

    # major:minor as glibc splits a dev_t
    def self.dev_id(dev) : String
      dev = dev.to_u64
      major = ((dev >> 8) & 0xfff) | ((dev >> 32) & ~0xfff_u64)
      minor = (dev & 0xff) | ((dev >> 12) & 0xffffff00_u64)
      "#{major}:#{minor}"
    end

    # Bounds the descriptors a large sync holds open
    SYNC_CHUNK = 64

    # Syncs *paths*, skipping missing ones. Out of file descriptors it yields
    # for the caller to sync the whole filesystem instead and returns true.
    def self.sync(paths : Enumerable(String), &) : Bool
      return false if paths.empty?
      files = Array(File).new
      begin
        paths.each do |path|
          begin
            files << File.open(path)
          rescue File::NotFoundError
          end
          sync_chunk(files) if files.size >= SYNC_CHUNK
        end
        sync_chunk(files)
      ensure
        files.each { |f| f.close rescue nil }
      end
      false
    rescue ex : IO::Error | RuntimeError
      raise ex unless FileSystem.out_of_file_descriptors?(ex)
      Log.warn { "Out of file descriptors, syncing the whole data dir instead: #{ex.message}" }
      yield
      true
    end

    private def self.sync_chunk(files : Array(File)) : Nil
      return if files.empty?
      dirs = files.map(&.info.directory?)
      # In Fiber.syscall like FileSystem.syncfs, so other fibers of the
      # default context keep running while the syncs block
      failed, errno, op = Fiber.syscall { sync_fds(files, dirs) }
      raise IO::Error.from_os_error(op, errno, target: failed) if failed
    ensure
      files.each { |f| f.close rescue nil }
      files.clear
    end

    # Raw syscalls only, as it runs in Fiber.syscall. Returns the file that
    # failed, if any.
    private def self.sync_fds(files : Array(File), dirs : Array(Bool)) : {File?, Errno, String}
      {% if flag?(:linux) %}
        files.each do |f|
          next if LibC.sync_file_range(f.fd, 0, 0, LibC::SYNC_FILE_RANGE_WRITE) == 0
          # Only write errors count: if it's unsupported or blocked, the sync
          # below still works
          errno = Errno.value
          return {f, errno, "sync_file_range"} if errno.eio? || errno.enospc? || errno.edquot?
        end
      {% end %}
      files.each_with_index do |f, i|
        # A directory's entries are metadata
        ret = dirs[i] ? LibC.fsync(f.fd) : LibC.fdatasync(f.fd)
        return {f, Errno.value, dirs[i] ? "fsync" : "fdatasync"} unless ret == 0
      end
      {nil, Errno::NONE, ""}
    end
  end
end
