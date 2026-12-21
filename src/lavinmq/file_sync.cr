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

    # Syncs many files through raw descriptors, reusing its buffers between
    # calls. Not thread safe: each caller owns one.
    class Syncer
      @fds = Array(Int32).new(SYNC_CHUNK)
      @dirs = Array(Bool).new(SYNC_CHUNK)
      @paths = Array(String).new(SYNC_CHUNK)

      # Syncs *paths*, skipping missing ones. Out of file descriptors it
      # yields for the caller to sync the whole filesystem instead and
      # returns true.
      def sync(paths : Enumerable(String), &) : Bool
        return false if paths.empty?
        begin
          paths.each do |path|
            fd = LibC.open(path.check_no_null_byte, LibC::O_RDONLY | LibC::O_CLOEXEC)
            if fd < 0
              errno = Errno.value
              next if errno.enoent?
              if errno.emfile? || errno.enfile?
                Log.warn { "Out of file descriptors, syncing the whole data dir instead: #{errno.message}" }
                close_all
                yield
                return true
              end
              raise IO::Error.from_os_error("open", errno, target: path)
            end
            @fds << fd
            @paths << path
            @dirs << directory?(fd, path)
            sync_chunk if @fds.size >= SYNC_CHUNK
          end
          sync_chunk
        ensure
          close_all
        end
        false
      end

      private def directory?(fd : Int32, path : String) : Bool
        raise IO::Error.from_errno("fstat", target: path) unless LibC.fstat(fd, out st) == 0
        st.st_mode & LibC::S_IFMT == LibC::S_IFDIR
      end

      private def sync_chunk : Nil
        return if @fds.empty?
        # In Fiber.syscall like FileSystem.syncfs, so other fibers of the
        # default context keep running while the syncs block
        failed, errno, op = Fiber.syscall { sync_fds }
        raise IO::Error.from_os_error(op, errno, target: @paths[failed]) if failed
      ensure
        close_all
      end

      # Raw syscalls only, as it runs in Fiber.syscall. Returns the index of
      # the descriptor that failed, if any.
      private def sync_fds : {Int32?, Errno, String}
        {% if flag?(:linux) %}
          # A single file has no writeback to overlap with
          if @fds.size > 1
            @fds.each_with_index do |fd, i|
              next if LibC.sync_file_range(fd, 0, 0, LibC::SYNC_FILE_RANGE_WRITE) == 0
              # Only write errors count: if it's unsupported or blocked, the
              # sync below still works
              errno = Errno.value
              return {i, errno, "sync_file_range"} if errno.eio? || errno.enospc? || errno.edquot?
            end
          end
        {% end %}
        @fds.each_with_index do |fd, i|
          # A directory's entries are metadata
          ret = @dirs[i] ? LibC.fsync(fd) : LibC.fdatasync(fd)
          return {i, Errno.value, @dirs[i] ? "fsync" : "fdatasync"} unless ret == 0
        end
        {nil, Errno::NONE, ""}
      end

      private def close_all : Nil
        @fds.each { |fd| LibC.close(fd) }
        @fds.clear
        @dirs.clear
        @paths.clear
      end
    end
  end
end
