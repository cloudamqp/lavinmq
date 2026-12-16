lib LibC
  MS_ASYNC       = 1
  MREMAP_MAYMOVE = 1
  {% if flag?(:linux) %}
    MS_SYNC = 0x0004
    fun mremap(addr : Void*, old_len : SizeT, new_len : SizeT, flags : Int) : Void*
  {% else %}
    MS_SYNC = 0x0010
  {% end %}
  fun munmap(addr : Void*, len : SizeT) : Int
  fun msync(addr : Void*, len : SizeT, flags : Int) : Int
  fun truncate(path : Char*, length : OffT) : Int
end

# Memory mapped file
# If no `capacity` is given the file is open in read only mode and
# `capacity` is set to the current file size.
# If the process crashes the file will be `capacity` large,
# not `size` large, only on graceful close is the file truncated to its `size`.
# The file does not expand further than initial `capacity`, unless manually expanded.
#
# A file that isn't accessed for a while can give up its mapping with `#unmap`
# and stay open: it keeps its `size`, `pos` and `capacity`, and is mapped again
# by the next access. See `#unmap` for what the caller has to guarantee.
class MFile < IO
  private PAGE_SIZE = LibC.sysconf(LibC::SC_PAGESIZE)

  # One PTE page table maps PAGE_SIZE / sizeof(pte_t) entries, 8 bytes each on
  # 64-bit: 2 MiB with 4K pages, 512 MiB with 64K pages.
  PMD_SIZE = PAGE_SIZE.to_i64 * (PAGE_SIZE // 8)

  # madvise(MADV_DONTNEED) over PMD_SIZE or more lets the kernel reclaim the
  # emptied page table, and that reclaim flushes the TLB at the wrong address on
  # Linux 7.0.0-rc1 through 7.1.8 (CVE-2026-74674). Whatever maps that address
  # next then faults in a loop. The check is `>=`, so one page under is the
  # largest safe call. Only DontNeed zaps PTEs; the other advices set VMA flags,
  # where chunking would needlessly split the VMA.
  DONTNEED_CHUNK_SIZE = PMD_SIZE - PAGE_SIZE

  getter pos : Int64 = 0i64
  getter size : Int64 = 0i64
  getter capacity : Int64 = 0i64
  # Bytes the file occupies on disk as of open. A segment a crash left at
  # its capacity is sparse past its data, and reading the hole would only
  # zero-fill page cache
  getter allocated_size : Int64 = 0i64
  getter path : String
  @buffer : Pointer(UInt8)
  @deleted = Atomic(Bool).new(false)
  @closed = Atomic(Bool).new(false)
  # Open but without a mapping, see #unmap. @buffer is dangling while set.
  @unmapped = Atomic(Bool).new(false)
  # The access pattern last advised, for the mapping that replaces one that
  # was unmapped, see #advise
  @access_pattern = Advice::Normal
  # Set on the first write after a sync so the Persister registers the file
  # for msync at most once per sync cycle
  @needs_msync = Atomic(Bool).new(false)
  # Whether open created the inode, so its directory entry needs an fsync too
  @created = Atomic(Bool).new(false)
  # Held while msyncing and while unmapping or mapping (close/truncate/unmap/
  # remap), as msync runs on the Persister's thread
  @mapping_lock = Mutex.new(:unchecked)
  # Readers still using the mapping, see #lease and #close
  @leases = Atomic(Int32).new(0)
  @close_requested = Atomic(Bool).new(false)
  @@mmap_count = Atomic(Int64).new(0)

  def self.mmap_count : Int64
    @@mmap_count.get(:relaxed)
  end

  def closed?
    @closed.get(:acquire)
  end

  def deleted?
    @deleted.get(:acquire)
  end

  # True after #unmap until the next access maps the file again
  def unmapped? : Bool
    @unmapped.get(:acquire)
  end

  # False while unmapped and after the mapping is closed
  def mapped? : Bool
    !unmapped? && !closed?
  end

  # Map a file, if no capacity is given the file must exists and
  # the file will be mapped as readonly
  # The file won't be truncated if the capacity is smaller than current size
  def initialize(@path : String, capacity : Int? = nil, @writeonly = false)
    @readonly = capacity.nil?
    raise ArgumentError.new("can't be both read only and write only") if @readonly && @writeonly
    fd = open_fd
    begin
      stat_file(fd)
      @capacity = capacity ? Math.max(capacity.to_i64, @size) : @size
      if @capacity > @size
        code = LibC.ftruncate(fd, @capacity)
        raise File::Error.from_errno("Error truncating file", file: @path) if code < 0
      end
      @buffer = mmap(fd, @capacity)
    ensure
      # Close FD after mmap, we don't need it anymore
      close_fd(fd)
    end
  end

  def self.open(path, capacity : Int? = nil, writeonly = false, & : self -> _)
    mfile = new(path, capacity, writeonly)
    begin
      yield mfile
    ensure
      mfile.close
    end
  end

  def inspect(io : IO)
    io << "#<" << self.class << ": " << "@path=" << @path << " @size=" << @size << ">"
  end

  private def open_fd
    path = @path.check_no_null_byte
    perms = 0o644
    if @readonly
      fd = LibC.open(path, LibC::O_RDONLY, perms)
    else
      fd = LibC.open(path, LibC::O_CREAT | LibC::O_EXCL | LibC::O_RDWR, perms)
      if fd >= 0
        @created.set(true, :release)
      elsif Errno.value == Errno::EEXIST
        fd = LibC.open(path, LibC::O_CREAT | LibC::O_RDWR, perms)
      end
    end
    raise File::Error.from_errno("Error opening file", file: @path) if fd < 0
    fd
  end

  private def close_fd(fd)
    code = LibC.close(fd)
    raise File::Error.from_errno("Error closing file", file: @path) if code < 0
  end

  private def stat_file(fd) : Nil
    code = LibC.fstat(fd, out stat)
    raise File::Error.from_errno("Unable to get info", file: @path) if code < 0
    @size = stat.st_size.to_i64
    @allocated_size = stat.st_blocks.to_i64 * 512
  end

  private def mmap(fd, length = @capacity) : Pointer(UInt8)
    protection = case
                 when @readonly  then LibC::PROT_READ
                 when @writeonly then LibC::PROT_WRITE
                 else                 LibC::PROT_READ | LibC::PROT_WRITE
                 end
    flags = LibC::MAP_SHARED
    ptr = LibC.mmap(nil, length, protection, flags, fd, 0)
    raise RuntimeError.from_errno("mmap") if ptr == LibC::MAP_FAILED
    addr = ptr.as(UInt8*)
    @@mmap_count.add(1, :relaxed)
    madvise(Advice::DontDump, addr, length)
    addr
  end

  # Releases the mapping but leaves the file open: the next read or write
  # maps it again (see #ensure_mapped). Frees the address space and the
  # mapping (vm.max_map_count) that #dontneed keeps. Pages stay in the page
  # cache, dirty ones too, so nothing written is lost and #fsync still works.
  #
  # Returns false and keeps the mapping if a reader holds a lease on it, or
  # if the file is deleted, as it then can't be opened again. Returns false
  # for a closed file too.
  #
  # Like #close, this must not run while another thread reads or writes the
  # mapping without a lease: call it with the lock held that those accesses
  # and their #lease calls are made under. Slices from #to_slice that aren't
  # covered by a lease dangle afterwards. The mapping that replaces this one
  # gets the access pattern last advised (see #advise).
  def unmap : Bool
    @mapping_lock.synchronize do
      return false if closed? || deleted?
      return true if unmapped?
      return false unless @leases.get.zero?
      code = LibC.munmap(@buffer, @capacity)
      raise RuntimeError.from_errno("Error unmapping file") if code == -1
      @@mmap_count.sub(1, :relaxed)
      @unmapped.set(true, :release)
      true
    end
  end

  # Maps a file that #unmap released. The file is opened by its path, without
  # creating it: a file that was deleted or cut short meanwhile raises here
  # instead of being recreated empty or faulting when it's read.
  private def remap : Nil
    @mapping_lock.synchronize do
      raise IO::Error.new "Closed mfile" if closed?
      return unless unmapped?
      flags = @readonly ? LibC::O_RDONLY : LibC::O_RDWR
      fd = LibC.open(@path.check_no_null_byte, flags)
      raise File::Error.from_errno("Error opening file", file: @path) if fd < 0
      begin
        code = LibC.fstat(fd, out stat)
        raise File::Error.from_errno("Unable to get info", file: @path) if code < 0
        if stat.st_size < @capacity
          raise IO::Error.new("Can't map #{@path} again, it's #{stat.st_size} bytes but was mapped at #{@capacity}")
        end
        @buffer = mmap(fd, @capacity)
      ensure
        close_fd(fd)
      end
      madvise(@access_pattern, @buffer, @capacity) unless @access_pattern.normal?
      @unmapped.set(false, :release)
    end
  end

  def delete(*, raise_on_missing = true) : Nil
    return if @deleted.swap(true, :acquire_release) # avoid double deletes
    if raise_on_missing
      File.delete(@path)
    else
      File.delete?(@path)
    end
  end

  # The file will be truncated to its size unless readonly or deleted.
  # A leased file (see #lease) is unmapped when the last lease is released
  # instead. That unmap doesn't truncate, as the file may have been opened
  # again by then, so a leased file is truncated right away.
  # The flag is set before the lease count is read, and release_lease
  # decrements before reading the flag, so at least one of them sees the
  # other and unmaps (close_mapping is idempotent).
  def close(truncate_to_size = true)
    if truncate_to_size && !@leases.get.zero? && !@readonly && !deleted? && !@size.zero?
      truncate(@size)
    end
    @close_requested.set(true)
    return unless @leases.get.zero?
    @mapping_lock.synchronize { close_mapping(truncate_to_size) }
  end

  # Keeps the mapping open until #release_lease, even if #close is called
  # meanwhile. Must not be called after #close.
  def lease : self
    @leases.add(1)
    self
  end

  def release_lease : Nil
    if @leases.sub(1) == 1 && @close_requested.get
      @mapping_lock.synchronize { close_mapping(truncate_to_size: false) }
    end
  end

  private def close_mapping(truncate_to_size) : Nil
    return if @closed.swap(true, :acquire_release)
    unless unmapped? # nothing mapped after #unmap
      code = LibC.munmap(@buffer, @capacity)
      raise RuntimeError.from_errno("Error unmapping file") if code == -1
      @@mmap_count.sub(1, :relaxed)
    end
    if truncate_to_size && !@readonly && !@deleted.get(:acquire)
      code = LibC.truncate(@path.check_no_null_byte, @size)
      # Ignore ENOENT - file may have been deleted by another process
      if code < 0 && Errno.value != Errno::ENOENT
        raise File::Error.from_errno("Error truncating file", file: @path)
      end
    end
  end

  # Truncate the file to the given capacity (contracting only, no expansion)
  # The truncated part is unmapped from memory
  def truncate(new_capacity) : Nil
    @mapping_lock.synchronize { truncate_mapping(new_capacity) }
  end

  private def truncate_mapping(new_capacity) : Nil
    return if closed?
    new_capacity = new_capacity.to_i64
    old_capacity = @capacity
    return if new_capacity == old_capacity # no change
    raise ArgumentError.new("Cannot expand a MFile") if new_capacity > old_capacity

    unless deleted?
      # First truncate the file on disk
      code = LibC.truncate(@path.check_no_null_byte, new_capacity)
      # Ignore ENOENT - file may have been deleted by another process
      if code < 0 && Errno.value != Errno::ENOENT
        raise File::Error.from_errno("Error truncating file", file: @path)
      end
    end

    # Unmap the truncated part from the mapping
    # Truncate mapping even if file on disk is deleted
    unmap_truncated(new_capacity, old_capacity) unless unmapped?

    @capacity = new_capacity
    @size = new_capacity if @size > new_capacity
    @pos = new_capacity if @pos > new_capacity
  end

  private def unmap_truncated(new_capacity, old_capacity) : Nil
    {% if flag?(:linux) %}
      # Use mremap on Linux for efficient in-place resizing
      ptr = LibC.mremap(@buffer, old_capacity, new_capacity, 0)
      raise RuntimeError.from_errno("mremap") if ptr == LibC::MAP_FAILED
      raise RuntimeError.new("mremap returned different address") if ptr.address != @buffer.address
    {% else %}
      # unmap requires a page-aligned address
      aligned_capacity = ((new_capacity + PAGE_SIZE - 1) // PAGE_SIZE) * PAGE_SIZE
      if aligned_capacity < old_capacity
        unmap_size = old_capacity - aligned_capacity
        code = LibC.munmap(@buffer + aligned_capacity, unmap_size)
        raise RuntimeError.from_errno("Error unmapping truncated region") if code == -1
      end
    {% end %}
  end

  def flush
    @mapping_lock.synchronize do
      raise IO::Error.new "Closed mfile" if closed?
      # Without a mapping the kernel writes the dirty pages back on its own
      msync(LibC::MS_ASYNC) unless unmapped?
    end
  end

  # Block until the written pages are on disk. A file closed or unmapped in
  # the meantime still has its dirty pages in the page cache, so fsync it by
  # path instead, unless it's deleted and nothing needs to be persisted.
  def fsync : Nil
    @mapping_lock.synchronize do
      if closed? || unmapped?
        File.open(@path, &.fsync) unless deleted?
      else
        msync(LibC::MS_SYNC)
      end
    end
  rescue File::NotFoundError
  end

  private def msync(flag) : Nil
    return if @size.zero?
    code = LibC.msync(@buffer, @size, flag)
    raise RuntimeError.from_errno("msync") if code < 0
  end

  # Returns whether the file already was marked
  def mark_needs_msync! : Bool
    @needs_msync.swap(true, :acquire_release)
  end

  def clear_needs_msync! : Nil
    @needs_msync.set(false, :release)
  end

  # Returns true once if this MFile created the file on disk
  def take_created! : Bool
    @created.swap(false, :acquire_release)
  end

  # Append only
  def write(slice : Bytes) : Nil
    ensure_mapped
    size = @size
    new_size = size + slice.size
    raise IO::EOFError.new if new_size > @capacity
    slice.copy_to(@buffer + size, slice.size)
    @size = new_size
  end

  # Overwrites bytes that are already written, where #write only appends
  def write_at(pos : Int, slice : Bytes) : Nil
    ensure_mapped
    raise IO::EOFError.new if pos + slice.size > @size
    slice.copy_to(@buffer + pos, slice.size)
  end

  # Overwrites an integer that is already written, encoding it straight into
  # the mapping
  def write_at(pos : Int, value : Int::Primitive, format : IO::ByteFormat = IO::ByteFormat::SystemEndian) : Nil
    ensure_mapped
    bytesize = sizeof(typeof(value))
    raise IO::EOFError.new if pos + bytesize > @size
    format.encode(value, Bytes.new(@buffer + pos, bytesize))
  end

  # Zeroes the bytes from `pos` up to `upto` and makes `pos` the new size, so
  # that the next write starts there. Unlike after #resize, nothing of what
  # was written after `pos` is left in the file.
  def erase(pos : Int, upto : Int = @size) : Nil
    ensure_mapped
    raise IO::Error.new("Can't erase in a read only file") if @readonly
    raise ArgumentError.new("Can't erase #{pos} to #{upto}") if pos > upto || upto > @capacity
    (@buffer + pos).clear(upto - pos)
    resize(pos)
  end

  def read(slice : Bytes)
    ensure_mapped
    pos = @pos
    len = Math.min(slice.size, @size - pos)
    slice.copy_from(@buffer + pos, len)
    @pos = pos + len
    len
  end

  def read_byte : UInt8?
    ensure_mapped
    pos = @pos
    return if pos >= @size
    @pos = pos + 1
    @buffer[pos]
  end

  def rewind
    @pos = 0u64
  end

  def seek(offset : Int, whence : IO::Seek = IO::Seek::Set)
    case whence
    in IO::Seek::Set
      pos = offset.to_i64
    in IO::Seek::Current
      pos = @pos + offset
    in IO::Seek::End
      pos = @size + offset
    end
    raise ArgumentError.new("Can't seek ahead start of file") if pos.negative?
    @pos = pos
  end

  def pos=(pos)
    seek(pos, IO::Seek::Set)
  end

  def skip(bytes_count : Int) : Int
    pos = @pos + bytes_count
    if pos > @size
      @pos = @size
      raise IO::EOFError.new
    else
      @pos = pos
    end
    bytes_count
  end

  def to_slice
    ensure_mapped
    Bytes.new(@buffer, @size, read_only: true)
  end

  def to_slice(pos, size)
    ensure_mapped
    raise IO::EOFError.new if pos + size > @size
    Bytes.new(@buffer + pos, size, read_only: true)
  end

  # The access patterns (Normal, Random, Sequential) are remembered: on an
  # unmapped file they're only recorded, and given to the mapping when the
  # file is mapped again, as is the one a file had when it was unmapped.
  # DontNeed on an unmapped file does nothing, any other advice maps it.
  def advise(advice : Advice, length = @capacity) : Nil
    raise IO::Error.new "Closed mfile" if closed?
    if advice.normal? || advice.random? || advice.sequential?
      @access_pattern = advice
      return if unmapped?
    elsif advice.dont_need? && unmapped?
      return
    end
    ensure_mapped
    madvise(advice, @buffer, length)
  end

  private def madvise(advice : Advice, addr : Pointer(UInt8), length) : Nil
    chunk = advice.dont_need? ? DONTNEED_CHUNK_SIZE : length.to_i64
    offset = 0i64
    while offset < length
      len = Math.min(chunk, length - offset)
      if LibC.madvise(addr + offset, len, advice) != 0
        raise IO::Error.from_errno("madvise, addr=#{addr + offset} length=#{len} advice=#{advice.value}")
      end
      offset += len
    end
  end

  enum Advice : LibC::Int
    Normal     = 0
    Random     = 1
    Sequential = 2
    WillNeed   = 3
    DontNeed   = 4
    {% if flag?(:linux) %}
      DontDump = 16
    {% else %}
      DontDump = 8 # is called NoCore in BSD/Darwin
    {% end %}
  end

  def dontneed
    advise(Advice::DontNeed)
  end

  # Resize the file, so that read operations can't happen beyond `new_size`
  # this does not change the actual file size on disk
  # and you can still write beyond `new_size`
  def resize(new_size : Int) : Nil
    raise ArgumentError.new("Can't expand file larger than capacity, use truncate") if new_size > @capacity
    @size = new_size.to_i64
    @pos = new_size.to_i64 if @pos > new_size
  end

  # Read from a specific position in the file
  def read_at(pos, slice)
    ensure_mapped
    len = Math.min(slice.size, @size - pos)
    slice.copy_from(@buffer + pos, len)
    len
  end

  def rename(new_path : String) : Nil
    File.rename @path, new_path
    @path = new_path
  end

  # Every access to @buffer goes through this, which maps the file again
  # after #unmap
  private def ensure_mapped : Nil
    raise IO::Error.new "Closed mfile" if closed?
    remap if unmapped?
  end
end
