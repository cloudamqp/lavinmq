# Linux page cache and mapping inspection, for specs of how segments are read

lib LibC
  fun mincore(addr : Void*, length : SizeT, vec : UInt8*) : Int
  fun posix_fadvise(fd : Int, offset : OffT, len : OffT, advice : Int) : Int
end

# Drops the pages of the file at `path` from the page cache, as on a cold start
def evict_from_page_cache(path : String) : Nil
  File.open(path) do |file|
    file.fsync # dirty pages aren't dropped
    advice = 4 # POSIX_FADV_DONTNEED
    raise "posix_fadvise failed" unless LibC.posix_fadvise(file.fd, 0, 0, advice).zero?
  end
end

# Pages of the file at `path` that are in the page cache
def cached_pages(path : String) : Int32
  page_size = LibC.sysconf(LibC::SC_PAGESIZE)
  MFile.open(path) do |mfile|
    slice = mfile.to_slice
    vec = Bytes.new((slice.size + page_size - 1) // page_size)
    raise "mincore failed" unless LibC.mincore(slice.to_unsafe, slice.size, vec).zero?
    vec.count { |b| b & 1 == 1 }
  end
end

# The flags (as in /proc/<pid>/smaps, e.g. "rr" for MADV_RANDOM) of the
# mapping of the file at `path`
def vm_flags(path : String) : Array(String)
  in_mapping = false
  File.each_line("/proc/self/smaps") do |line|
    if line.matches?(/^[0-9a-f]+-[0-9a-f]+ /)
      in_mapping = line.ends_with?(" #{path}")
    elsif in_mapping && line.starts_with?("VmFlags:")
      return line.split[1..]
    end
  end
  fail "#{path} isn't mapped"
end

# Resident kB of the mapping of the file at `path` in this process
def mapped_rss_kb(path : String) : Int32
  in_mapping = false
  File.each_line("/proc/self/smaps") do |line|
    if line.matches?(/^[0-9a-f]+-[0-9a-f]+ /)
      in_mapping = line.ends_with?(" #{path}")
    elsif in_mapping && line.starts_with?("Rss:")
      return line.split[1].to_i
    end
  end
  fail "#{path} isn't mapped"
end

# Whether the file at `path` is mapped in this process
def mapped?(path : String) : Bool
  File.each_line("/proc/self/smaps") do |line|
    return true if line.matches?(/^[0-9a-f]+-[0-9a-f]+ /) && line.ends_with?(" #{path}")
  end
  false
end

# The access pattern flags ("rr", "sr") of a segment's mapping, or for an
# unmapped segment the one its next mapping gets (see MFile#advise)
def access_flags(mfile : MFile) : Array(String)
  return ["rr"] unless mapped?(mfile.path)
  vm_flags(mfile.path).select(&.in?("rr", "sr"))
end

# Spec instrumentation: mapping a file fails, as when the process has as many
# mappings as vm.max_map_count allows
class MFile
  class_property? fail_mmap = false

  private def mmap(fd, length = @capacity) : Pointer(UInt8)
    raise RuntimeError.from_os_error("mmap", Errno::ENOMEM) if MFile.fail_mmap?
    previous_def
  end
end

def with_failing_mmap(&)
  MFile.fail_mmap = true
  yield
ensure
  MFile.fail_mmap = false
end

# Descriptors of this process that are open on files in `dir`
def open_fds_in(dir : String) : Int32
  Dir.children("/proc/self/fd").count do |fd|
    File.readlink("/proc/self/fd/#{fd}").starts_with?(dir)
  rescue File::Error
    false # closed since it was listed
  end
end
