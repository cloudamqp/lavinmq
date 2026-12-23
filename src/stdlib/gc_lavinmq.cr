{% skip_file unless flag?(:gc_lavinmq) %}
{% raise "-Dgc_lavinmq also needs -Dgc_none, to leave out libgc" unless flag?(:gc_none) %}
{% unless (flag?(:linux) && (flag?(:x86_64) || flag?(:aarch64))) || (flag?(:darwin) && flag?(:aarch64)) %}
  {% raise "-Dgc_lavinmq supports Linux on x86_64 and aarch64, and macOS on aarch64, only" %}
{% end %}
{% if flag?(:darwin) %}
  require "crystal/system/unix/mach_o"
{% end %}

# A garbage collector for LavinMQ, replacing libgc (build with `make GC=lavinmq`).
#
# Non-moving, conservative mark and sweep:
#
# * The heap is one reserved address range of 4 KiB blocks. A block holds
#   small objects of one size class, or is part of a large object. All
#   metadata (mark and allocation bitmaps included) lives in side tables, so
#   a collection never reads pointer-free memory, and only writes to objects
#   to clear weak links.
# * Threads allocate small objects without locking, from blocks they own.
# * A collection stops the world only to mark, with parallel markers. Sweeping
#   copies the mark bitmaps to the allocation bitmaps, after the world is
#   restarted.
# * Generational: what a full collection kept is old. A minor collection
#   takes the old objects for live, and marks from the roots and from the old
#   objects in the pages written since the full collection, which the kernel
#   tracks (userfaultfd write protection, Linux 6.7, on arm64 6.10). So it only
#   visits what's newer or changed, and frees the new objects it doesn't reach. Nothing gets
#   old but in a full collection: an object that's in use for a moment, when
#   a minor collection happens to run, is freed by the next. Without the
#   kernel's help, as on macOS, all collections are full.
#
# Nothing in here may allocate from the GC, raise, or use lazily initialized
# class variables or constants (those are guarded by `__crystal_once`, which
# may lock): state lives in `uninitialized` class vars, which the loader
# zeroes, and is set up by `init`. While the world is stopped nothing may call
# libc's malloc either, a stopped thread may hold its lock.
lib LibLavinGC
  {% if flag?(:darwin) %}
    MAP_NORESERVE            =              0 # never reserved
    SC_PHYS_PAGES            =            200
    SIG_BLOCK                =              1
    VM_PROT_WRITE            =              2
    SG_READ_ONLY             =           0x10
    MH_DYLIB_IN_CACHE        = 0x80000000_u32
    ARM_THREAD_STATE64       =              6
    ARM_THREAD_STATE64_COUNT =             68 # UInt32s

    # What the compiler may use below the stack pointer
    RED_ZONE = 128
    # The general purpose registers of ARM_THREAD_STATE64: x0-x28, fp, lr, sp, pc
    SUSPENDED_REGISTERS = 33
  {% else %}
    MAP_NORESERVE  = 0x4000
    MREMAP_MAYMOVE =      1
    PR_SET_NAME    =     15
    SC_PHYS_PAGES  =     85
    PT_LOAD        =      1
    PF_W           =      2
    SIG_BLOCK      =      0
    SIG_UNBLOCK    =      1
  {% end %}

  struct ThreadRec
    pthread : LibC::PthreadT
    stack_lo : UInt64 # the thread's own stack, fibers have theirs
    stack_hi : UInt64
    fiber_lo : UInt64 # the stack of the fiber the thread runs, set while marking
    fiber_hi : UInt64
    sp : UInt64         # where the thread was suspended
    acked : Int32       # the stop the thread last suspended for
    cache : UInt32*     # block + 1 the thread allocates from, per kind and size class
    registers : UInt64* # of the thread when it started a collection, on macOS also when it was suspended
    next : ThreadRec*
  end

  # A new thread's entry point and argument, a root until the thread runs
  struct ThreadStart
    start : Void*
    arg : Void*
    next : ThreadStart*
  end

  # A stack of {address, bytes} ranges to scan
  # Padded so that the markers' stack tops aren't in the same cache line
  struct Marker
    base : UInt64*
    top : UInt64
    cap : UInt64
    pad : UInt64[13]
  end

  # Open addressing hash table, of nonzero addresses
  struct Table
    keys : UInt64*
    vals : UInt64*
    cap : UInt64
    used : UInt64 # entries and tombstones
    count : UInt64
  end

  # userfaultfd and PAGEMAP_SCAN, to learn which pages were written
  UFFDIO_API              = 0xC018AA3F_u64
  UFFDIO_REGISTER         = 0xC020AA00_u64
  UFFD_USER_MODE_ONLY     =              1
  UFFD_FEATURE_WP_UNPOP   = 1_u64 << 13
  UFFD_FEATURE_WP_ASYNC   = 1_u64 << 15
  UFFDIO_REGISTER_MODE_WP =          2_u64
  PAGEMAP_SCAN            = 0xC0606610_u64
  PAGE_IS_WPALLOWED       =          1_u64
  PAGE_IS_WRITTEN         =          2_u64
  PM_SCAN_WP_MATCHING     =          1_u64
  O_CLOEXEC               =      0o2000000
  O_NONBLOCK              =         0o4000

  struct UffdioApi
    api : UInt64
    features : UInt64
    ioctls : UInt64
  end

  struct UffdioRegister
    start : UInt64
    len : UInt64
    mode : UInt64
    ioctls : UInt64
  end

  struct PageRegion
    start : UInt64
    stop : UInt64
    categories : UInt64
  end

  struct PmScanArg
    size : UInt64
    flags : UInt64
    start : UInt64
    stop : UInt64
    walk_end : UInt64
    vec : UInt64
    vec_len : UInt64
    max_pages : UInt64
    category_inverted : UInt64
    category_mask : UInt64
    category_anyof_mask : UInt64
    return_mask : UInt64
  end

  {% if flag?(:darwin) %}
    fun pthread_mach_thread_np(thread : LibC::PthreadT) : UInt32
    fun thread_suspend(thread : UInt32) : LibC::Int
    fun thread_resume(thread : UInt32) : LibC::Int
    fun thread_get_state(thread : UInt32, flavor : LibC::Int, state : UInt32*, count : UInt32*) : LibC::Int
    fun _dyld_get_image_header(index : UInt32) : Crystal::System::MachO::LibMachO::Header*
  {% else %}
    fun mremap(addr : Void*, old_len : LibC::SizeT, new_len : LibC::SizeT, flags : LibC::Int) : Void*
    fun prctl(option : LibC::Int, ...) : LibC::Int
  {% end %}
  fun pthread_atfork(prepare : ->, parent : ->, child : ->) : LibC::Int
  fun pthread_key_create(key : UInt32*, destructor : Void* -> Void) : Int32
  fun pthread_setspecific(key : UInt32, value : Void*) : Int32
  fun calloc(n : LibC::SizeT, size : LibC::SizeT) : Void*
  fun sched_yield : LibC::Int
  fun abort : NoReturn
end

# :nodoc:
module LavinGC
  BLOCK_SHIFT =       12
  BLOCK_SIZE  = 4096_u64
  # Bigger objects get whole blocks
  MAX_SMALL = 2048_u64
  NCLASSES  =       30
  # Blocks committed at a time, 16 MiB
  COMMIT_STEP =       4096_u64
  NONE        = 0xFFFFFFFF_u32
  # Ranges are scanned in pieces of this many bytes, so markers can share big ones
  SCAN_CHUNK = 65536_u64
  # Wake the other markers when this much work is queued or has been scanned
  SOLO_BYTES = 2_u64 << 20
  # Minor collections in a row, before a full one frees the old objects no longer in use
  MAX_MINORS = 32
  NBINS      = 64
  # Written page ranges the kernel reports per call
  NREGIONS = 4096_u64
  {% if flag?(:x86_64) %}
    SYS_USERFAULTFD       = 323
    SYS_IOCTL             =  16
    SYS_SCHED_GETAFFINITY = 204
  {% else %}
    SYS_USERFAULTFD       = 282
    SYS_IOCTL             =  29
    SYS_SCHED_GETAFFINITY = 123
  {% end %}

  K_FREE  = 0_u8
  K_SMALL = 1_u8
  K_LARGE = 2_u8 # first block of a large object
  K_CONT  = 3_u8 # the rest of it

  F_ATOMIC = 1_u8 # holds no pointers, never scanned
  F_DIRTY  = 2_u8 # memory may be resident and nonzero
  F_AGED   = 4_u8 # was free at the previous collection too
  F_LINKED = 8_u8 # large object may contain a weak link or be its target

  TOMB = 1_u64

  {% unless flag?(:darwin) %}
    # Literals: other constants are initialized lazily, with a lock and an allocation
    SIG_SUSPEND = 30 # SIGPWR
    SIG_RESUME  = 24 # SIGXCPU
  {% end %}

  # Heap and block tables
  @@heap_start = uninitialized UInt64
  @@max_blocks = uninitialized UInt64
  @@frontier = uninitialized UInt64  # blocks ever handed out, none are used above
  @@committed = uninitialized UInt64 # blocks with accessible memory and tables
  @@os_page = uninitialized UInt64
  @@kinds = uninitialized UInt8*
  @@flags = uninitialized UInt8*
  @@clss = uninitialized UInt8*
  @@owned = uninitialized UInt8* # a thread allocates from the block, sweep leaves it alone
  # Large objects and free runs store their length, continuation blocks the distance
  # to the first block, and small blocks the free slots already counted on refill.
  @@span = uninitialized UInt32*
  @@next = uninitialized UInt32* # links free runs and partial blocks
  # 4 words per block; large: bit 0 of the first. The same as @@olds between collections.
  @@marks = uninitialized UInt64*
  @@olds = uninitialized UInt64*   # the marks of the last full collection
  @@allocs = uninitialized UInt64* # 4 words per block; large: object bytes in the first

  # Size class tables
  @@class_size = uninitialized UInt32*
  @@class_nobj = uninitialized UInt32*
  @@class_words = uninitialized UInt32*
  @@class_mask = uninitialized UInt64* # NCLASSES * 4, valid slots per bitmap word
  @@size_class = uninitialized UInt8*  # by (bytes + 15) / 16
  @@slot_table = uninitialized UInt8*  # NCLASSES * 256, by offset / 16; >= nobj in the unused tail

  # Free runs by length: [1, NBINS) exact, the last all longer ones
  @@bins = uninitialized UInt32*
  @@bin_tails = uninitialized UInt32*
  # Blocks with free slots, by kind and class
  @@partial = uninitialized UInt32*
  # Blocks of old objects with free slots, by class. They're only allocated from
  # to fill @@fill bytes, the free slots in them beyond what `sweep` accepts.
  @@holes = uninitialized UInt32*
  @@fill = uninitialized UInt64

  @@lock = uninitialized LibC::PthreadMutexT
  @@rwlock = uninitialized Crystal::RWLock
  @@threads = uninitialized LibLavinGC::ThreadRec*
  @@starting = uninitialized LibLavinGC::ThreadStart*
  @[ThreadLocal]
  @@current = uninitialized LibLavinGC::ThreadRec*
  @@thread_key = uninitialized UInt32
  {% unless flag?(:darwin) %}
    @@ack = uninitialized LibC::SemT
    @@suspend_gen = uninitialized Int32
    @@resume_gen = uninitialized Atomic(Int32)
  {% end %}

  # Static data: writable segments of the program and its libraries
  @@nroots = uninitialized Int32
  @@root_lo = uninitialized UInt64[256]
  @@root_hi = uninitialized UInt64[256]

  # Marking
  @@nmarkers = uninitialized Int32
  @@markers = uninitialized LibLavinGC::Marker*
  @@pool = uninitialized LibLavinGC::Marker
  @@pool_lock = uninitialized Atomic(Int32)
  @@pool_count = uninitialized Atomic(UInt64)
  @@idle = uninitialized Atomic(Int32)
  @@mark_done = uninitialized Bool
  @@in_loop = uninitialized Atomic(Int32)
  @@mark_gen = uninitialized Int32
  @@mark_mutex = uninitialized LibC::PthreadMutexT
  @@mark_cond = uninitialized LibC::PthreadCondT
  @@helpers_started = uninitialized Bool

  # Finalizers by object, weak links by the address of the link
  @@finalizers = uninitialized LibLavinGC::Table
  @@links = uninitialized LibLavinGC::Table
  @@ready = uninitialized LibLavinGC::Marker # {object, finalizer}
  # {mark word, bit} of what a collection kept for finalizers only
  @@kept = uninitialized LibLavinGC::Marker
  @@ready_count = uninitialized Atomic(UInt64) # of @@ready, to check without the lock
  @@finalizing = uninitialized Atomic(Int32)   # a thread is running finalizers

  # Accounting, in bytes
  @@since_gc = uninitialized Atomic(UInt64)
  @@threshold = uninitialized UInt64
  @@live = uninitialized UInt64
  @@total = uninitialized UInt64
  @@before_gc = uninitialized UInt64
  @@reclaimed = uninitialized UInt64
  @@reclaimed_before = uninitialized UInt64
  @@freed_since_gc = uninitialized UInt64
  @@free_blocks = uninitialized UInt64
  @@clean_blocks = uninitialized UInt64
  @@gc_no = uninitialized UInt64
  @@disabled = uninitialized Int32
  @@growth_percent = uninitialized UInt64
  @@log = uninitialized Bool
  @@stress = uninitialized UInt64
  @@stress_count = uninitialized Atomic(UInt64)
  @@on_collection = uninitialized Void*

  # Generations
  @@generational = uninitialized Bool # the kernel tracks written pages
  @@uffd = uninitialized Int32
  @@pagemap = uninitialized Int32
  @@regions = uninitialized LibLavinGC::PageRegion*
  @@full = uninitialized Bool           # the collection in progress
  @@old_live = uninitialized UInt64     # bytes the last full collection kept
  @@minors = uninitialized UInt32       # minor collections since
  @@dirty_blocks = uninitialized UInt64 # blocks with old objects rescanned by the collection
  @@verify = uninitialized Bool
  {% if flag?(:gc_stress) %}
    # For LAVINMQ_GC_VERIFY: a copy of the old memory, which blocks have one,
    # and which blocks the kernel reported as written
    @@shadow = uninitialized UInt8*
    @@shadowed = uninitialized UInt8*
    @@reported = uninitialized UInt8*
  {% end %}

  # Setup

  def self.init : Nil
    @@os_page = LibC.sysconf(LibC::SC_PAGESIZE).to_u64
    phys = LibC.sysconf(LibLavinGC::SC_PHYS_PAGES).to_u64 &* @@os_page
    reserve = 4_u64 << 30
    while reserve < phys &* 2 && reserve < (1_u64 << 40)
      reserve <<= 1
    end
    heap = map(reserve, LibC::PROT_NONE)
    while heap.null? && reserve > (256_u64 << 20)
      reserve >>= 1
      heap = map(reserve, LibC::PROT_NONE)
    end
    fatal("can't reserve address space for the heap") if heap.null?
    @@heap_start = heap.address
    @@max_blocks = reserve >> BLOCK_SHIFT

    @@kinds = table(1).as(UInt8*)
    @@flags = table(1).as(UInt8*)
    @@clss = table(1).as(UInt8*)
    @@owned = table(1).as(UInt8*)
    @@span = table(4).as(UInt32*)
    @@next = table(4).as(UInt32*)
    @@marks = table(32).as(UInt64*)
    @@olds = table(32).as(UInt64*)
    @@allocs = table(32).as(UInt64*)

    init_classes
    @@bins = small_table(NBINS * 4).as(UInt32*)
    @@bin_tails = small_table(NBINS * 4).as(UInt32*)
    @@partial = small_table(NCLASSES * 2 * 4).as(UInt32*)
    NBINS.times { |i| @@bins[i] = NONE }
    @@holes = small_table(NCLASSES * 4).as(UInt32*)
    (NCLASSES * 2).times { |i| @@partial[i] = NONE }
    NCLASSES.times { |i| @@holes[i] = NONE }

    LibC.pthread_mutex_init(pointerof(@@lock), nil)
    LibC.pthread_mutex_init(pointerof(@@mark_mutex), nil)
    LibC.pthread_cond_init(pointerof(@@mark_cond), nil)

    @@growth_percent = env_int("LAVINMQ_GC_GROWTH", 50_u64)
    @@threshold = 4_u64 << 20
    @@log = !LibC.getenv("LAVINMQ_GC_LOG").null?
    @@stress = env_int("LAVINMQ_GC_STRESS", 0_u64)
    cpus = available_cpus
    markers = env_int("GC_MARKERS", cpus).clamp(1_u64, 16_u64)
    @@nmarkers = markers.to_i32
    @@markers = small_table(markers * sizeof(LibLavinGC::Marker)).as(LibLavinGC::Marker*)

    {% if flag?(:darwin) %}
      @@uffd = @@pagemap = -1
      add_images
    {% else %}
      init_generations(reserve)

      LibC.dl_iterate_phdr(->(info, _size, _data) {
        LavinGC.add_segments(info)
        0
      }, nil)
      LibC.sem_init(pointerof(@@ack), 0, 0)
      install_signal_handlers
    {% end %}
    # For the threads the collector didn't start, and registers when they allocate
    LibLavinGC.pthread_key_create(pointerof(@@thread_key), ->(rec : Void*) { LavinGC.thread_exited(rec) })
    register_thread
    LibLavinGC.pthread_atfork(-> { LavinGC.lock }, -> { LavinGC.unlock }, -> { LavinGC.after_fork })
  end

  {% unless flag?(:darwin) %}
    # Asks the kernel to track writes to the heap. That takes Linux 6.7, on arm64 6.10, and
    # userfaultfd not being disabled (by seccomp, as in some containers).
    private def self.init_generations(reserve : UInt64) : Nil
      @@uffd = @@pagemap = -1
      @@verify = !LibC.getenv("LAVINMQ_GC_VERIFY").null?
      return if env_int("LAVINMQ_GC_GENERATIONAL", 1_u64) == 0
      flags = LibLavinGC::O_CLOEXEC | LibLavinGC::O_NONBLOCK | LibLavinGC::UFFD_USER_MODE_ONLY
      uffd = LibC.syscall(SYS_USERFAULTFD, flags).to_i32
      return if uffd < 0
      api = LibLavinGC::UffdioApi.new
      api.api = 0xAA_u64
      api.features = LibLavinGC::UFFD_FEATURE_WP_UNPOP | LibLavinGC::UFFD_FEATURE_WP_ASYNC
      register = LibLavinGC::UffdioRegister.new
      register.start = @@heap_start
      register.len = reserve
      register.mode = LibLavinGC::UFFDIO_REGISTER_MODE_WP
      pagemap = -1
      if LibC.syscall(SYS_IOCTL, uffd, LibLavinGC::UFFDIO_API, pointerof(api)) == 0 &&
         LibC.syscall(SYS_IOCTL, uffd, LibLavinGC::UFFDIO_REGISTER, pointerof(register)) == 0
        pagemap = LibC.open("/proc/self/pagemap", LibC::O_RDONLY | LibLavinGC::O_CLOEXEC)
      end
      if pagemap < 0
        LibC.close(uffd)
        return
      end
      @@uffd = uffd
      @@pagemap = pagemap
      @@regions = small_table(NREGIONS * sizeof(LibLavinGC::PageRegion)).as(LibLavinGC::PageRegion*)
      @@generational = true
      {% if flag?(:gc_stress) %}
        if @@verify
          @@shadow = map(reserve, LibC::PROT_READ | LibC::PROT_WRITE).as(UInt8*)
          @@shadowed = map(@@max_blocks, LibC::PROT_READ | LibC::PROT_WRITE).as(UInt8*)
          @@reported = map(@@max_blocks, LibC::PROT_READ | LibC::PROT_WRITE).as(UInt8*)
          fatal("can't reserve address space to verify") if @@shadow.null? || @@shadowed.null? || @@reported.null?
        end
      {% end %}
    end
  {% end %}

  def self.generational? : Bool
    @@generational
  end

  private def self.map(bytes : UInt64, prot : Int32) : Void*
    ptr = LibC.mmap(nil, bytes, prot, LibC::MAP_PRIVATE | LibC::MAP_ANON | LibLavinGC::MAP_NORESERVE, -1, 0)
    ptr.address == UInt64::MAX ? Pointer(Void).null : ptr # MAP_FAILED
  end

  # A reserved table of *bytes* per block, committed as the heap grows
  private def self.table(bytes : UInt64) : Void*
    ptr = map(@@max_blocks &* bytes, LibC::PROT_NONE)
    fatal("can't reserve address space for the heap tables") if ptr.null?
    ptr
  end

  private def self.small_table(bytes) : Void*
    ptr = map(bytes.to_u64, LibC::PROT_READ | LibC::PROT_WRITE)
    fatal("can't allocate a table") if ptr.null?
    ptr
  end

  # The CPUs the process may run on, which can be fewer than the machine has:
  # markers without a CPU to run on only make a collection wait for them
  private def self.available_cpus : UInt64
    count = 0_u64
    {% unless flag?(:darwin) %}
      set = uninitialized UInt8[1024]
      bytes = LibC.syscall(SYS_SCHED_GETAFFINITY, 0, 1024, set.to_unsafe)
      bytes.times { |i| count &+= set[i].popcount } if bytes > 0
    {% end %}
    count > 0 ? count : LibC.sysconf(LibC::SC_NPROCESSORS_ONLN).to_u64
  end

  private def self.env_int(name : String, default : UInt64) : UInt64
    str = LibC.getenv(name)
    return default if str.null?
    value = 0_u64
    i = 0
    while (c = str[i]) >= '0'.ord && c <= '9'.ord
      value = value &* 10 &+ (c - '0'.ord)
      i += 1
    end
    i == 0 ? default : value
  end

  # Every multiple of 16 up to 256 bytes, then the sizes that fit 15 down to 2
  # objects in a block
  private def self.init_classes : Nil
    @@class_size = small_table(NCLASSES * 4).as(UInt32*)
    @@class_nobj = small_table(NCLASSES * 4).as(UInt32*)
    @@class_words = small_table(NCLASSES * 4).as(UInt32*)
    @@class_mask = small_table(NCLASSES * 4 * 8).as(UInt64*)
    @@size_class = small_table(129).as(UInt8*)
    @@slot_table = small_table(NCLASSES * 256).as(UInt8*)
    NCLASSES.times do |cls|
      size = cls < 16 ? (cls + 1) * 16 : (4096 // (31 - cls)) & ~15
      nobj = 4096 // size
      @@class_size[cls] = size.to_u32
      @@class_nobj[cls] = nobj.to_u32
      @@class_words[cls] = ((nobj + 63) // 64).to_u32
      4.times do |w|
        bits = (nobj - w * 64).clamp(0, 64)
        @@class_mask[cls * 4 + w] = bits == 64 ? UInt64::MAX : (1_u64 << bits) &- 1
      end
      256.times do |granule|
        slot = granule * 16 // size
        @@slot_table[cls * 256 + granule] = slot < nobj ? slot.to_u8 : 255_u8
      end
    end
    cls = 0
    129.times do |i|
      while @@class_size[cls] < i * 16
        cls += 1
      end
      @@size_class[i] = cls.to_u8
    end
  end

  {% if flag?(:darwin) %}
    # Leaves out the system's libraries, in the shared cache: there are
    # hundreds, and none is given a pointer to an object to keep
    private def self.add_images : Nil
      LibC._dyld_image_count.times do |i|
        header = LibLavinGC._dyld_get_image_header(i)
        next if header.null? || header.value.flags & LibLavinGC::MH_DYLIB_IN_CACHE != 0
        slide = LibC._dyld_get_image_vmaddr_slide(i).to_u64!
        command = (header + 1).as(Crystal::System::MachO::LibMachO::LoadCommand*)
        header.value.ncmds.times do
          if command.value.cmd == Crystal::System::MachO::LibMachO::LC_SEGMENT_64
            segment = command.as(Crystal::System::MachO::LibMachO::SegmentCommand64*)
            if segment.value.initprot & LibLavinGC::VM_PROT_WRITE != 0 && segment.value.flags & LibLavinGC::SG_READ_ONLY == 0
              add_segment(segment.value.vmaddr &+ slide, segment.value.vmsize)
            end
          end
          command = (command.as(UInt8*) + command.value.cmdsize).as(Crystal::System::MachO::LibMachO::LoadCommand*)
        end
      end
    end
  {% else %}
    protected def self.add_segments(info : LibC::DlPhdrInfo*) : Nil
      info.value.phnum.times do |i|
        phdr = info.value.phdr + i
        next unless phdr.value.type == LibLavinGC::PT_LOAD && phdr.value.flags & LibLavinGC::PF_W != 0
        add_segment(info.value.addr &+ phdr.value.vaddr, phdr.value.memsz)
      end
    end
  {% end %}

  private def self.add_segment(start : UInt64, bytes : UInt64) : Nil
    base = pointerof(@@heap_start).address
    lo = (start &+ 7) & ~7_u64
    hi = (start &+ bytes) & ~7_u64
    # Scanning the collector's own heap base would keep the first object alive.
    if lo <= base && base < hi
      add_root(lo, base)
      lo = base &+ sizeof(UInt64)
    end
    add_root(lo, hi)
  end

  private def self.add_root(lo : UInt64, hi : UInt64) : Nil
    return if hi <= lo
    fatal("too many data segments") if @@nroots == 256
    @@root_lo[@@nroots] = lo
    @@root_hi[@@nroots] = hi
    @@nroots += 1
  end

  def self.fatal(message : String) : NoReturn
    Crystal::System.print_error "GC: %s\n", message
    LibLavinGC.abort
  end

  def self.lock : Nil
    LibC.pthread_mutex_lock(pointerof(@@lock))
  end

  def self.unlock : Nil
    LibC.pthread_mutex_unlock(pointerof(@@lock))
  end

  def self.read_lock : Nil
    @@rwlock.read_lock
  end

  def self.read_unlock : Nil
    @@rwlock.read_unlock
  end

  def self.write_lock : Nil
    @@rwlock.write_lock
  end

  def self.write_unlock : Nil
    @@rwlock.write_unlock
  end

  # Allocation

  @[AlwaysInline]
  def self.malloc(size : UInt64, atomic : Bool) : Void*
    {% if flag?(:gc_stress) %}
      stress
    {% end %}
    # One byte more, so that a pointer just past the object still points into it
    need = size &+ 1
    if size < MAX_SMALL
      malloc_small(@@size_class[(need &+ 15) >> 4].to_i32, atomic)
    else
      # Before rounding it up can overflow
      GC.oom(size) if size >= @@max_blocks << BLOCK_SHIFT
      malloc_large(need, atomic)
    end
  end

  private def self.malloc_small(cls : Int32, atomic : Bool) : Void*
    idx = atomic ? cls + NCLASSES : cls
    size = @@class_size[cls].to_u64
    words = @@class_words[cls]
    masks = @@class_mask + cls * 4
    loop do
      rec = @@current
      rec = register_thread if rec.null?
      cache = rec.value.cache
      block = cache[idx]
      if block != 0
        block &-= 1
        allocs = @@allocs + block.to_u64 * 4
        word = 0_u32
        while word < words
          # Only the owner writes the bitmap, but find can read it on another thread.
          allocated = Atomic::Ops.load(allocs + word, :monotonic, false)
          free = ~allocated & masks[word]
          if free != 0
            bit = free.trailing_zeros_count
            ptr = Pointer(UInt8).new(@@heap_start &+ (block.to_u64 << BLOCK_SHIFT) &+ (word.to_u64 * 64 &+ bit) &* size)
            Atomic::Ops.store(allocs + word, allocated | (1_u64 << bit), :monotonic, false)
            ptr.clear(size) unless atomic
            return ptr.as(Void*)
          end
          word &+= 1
        end
      end
      refill(rec, cls, atomic)
    end
  end

  # Gives the thread a block of the class with free slots
  @[NoInline]
  private def self.refill(rec : LibLavinGC::ThreadRec*, cls : Int32, atomic : Bool) : Nil
    idx = atomic ? cls + NCLASSES : cls
    lock
    # The thread's block is full. It's given up with the lock held: a sweep
    # must not see it change hands, it would free what was allocated since
    # the mark.
    if (full = rec.value.cache[idx]) != 0
      @@owned[full &- 1] = 0_u8
      rec.value.cache[idx] = 0_u32
    end
    collect_if_due
    block = take_partial(cls, atomic)
    if block != NONE
      # A departing thread already paid for its unused slots. A sweep since
      # then may have freed more, so only charge the difference.
      free = free_slots(block, cls) &- @@span[block]
    else
      block = alloc_blocks(1_u64)
      free = @@class_nobj[cls]
      @@clean_blocks &-= 1 if @@flags[block] & F_DIRTY == 0 && @@clean_blocks > 0
      @@clss[block] = cls.to_u8
      @@flags[block] = atomic ? F_DIRTY | F_ATOMIC : F_DIRTY
      (@@allocs + block.to_u64 * 4).clear(4)
      (@@marks + block.to_u64 * 4).clear(4)
      (@@olds + block.to_u64 * 4).clear(4)
      @@kinds[block] = K_SMALL
    end
    @@span[block] = 0_u32
    @@owned[block] = 1_u8
    rec.value.cache[idx] = block &+ 1
    count_allocated(free.to_u64 &* @@class_size[cls]) unless free == 0
    unlock
    run_finalizers
  end

  # A block of the class with free slots, NONE if there's none to use
  private def self.take_partial(cls : Int32, atomic : Bool) : UInt32
    list = @@partial + (atomic ? cls + NCLASSES : cls)
    if list.value == NONE && !atomic && @@fill > 0
      list = @@holes + cls
      unless list.value == NONE
        bytes = free_slots(list.value, cls).to_u64 &* @@class_size[cls]
        @@fill = @@fill > bytes ? @@fill &- bytes : 0_u64
      end
    end
    block = list.value
    list.value = @@next[block] unless block == NONE
    block
  end

  private def self.free_slots(block : UInt32, cls : Int32) : UInt32
    free = 0_u32
    4.times do |w|
      free &+= (~@@allocs[block.to_u64 * 4 + w] & @@class_mask[cls * 4 + w]).popcount
    end
    free
  end

  @[NoInline]
  private def self.malloc_large(bytes : UInt64, atomic : Bool) : Void*
    current_rec # a collection needs the thread to be known
    lock
    collect_if_due
    ptr = malloc_large_locked(bytes, atomic)
    unlock
    run_finalizers
    ptr
  end

  # Returns the object while the lock is still held, so a collection right
  # after can't miss the only reference to it
  @[NoInline]
  private def self.malloc_large_locked(bytes : UInt64, atomic : Bool) : Void*
    bytes = (bytes &+ 7) & ~7_u64
    count = (bytes &+ BLOCK_SIZE &- 1) >> BLOCK_SHIFT
    fatal("allocation too large") if count >= NONE
    block = alloc_blocks(count).to_u64
    ptr = Pointer(UInt8).new(@@heap_start &+ (block << BLOCK_SHIFT))
    @@span[block] = count.to_u32
    @@marks[block * 4] = 0_u64
    @@olds[block * 4] = 0_u64
    @@allocs[block * 4] = bytes
    flag = atomic ? F_DIRTY | F_ATOMIC : F_DIRTY
    dirty = false
    count.times do |i|
      if @@flags[block + i] & F_DIRTY != 0
        dirty = true
      elsif @@clean_blocks > 0
        @@clean_blocks &-= 1
      end
      @@flags[block + i] = flag
      if i > 0
        @@span[block + i] = i.to_u32
        @@kinds[block + i] = K_CONT
      end
    end
    @@kinds[block] = K_LARGE
    # All of it, not only what's asked for: `realloc` lets the object grow
    # into the rest of its last block, and takes that for zeroed
    ptr.clear(count << BLOCK_SHIFT) if dirty && !atomic
    count_allocated(count << BLOCK_SHIFT)
    ptr.as(Void*)
  end

  private def self.count_allocated(bytes : UInt64) : Nil
    @@since_gc.add(bytes, :relaxed)
    @@total &+= bytes
  end

  # Returns *count* contiguous free blocks. With the lock held.
  private def self.alloc_blocks(count : UInt64) : UInt32
    block = take_free(count)
    if block == NONE && @@frontier &+ count > @@max_blocks && @@since_gc.get(:relaxed) > 0 && @@disabled == 0
      collect(full: true)
      block = take_free(count)
    end
    if block == NONE
      GC.oom(count << BLOCK_SHIFT) if @@frontier &+ count > @@max_blocks
      commit(@@frontier &+ count)
      block = @@frontier.to_u32
      @@frontier &+= count
      # The caller takes them off the count, as it does with free blocks that were released
      @@clean_blocks &+= count
    else
      @@free_blocks &-= count
    end
    block
  end

  private def self.take_free(count : UInt64) : UInt32
    bin = Math.min(count, NBINS.to_u64 - 1)
    while bin < NBINS - 1
      block = @@bins[bin]
      if block != NONE
        @@bins[bin] = @@next[block]
        split(block, bin, count)
        return block
      end
      bin &+= 1
    end
    # First fit among the long runs, which the sweep left in address order
    prev = NONE
    block = @@bins[NBINS - 1]
    while block != NONE
      if @@span[block] >= count
        if prev == NONE
          @@bins[NBINS - 1] = @@next[block]
        else
          @@next[prev] = @@next[block]
        end
        split(block, @@span[block].to_u64, count)
        return block
      end
      prev = block
      block = @@next[block]
    end
    NONE
  end

  private def self.split(block : UInt32, length : UInt64, count : UInt64) : Nil
    add_free(block &+ count.to_u32, length &- count) if length > count
  end

  # Makes a run of free blocks available. They're counted as free already.
  private def self.add_free(block : UInt32, length : UInt64, append = false) : Nil
    bin = Math.min(length, NBINS.to_u64 - 1)
    @@span[block] = length.to_u32
    if append && @@bins[bin] != NONE
      @@next[block] = NONE
      @@next[@@bin_tails[bin]] = block
    else
      @@next[block] = @@bins[bin]
      @@bins[bin] = block
    end
    @@bin_tails[bin] = block if append || @@next[block] == NONE
  end

  private def self.commit(blocks : UInt64) : Nil
    return if blocks <= @@committed
    target = Math.min((blocks &+ COMMIT_STEP &- 1) // COMMIT_STEP &* COMMIT_STEP, @@max_blocks)
    protect(Pointer(Void).new(@@heap_start), BLOCK_SIZE, target)
    protect(@@kinds.as(Void*), 1_u64, target)
    protect(@@flags.as(Void*), 1_u64, target)
    protect(@@clss.as(Void*), 1_u64, target)
    protect(@@owned.as(Void*), 1_u64, target)
    protect(@@span.as(Void*), 4_u64, target)
    protect(@@next.as(Void*), 4_u64, target)
    protect(@@marks.as(Void*), 32_u64, target)
    protect(@@olds.as(Void*), 32_u64, target)
    protect(@@allocs.as(Void*), 32_u64, target)
    @@committed = target
  end

  private def self.protect(table : Void*, bytes : UInt64, target : UInt64) : Nil
    lo = (@@committed &* bytes) & ~(@@os_page &- 1)
    hi = (target &* bytes &+ @@os_page &- 1) & ~(@@os_page &- 1)
    if LibC.mprotect(table + lo, hi &- lo, LibC::PROT_READ | LibC::PROT_WRITE) != 0
      GC.oom((target &- @@committed) << BLOCK_SHIFT)
    end
  end

  # With the collector lock held. Returns the first block, start and size
  # of the object containing address.
  private def self.find(address : UInt64) : {UInt64, UInt64, UInt64}?
    offset = address &- @@heap_start
    return unless offset < (@@frontier << BLOCK_SHIFT)
    block = offset >> BLOCK_SHIFT
    case @@kinds[block]
    when K_SMALL
      cls = @@clss[block]
      slot = @@slot_table[cls.to_u64 * 256 + ((offset & 4095) >> 4)].to_u64
      return unless slot < @@class_nobj[cls]
      allocated = Atomic::Ops.load(@@allocs + block * 4 + (slot >> 6), :monotonic, false)
      return if allocated & (1_u64 << (slot & 63)) == 0
      size = @@class_size[cls].to_u64
      {block, @@heap_start &+ (block << BLOCK_SHIFT) &+ slot &* size, size}
    when K_LARGE
      {block, @@heap_start &+ (block << BLOCK_SHIFT), @@allocs[block * 4]}
    when K_CONT
      block &-= @@span[block]
      {block, @@heap_start &+ (block << BLOCK_SHIFT), @@allocs[block * 4]}
    end
  end

  def self.heap_ptr?(pointer : Void*) : Bool
    return false unless pointer.address &- @@heap_start < (@@max_blocks << BLOCK_SHIFT)
    lock
    found = !find(pointer.address).nil?
    unlock
    found
  end

  def self.realloc(pointer : Void*, size : UInt64) : Void*
    return malloc(size, false) if pointer.null?
    lock
    found = find(pointer.address)
    fatal("realloc of a pointer that isn't an object") unless found
    block, start, capacity = found
    atomic = @@flags[block] & F_ATOMIC != 0
    large = @@kinds[block] == K_LARGE
    used = start &+ capacity &- pointer.address
    room = large ? start &+ (@@span[block].to_u64 << BLOCK_SHIFT) &- pointer.address : used
    in_place = resize_in_place?(size, room, pointer.address == start)
    if large && in_place
      @@allocs[block * 4] = (pointer.address &- start &+ size &+ 8) & ~7_u64
    end
    unlock
    if in_place
      # Keep the unused tail zeroed for a later in-place grow.
      (pointer.as(UInt8*) + size).clear(used &- size) if size < used && !atomic
      return pointer
    end
    fresh = malloc(size, atomic)
    pointer.as(UInt8*).copy_to(fresh.as(UInt8*), Math.min(used, size))
    free(pointer) if large && pointer.address == start
    fresh
  end

  # If there's room, unless half of it or more would go unused: `String.build`
  # and others allocate more than they need, and count on getting the rest back
  private def self.resize_in_place?(size : UInt64, room : UInt64, whole : Bool) : Bool
    size < room && (!whole || footprint(size) &* 2 > room)
  end

  # The bytes an object of *size* takes from the heap
  private def self.footprint(size : UInt64) : UInt64
    if size < MAX_SMALL
      @@class_size[@@size_class[(size &+ 16) >> 4]].to_u64
    else
      (size &+ BLOCK_SIZE) & ~(BLOCK_SIZE &- 1)
    end
  end

  # Frees a large object now. Small ones are left to the next collection.
  def self.free(pointer : Void*) : Nil
    start = pointer.address
    offset = start &- @@heap_start
    # Large objects always start on a block boundary.
    return unless offset & (BLOCK_SIZE - 1) == 0
    block = offset >> BLOCK_SHIFT
    lock
    unless block < @@frontier && @@kinds[block] == K_LARGE
      unlock
      return
    end
    # Or it would run for the next object at this address
    finalizers = pointerof(@@finalizers)
    if finalizers.value.count > 0
      slot = table_slot(finalizers, start)
      table_delete(finalizers, slot) if finalizers.value.keys[slot] == start
    end
    count = @@span[block].to_u64
    clear_freed_links(start, count << BLOCK_SHIFT) if @@flags[block] & F_LINKED != 0
    @@marks[block * 4] = 0_u64
    @@olds[block * 4] = 0_u64
    count.times { |i| @@kinds[block + i] = K_FREE }
    @@free_blocks &+= count
    @@freed_since_gc &+= count << BLOCK_SHIFT
    add_free(block.to_u32, count)
    unlock
  end

  # Threads

  # Makes the current thread known to the collector
  def self.register_thread : LibLavinGC::ThreadRec*
    rec = LibLavinGC.calloc(1, sizeof(LibLavinGC::ThreadRec)).as(LibLavinGC::ThreadRec*)
    cache = LibLavinGC.calloc(NCLASSES * 2, 4).as(UInt32*)
    registers = LibLavinGC.calloc(34, 8).as(UInt64*)
    fatal("out of memory") if rec.null? || cache.null? || registers.null?
    rec.value.pthread = LibC.pthread_self
    rec.value.cache = cache
    rec.value.registers = registers
    {% if flag?(:darwin) %}
      rec.value.stack_hi = LibC.pthread_get_stackaddr_np(rec.value.pthread).address
      rec.value.stack_lo = rec.value.stack_hi &- LibC.pthread_get_stacksize_np(rec.value.pthread)
    {% else %}
      if LibC.pthread_getattr_np(rec.value.pthread, out attr) != 0
        fatal("pthread_getattr_np failed")
      end
      address = Pointer(Void).null
      LibC.pthread_attr_getstack(pointerof(attr), pointerof(address), out stack_size)
      LibC.pthread_attr_destroy(pointerof(attr))
      rec.value.stack_lo = address.address
      rec.value.stack_hi = address.address &+ stack_size
    {% end %}
    LibLavinGC.pthread_setspecific(@@thread_key, rec.as(Void*))
    {% unless flag?(:darwin) %}
      # The mask is inherited from the thread that started this one, and a
      # collection waits for ever for a thread that doesn't get the signal
      mask = uninitialized LibC::SigsetT
      LibC.sigemptyset(pointerof(mask))
      LibC.sigaddset(pointerof(mask), SIG_SUSPEND)
      LibC.sigaddset(pointerof(mask), SIG_RESUME)
      LibC.pthread_sigmask(LibLavinGC::SIG_UNBLOCK, pointerof(mask), nil)
    {% end %}
    @@current = rec
    lock
    rec.value.next = @@threads
    @@threads = rec
    unlock
    rec
  end

  # Not from @@current: macOS may free the thread locals before it calls this
  protected def self.thread_exited(rec : Void*) : Nil
    unregister_thread(rec.as(LibLavinGC::ThreadRec*))
  end

  private def self.unregister_thread(rec : LibLavinGC::ThreadRec*) : Nil
    LibLavinGC.pthread_setspecific(@@thread_key, Pointer(Void).null)
    lock
    if @@threads == rec
      @@threads = rec.value.next
    else
      prev = @@threads
      until prev.null? || prev.value.next == rec
        prev = prev.value.next
      end
      prev.value.next = rec.value.next unless prev.null?
    end
    cache = rec.value.cache
    (NCLASSES * 2).times do |idx|
      next if (block = cache[idx]) == 0
      block &-= 1
      @@owned[block] = 0_u8
      @@span[block] = free_slots(block, idx % NCLASSES)
      next if @@span[block] == 0
      @@next[block] = @@partial[idx]
      @@partial[idx] = block
    end
    @@current = Pointer(LibLavinGC::ThreadRec).null
    unlock
    LibC.free(cache.as(Void*))
    LibC.free(rec.value.registers.as(Void*))
    LibC.free(rec.as(Void*))
  end

  def self.current_rec : LibLavinGC::ThreadRec*
    rec = @@current
    rec.null? ? register_thread : rec
  end

  def self.pthread_create(thread : LibC::PthreadT*, attr : LibC::PthreadAttrT*, start : Void* -> Void*, arg : Void*) : LibC::Int
    info = LibLavinGC.calloc(1, sizeof(LibLavinGC::ThreadStart)).as(LibLavinGC::ThreadStart*)
    fatal("out of memory") if info.null?
    info.value.start = start.pointer
    info.value.arg = arg
    lock
    info.value.next = @@starting
    @@starting = info
    unlock
    ret = LibC.pthread_create(thread, attr, ->(data : Void*) { LavinGC.thread_main(data) }, info.as(Void*))
    forget_start(info) unless ret == 0
    ret
  end

  private def self.forget_start(info : LibLavinGC::ThreadStart*) : Nil
    lock
    if @@starting == info
      @@starting = info.value.next
    else
      prev = @@starting
      until prev.value.next == info
        prev = prev.value.next
      end
      prev.value.next = info.value.next
    end
    unlock
    LibC.free(info.as(Void*))
  end

  protected def self.thread_main(data : Void*) : Void*
    info = data.as(LibLavinGC::ThreadStart*)
    register_thread
    start = Proc(Void*, Void*).new(info.value.start, Pointer(Void).null)
    arg = info.value.arg
    # From here on the thread's stack keeps *arg* alive
    forget_start(info)
    ret = start.call(arg)
    unregister_thread(@@current)
    ret
  end

  # Only the forking thread lives on in the child
  protected def self.after_fork : Nil
    rec = @@current
    unless rec.null?
      rec.value.pthread = LibC.pthread_self
      rec.value.next = Pointer(LibLavinGC::ThreadRec).null
    end
    @@threads = rec
    # A thread that was switching fibers, or being started, isn't in the child
    pointerof(@@rwlock).as(UInt8*).clear(sizeof(Crystal::RWLock))
    @@starting = Pointer(LibLavinGC::ThreadStart).null
    @@nmarkers = 1
    # The kernel doesn't track the child's writes
    @@generational = false
    LibC.close(@@uffd) if @@uffd >= 0
    LibC.close(@@pagemap) if @@pagemap >= 0
    @@uffd = @@pagemap = -1
    @@finalizing.set(0, :relaxed)
    LibC.pthread_mutex_init(pointerof(@@lock), nil)
  end

  @[NoInline]
  def self.stack_pointer : UInt64
    sp = 0_u64
    {% if flag?(:x86_64) %}
      asm("movq %rsp, $0" : "=r"(sp))
    {% else %}
      asm("mov $0, sp" : "=r"(sp))
    {% end %}
    sp
  end

  {% if flag?(:darwin) %}
    # With the lock held. Not with signals, as there are no unnamed semaphores
    # to wait on. Threads are looked up each time, as a fork changes them.
    def self.stop_world : Nil
      each_other_thread do |rec|
        thread = LibLavinGC.pthread_mach_thread_np(rec.value.pthread)
        fatal("can't suspend a thread") if LibLavinGC.thread_suspend(thread) != 0
      end
      each_other_thread do |rec|
        thread = LibLavinGC.pthread_mach_thread_np(rec.value.pthread)
        count = LibLavinGC::ARM_THREAD_STATE64_COUNT.to_u32
        state = rec.value.registers
        if LibLavinGC.thread_get_state(thread, LibLavinGC::ARM_THREAD_STATE64, state.as(UInt32*), pointerof(count)) != 0
          fatal("can't get the registers of a thread")
        end
        rec.value.sp = state[31] &- LibLavinGC::RED_ZONE
      end
    end

    def self.start_world : Nil
      each_other_thread do |rec|
        LibLavinGC.thread_resume(LibLavinGC.pthread_mach_thread_np(rec.value.pthread))
      end
    end

    private def self.each_other_thread(& : LibLavinGC::ThreadRec* ->) : Nil
      me = @@current
      rec = @@threads
      until rec.null?
        yield rec unless rec == me
        rec = rec.value.next
      end
    end
  {% else %}
    private def self.install_signal_handlers : Nil
      action = LibC::Sigaction.new
      action.sa_flags = LibC::SA_SIGINFO | LibC::SA_RESTART
      action.sa_sigaction = LibC::SigactionHandlerT.new { |_, _, _| LavinGC.suspended }
      # The resume signal is held back until the handler waits for it
      LibC.sigemptyset(pointerof(action.@sa_mask))
      LibC.sigaddset(pointerof(action.@sa_mask), SIG_RESUME)
      LibC.sigaction(SIG_SUSPEND, pointerof(action), nil)

      action = LibC::Sigaction.new
      action.sa_flags = LibC::SA_RESTART
      action.sa_sigaction = LibC::SigactionHandlerT.new { |_, _, _| }
      LibC.sigemptyset(pointerof(action.@sa_mask))
      LibC.sigaction(SIG_RESUME, pointerof(action), nil)
    end

    # Runs in the suspend signal handler. The kernel pushed the thread's
    # registers on its stack before, so scanning from here up finds them.
    @[NoInline]
    protected def self.suspended : Nil
      errno = Errno.value
      rec = @@current
      gen = @@suspend_gen
      # A signal the collector didn't send, or sent for a stop that's over
      return if rec.null? || rec.value.acked == gen || @@resume_gen.get(:acquire) == gen
      rec.value.acked = gen
      rec.value.sp = stack_pointer
      LibC.sem_post(pointerof(@@ack))
      mask = uninitialized LibC::SigsetT
      LibC.sigfillset(pointerof(mask))
      LibC.sigdelset(pointerof(mask), SIG_RESUME)
      until @@resume_gen.get(:acquire) == gen
        LibC.sigsuspend(pointerof(mask))
      end
      Errno.value = errno
    end

    # With the lock held
    def self.stop_world : Nil
      me = @@current
      @@suspend_gen &+= 1
      # A suspend signal from elsewhere must not stop the thread that collects
      me.value.acked = @@suspend_gen
      count = 0
      rec = @@threads
      until rec.null?
        unless rec == me
          fatal("can't signal a thread") if LibC.pthread_kill(rec.value.pthread, SIG_SUSPEND) != 0
          count += 1
        end
        rec = rec.value.next
      end
      count.times do
        while LibC.sem_wait(pointerof(@@ack)) != 0
        end
      end
    end

    def self.start_world : Nil
      me = @@current
      @@resume_gen.set(@@suspend_gen, :release)
      rec = @@threads
      until rec.null?
        LibC.pthread_kill(rec.value.pthread, SIG_RESUME) unless rec == me
        rec = rec.value.next
      end
    end
  {% end %}

  # Collection

  private def self.collect_if_due : Nil
    collect if @@disabled == 0 && @@since_gc.get(:relaxed) >= @@threshold
  end

  {% if flag?(:gc_stress) %}
    # Collects every LAVINMQ_GC_STRESS allocations, to shake out missed roots
    private def self.stress : Nil
      return if @@stress == 0
      return unless @@stress_count.add(1_u64, :relaxed) % @@stress == @@stress &- 1
      current_rec
      lock
      disabled = @@disabled != 0
      collect(full: @@stress_count.get(:relaxed) // @@stress % 8 == 0) unless disabled
      unlock
      run_finalizers unless disabled
    end
  {% end %}

  # Not while disabled, as with libgc
  def self.collect_now : Nil
    current_rec
    lock
    disabled = @@disabled != 0
    collect(full: true) unless disabled
    unlock
    run_finalizers unless disabled
  end

  # With the lock held. A minor collection, unless a full one is asked for or
  # due: when the new objects in use are half of what may be allocated
  # between two collections. A minor collection visits them all, and the old
  # ones they replaced are only freed by a full one.
  private def self.collect(full : Bool = false) : Nil
    full ||= !@@generational || @@gc_no == 0
    full ||= @@live &- @@old_live >= Math.max(4_u64 << 20, @@old_live // 200 &* @@growth_percent) if @@live > @@old_live
    # Or else old objects that aren't replaced when they're dropped would never be freed
    full ||= @@minors >= MAX_MINORS
    @@full = full
    @@dirty_blocks = 0_u64
    # What this thread's callers have in registers and on the stack is scanned
    # from here: the collector's own frames below hold no references
    # Not once the world is stopped: pthread_create takes libc's locks
    start_helpers unless @@helpers_started || @@nmarkers == 1
    # The pause starts here: threads that switch fibers wait from now on
    started = Crystal::System::Time.ticks
    me = @@current
    save_registers(me.value.registers)
    me.value.sp = stack_pointer
    # No thread is switching fibers past this, so each runs on the stack of its current fiber
    @@rwlock.write_lock
    stop_world
    stopped = Crystal::System::Time.ticks
    mark
    full = @@full
    marked = Crystal::System::Time.ticks
    start_world
    @@rwlock.write_unlock
    pause = Crystal::System::Time.ticks &- started
    sweep
    unmark_kept
    @@ready_count.set(@@ready.top, :relaxed)
    @@gc_no &+= 1
    if full
      @@olds.copy_from(@@marks, @@frontier &* 4)
      @@old_live = @@live
      @@minors = 0_u32
    else
      @@minors &+= 1
    end
    @@before_gc = @@total
    @@since_gc.set(0_u64, :relaxed)
    @@freed_since_gc = 0_u64
    @@threshold = Math.max(4_u64 << 20, @@live // 100 &* @@growth_percent)
    swept = Crystal::System::Time.ticks &- started &- pause
    unless @@on_collection.null?
      Proc(UInt64, UInt64, Nil).new(@@on_collection, Pointer(Void).null).call(pause, swept)
    end
    if @@log
      Crystal::System.print_error "GC #%llu %s: paused %llu us (stop %llu, mark %llu), sweep %llu us, live %llu KiB, heap %llu KiB, rescanned %llu KiB\n",
        @@gc_no, full ? "full" : "minor", pause // 1000, (stopped &- started) // 1000, (marked &- stopped) // 1000,
        swept // 1000, @@live >> 10, @@frontier << 2, @@dirty_blocks << 2
    end
  end

  # Called after each collection, with the lock held, with the nanoseconds that
  # the world was stopped, and those that the sweep then held the lock
  def self.on_collection=(callback : UInt64, UInt64 -> Nil) : Nil
    raise ArgumentError.new("GC collection callback cannot be a closure") if callback.closure?
    lock
    @@on_collection = callback.pointer
    unlock
  end

  # Marking. The world is stopped.

  private def self.mark : Nil
    marker = @@markers
    # A minor collection starts with the old objects marked, as the sweep left
    # them. On failure to learn what was written, everything is marked afresh.
    @@full = true unless @@full || push_written(marker)
    if @@full
      marker.value.top = 0_u64
      @@marks.clear(@@frontier &* 4)
      reset_written
    end
    {% if flag?(:gc_stress) %}
      if @@verify && @@generational
        @@full ? copy_shadow : verify
      end
    {% end %}
    push_roots(marker)
    mark_parallel
    clear_links
    mark_finalizable(marker)
    drop_dead_links
  end

  private def self.push_roots(marker : LibLavinGC::Marker*) : Nil
    @@nroots.times { |i| push(marker, @@root_lo[i], @@root_hi[i] &- @@root_lo[i]) }
    start = @@starting
    until start.null?
      mark_candidate(marker, start.value.arg.address)
      start = start.value.next
    end
    @@ready.top.times { |i| mark_candidate(marker, @@ready.base[i * 2]) }
    push_thread_stacks(marker)
    Fiber.unsafe_each do |fiber|
      fiber.push_gc_roots unless fiber.running?
    end
  end

  # The heap's pages written since the last call with *reset*, which makes
  # the kernel track them anew. False if it fails to.
  private def self.each_written(reset : Bool, & : UInt64, UInt64 ->) : Bool
    {% if flag?(:darwin) %}
      false
    {% else %}
      arg = LibLavinGC::PmScanArg.new
      arg.size = sizeof(LibLavinGC::PmScanArg).to_u64
      arg.flags = reset ? LibLavinGC::PM_SCAN_WP_MATCHING : 0_u64
      arg.start = @@heap_start
      # Not past what's in use: untouched pages count as written
      arg.stop = @@heap_start &+ (((@@frontier << BLOCK_SHIFT) &+ @@os_page &- 1) & ~(@@os_page &- 1))
      arg.vec = @@regions.address
      arg.vec_len = NREGIONS
      arg.category_mask = LibLavinGC::PAGE_IS_WPALLOWED | LibLavinGC::PAGE_IS_WRITTEN
      arg.return_mask = LibLavinGC::PAGE_IS_WRITTEN
      while arg.start < arg.stop
        count = LibC.syscall(SYS_IOCTL, @@pagemap, LibLavinGC::PAGEMAP_SCAN, pointerof(arg))
        if count < 0
          next if Errno.value == Errno::EINTR
          return false
        end
        count.times do |i|
          yield @@regions[i].start, @@regions[i].stop
        end
        break if arg.walk_end == 0 || arg.walk_end >= arg.stop
        arg.start = arg.walk_end
      end
      true
    {% end %}
  end

  private def self.reset_written : Nil
    return unless @@generational
    @@generational = false unless each_written(true) { }
  end

  # Queues the old objects in the pages written since the full collection for
  # scanning: they may refer to new ones by now. Those in other pages only
  # refer to old objects.
  private def self.push_written(marker : LibLavinGC::Marker*) : Bool
    frontier = @@frontier
    {% if flag?(:gc_stress) %}
      @@reported.clear(frontier) if @@verify
    {% end %}
    ok = each_written(false) do |start, stop|
      block = (start &- @@heap_start) >> BLOCK_SHIFT
      last = Math.min((stop &- @@heap_start) >> BLOCK_SHIFT, frontier)
      while block < last
        {% if flag?(:gc_stress) %}
          @@reported[block] = 1_u8 if @@verify
        {% end %}
        push_old(marker, block)
        block &+= 1
      end
    end
    @@generational = false unless ok
    ok
  end

  @[AlwaysInline]
  private def self.push_old(marker : LibLavinGC::Marker*, block : UInt64) : Nil
    return unless @@flags[block] & F_ATOMIC == 0
    kind = @@kinds[block]
    if kind == K_SMALL
      size = @@class_size[@@clss[block]].to_u64
      base = @@heap_start &+ (block << BLOCK_SHIFT)
      any = false
      4.times do |w|
        bits = @@marks[block &* 4 &+ w]
        any = true if bits != 0
        # Runs of marked slots
        while bits != 0
          first = bits.trailing_zeros_count.to_u64
          run = (~(bits >> first)).trailing_zeros_count.to_u64
          push(marker, base &+ (w.to_u64 &* 64 &+ first) &* size, run &* size)
          break if first &+ run >= 64
          bits &= UInt64::MAX << (first &+ run)
        end
      end
      @@dirty_blocks &+= 1 if any
    elsif kind != K_FREE
      head = kind == K_CONT ? block &- @@span[block] : block
      return unless @@marks[head &* 4] & 1 != 0
      offset = (block &- head) << BLOCK_SHIFT
      bytes = @@allocs[head &* 4]
      return unless offset < bytes
      push(marker, @@heap_start &+ (block << BLOCK_SHIFT), Math.min(BLOCK_SIZE, bytes &- offset))
      @@dirty_blocks &+= 1
    end
  end

  {% if flag?(:gc_stress) %}
    # In a full collection, right after the kernel was told to track writes anew
    private def self.copy_shadow : Nil
      @@frontier.times do |block|
        keep = @@kinds[block] != K_FREE && @@flags[block] & F_ATOMIC == 0
        @@shadowed[block] = keep ? 1_u8 : 0_u8
        (@@shadow + (block << BLOCK_SHIFT)).copy_from(Pointer(UInt8).new(@@heap_start &+ (block << BLOCK_SHIFT)), BLOCK_SIZE) if keep
      end
    end

    # Checks what minor collections rely on: memory that isn't reported as
    # written is as it was in the last full collection
    private def self.verify : Nil
      @@frontier.times do |block|
        next unless @@shadowed[block] == 1 && @@reported[block] == 0
        memory = Pointer(UInt8).new(@@heap_start &+ (block << BLOCK_SHIFT))
        next if memory.memcmp(@@shadow + (block << BLOCK_SHIFT), BLOCK_SIZE) == 0
        Crystal::System.print_error "GC: block %llu (kind %d, class %d, flags %d) was written, the kernel didn't report it\n",
          block, @@kinds[block].to_i32, @@clss[block].to_i32, @@flags[block].to_i32
        LibLavinGC.abort
      end
    end
  {% end %}

  # Called by `Fiber#push_gc_roots`, for each fiber that isn't running
  def self.push_stack(top : Void*, bottom : Void*) : Nil
    lo = (top.address &+ 7) & ~7_u64
    push(@@markers, lo, bottom.address &- lo) if bottom.address > lo
  end

  private def self.push_thread_stacks(marker : LibLavinGC::Marker*) : Nil
    rec = @@threads
    until rec.null?
      rec.value.fiber_lo = rec.value.fiber_hi = 0_u64
      rec = rec.value.next
    end
    Thread.unsafe_each do |thread|
      rec = thread.gc_thread_handler.as(LibLavinGC::ThreadRec*)
      if !rec.null? && (fiber = thread.current_fiber?)
        rec.value.fiber_lo = fiber.@stack.pointer.address
        rec.value.fiber_hi = fiber.@stack.bottom.address
      end
    end

    # This thread's registers, and its stack above the collector's own frames
    me = @@current
    push(marker, me.value.registers.address, 96_u64)

    rec = @@threads
    until rec.null?
      {% if flag?(:darwin) %}
        push(marker, rec.value.registers.address, LibLavinGC::SUSPENDED_REGISTERS.to_u64 &* 8) unless rec == me
      {% end %}
      sp = rec.value.sp & ~7_u64
      if sp >= rec.value.stack_lo && sp < rec.value.stack_hi
        push(marker, sp, rec.value.stack_hi &- sp)
      elsif sp >= rec.value.fiber_lo && sp < rec.value.fiber_hi
        push(marker, sp, rec.value.fiber_hi &- sp)
      else
        # The thread list was being changed, look the stack up
        hi = 0_u64
        Fiber.unsafe_each do |fiber|
          stack = fiber.@stack
          hi = stack.bottom.address if sp >= stack.pointer.address && sp < stack.bottom.address
        end
        fatal("a thread runs on an unknown stack") if hi == 0
        push(marker, sp, hi &- sp)
      end
      rec = rec.value.next
    end
  end

  @[AlwaysInline]
  private def self.save_registers(buffer : UInt64*) : Nil
    {% if flag?(:x86_64) %}
      asm("movq %rbx, 0($0)
           movq %rbp, 8($0)
           movq %r12, 16($0)
           movq %r13, 24($0)
           movq %r14, 32($0)
           movq %r15, 40($0)" :: "r"(buffer) : "memory")
    {% else %}
      asm("stp x19, x20, [$0, #0]
           stp x21, x22, [$0, #16]
           stp x23, x24, [$0, #32]
           stp x25, x26, [$0, #48]
           stp x27, x28, [$0, #64]
           stp x29, x30, [$0, #80]" :: "r"(buffer) : "memory")
    {% end %}
  end

  @[AlwaysInline]
  private def self.push(marker : LibLavinGC::Marker*, address : UInt64, bytes : UInt64) : Nil
    top = marker.value.top
    grow(marker) if top == marker.value.cap
    base = marker.value.base
    base[top &* 2] = address
    base[top &* 2 &+ 1] = bytes
    marker.value.top = top &+ 1
  end

  # With mmap: malloc isn't safe while the world is stopped
  @[NoInline]
  private def self.grow(marker : LibLavinGC::Marker*) : Nil
    cap = marker.value.cap
    fresh = cap == 0 ? 4096_u64 : cap &* 2
    base =
      if cap == 0
        LibC.mmap(nil, fresh &* 16, LibC::PROT_READ | LibC::PROT_WRITE, LibC::MAP_PRIVATE | LibC::MAP_ANON, -1, 0)
      else
        remap(marker.value.base.as(Void*), cap &* 16, fresh &* 16)
      end
    fatal("out of memory for the mark stack") if base.address == UInt64::MAX # MAP_FAILED
    marker.value.base = base.as(UInt64*)
    marker.value.cap = fresh
  end

  private def self.remap(old : Void*, bytes : UInt64, fresh : UInt64) : Void*
    {% if flag?(:darwin) %}
      ptr = LibC.mmap(nil, fresh, LibC::PROT_READ | LibC::PROT_WRITE, LibC::MAP_PRIVATE | LibC::MAP_ANON, -1, 0)
      unless ptr.address == UInt64::MAX # MAP_FAILED
        old.as(UInt8*).copy_to(ptr.as(UInt8*), bytes)
        LibC.munmap(old, bytes)
      end
      ptr
    {% else %}
      LibLavinGC.mremap(old, bytes, fresh, LibLavinGC::MREMAP_MAYMOVE)
    {% end %}
  end

  # Marks the object *word* points into, if any, and queues it for scanning
  @[AlwaysInline]
  private def self.mark_candidate(marker : LibLavinGC::Marker*, word : UInt64, kept = false) : Nil # ameba:disable Metrics/CyclomaticComplexity
    offset = word &- @@heap_start
    return unless offset < (@@frontier << BLOCK_SHIFT)
    block = offset >> BLOCK_SHIFT
    kind = @@kinds[block]
    if kind == K_SMALL
      cls = @@clss[block].to_u64
      slot = @@slot_table[cls &* 256 &+ ((offset & 4095) >> 4)].to_u64
      return unless slot < @@class_nobj[cls]
      index = block &* 4 &+ (slot >> 6)
      bit = 1_u64 << (slot & 63)
      return unless @@allocs[index] & bit != 0
      return unless set_mark(index, bit)
      push(pointerof(@@kept), index, bit) if kept
      return unless @@flags[block] & F_ATOMIC == 0
      size = @@class_size[cls].to_u64
      push(marker, @@heap_start &+ (block << BLOCK_SHIFT) &+ slot &* size, size)
    elsif kind != K_FREE
      block &-= @@span[block] if kind == K_CONT
      return unless set_mark(block &* 4, 1_u64)
      push(pointerof(@@kept), block &* 4, 1_u64) if kept
      return unless @@flags[block] & F_ATOMIC == 0
      push(marker, @@heap_start &+ (block << BLOCK_SHIFT), @@allocs[block &* 4])
    end
  end

  # True if the bit wasn't set yet
  @[AlwaysInline]
  private def self.set_mark(index : UInt64, bit : UInt64) : Bool
    marks = @@marks + index
    return false if Atomic::Ops.load(marks, :unordered, false) & bit != 0
    # The bit only decides which marker scans the object. The work queue
    # synchronizes publication of the ranges to scan.
    Atomic::Ops.atomicrmw(:or, marks, bit, :monotonic, false) & bit == 0
  end

  private def self.marked?(address : UInt64) : Bool
    found = find(address)
    # A link in static storage survives, one in a free block or slot doesn't.
    return address &- @@heap_start >= (@@frontier << BLOCK_SHIFT) unless found
    block, start, size = found
    if @@kinds[block] == K_SMALL
      slot = (start &- @@heap_start &- (block << BLOCK_SHIFT)) // size
      @@marks[block * 4 + (slot >> 6)] & (1_u64 << (slot & 63)) != 0
    else
      @@marks[block * 4] & 1 != 0
    end
  end

  @[AlwaysInline]
  private def self.scan(marker : LibLavinGC::Marker*, address : UInt64, bytes : UInt64, kept = false) : Nil
    pointer = Pointer(UInt64).new(address)
    stop = pointer + (bytes >> 3)
    heap_start = @@heap_start
    heap_bytes = @@frontier << BLOCK_SHIFT
    while pointer < stop
      word = pointer.value
      mark_candidate(marker, word, kept) if word &- heap_start < heap_bytes
      pointer += 1
    end
  end

  # Scans the ranges on the marker's stack, and what they lead to
  @[AlwaysInline]
  private def self.drain(marker : LibLavinGC::Marker*, kept = false) : Nil
    while (top = marker.value.top) > 0
      top &-= 1
      marker.value.top = top
      address = marker.value.base[top &* 2]
      bytes = marker.value.base[top &* 2 &+ 1]
      if bytes > SCAN_CHUNK
        push(marker, address &+ SCAN_CHUNK, bytes &- SCAN_CHUNK)
        bytes = SCAN_CHUNK
      end
      scan(marker, address, bytes, kept)
    end
  end

  # Scans up to about *budget* bytes, true if nothing is left
  private def self.drain_some(marker : LibLavinGC::Marker*, budget : UInt64) : Bool
    scanned = 0_u64
    while (top = marker.value.top) > 0
      return false if scanned >= budget
      top &-= 1
      marker.value.top = top
      address = marker.value.base[top &* 2]
      bytes = marker.value.base[top &* 2 &+ 1]
      if bytes > SCAN_CHUNK
        push(marker, address &+ SCAN_CHUNK, bytes &- SCAN_CHUNK)
        bytes = SCAN_CHUNK
      end
      scan(marker, address, bytes)
      scanned &+= bytes
    end
    true
  end

  private def self.pool_lock : Nil
    until @@pool_lock.swap(1, :acquire) == 0
      Intrinsics.pause
    end
  end

  private def self.pool_unlock : Nil
    @@pool_lock.set(0, :release)
  end

  # Roots and dirty ranges are already on the stack. Count from the top
  # (fiber stacks first) and stop as soon as we know there's enough work.
  private def self.parallel_work?(marker : LibLavinGC::Marker*) : Bool
    top = marker.value.top
    base = marker.value.base
    bytes = 0_u64
    while top > 0
      top &-= 1
      bytes &+= base[top &* 2 &+ 1]
      return true if bytes >= SOLO_BYTES
    end
    false
  end

  private def self.mark_parallel : Nil
    if @@nmarkers == 1
      drain(@@markers)
      return
    end
    # Small collections can finish before the helpers wake up. If tracing
    # uncovers more work than expected, enlist them after the solo budget.
    unless parallel_work?(@@markers)
      return if drain_some(@@markers, SOLO_BYTES)
    end
    pool_lock
    @@mark_done = false
    @@idle.set(0, :relaxed)
    pool_unlock
    LibC.pthread_mutex_lock(pointerof(@@mark_mutex))
    @@mark_gen &+= 1
    LibC.pthread_cond_broadcast(pointerof(@@mark_cond))
    LibC.pthread_mutex_unlock(pointerof(@@mark_mutex))
    mark_loop(@@markers)
    until @@in_loop.get(:acquire) == 0
      Intrinsics.pause
    end
  end

  # Markers scan their own stack, give half away when another has none and
  # the pool is empty, and take from the pool when theirs is empty. Marking is done when all are idle
  # and the pool is empty.
  private def self.mark_loop(marker : LibLavinGC::Marker*) : Nil
    loop do
      while (top = marker.value.top) > 0
        if top > 1 && @@idle.get(:relaxed) != 0 && @@pool_count.get(:relaxed) == 0
          share(marker)
          top = marker.value.top
        end
        top &-= 1
        marker.value.top = top
        address = marker.value.base[top &* 2]
        bytes = marker.value.base[top &* 2 &+ 1]
        if bytes > SCAN_CHUNK
          push(marker, address &+ SCAN_CHUNK, bytes &- SCAN_CHUNK)
          bytes = SCAN_CHUNK
        end
        scan(marker, address, bytes)
      end

      pool_lock
      if @@mark_done
        pool_unlock
        return
      end
      @@idle.add(1, :relaxed)
      spins = 0
      loop do
        if @@pool.top > 0
          take(marker)
          @@idle.sub(1, :relaxed)
          pool_unlock
          break
        end
        @@mark_done = true if @@idle.get(:relaxed) == @@nmarkers
        done = @@mark_done
        pool_unlock
        return if done
        spins &+= 1 if spins < 100
        spins < 100 ? Intrinsics.pause : LibLavinGC.sched_yield
        pool_lock
      end
    end
  end

  # Moves the older half of the marker's stack to the pool
  private def self.share(marker : LibLavinGC::Marker*) : Nil
    pool = pointerof(@@pool)
    top = marker.value.top
    count = top // 2
    pool_lock
    while pool.value.cap &- pool.value.top < count
      grow(pool)
    end
    marker.value.base.copy_to(pool.value.base + pool.value.top * 2, count * 2)
    pool.value.top = pool.value.top &+ count
    @@pool_count.set(pool.value.top, :relaxed)
    pool_unlock
    (marker.value.base + count * 2).move_to(marker.value.base, (top &- count) * 2)
    marker.value.top = top &- count
  end

  # With the pool locked
  private def self.take(marker : LibLavinGC::Marker*) : Nil
    pool = pointerof(@@pool)
    count = Math.min(pool.value.top, Math.max(1_u64, pool.value.top // @@nmarkers.to_u64))
    while marker.value.cap < count
      grow(marker)
    end
    pool.value.top = pool.value.top &- count
    (pool.value.base + pool.value.top * 2).copy_to(marker.value.base, count * 2)
    marker.value.top = count
    @@pool_count.set(pool.value.top, :relaxed)
  end

  private def self.start_helpers : Nil
    @@helpers_started = true
    (1...@@nmarkers).each do |i|
      ret = LibC.pthread_create(out thread, nil, ->(data : Void*) { LavinGC.helper_main(data) }, Pointer(Void).new(i.to_u64))
      unless ret == 0
        # At a limit on threads, for one. Marking waits for all markers, so
        # don't count on those that aren't there.
        Crystal::System.print_error "GC: can't start more than %d of %d markers\n", i, @@nmarkers
        @@nmarkers = i
        break
      end
      LibC.pthread_detach(thread)
    end
  end

  # Marker threads aren't registered: they're never stopped, and never allocate
  protected def self.helper_main(data : Void*) : Void*
    mask = uninitialized LibC::SigsetT
    LibC.sigfillset(pointerof(mask))
    LibC.pthread_sigmask(LibLavinGC::SIG_BLOCK, pointerof(mask), nil)
    {% if flag?(:darwin) %}
      LibC.pthread_setname_np("GC-marker".to_unsafe)
    {% else %}
      LibLavinGC.prctl(LibLavinGC::PR_SET_NAME, "GC-marker".to_unsafe)
    {% end %}
    marker = @@markers + data.address
    gen = 0
    loop do
      LibC.pthread_mutex_lock(pointerof(@@mark_mutex))
      while @@mark_gen == gen
        LibC.pthread_cond_wait(pointerof(@@mark_cond), pointerof(@@mark_mutex))
      end
      gen = @@mark_gen
      LibC.pthread_mutex_unlock(pointerof(@@mark_mutex))
      @@in_loop.add(1, :acquire)
      mark_loop(marker)
      @@in_loop.sub(1, :release)
    end
  end

  # Finalizers and weak links

  private def self.table_slot(table : LibLavinGC::Table*, key : UInt64) : UInt64
    mask = table.value.cap &- 1
    slot = ((key >> 4) &* 0x9E3779B97F4A7C15_u64 >> 20) & mask
    tomb = UInt64::MAX
    loop do
      found = table.value.keys[slot]
      return slot if found == key
      return tomb == UInt64::MAX ? slot : tomb if found == 0
      tomb = slot if found == TOMB && tomb == UInt64::MAX
      slot = (slot &+ 1) & mask
    end
  end

  # With the lock held
  private def self.table_set(table : LibLavinGC::Table*, key : UInt64, value : UInt64) : Nil
    if (table.value.used &+ 1) &* 2 > table.value.cap
      old = table.value
      cap = Math.max(1024_u64, old.count &* 4)
      cap = cap.next_power_of_two
      table.value.keys = small_table(cap &* 8).as(UInt64*)
      table.value.vals = small_table(cap &* 8).as(UInt64*)
      table.value.cap = cap
      table.value.used = table.value.count = 0_u64
      old.cap.times do |i|
        table_set(table, old.keys[i], old.vals[i]) if old.keys[i] > TOMB
      end
      unless old.cap == 0
        LibC.munmap(old.keys.as(Void*), old.cap &* 8)
        LibC.munmap(old.vals.as(Void*), old.cap &* 8)
      end
    end
    slot = table_slot(table, key)
    found = table.value.keys[slot]
    table.value.used = table.value.used &+ 1 if found == 0
    table.value.count = table.value.count &+ 1 if found <= TOMB
    table.value.keys[slot] = key
    table.value.vals[slot] = value
  end

  private def self.table_delete(table : LibLavinGC::Table*, slot : UInt64) : Nil
    table.value.keys[slot] = TOMB
    table.value.count = table.value.count &- 1
  end

  def self.add_finalizer(object : Void*, finalizer : Void*) : Nil
    lock
    table_set(pointerof(@@finalizers), object.address, finalizer.address)
    unlock
  end

  def self.add_link(link : Void**) : Nil
    lock
    if target = find(link.value.address)
      block, start, _ = target
      # Only these large allocations need to scan the link table on free.
      # The flag is reset when the block is reused.
      @@flags[block] |= F_LINKED if @@kinds[block] == K_LARGE
      if owner = find(link.address)
        @@flags[owner[0]] |= F_LINKED if @@kinds[owner[0]] == K_LARGE
      end
      table_set(pointerof(@@links), link.address, start)
    end
    unlock
  end

  # With the lock held, before the allocator can reuse either end of a link.
  private def self.clear_freed_links(start : UInt64, bytes : UInt64) : Nil
    table = pointerof(@@links)
    return if table.value.count == 0
    table.value.cap.times do |slot|
      next unless (link = table.value.keys[slot]) > TOMB
      if link &- start < bytes
        table_delete(table, slot)
      elsif table.value.vals[slot] == start
        Pointer(UInt64).new(link).value = 0_u64
        table_delete(table, slot)
      end
    end
  end

  # Clears the weak links to objects that weren't reached
  private def self.clear_links : Nil
    table = pointerof(@@links)
    table.value.cap.times do |slot|
      next unless (link = table.value.keys[slot]) > TOMB
      next if marked?(table.value.vals[slot])
      Pointer(UInt64).new(link).value = 0_u64
      table_delete(table, slot)
    end
  end

  # Forgets the weak links that are in objects that weren't reached
  private def self.drop_dead_links : Nil
    table = pointerof(@@links)
    table.value.cap.times do |slot|
      next unless (link = table.value.keys[slot]) > TOMB
      table_delete(table, slot) unless marked?(link)
    end
  end

  # Finds the objects to finalize: those not reached, also not from another
  # object with a finalizer, so that the one referring to the other is
  # finalized first. They are kept, with all they refer to, until their
  # finalizer ran: for this collection, `unmark_kept` makes them new again
  # after the sweep, so the next collection frees them, a minor one too.
  # Objects with finalizers that refer to each other are never finalized, nor
  # freed, as with libgc: there's no order to finalize them in.
  private def self.mark_finalizable(marker : LibLavinGC::Marker*) : Nil
    table = pointerof(@@finalizers)
    return if table.value.count == 0
    table.value.cap.times do |slot|
      next unless (object = table.value.keys[slot]) > TOMB
      next if marked?(object)
      next unless found = find(object)
      block, start, size = found
      next if @@flags[block] & F_ATOMIC != 0
      # What it refers to, but not itself
      pointer = Pointer(UInt64).new(start)
      (size >> 3).times do |i|
        word = pointer[i]
        mark_candidate(marker, word, true) unless word &- start < size
      end
      drain(marker, true)
    end
    ready = pointerof(@@ready)
    table.value.cap.times do |slot|
      next unless (object = table.value.keys[slot]) > TOMB
      next if marked?(object)
      push(ready, object, table.value.vals[slot])
      table_delete(table, slot)
      mark_candidate(marker, object, true)
    end
    drain(marker, true)
  end

  # Before a full collection's marks are taken for the old objects. Nothing
  # old refers to these, but through a page that's written from now on: until
  # this collection nothing reachable did.
  private def self.unmark_kept : Nil
    kept = pointerof(@@kept)
    kept.value.top.times do |i|
      index = kept.value.base[i &* 2]
      @@marks[index] = @@marks[index] & ~kept.value.base[i &* 2 &+ 1]
    end
    kept.value.top = 0_u64
  end

  # Runs the finalizers of the objects found dead, on the thread that
  # collected, like libgc does
  def self.run_finalizers : Nil
    return if @@ready_count.get(:relaxed) == 0
    # One at a time: a finalizer that allocates gets here again, and would
    # run the next one on top of itself, and so on
    return unless @@finalizing.swap(1, :acquire) == 0
    loop do
      lock
      top = @@ready.top
      @@ready_count.set(top == 0 ? 0_u64 : top &- 1, :relaxed)
      if top == 0
        @@finalizing.set(0, :release)
        unlock
        return
      end
      @@ready.top = top &- 1
      object = Pointer(Void).new(@@ready.base[(top &- 1) * 2])
      finalizer = Pointer(Void).new(@@ready.base[(top &- 1) * 2 + 1])
      unlock
      begin
        Proc(Void*, Nil).new(finalizer, Pointer(Void).null).call(object)
      rescue
      end
    end
  end

  # Sweeping. With the lock held, while threads allocate from the blocks they own.
  # After a minor collection it also resets the marks to the old objects, for
  # the next minor one: here that doesn't add to the pause. Blocks that are free,
  # or the rest of a large object, have no marks.

  private def self.sweep : Nil
    NBINS.times { |i| @@bins[i] = NONE }
    (NCLASSES * 2).times { |i| @@partial[i] = NONE }
    NCLASSES.times { |i| @@holes[i] = NONE }
    holes = 0_u64
    @@clean_blocks = 0_u64 # counted anew, `release` adds what it returns to the OS
    live = 0_u64
    free_blocks = 0_u64
    clean_blocks = 0_u64
    frontier = @@frontier
    block = 0_u64
    while block < frontier
      if dead?(block)
        first = block
        release_from = NONE.to_u64
        while block < frontier && dead?(block)
          flags = @@flags[block]
          if flags & (F_DIRTY | F_AGED) == F_DIRTY | F_AGED
            release_from = block if release_from == NONE
          else
            release(release_from, block) if release_from != NONE
            release_from = NONE.to_u64
            @@flags[block] = flags | F_AGED if flags & F_DIRTY != 0
          end
          clean_blocks &+= 1 if @@flags[block] & F_DIRTY == 0
          block &+= 1
        end
        release(release_from, block) if release_from != NONE
        free_blocks &+= block &- first
        add_free(first.to_u32, block &- first, append: true)
      elsif @@kinds[block] == K_SMALL
        cls = @@clss[block]
        size = @@class_size[cls].to_u64
        marks = @@marks + block * 4
        allocs = @@allocs + block * 4
        used = 0_u64
        if @@owned[block] != 0
          4.times { |w| used &+= marks[w].popcount }
        else
          {% if flag?(:gc_stress) %}
            poison(block, size)
          {% end %}
          4.times do |w|
            allocs[w] = marks[w]
            used &+= marks[w].popcount
          end
          slots = @@class_nobj[cls]
          if used < slots
            atomic = @@flags[block] & F_ATOMIC != 0
            if atomic || !@@generational || used * 4 < slots || !old_block?(block)
              list = @@partial + (atomic ? cls.to_i32 + NCLASSES : cls.to_i32)
            else
              list = @@holes + cls
              holes &+= (slots &- used) &* size
            end
            @@next[block] = list.value
            list.value = block.to_u32
          end
        end
        marks.copy_from(@@olds + block * 4, 4) unless @@full
        live &+= used &* size
        block &+= 1
      else
        @@marks[block * 4] = @@olds[block * 4] unless @@full
        live &+= @@span[block].to_u64 << BLOCK_SHIFT
        block &+= @@span[block]
      end
    end
    @@reclaimed_before &+= @@reclaimed
    reclaimed = @@live &+ @@since_gc.get(:relaxed) &- @@freed_since_gc
    @@reclaimed = reclaimed > live ? reclaimed &- live : 0_u64
    @@live = live
    accepted = Math.max(4_u64 << 20, live // 10)
    @@fill = holes > accepted ? holes &- accepted : 0_u64
    @@free_blocks = free_blocks
    @@clean_blocks &+= clean_blocks
  end

  # Filling a hole next to old objects makes every minor collection rescan
  # them until the next full collection. Leave those holes alone unless the
  # block is less than a quarter full, or they add up to more than a tenth of
  # what's in use: then the excess is filled, see @@fill.
  @[AlwaysInline]
  private def self.old_block?(block : UInt64) : Bool
    # In a full collection all survivors are about to become old.
    return true if @@full
    olds = @@olds + block * 4
    (olds[0] | olds[1] | olds[2] | olds[3]) != 0
  end

  # True if the block is free, or holds nothing that was marked: it's freed then
  @[AlwaysInline]
  private def self.dead?(block : UInt64) : Bool
    case @@kinds[block]
    when K_FREE
      true
    when K_SMALL
      return false if @@owned[block] != 0
      marks = @@marks + block * 4
      return false if (marks[0] | marks[1] | marks[2] | marks[3]) != 0
      @@kinds[block] = K_FREE
      true
    when K_LARGE
      return false if @@marks[block * 4] != 0
      @@span[block].times { |i| @@kinds[block + i] = K_FREE }
      true
    else
      false
    end
  end

  # Returns the memory of blocks that stayed free for a whole cycle to the OS
  private def self.release(first : UInt64, stop : UInt64) : Nil
    released = release_pages(first, stop, @@os_page, @@flags) do |offset, bytes|
      discard(Pointer(Void).new(@@heap_start &+ offset), bytes)
    end
    @@clean_blocks &+= released
  end

  # Returns the memory to the OS, it reads as zeros afterwards
  private def self.discard(memory : Void*, bytes : UInt64) : Bool
    {% if flag?(:darwin) %}
      # MADV_DONTNEED keeps the contents on macOS. Map new pages over the old ones.
      flags = LibC::MAP_FIXED | LibC::MAP_PRIVATE | LibC::MAP_ANON
      LibC.mmap(memory, bytes, LibC::PROT_READ | LibC::PROT_WRITE, flags, -1, 0) == memory
    {% else %}
      LibC.madvise(memory, bytes, LibC::MADV_DONTNEED) == 0
    {% end %}
  end

  private def self.release_pages(first : UInt64, stop : UInt64, page : UInt64, flags : UInt8*, & : UInt64, UInt64 -> Bool) : UInt64
    lo = ((first << BLOCK_SHIFT) &+ page &- 1) & ~(page &- 1)
    hi = (stop << BLOCK_SHIFT) & ~(page &- 1)
    # As in MFile, keep MADV_DONTNEED strictly below PMD_SIZE to avoid
    # broken TLB flushes on Linux (CVE-2026-74674). Each PTE is 8 bytes.
    chunk = page &* (page >> 3) &- page
    released = 0_u64
    while lo < hi
      bytes = Math.min(chunk, hi &- lo)
      # A failed chunk, e.g. locked memory, can still hold its old contents.
      if yield lo, bytes
        blocks = bytes >> BLOCK_SHIFT
        (flags + (lo >> BLOCK_SHIFT)).clear(blocks)
        released &+= blocks
      end
      lo &+= bytes
    end
    released
  end

  {% if flag?(:gc_stress) %}
    # Overwrites the objects about to be freed, so that using one fails fast
    private def self.poison(block : UInt64, size : UInt64) : Nil
      4.times do |w|
        dead = @@allocs[block * 4 + w] & ~@@marks[block * 4 + w]
        while dead != 0
          slot = w.to_u64 * 64 + dead.trailing_zeros_count
          Intrinsics.memset(Pointer(Void).new(@@heap_start &+ (block << BLOCK_SHIFT) &+ slot &* size), 0xDD_u8, size, false)
          dead &= dead &- 1
        end
      end
    end
  {% end %}

  # Statistics

  def self.enable : Nil
    lock
    if @@disabled == 0
      unlock
      raise "GC is not disabled"
    end
    @@disabled -= 1
    unlock
  end

  def self.disable : Nil
    lock
    @@disabled += 1
    unlock
  end

  # As with libgc, the heap and free sizes here are without the memory that
  # was returned to the OS, and those of `prof_stats` are with it
  def self.stats : GC::Stats
    lock
    unmapped = Math.min(@@clean_blocks, @@free_blocks)
    stats = GC::Stats.new(
      heap_size: (@@frontier &- unmapped) << BLOCK_SHIFT,
      free_bytes: (@@free_blocks &- unmapped) << BLOCK_SHIFT,
      unmapped_bytes: unmapped << BLOCK_SHIFT,
      bytes_since_gc: @@since_gc.get(:relaxed),
      total_bytes: @@total)
    unlock
    stats
  end

  def self.prof_stats : GC::ProfStats
    lock
    stats = GC::ProfStats.new(
      heap_size: @@frontier << BLOCK_SHIFT,
      free_bytes: @@free_blocks << BLOCK_SHIFT,
      unmapped_bytes: @@clean_blocks << BLOCK_SHIFT,
      bytes_since_gc: @@since_gc.get(:relaxed),
      bytes_before_gc: @@before_gc,
      non_gc_bytes: 0_u64,
      gc_no: @@gc_no,
      markers_m1: (@@nmarkers - 1).to_u64,
      bytes_reclaimed_since_gc: @@reclaimed,
      reclaimed_bytes_before_gc: @@reclaimed_before,
      expl_freed_bytes_since_gc: @@freed_since_gc,
      obtained_from_os_bytes: @@committed << BLOCK_SHIFT)
    unlock
    stats
  end
end

module GC
  # :nodoc:
  def self.init : Nil
    LavinGC.init
  end

  # :nodoc:
  def self.malloc(size : LibC::SizeT) : Void*
    LavinGC.malloc(size.to_u64, false)
  end

  # :nodoc:
  def self.malloc_atomic(size : LibC::SizeT) : Void*
    LavinGC.malloc(size.to_u64, true)
  end

  # :nodoc:
  def self.realloc(pointer : Void*, size : LibC::SizeT) : Void*
    LavinGC.realloc(pointer, size.to_u64)
  end

  # :nodoc:
  def self.free(pointer : Void*) : Nil
    LavinGC.free(pointer)
  end

  def self.collect : Nil
    LavinGC.collect_now
  end

  def self.enable : Nil
    LavinGC.enable
  end

  def self.disable : Nil
    LavinGC.disable
  end

  # :nodoc:
  def self.is_heap_ptr(pointer : Void*) : Bool # ameba:disable Naming/PredicateName
    LavinGC.heap_ptr?(pointer)
  end

  # :nodoc:
  def self.add_finalizer(object : Reference) : Nil
    add_finalizer_impl(object)
  end

  # :nodoc:
  def self.add_finalizer(object)
  end

  private def self.add_finalizer_impl(object : T) forall T
    LavinGC.add_finalizer(object.as(Void*), ->(obj : Void*) { obj.as(T).finalize; nil }.pointer)
  end

  # :nodoc:
  def self.register_disappearing_link(pointer : Void**)
    LavinGC.add_link(pointer)
  end

  def self.stats : GC::Stats
    LavinGC.stats
  end

  def self.prof_stats
    LavinGC.prof_stats
  end

  # :nodoc:
  def self.pthread_create(thread : LibC::PthreadT*, attr : LibC::PthreadAttrT*, start : Void* -> Void*, arg : Void*)
    LavinGC.pthread_create(thread, attr, start, arg)
  end

  # :nodoc:
  def self.current_thread_stack_bottom : {Void*, Void*}
    rec = LavinGC.current_rec
    {rec.as(Void*), Pointer(Void).new(rec.value.stack_hi)}
  end

  # :nodoc:
  def self.lock_read
    LavinGC.read_lock
  end

  # :nodoc:
  def self.unlock_read
    LavinGC.read_unlock
  end

  # :nodoc:
  def self.lock_write
    LavinGC.write_lock
  end

  # :nodoc:
  def self.unlock_write
    LavinGC.write_unlock
  end

  # :nodoc:
  def self.push_stack(stack_top, stack_bottom) : Nil
    LavinGC.push_stack(stack_top, stack_bottom)
  end

  # :nodoc:
  def self.stop_world : Nil
    LavinGC.current_rec
    LavinGC.lock
    LavinGC.stop_world
  end

  # :nodoc:
  def self.start_world : Nil
    LavinGC.start_world
    LavinGC.unlock
  end

  {% unless flag?(:darwin) %}
    # :nodoc:
    def self.sig_suspend : Signal
      Signal.new(LavinGC::SIG_SUSPEND)
    end

    # :nodoc:
    def self.sig_resume : Signal
      Signal.new(LavinGC::SIG_RESUME)
    end
  {% end %}
end
