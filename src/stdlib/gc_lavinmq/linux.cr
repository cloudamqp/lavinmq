{% skip_file unless flag?(:gc_lavinmq) && flag?(:linux) %}

require "crystal/system/unix/linux_cpucount"

# What the collector in ../gc_lavinmq.cr needs from the OS, see also darwin.cr
lib LibLavinGC
  MAP_NORESERVE = 0x4000
  PR_SET_NAME   =     15
  SC_PHYS_PAGES =     85
  PT_LOAD       =      1
  PF_W          =      2
  SIG_BLOCK     =      0
  SIG_UNBLOCK   =      1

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

  fun prctl(option : LibC::Int, ...) : LibC::Int
end

# :nodoc:
module LavinGC
  # Written page ranges the kernel reports per call
  NREGIONS = 4096_u64
  {% if flag?(:x86_64) %}
    SYS_USERFAULTFD = 323
    SYS_IOCTL       =  16
  {% else %}
    SYS_USERFAULTFD = 282
    SYS_IOCTL       =  29
  {% end %}

  # Literals: other constants are initialized lazily, with a lock and an allocation
  SIG_SUSPEND = 30 # SIGPWR
  SIG_RESUME  = 24 # SIGXCPU

  @@ack = uninitialized LibC::SemT
  @@suspend_gen = uninitialized Int32
  @@resume_gen = uninitialized Atomic(Int32)

  @@uffd = uninitialized Int32
  @@pagemap = uninitialized Int32
  @@regions = uninitialized LibLavinGC::PageRegion*

  private def self.init_os : Nil
    init_generations
    LibC.dl_iterate_phdr(->(info, _size, _data) {
      LavinGC.add_segments(info)
      0
    }, nil)
    LibC.sem_init(pointerof(@@ack), 0, 0)
    install_signal_handlers
  end

  # The CPUs the process may run on, which can be fewer than the machine has:
  # markers without a CPU to run on only make a collection wait for them
  private def self.available_cpus : UInt64
    count = Crystal::System.effective_cpu_count
    count > 0 ? count.to_u64 : LibC.sysconf(LibC::SC_NPROCESSORS_ONLN).to_u64
  end

  # Asks the kernel to track writes to the heap. That takes Linux 6.7, on
  # arm64 6.10, and userfaultfd not being disabled (by seccomp, as in some
  # containers).
  private def self.init_generations : Nil
    @@uffd = @@pagemap = -1
    return if env_int("LAVINMQ_GC_GENERATIONAL", 1_u64) == 0
    flags = LibLavinGC::O_CLOEXEC | LibLavinGC::O_NONBLOCK | LibLavinGC::UFFD_USER_MODE_ONLY
    uffd = LibC.syscall(SYS_USERFAULTFD, flags).to_i32
    return if uffd < 0
    api = LibLavinGC::UffdioApi.new
    api.api = 0xAA_u64
    api.features = LibLavinGC::UFFD_FEATURE_WP_UNPOP | LibLavinGC::UFFD_FEATURE_WP_ASYNC
    register = LibLavinGC::UffdioRegister.new
    register.start = @@heap_start
    register.len = @@max_blocks << BLOCK_SHIFT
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
      unless LibC.getenv("LAVINMQ_GC_VERIFY").null?
        @@verify = true
        @@shadow = small_table(@@max_blocks << BLOCK_SHIFT).as(UInt8*)
        @@shadowed = small_table(@@max_blocks).as(UInt8*)
        @@reported = small_table(@@max_blocks).as(UInt8*)
      end
    {% end %}
  end

  # The child of a fork shares the file descriptors, but they track the parent
  private def self.stop_tracking : Nil
    LibC.close(@@uffd) if @@uffd >= 0
    LibC.close(@@pagemap) if @@pagemap >= 0
    @@uffd = @@pagemap = -1
  end

  # The heap's pages written since the last call with *reset*, which makes
  # the kernel track them anew. False if it fails to.
  private def self.each_written(reset : Bool, & : UInt64, UInt64 ->) : Bool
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
  end

  protected def self.add_segments(info : LibC::DlPhdrInfo*) : Nil
    info.value.phnum.times do |i|
      phdr = info.value.phdr + i
      next unless phdr.value.type == LibLavinGC::PT_LOAD && phdr.value.flags & LibLavinGC::PF_W != 0
      add_segment(info.value.addr &+ phdr.value.vaddr, phdr.value.memsz)
    end
  end

  private def self.find_stack(rec : LibLavinGC::ThreadRec*) : Nil
    if LibC.pthread_getattr_np(rec.value.pthread, out attr) != 0
      fatal("pthread_getattr_np failed")
    end
    address = Pointer(Void).null
    LibC.pthread_attr_getstack(pointerof(attr), pointerof(address), out stack_size)
    LibC.pthread_attr_destroy(pointerof(attr))
    rec.value.stack_lo = address.address
    rec.value.stack_hi = address.address &+ stack_size
  end

  # The signal mask is inherited from the thread that started this one, and a
  # collection waits for ever for a thread that doesn't get the signal
  private def self.allow_suspending : Nil
    mask = uninitialized LibC::SigsetT
    LibC.sigemptyset(pointerof(mask))
    LibC.sigaddset(pointerof(mask), SIG_SUSPEND)
    LibC.sigaddset(pointerof(mask), SIG_RESUME)
    LibC.pthread_sigmask(LibLavinGC::SIG_UNBLOCK, pointerof(mask), nil)
  end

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
    each_thread do |rec|
      next if rec == me
      fatal("can't signal a thread") if LibC.pthread_kill(rec.value.pthread, SIG_SUSPEND) != 0
      count += 1
    end
    count.times do
      while LibC.sem_wait(pointerof(@@ack)) != 0
      end
    end
  end

  def self.start_world : Nil
    me = @@current
    @@resume_gen.set(@@suspend_gen, :release)
    each_thread do |rec|
      LibC.pthread_kill(rec.value.pthread, SIG_RESUME) unless rec == me
    end
  end

  private def self.name_marker : Nil
    LibLavinGC.prctl(LibLavinGC::PR_SET_NAME, "GC-marker".to_unsafe)
  end

  # Returns the memory to the OS, it reads as zeros afterwards
  private def self.discard(memory : Void*, bytes : UInt64) : Bool
    LibC.madvise(memory, bytes, LibC::MADV_DONTNEED) == 0
  end
end

module GC
  # :nodoc:
  def self.sig_suspend : Signal
    Signal.new(LavinGC::SIG_SUSPEND)
  end

  # :nodoc:
  def self.sig_resume : Signal
    Signal.new(LavinGC::SIG_RESUME)
  end
end
