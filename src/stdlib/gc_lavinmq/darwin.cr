{% skip_file unless flag?(:gc_lavinmq) && flag?(:darwin) %}

require "crystal/system/unix/mach_o"

# What the collector in ../gc_lavinmq.cr needs from the OS, see also linux.cr
lib LibLavinGC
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

  fun pthread_mach_thread_np(thread : LibC::PthreadT) : UInt32
  fun thread_suspend(thread : UInt32) : LibC::Int
  fun thread_resume(thread : UInt32) : LibC::Int
  fun thread_get_state(thread : UInt32, flavor : LibC::Int, state : UInt32*, count : UInt32*) : LibC::Int
  fun _dyld_get_image_header(index : UInt32) : Crystal::System::MachO::LibMachO::Header*
end

# :nodoc:
module LavinGC
  private def self.init_os : Nil
    add_images
  end

  private def self.available_cpus : UInt64
    LibC.sysconf(LibC::SC_NPROCESSORS_ONLN).to_u64
  end

  # Without a way to track writes @@generational is never set, and this never called
  private def self.each_written(reset : Bool, & : UInt64, UInt64 ->) : Bool
    false
  end

  private def self.stop_tracking : Nil
  end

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

  private def self.find_stack(rec : LibLavinGC::ThreadRec*) : Nil
    rec.value.stack_hi = LibC.pthread_get_stackaddr_np(rec.value.pthread).address
    rec.value.stack_lo = rec.value.stack_hi &- LibC.pthread_get_stacksize_np(rec.value.pthread)
  end

  # Threads can't refuse to be suspended
  private def self.allow_suspending : Nil
  end

  # With the lock held. Not with signals, as there are no unnamed semaphores
  # to wait on. Threads are looked up each time, as a fork changes them.
  def self.stop_world : Nil
    me = @@current
    each_thread do |rec|
      next if rec == me
      thread = LibLavinGC.pthread_mach_thread_np(rec.value.pthread)
      fatal("can't suspend a thread") if LibLavinGC.thread_suspend(thread) != 0
    end
    each_thread do |rec|
      next if rec == me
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
    me = @@current
    each_thread do |rec|
      next if rec == me
      LibLavinGC.thread_resume(LibLavinGC.pthread_mach_thread_np(rec.value.pthread))
    end
  end

  private def self.name_marker : Nil
    LibC.pthread_setname_np("GC-marker".to_unsafe)
  end

  # Returns the memory to the OS, it reads as zeros afterwards
  private def self.discard(memory : Void*, bytes : UInt64) : Bool
    # MADV_DONTNEED keeps the contents on macOS. Map new pages over the old ones.
    flags = LibC::MAP_FIXED | LibC::MAP_PRIVATE | LibC::MAP_ANON
    LibC.mmap(memory, bytes, LibC::PROT_READ | LibC::PROT_WRITE, flags, -1, 0) == memory
  end
end
