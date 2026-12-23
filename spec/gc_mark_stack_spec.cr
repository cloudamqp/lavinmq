require "spec"
require "weak_ref"
require "../src/stdlib/gc"
require "../src/stdlib/gc_lavinmq"

{% if flag?(:gc_lavinmq) %}
  module LavinGC
    describe "static roots" do
      it "excludes the collector's heap base from the scanned segments" do
        base = pointerof(@@heap_start).address
        @@nroots.times do |i|
          (@@root_lo[i] <= base && base < @@root_hi[i]).should be_false
        end
      end
    end

    describe "block metadata" do
      it "waits for the allocator to finish before probing or resizing a large object" do
        ptr = GC.malloc(8192)
        inside = (ptr.as(UInt8*) + 4096).as(Void*)
        {-> { GC.is_heap_ptr(inside) }, -> { GC.realloc(ptr, 9000) == ptr }}.each do |operation|
          ready = Atomic(Bool).new(false)
          go = Atomic(Bool).new(false)
          finished = Atomic(Bool).new(false)
          thread = Thread.new("gc-spec-metadata") do
            ready.set(true)
            until go.swap(false)
              Thread.yield
            end
            finished.set(operation.call)
          end
          until ready.get
            Thread.yield
          end
          lock
          begin
            go.set(true)
            while go.get
              Thread.yield
            end
            100.times { Thread.yield }
            premature = finished.get
          ensure
            unlock
          end
          thread.join
          premature.should be_false
          finished.get.should be_true
        end
      end
    end

    describe "releasing free pages" do
      it "leaves zeroed memory that can be used again" do
        bytes = @@os_page * 4
        memory = map(bytes, LibC::PROT_READ | LibC::PROT_WRITE).as(UInt8*)
        Slice.new(memory, bytes).fill(1_u8)
        discard((memory + @@os_page).as(Void*), @@os_page * 2).should be_true
        pages = Array.new(4) { |i| Slice.new(memory + @@os_page * i, @@os_page) }
        pages.map(&.all?(0_u8)).should eq [false, true, true, false]
        pages[1].fill(1_u8)
        pages[1].all?(1_u8).should be_true
        LibC.munmap(memory.as(Void*), bytes)
      end

      it "keeps the contents of a mark stack that grows" do
        marker = LibLavinGC::Marker.new
        5000_u64.times { |i| push(pointerof(marker), i, i) }
        marker.cap.should be > 4096
        5000.times.all? { |i| marker.base[i * 2] == i && marker.base[i * 2 + 1] == i }.should be_true
        LibC.munmap(marker.base.as(Void*), marker.cap * 16)
      end

      it "splits even an exact PMD at the last page for MADV_DONTNEED" do
        {4096_u64, 16384_u64, 65536_u64}.each do |page|
          pmd = page * (page // 8)
          stop = pmd >> BLOCK_SHIFT
          flags = Bytes.new(stop.to_i, F_DIRTY)
          calls = [] of {UInt64, UInt64}
          released = release_pages(0_u64, stop, page, flags.to_unsafe) do |offset, bytes|
            calls << {offset, bytes}
            true
          end
          calls.should eq [{0_u64, pmd - page}, {pmd - page, page}]
          released.should eq stop
          flags.all?(0_u8).should be_true
        end
      end

      it "leaves a failed chunk dirty and still releases the tail" do
        # With 4 KiB pages a full chunk spans 511 blocks.
        flags = Bytes.new(1025, F_DIRTY | F_AGED)
        released = release_pages(1_u64, 1024_u64, 4096_u64, flags.to_unsafe) do |offset, _|
          offset != 512_u64 * 4096
        end
        released.should eq 512
        flags[0].should eq(F_DIRTY | F_AGED)
        flags[1, 511].all?(0_u8).should be_true
        flags[512, 511].all?(F_DIRTY | F_AGED).should be_true
        flags[1023].should eq 0
        flags[1024].should eq(F_DIRTY | F_AGED)
      end
    end

    describe "weak link liveness" do
      it "distinguishes freed heap addresses from link storage outside the heap" do
        ptr = GC.malloc(8192)
        GC.free(ptr)
        lock
        freed = marked?(ptr.address)
        outside = marked?(pointerof(ptr).address)
        unlock
        freed.should be_false
        outside.should be_true
      end
    end

    describe "minor collections" do
      it "leave the marks of the old objects only, which the next one starts from" do
        pending!("needs generational collections") unless generational?
        old = Array.new(1000) { |i| GC.malloc(i.even? ? 64 : 5000) }
        GC.collect
        fresh = Array.new(1000) { |i| GC.malloc(i.even? ? 64 : 5000) }
        lock
        begin
          collect
          minor = !@@full
          fresh_marked = fresh.count { |ptr| marked?(ptr.address) }
          old_marked = old.count { |ptr| marked?(ptr.address) }
          same = @@marks.memcmp(@@olds, @@frontier * 4) == 0
        ensure
          unlock
        end
        minor.should be_true
        fresh_marked.should eq 0
        old_marked.should eq 1000
        same.should be_true
        fresh.all? { |ptr| GC.is_heap_ptr(ptr) }.should be_true
      end
    end

    describe "parallel marking" do
      it "counts only the queued range lengths without consuming the stack" do
        marker = LibLavinGC::Marker.new
        parallel_work?(pointerof(marker)).should be_false
        ranges = StaticArray[UInt64::MAX, SOLO_BYTES - 8, UInt64::MAX, 8_u64]
        marker.base = ranges.to_unsafe
        marker.top = 1_u64
        parallel_work?(pointerof(marker)).should be_false
        marker.top = 2_u64
        parallel_work?(pointerof(marker)).should be_true
        marker.top.should eq 2
      end
    end
  end
{% end %}

{% if flag?(:patched_libgc) %}
  lib LibGC
    fun set_log_fd = GC_set_log_fd(fd : LibC::Int)
    fun set_grow_mark_stack = GC_set_grow_mark_stack(value : Int)
    fun get_parallel = GC_get_parallel : Int
    $print_stats = GC_print_stats : LibC::Int
  end
{% end %}

describe "libgc" do
  it "pushes parked fiber stacks lazily without overflowing the mark stack" do
    {% if flag?(:patched_libgc) %}
      pending!("needs parallel GC markers") if LibGC.get_parallel == 0
      pending!("GC_DISABLE_GROW_MARK_STACK is set") if LibGC.get_grow_mark_stack == 0
      with_refs_on_parked_stack do
        with_grow_mark_stack(0) do
          mark_stack_overflows { GC.collect }.should be > 0
        end
        mark_stack_overflows { GC.collect }.should eq 0
      end
    {% elsif flag?(:gc_lavinmq) %}
      with_refs_on_parked_stack { GC.collect }
    {% else %}
      pending!("system libgc, build with make to link cloudamqp/bdwgc") unless ENV["CI"]?
      fail "built without -Dpatched_libgc"
    {% end %}
  end

  [0, 1].each do |grow|
    it "keeps objects referenced only from parked fiber stacks (grow_mark_stack=#{grow})" do
      fibers = 20_000
      done = Channel(Nil).new
      results = Channel(Bool).new
      fibers.times do |i|
        spawn do
          obj = Array.new(4, i)
          done.receive
          results.send obj.all?(i)
        end
      end
      Fiber.yield
      with_grow_mark_stack(grow) do
        4.times do
          GC.collect
          Array.new(fibers) { Array.new(4, -1) }
        end
      end
      fibers.times { done.send nil }
      intact = Array.new(fibers) { results.receive }
      intact.count(false).should eq 0
    end
  end
end

# What LavinMQ relies on from any collector, libgc or `make GC=lavinmq`
describe "GC" do
  it "finalizes unreachable objects, and only those" do
    before = GCSpec::Finalized.count
    kept = GCSpec.finalizables(1000)
    GCSpec.drop_finalizables(1000)
    GCSpec.collect
    finalized = GCSpec::Finalized.count - before
    # Conservative: a stale reference on the stack can keep a few
    finalized.should be > 900
    finalized.should be <= 1000
    kept.size.should eq 1000
  end

  it "clears weak references to collected objects only" do
    kept = Array.new(1000) { |i| [i] }
    weak_kept = kept.map { |obj| WeakRef.new(obj) }
    weak_dropped = GCSpec.weak_refs(1000)
    GCSpec.collect
    weak_kept.count { |ref| ref.value.nil? }.should eq 0
    weak_dropped.count { |ref| ref.value.nil? }.should be > 900
    kept.each_with_index { |obj, i| obj[0].should eq i }
  end

  it "keeps objects referenced only by a pointer into them" do
    [48, 3000, 100_000].each do |size|
      inside = Array.new(200) do |i|
        buffer = Pointer(UInt8).malloc(size)
        size.times { |j| buffer[j] = (i &+ j).to_u8! }
        buffer + size // 2
      end
      GCSpec.collect
      200.times { Pointer(UInt8).malloc(size).clear(size) }
      inside.each_with_index do |pointer, i|
        buffer = pointer - size // 2
        size.times { |j| buffer[j].should eq (i &+ j).to_u8! }
      end
    end
  end

  # A generational collector must notice that an old object was changed
  it "keeps new objects referenced only from old ones" do
    old = Array.new(20_000) { |i| [i] }
    replaced_in = Array.new(20_000, -1)
    table = Hash(Int32, Array(Int32)).new
    1000.times { |i| table[i] = [i] }
    GCSpec.collect
    10.times do |round|
      old.each_index do |i|
        next unless i % 7 == round % 7
        old[i] = [i, round]
        replaced_in[i] = round
      end
      1000.times { |i| table[i + 1000 * (round + 1)] = [i, round] if i % 3 == 0 }
      # Garbage, for collections that the allocation itself starts
      200_000.times { |i| [i, i, i, i] }
      old.each_with_index do |obj, i|
        obj.should eq(replaced_in[i] < 0 ? [i] : [i, replaced_in[i]])
      end
    end
    table.size.should eq 1000 + 10 * 334
    table.each { |key, value| value[0].should eq key % 1000 }
  end

  # A generational collector must get to the old objects without being asked to
  it "frees old objects that were dropped, as allocation goes on" do
    weak = GCSpec.old_weak_refs(1000)
    cleared = false
    2000.times do
      100_000.times { |i| [i, i, i, i] }
      break cleared = true if weak.count(&.value.nil?) > 900
    end
    cleared.should be_true
  end

  it "reuses the memory of collected objects" do
    GCSpec.collect
    before = GC.stats.heap_size
    2000.times { Bytes.new(1 << 20) }    # 2 GiB of large objects
    2_000_000.times { |i| [i, i, i, i] } # and many small ones
    (GC.stats.heap_size.to_i64 - before.to_i64).should be < 512_i64 << 20
  end

  it "doesn't collect while disabled" do
    before = GCSpec::Finalized.count
    GC.disable
    GC.disable
    begin
      GCSpec.drop_finalizables(1000)
      GC.enable
      GCSpec.collect
      GCSpec::Finalized.count.should eq before
    ensure
      GC.enable
    end
    GCSpec.collect
    (GCSpec::Finalized.count - before).should be > 900
  end

  it "rejects enabling an already enabled collector" do
    expect_raises(Exception, "GC is not disabled") { GC.enable }
  end

  {% if flag?(:gc_lavinmq) %}
    it "counts unused slots only once when threads hand off a partial block" do
      # Use native threads so starting each one doesn't allocate Crystal objects.
      GC.disable
      begin
        before = GC.stats
        16.times do
          ret = LibC.pthread_create(out thread, nil, ->(_arg : Void*) {
            GC.malloc_atomic(63)
          }, nil)
          ret.should eq 0
          LibC.pthread_join(thread, nil).should eq 0
        end
        after = GC.stats
      ensure
        GC.enable
      end
      # Sixteen 64-byte slots, plus at most one block charged in advance.
      (after.total_bytes - before.total_bytes).should be <= 16 * 64 + 4096
      (after.bytes_since_gc - before.bytes_since_gc).should be <= 16 * 64 + 4096
    end

    it "keeps new allocations out of half-full old pointer blocks" do
      unless LavinGC.generational?
        # Or a bug in minor collections would pass unnoticed
        {% if flag?(:linux) %}
          fail "CI must run generational collections: is userfaultfd allowed?" if ENV["CI"]?
        {% end %}
        pending!("needs generational collections")
      end
      # Four slots per block. Retain every other slot across a full GC.
      old = Array.new(512) { GC.malloc(1000) }
      old.each_index { |i| old[i] = Pointer(Void).null if i.odd? }
      GC.collect
      blocks = old.map { |ptr| ptr.address >> 12 }.to_set
      fresh = Array.new(512) { GC.malloc(1000) }
      # The allocating thread can still own one block at collection time.
      fresh.count { |ptr| blocks.includes?(ptr.address >> 12) }.should be <= 4
      old.count(&.null?).should eq 256
    end

    it "fills old pointer blocks when too much of the heap is unused slots in them" do
      pending!("needs generational collections") unless LavinGC.generational?
      # Four slots per block. Dropping every other object leaves at least 20 MiB
      # unused, and more than the tenth of what other specs left in use.
      GC.collect
      heap = GC.prof_stats
      count = 40_000 + ((heap.heap_size - heap.free_bytes) // 2048).to_i
      old = Array.new(count) { GC.malloc(1000) }
      old.each_index { |i| old[i] = Pointer(Void).null if i.odd? }
      GC.collect
      blocks = old.map { |ptr| ptr.address >> 12 }.to_set
      GC.disable
      begin
        fresh = Array.new(count) { GC.malloc(1000) }
      ensure
        GC.enable
      end
      reused = fresh.count { |ptr| blocks.includes?(ptr.address >> 12) }
      reused.should be > count // 4
      # A few MiB is left alone, to not scan all old blocks again
      reused.should be < count // 2 - 1000
      old.count(&.null?).should eq count // 2
    end

    it "still fills sparse blocks and blocks of pointer-free objects" do
      # Eight slots per block. Leave one pointerful or four atomic objects.
      [false, true].each do |atomic|
        old = Array.new(1024) { atomic ? GC.malloc_atomic(500) : GC.malloc(500) }
        stride = atomic ? 2 : 8
        old.each_index { |i| old[i] = Pointer(Void).null unless i.divisible_by?(stride) }
        GC.collect
        blocks = old.map { |ptr| ptr.address >> 12 }.to_set
        fresh = Array.new(2048) { atomic ? GC.malloc_atomic(500) : GC.malloc(500) }
        # Conservative roots and the thread's current block can keep some slots.
        fresh.count { |ptr| blocks.includes?(ptr.address >> 12) }.should be > 400
        old.count { |ptr| !ptr.null? }.should eq 1024 // stride
      end
    end

    # libgc gives up: "Signals delivery fails constantly"
    it "collects with a thread that was started with the collector's signals blocked" do
      mask = uninitialized LibC::SigsetT
      previous = uninitialized LibC::SigsetT
      LibC.sigfillset(pointerof(mask))
      stop = Atomic(Bool).new(false)
      started = Atomic(Bool).new(false)
      LibC.pthread_sigmask(LibLavinGC::SIG_BLOCK, pointerof(mask), pointerof(previous))
      begin
        # Not an execution context: its thread may be a pooled one, started earlier
        thread = Thread.new("gc-spec-masked") do
          until stop.get
            Array.new(100) { |i| "garbage #{i}" }
            started.set(true)
          end
        end
      ensure
        LibC.pthread_sigmask(LibC::SIG_SETMASK, pointerof(previous), nil)
      end
      until started.get
        Thread.yield
      end
      3.times { GC.collect }
      stop.set(true)
      thread.join
    end

    it "collects for a thread it didn't start, when that allocates large objects" do
      ret = LibC.pthread_create(out thread, nil, ->(_arg : Void*) {
        64.times { GC.malloc_atomic(1 << 20) }
        GC.collect
        Pointer(Void).null
      }, nil)
      ret.should eq 0
      LibC.pthread_join(thread, nil)
      # And doesn't wait for it once it's gone
      GC.collect
    end

    it "rejects collection callbacks that capture local state" do
      pauses = [] of UInt64
      expect_raises(ArgumentError) do
        LavinGC.on_collection = ->(pause : UInt64, _sweep : UInt64) { pauses << pause; nil }
      end
    end

    it "ignores pointer-shaped data in atomic objects awaiting finalization" do
      before = GCSpec.atomic_finalized.get
      GCSpec.atomic_pairs(100)
      GC.collect
      (GCSpec.atomic_finalized.get - before).should be > 180
    end

    it "clears every weak reference when a large target is explicitly freed" do
      target = GCSpec::LargeFinalized.new
      refs = Array.new(3) { WeakRef.new(target) }
      GC.free(target.as(Void*))
      refs.each { |ref| ref.value.nil?.should be_true }
    end

    it "doesn't clear a disappearing link in storage reused after an explicit free" do
      cell = GCSpec.reuse_link_storage
      GCSpec.collect
      cell.value.should eq 42_u64
    end

    it "doesn't run the finalizer of an explicitly freed large object on the next one there" do
      before = GCSpec::LargeFinalized.count
      reused = 0
      20.times { reused += 1 if GCSpec.free_and_reuse }
      reused.should be > 0
      GCSpec.collect
      GCSpec::LargeFinalized.count.should eq before
    end

    it "doesn't count memory returned to the OS as free in GC.stats" do
      GCSpec.large_garbage
      GCSpec.collect # returned by the second collection that finds it free
      stats = GC.stats
      stats.unmapped_bytes.should be >= 32_u64 << 20
      # prof_stats counts it, as libgc does
      GC.prof_stats.free_bytes.should be >= stats.free_bytes + (32_u64 << 20)
      GC.prof_stats.heap_size.should be >= stats.heap_size + (32_u64 << 20)
    end

    it "gives the memory back when an object shrinks to half or less" do
      # {from, to}: large to small, large to large, small to small
      { {262_144, 10}, {262_144, 100_000}, {2000, 500}, {64, 10} }.each do |from, to|
        [false, true].each do |atomic|
          ptr = (atomic ? GC.malloc_atomic(from) : GC.malloc(from)).as(UInt8*)
          from.times { |i| ptr[i] = i.to_u8! }
          shrunk = ptr.realloc(to)
          shrunk.should_not eq ptr
          to.times { |i| shrunk[i].should eq i.to_u8! }
          # Large objects are freed at once, small ones by the next collection
          GC.is_heap_ptr(ptr.as(Void*)).should be_false if from > 2048
        end
      end
    end

    it "shrinks in place when more than half stays in use" do
      { {262_144, 200_000}, {2000, 1100}, {64, 40} }.each do |from, to|
        ptr = GC.malloc(from)
        GC.realloc(ptr, to).should eq ptr
      end
    end

    it "has no stale pointers in a large object that grew in place" do
      junk = Array.new(50) { Pointer(Void*).malloc(1536) } # four blocks each
      junk.each { |ptr| 1536.times { |i| ptr[i] = Pointer(Void).new(0xDEADBEEF_u64) } }
      junk.each { |ptr| GC.free(ptr.as(Void*)) }
      grown = 0
      50.times do
        ptr = Pointer(Void*).malloc(1024) # three of those blocks
        bigger = ptr.realloc(1500)
        next unless bigger == ptr
        grown += 1
        (1024...1500).count { |i| !bigger[i].null? }.should eq 0
      end
      grown.should be > 0
    end
  {% end %}

  it "keeps what threads allocate while other threads collect" do
    threads = 4
    results = Channel(Bool).new
    threads.times do |t|
      Fiber::ExecutionContext::Isolated.new("gc-spec-#{t}") do
        intact = true
        20.times do
          list = Array.new(2000) { |i| {t, i, "#{t}-#{i}", Bytes.new(i % 300, t.to_u8)} }
          Array.new(2000) { |i| "garbage #{i}" }
          GC.collect if t == 0
          intact &&= list.each_with_index.all? do |(owner, i, str, bytes), index|
            owner == t && i == index && str == "#{t}-#{i}" && bytes.size == i % 300 && bytes.all?(t.to_u8)
          end
        end
        results.send intact
      end
    end
    threads.times { results.receive.should be_true }
  end
end

module GCSpec
  {% if flag?(:gc_lavinmq) %}
    @[NoInline]
    def self.reuse_link_storage : UInt64*
      # Keep a collection from coalescing the free span before we reuse it.
      GC.disable
      storage = GC.malloc_atomic(8192)
      # The link is in a continuation block of the large allocation.
      offset = 513
      link = storage.as(Void**) + offset
      link.value = GC.malloc(32)
      GC.register_disappearing_link(link)
      GC.free(storage)
      replacement = GC.malloc_atomic(8192)
      replacement.should eq storage
      cell = replacement.as(UInt64*) + offset
      cell.value = 42_u64
      cell
    ensure
      GC.enable
    end

    class_getter atomic_finalized = Atomic(Int32).new(0)

    @[NoInline]
    def self.atomic_pairs(count : Int32) : Nil
      finalize = ->(_obj : Void*) { @@atomic_finalized.add(1); nil }
      count.times do
        a = GC.malloc_atomic(16)
        b = GC.malloc_atomic(16)
        # Scanning either integer would delay the other finalizer by one collection.
        a.as(UInt64*).value = b.address
        b.as(UInt64*).value = a.address
        LavinGC.add_finalizer(a, finalize.pointer)
        LavinGC.add_finalizer(b, finalize.pointer)
      end
    end
  {% end %}

  class Finalized
    class_getter count = Atomic(Int32).new(0)

    def self.count : Int32
      @@count.get
    end

    def finalize
      @@count.add(1)
    end
  end

  class LargeFinalized
    class_getter count = Atomic(Int32).new(0)
    @data = uninitialized UInt8[8192]

    def self.count : Int32
      @@count.get
    end

    def finalize
      @@count.add(1)
    end
  end

  # Frees a large object with a finalizer, and leaves the next one at its address
  # to the collector. True if it did get that address.
  @[NoInline]
  def self.free_and_reuse : Bool
    address = LargeFinalized.new.as(Void*)
    GC.free(address)
    GC.malloc(8192) == address
  end

  @[NoInline]
  def self.large_garbage : Nil
    # Cleared, or a stale reference to the array keeps all of it
    Array.new(64) { Bytes.new(1 << 20, 1_u8) }.clear
  end

  # Not inlined, so that the objects aren't referenced from the caller's stack frame
  @[NoInline]
  def self.finalizables(count : Int32) : Array(Finalized)
    Array.new(count) { Finalized.new }
  end

  # Cleared, or a stale reference to the array keeps all of them
  @[NoInline]
  def self.drop_finalizables(count : Int32) : Nil
    finalizables(count).clear
  end

  @[NoInline]
  def self.weak_refs(count : Int32) : Array(WeakRef(Array(Int32)))
    Array.new(count) { |i| WeakRef.new([i]) }
  end

  # Weak references to objects that a full collection kept, and that nothing refers to anymore
  @[NoInline]
  def self.old_weak_refs(count : Int32) : Array(WeakRef(Array(Int32)))
    objects = Array.new(count) { |i| [i] }
    refs = objects.map { |object| WeakRef.new(object) }
    collect
    objects.clear
    refs
  end

  # Finalizers run after a collection, and an object they freed is reclaimed by the next
  def self.collect : Nil
    3.times do
      GC.collect
      Fiber.yield
    end
  end
end

REFS = 400_000

def with_refs_on_parked_stack(&)
  ready = Channel(Nil).new
  done = Channel(Nil).new
  intact = Channel(Bool).new
  spawn do
    refs = uninitialized StaticArray(Int64*, REFS)
    ptr = refs.to_unsafe
    REFS.times { |i| (ptr[i] = GC.malloc(16).as(Int64*)).value = i.to_i64 }
    ready.send nil
    done.receive
    intact.send (0...REFS).all? { |i| ptr[i].value == i }
  end
  ready.receive
  begin
    yield
  ensure
    done.send nil
  end
  Array.new(REFS) { GC.malloc(16).as(Int64*).value = -1_i64 }
  intact.receive.should be_true
end

def with_grow_mark_stack(value : Int32, &)
  {% if flag?(:patched_libgc) %}
    previous = LibGC.get_grow_mark_stack
    LibGC.set_grow_mark_stack(value)
    begin
      yield
    ensure
      LibGC.set_grow_mark_stack(previous)
    end
  {% else %}
    yield
  {% end %}
end

{% if flag?(:patched_libgc) %}
  def mark_stack_overflows(&) : Int32
    log = File.tempfile("gc")
    LibGC.set_log_fd(log.fd)
    LibGC.print_stats = 1
    begin
      yield
    ensure
      LibGC.print_stats = 0
      LibGC.set_log_fd(2)
    end
    File.read(log.path).scan("Mark stack overflow").size
  ensure
    log.try &.close
    log.try &.delete
  end
{% end %}
