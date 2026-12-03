{% if flag?(:patched_libgc) && !flag?(:gc_none) && !flag?(:interpreted) %}
  module GC
    LIBGC_VERSION = {{ env("LIBGC_VERSION") || "unknown" }}

    def self.push_stack(stack_top, stack_bottom) : Nil
      LibGC.push_all_grow(stack_top, stack_bottom)
    end
  end

  lib LibGC
    fun push_all_grow = GC_push_all_grow(bottom : Void*, top : Void*)
    fun get_grow_mark_stack = GC_get_grow_mark_stack : Int
  end
{% end %}

{% if !flag?(:gc_none) && !flag?(:interpreted) %}
  lib LibGC
    # Collects, then returns to the OS every heap block that has been free
    # for more than one collection, regardless of GC_UNMAP_THRESHOLD. Blocks
    # freed by this collection are returned by a later one.
    fun gcollect_and_unmap = GC_gcollect_and_unmap
  end
{% end %}
