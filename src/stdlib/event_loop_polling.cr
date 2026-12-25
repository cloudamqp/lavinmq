# Crystal 1.22's polling event loop has two races under parallel contexts:
# 1. `resume_all` returns early when `io.__evloop_data` is still invalid, so a
#    concurrent first `wait` can allocate the entry, register the fd after
#    `close` set `@closed = true`, and suspend forever holding `@fd_lock`.
# 2. `wait` calls `add_timer` after releasing the arena entry lock, so a
#    concurrent `unsafe_resume_io` can dequeue the event, fail `delete_timer`,
#    and leave the fiber suspended until the timeout fires.
#
# Guarded to Crystal 1.22.x; remove once Crystal fixes both races.
{% if Crystal::EventLoop.has_constant?(:Polling) && compare_versions(Crystal::VERSION, "1.22.0") >= 0 && compare_versions(Crystal::VERSION, "1.23.0") < 0 %}
  class Crystal::EventLoop::Polling::Arena(T, BLOCK_BYTESIZE)
    def sync_at(index : Int32, &) : Nil
      return unless 0 <= index < @capacity
      entry = at(index, grow: true)
      entry.value.@lock.sync do
        yield entry
      end
    end
  end

  abstract class Crystal::EventLoop::Polling
    private def resume_all(io)
      fd = io.fd
      return if fd < 0

      Polling.arena.sync_at(fd) do |entry|
        index = io.__evloop_data
        next unless index.valid?
        next unless entry.value.allocated?
        next unless entry.value.generation == index.generation

        pd = entry.value.pointer
        begin
          pd.value.@readers.ready_all do |event|
            pd.value.@event_loop.try(&.unsafe_resume_io(event, &.enqueue))
          end

          pd.value.@writers.ready_all do |event|
            pd.value.@event_loop.try(&.unsafe_resume_io(event, &.enqueue))
          end

          pd.value.remove(fd)
        ensure
          entry.value.free
        end
      end
    end

    private def wait(type : Polling::Event::Type, io, timeout, &)
      event = uninitialized Event

      if (index = io.__evloop_data).valid?
        event = Event.new(type, Fiber.current, index, timeout)
        return false unless wait_existing(io, index, pointerof(event)) { |pd, ev| yield pd, ev }
      else
        return false unless wait_allocate(type, io, timeout, pointerof(event)) { |pd, ev| yield pd, ev }
      end

      Fiber.suspend
      event.timed_out?
    end

    private def wait_existing(io, index : Arena::Index, event : Pointer(Event), &) : Bool
      Polling.arena.get?(index) do |pd|
        return false if io.closed?
        pd.value.take_ownership(self, io.fd, index) unless pd.value.owned_by?(self)
        yield pd, event
        add_timer(event) if event.value.wake_at?
      end
    end

    private def wait_allocate(type : Polling::Event::Type, io, timeout, event : Pointer(Event), &) : Bool
      registered = false
      Polling.arena.sync_at(io.fd) do |entry|
        next if io.closed?

        if entry.value.allocated?
          index = io.__evloop_data
          next unless index.valid? && entry.value.generation == index.generation
          pd = entry.value.pointer
          pd.value.take_ownership(self, io.fd, index) unless pd.value.owned_by?(self)
        else
          entry.value.allocated = true
          index = Arena::Index.new(io.fd, entry.value.generation)
          pd = entry.value.pointer
          io.__evloop_data = index
          pd.value.take_ownership(self, io.fd, index)
        end

        event.value = Event.new(type, Fiber.current, index, timeout)
        registered = true
        yield pd, event
        add_timer(event) if event.value.wake_at?
      end
      registered
    end
  end
{% end %}
