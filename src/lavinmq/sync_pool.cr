require "wait_group"
require "./logger"

module LavinMQ
  # Runs blocking syncs (fsync, msync) of several files at the same time.
  #
  # Synced one after the other each file waits for its own journal commit and
  # device flush, a millisecond or more on a network disk, so a publish
  # confirm that depends on 30 files waits 30 times that. Concurrent syncs
  # share commits and flushes and their data is written at the device's queue
  # depth, without also writing everything else that is dirty, as a syncfs
  # does.
  #
  # Each sync blocks its thread in the syscall, and a parallel execution
  # context doesn't start another thread for that, so the workers are
  # threads of their own. They are started when first needed and live until
  # the pool is closed. The caller takes part in the work, so a single file
  # involves no other thread.
  class SyncPool
    Log = LavinMQ::Log.for "sync_pool"

    private class Work
      @next = Atomic(Int32).new(0)
      @error = Atomic(Exception?).new(nil)

      def initialize(@count : Int32, @block : Int32 ->)
        @done = WaitGroup.new(@count)
      end

      # Takes indexes until none are left. Each is counted as done, also the
      # ones skipped after an error, so that #wait only depends on the
      # threads that did take one: a worker that never gets to its Work
      # leaves the indexes to the others.
      def run : Nil
        while (i = @next.add(1, :relaxed)) < @count
          begin
            @block.call(i) unless @error.get(:relaxed)
          rescue ex
            @error.compare_and_set(nil, ex)
          ensure
            @done.done
          end
        end
      end

      def wait : Nil
        @done.wait
      end

      def error : Exception?
        @error.get
      end
    end

    @started = 0
    @max_workers : Int32
    @work : ::Channel(Work)
    @lock = Mutex.new

    # *threads* is how many syncs run at the same time, the caller's included
    def initialize(threads : Int32)
      @max_workers = Math.max(threads, 1) - 1
      @work = ::Channel(Work).new(Math.max(@max_workers, 1))
    end

    # Yields each index below *count*, on this and the pool's threads, and
    # returns when all have been. Raises the first exception a block raised,
    # after which the indexes not yet started are skipped.
    def each(count : Int32, &block : Int32 ->) : Nil
      helpers = Math.min(count - 1, @max_workers)
      return count.times { |i| block.call(i) } if helpers < 1
      work = Work.new(count, block)
      start_workers(helpers)
      begin
        helpers.times do
          select
          when @work.send(work)
          else
            break # the workers are behind, don't wait for them
          end
        end
      rescue ::Channel::ClosedError
      end
      work.run
      work.wait
      work.error.try { |ex| raise ex }
    end

    # The workers finish what was handed to them and exit
    def close : Nil
      @work.close
    end

    # Without the thread the caller syncs more of the files itself
    private def start_workers(count : Int32) : Nil
      @lock.synchronize do
        while @started < count
          Fiber::ExecutionContext::Isolated.new("Sync pool #{@started + 1}") do
            while work = @work.receive?
              work.run
            end
          end
          @started += 1
        end
      end
    rescue ex
      Log.warn(exception: ex) { "Failed to start a sync thread: #{ex.message}" }
    end
  end
end
