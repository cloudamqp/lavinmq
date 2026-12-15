require "./spec_helper"

describe LavinMQ::SyncPool do
  it "yields every index once" do
    pool = LavinMQ::SyncPool.new(4)
    begin
      counts = Array(Int32).new(100, 0)
      lock = Mutex.new
      3.times { pool.each(100) { |i| lock.synchronize { counts[i] += 1 } } }
      counts.should eq [3] * 100
    ensure
      pool.close
    end
  end

  it "runs the blocks at the same time, on as many threads as it was given" do
    pool = LavinMQ::SyncPool.new(4)
    begin
      running = Atomic(Int32).new(0)
      peak = Atomic(Int32).new(0)
      pool.each(16) do
        peak.max(running.add(1) + 1)
        # Blocks the thread, like a sync does
        Thread.sleep(20.milliseconds)
        running.sub(1)
      end
      peak.get.should eq 4
    ensure
      pool.close
    end
  end

  it "runs on the calling thread only when given one thread" do
    pool = LavinMQ::SyncPool.new(1)
    begin
      thread = Thread.current
      threads = Array(Thread).new
      pool.each(8) { threads << Thread.current }
      threads.should eq [thread] * 8
    ensure
      pool.close
    end
  end

  it "raises an exception that a block raised, after the running blocks have finished" do
    pool = LavinMQ::SyncPool.new(4)
    begin
      running = Atomic(Int32).new(0)
      expect_raises(IO::Error, "failed") do
        pool.each(16) do |i|
          running.add(1)
          Thread.sleep(20.milliseconds)
          running.sub(1)
          raise IO::Error.new("failed") if i == 0
        end
      end
      running.get.should eq 0
      # And is usable afterwards
      count = Atomic(Int32).new(0)
      pool.each(8) { count.add(1) }
      count.get.should eq 8
    ensure
      pool.close
    end
  end

  it "runs the blocks itself once it's closed" do
    pool = LavinMQ::SyncPool.new(4)
    pool.each(4) { }
    pool.close
    count = Atomic(Int32).new(0)
    pool.each(8) { count.add(1) }
    count.get.should eq 8
  end
end
