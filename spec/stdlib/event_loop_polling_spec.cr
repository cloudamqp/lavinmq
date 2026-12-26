require "spec"
require "socket"
require "../../src/stdlib/event_loop_polling"

private class PollingRaceBarrier
  @ready = Atomic(Int32).new(0)

  def arrive_and_wait : Nil
    @ready.add(1, :acquire_release)
    while @ready.get(:acquire) < 2
      Intrinsics.pause
    end
  end

  def reset : Nil
    @ready.set(0, :release)
  end
end

describe Crystal::EventLoop::Polling do
  it "does not deadlock when TCPServer#close races with first #accept?" do
    barrier = PollingRaceBarrier.new
    cmds = Channel(TCPServer?).new
    closed = Channel(Nil).new(1)
    timed_out = false
    ctx = Fiber::ExecutionContext::Isolated.new("close-tcp-server") do
      while server = cmds.receive?
        barrier.arrive_and_wait
        server.close
        closed.send(nil)
      end
    end
    begin
      1_000.times do |i|
        barrier.reset
        server = TCPServer.new("127.0.0.1", 0)
        accepted = Channel(Nil).new(1)
        spawn do
          barrier.arrive_and_wait
          server.accept?
        rescue IO::Error
        ensure
          accepted.send(nil)
        end
        cmds.send(server)
        select
        when closed.receive
        when timeout(5.seconds)
          timed_out = true
          fail "TCPServer#close deadlocked on iteration #{i}"
        end
        select
        when accepted.receive
        when timeout(5.seconds)
          timed_out = true
          fail "TCPServer#accept? hung on iteration #{i}"
        end
      end
    ensure
      cmds.close
      ctx.wait unless timed_out
    end
  end

  it "does not hang when closing an IO with a read_timeout racing with #read" do
    barrier = PollingRaceBarrier.new
    cmds = Channel(IO::FileDescriptor?).new
    closed = Channel(Nil).new(1)
    timed_out = false
    ctx = Fiber::ExecutionContext::Isolated.new("close-pipe") do
      while pipe_read = cmds.receive?
        barrier.arrive_and_wait
        pipe_read.close
        closed.send(nil)
      end
    end
    begin
      500.times do |i|
        barrier.reset
        r, w = IO.pipe
        begin
          r.read_timeout = 10.seconds
          finished = Channel(Nil).new(1)
          spawn do
            barrier.arrive_and_wait
            buf = uninitialized UInt8[1]
            r.read(buf.to_slice)
          rescue IO::Error
          ensure
            finished.send(nil)
          end
          cmds.send(r)
          select
          when closed.receive
          when timeout(5.seconds)
            timed_out = true
            fail "IO::FileDescriptor#close deadlocked on iteration #{i}"
          end
          select
          when finished.receive
          when timeout(5.seconds)
            timed_out = true
            fail "IO::FileDescriptor#read hung on iteration #{i}"
          end
        ensure
          w.close
        end
      end
    ensure
      cmds.close
      ctx.wait unless timed_out
    end
  end

  it "does not return spuriously when two fibers race on first wait_readable" do
    barrier = PollingRaceBarrier.new
    results = Channel(Bool).new(2)
    ctx = Fiber::ExecutionContext::Parallel.new("wait-readable-race", 2)
    20.times do |i|
      barrier.reset
      r, w = IO.pipe
      begin
        r.read_timeout = 30.milliseconds
        2.times do
          ctx.spawn do
            timed_out = false
            begin
              barrier.arrive_and_wait
              Crystal::EventLoop.current.wait_readable(r)
            rescue IO::TimeoutError
              timed_out = true
            ensure
              results.send(timed_out)
            end
          end
        end
        first = results.receive
        second = results.receive
        unless first && second
          fail "wait_readable returned spuriously on iteration #{i} (#{first}, #{second})"
        end
      ensure
        r.close
        w.close
      end
    end
  end
end
