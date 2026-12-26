require "spec"
require "wait_group"
require "../src/lavinmq/bool_channel"

describe BoolChannel do
  # set updates the value and then switches which channel is active, so two
  # concurrent sets with different values could leave the value and the
  # active channel disagreeing, waking or blocking waiters wrongly
  it "keeps the active channel in sync with the value under concurrent sets" do
    ctx = Fiber::ExecutionContext::Parallel.new("bool-channel", 4)
    mismatches = 0
    deadline = Time.instant + 5.seconds
    2_000.times do
      break if Time.instant >= deadline
      bc = BoolChannel.new(false)
      wg = WaitGroup.new(4)
      4.times do |i|
        ctx.spawn do
          500.times { i.even? ? bc.set(true) : bc.swap(false) }
        ensure
          wg.done
        end
      end
      wg.wait
      active = select
      when bc.when_true.receive
        true
      when bc.when_false.receive
        false
      else
        nil
      end
      mismatches += 1 unless active == bc.value
    end
    mismatches.should eq 0
  end

  it "lets a fiber already in wait_until through before one that arrives later" do
    bc = BoolChannel.new(false)
    abort = Channel(Nil).new
    order = [] of Symbol
    spawn do
      bc.wait_until(true, Channel(Nil).new(1), abort)
      order << :first
    end
    Fiber.yield
    bc.set(true) # wakes the first waiter, which hasn't run yet
    bc.wait_until(true, Channel(Nil).new(1), abort).should be_true
    order << :second
    order.should eq [:first, :second]
  end

  it "lets the next in line through when the first is aborted after its turn came" do
    bc = BoolChannel.new(false)
    abort = Channel(Nil).new
    second = Channel(Bool).new(1)
    spawn { bc.wait_until(true, Channel(Nil).new(1), abort) }
    spawn { second.send bc.wait_until(true, Channel(Nil).new(1), Channel(Nil).new) }
    Fiber.yield
    abort.close  # the first waiter picks abort but hasn't run yet
    bc.set(true) # so its turn comes after it chose to leave
    select
    when ok = second.receive
      ok.should be_true
    when timeout(1.second)
      fail "the second waiter was never let through"
    end
  end

  it "wakes one waiter per transition and signal_one in wake_one mode" do
    bc = BoolChannel.new(true, wake_one: false)
    woken = Channel(Int32).new(3)
    3.times do |i|
      spawn do
        bc.wait_until(false, Channel(Nil).new(1), Channel(Nil).new).should be_true
        woken.send i
      end
    end
    nothing_woken = -> do
      select
      when woken.receive then false
      when timeout 20.milliseconds then true
      end
    end
    wait_for_waiters = ->(expected : Int32) do
      deadline = Time.instant + 1.second
      until bc.@line_size.get(:acquire) == expected
        raise "timed out waiting for #{expected} waiters" if Time.instant >= deadline
        Fiber.yield
      end
    end
    wait_for_waiters.call(3)
    bc.signal_one(false) # value is true: no-op
    nothing_woken.call.should be_true
    bc.set(false)
    first = woken.receive
    nothing_woken.call.should be_true
    bc.signal_one(false)
    second = woken.receive
    second.should_not eq first
    nothing_woken.call.should be_true
    bc.set(true) # must not wake remaining waiter waiting for false
    bc.signal_one(false)
    nothing_woken.call.should be_true
    bc.set(false)
    third = woken.receive
    [first, second, third].sort.should eq [0, 1, 2]
    bc.signal_one(false)
    nothing_woken.call.should be_true
  end

  it "passes wake_one wake to the next waiter when the woken waiter aborts or times out" do
    bc = BoolChannel.new(true, wake_one: false)
    abort = Channel(Nil).new
    second = Channel(Bool).new(1)
    spawn { bc.wait_until(false, Channel(Nil).new(1), abort) }
    spawn { second.send bc.wait_until(false, Channel(Nil).new(1), Channel(Nil).new) }
    Fiber.yield
    abort.close
    bc.set(false)
    select
    when ok = second.receive
      ok.should be_true
    when timeout(1.second)
      fail "the second wake_one waiter was never woken after abort"
    end

    bc2 = BoolChannel.new(true, wake_one: false)
    timed_out = Channel(Bool).new(1)
    second2 = Channel(Bool).new(1)
    spawn { timed_out.send bc2.wait_until(false, Channel(Nil).new(1), Channel(Nil).new, 20.milliseconds) }
    Fiber.yield
    spawn { second2.send bc2.wait_until(false, Channel(Nil).new(1), Channel(Nil).new) }
    Fiber.yield
    timed_out.receive.should be_false
    bc2.set(false)
    select
    when ok = second2.receive
      ok.should be_true
    when timeout(1.second)
      fail "the second wake_one waiter was never woken after timeout"
    end
  end

  it "leaves no stale turn token when reusing turn from non-wake-one to wake-one" do
    normal = BoolChannel.new(false)
    wake_one = BoolChannel.new(true, wake_one: false)
    turn = Channel(Nil).new(1)
    abort = Channel(Nil).new

    normal_done = Channel(Bool).new(1)
    spawn { normal_done.send normal.wait_until(true, turn, abort) }
    Fiber.yield
    normal.set(true)
    normal_done.receive.should be_true

    woken = Channel(Bool).new(1)
    spawn { woken.send wake_one.wait_until(false, turn, abort) }
    select
    when woken.receive
      fail "stale turn token caused premature wakeup on wake_one channel"
    when timeout(20.milliseconds)
    end
    wake_one.set(false)
    select
    when ok = woken.receive
      ok.should be_true
    when timeout(1.second)
      fail "waiter was not woken when wake_one became false"
    end
  end
end
