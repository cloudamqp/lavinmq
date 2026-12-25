require "../stdlib/channel"

# A class which has two channels, one for which a state is true
# and the other for when the state if false
class BoolChannel
  class StateChannel < Channel(Nil)
    class EndlessQueue < Deque(Nil)
      property? empty : Bool = true

      def shift(&)
        yield if empty?
      end

      def push(value : T)
        raise "Can't push to an EndlessQueue"
      end
    end

    @queue = EndlessQueue.new

    def activate
      @lock.sync do
        @queue.as(EndlessQueue).empty = false
        while receiver_ptr = dequeue_receiver
          receiver_ptr.value.data = nil
          receiver_ptr.value.state = DeliveryState::Delivered
          receiver_ptr.value.fiber.enqueue
        end
      end
    end

    def deactivate
      @lock.sync do
        @queue.as(EndlessQueue).empty = true
      end
    end
  end

  getter when_true = StateChannel.new
  getter when_false = StateChannel.new
  @value : Atomic(Bool)
  @wake_one : Bool?
  # Makes updating the value and switching the active channel one step, so
  # concurrent sets can't leave them disagreeing
  @lock = Mutex.new
  # Turn channels of the fibers in #wait_until, first in line first
  @line = Deque(::Channel(Nil)).new
  @line_size = Atomic(Int32).new(0)

  def initialize(value : Bool, @wake_one : Bool? = nil)
    @value = Atomic.new(value)
    if value
      @when_true.activate
    else
      @when_false.activate
    end
  end

  def value
    @value.get(:acquire)
  end

  def has_waiters? : Bool
    @line_size.get(:acquire) > 0
  end

  # Wakes one waiter in #wait_until when the value is already *target*.
  # Unlocked fast return when nobody is waiting.
  def signal_one(target : Bool) : Nil
    return unless value == target && has_waiters?
    @lock.synchronize { wake_one_in_line if value == target }
  end

  def swap(value : Bool)
    @lock.synchronize do
      ret = @value.swap(value)
      update_active_channel(value) unless ret == value
      ret
    end
  end

  def set(value : Bool) : Nil
    @lock.synchronize do
      @value.set(value)
      update_active_channel(value)
    end
    nil
  end

  private def update_active_channel(value)
    if value
      @when_false.deactivate
      @when_true.activate
    else
      @when_true.deactivate
      @when_false.activate
    end
    if @wake_one.nil?
      wake_first_in_line
    elsif @wake_one == value
      wake_one_in_line
    end
  end

  # Blocks until the value is *target* and this fiber is first in line. Only
  # the first is woken, and it wakes the next as it leaves. All waiters on
  # one BoolChannel must wait for the same value, or one can block the line.
  # Returns false when aborted or after *timeout* without a turn. Takes no
  # block: a waiter that blocks while in line, e.g. on a client's socket,
  # would hold the turn for everyone behind it.
  def wait_until(target : Bool, turn : ::Channel(Nil), abort : ::Channel,
                 timeout : Time::Span? = nil) : Bool
    if @wake_one == target
      wait_until_wake_one(target, turn, abort, timeout)
    else
      wait_until_all(target, turn, abort, timeout)
    end
  end

  private def wait_until_all(target : Bool, turn : ::Channel(Nil), abort : ::Channel,
                             timeout : Time::Span? = nil) : Bool
    @lock.synchronize do
      @line.push turn
      @line_size.set(@line.size, :release)
    end
    loop do
      return true if @lock.synchronize { value == target && @line.first? == turn }
      return false unless receive_turn(turn, abort, timeout)
    end
  ensure
    @lock.synchronize do
      if @line.first? == turn
        @line.shift
        @line_size.set(@line.size, :release)
      elsif @line.delete(turn)
        @line_size.set(@line.size, :release)
      end
      turn.try_receive?
      wake_first_in_line if value == target
    end
  end

  # Wake-one mode: each transition to *target* or #signal_one(target) pops
  # and wakes a single waiter instead of letting every waiter pass in turn.
  # A woken waiter that exits via abort/timeout passes the wake on.
  private def wait_until_wake_one(target : Bool, turn : ::Channel(Nil), abort : ::Channel,
                                  timeout : Time::Span? = nil) : Bool
    granted = false
    @lock.synchronize do
      if value == target && @line.empty?
        granted = true
        return true
      end
      turn.try_receive?
      @line.push turn
      @line_size.set(@line.size, :release)
    end
    loop do
      return false unless receive_turn(turn, abort, timeout)
      @lock.synchronize do
        if value == target
          granted = true
          return true
        end
        turn.try_receive?
        @line.unshift turn
        @line_size.set(@line.size, :release)
      end
    end
  ensure
    unless granted
      @lock.synchronize do
        if @line.delete(turn)
          @line_size.set(@line.size, :release)
          turn.try_receive?
        else
          turn.try_receive?
          wake_one_in_line if value == target
        end
      end
    end
  end

  private def receive_turn(turn : ::Channel(Nil), abort : ::Channel, timeout : Time::Span?) : Bool
    if timeout
      select
      when turn.receive
        true
      when abort.receive?
        false
      when timeout(timeout)
        false
      end
    else
      select
      when turn.receive
        true
      when abort.receive?
        false
      end
    end
  end

  private def wake_first_in_line : Nil
    if turn = @line.first?
      turn.try_send?(nil)
    end
  end

  private def wake_one_in_line : Nil
    if turn = @line.shift?
      @line_size.set(@line.size, :release)
      turn.try_send?(nil)
    end
  end

  # Doesn't release fibers in #wait_until, they leave through their
  # abort channel
  def close
    @when_true.close
    @when_false.close
  end
end
