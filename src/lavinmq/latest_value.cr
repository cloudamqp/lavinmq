# Holds a value, and notifies one consumer when it changes. Changes it hasn't
# seen yet coalesce, so it always acts on the newest value.
class LatestValue(T)
  @lock = Mutex.new
  @changed = Channel(Nil).new(1)

  def initialize(@value : T)
  end

  def get : T
    @lock.synchronize { @value }
  end

  def set(value : T) : Nil
    changed = @lock.synchronize do
      next false if @value == value
      @value = value
      true
    end
    @changed.try_send?(nil) if changed
  end

  # Receives once the value changed since the last receive, nil once closed
  def changed : Channel(Nil)
    @changed
  end

  def close : Nil
    @changed.close
  end
end
