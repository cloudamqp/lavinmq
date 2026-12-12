# Holds a value, and notifies subscribers when it changes. Changes a
# subscriber hasn't seen yet coalesce, so it always acts on the newest value.
class LatestValue(T)
  @lock = Mutex.new
  @subscribers = Array(Channel(Nil)).new

  def initialize(@value : T)
  end

  def get : T
    @lock.synchronize { @value }
  end

  def set(value : T) : Nil
    @lock.synchronize do
      return if @value == value
      @value = value
      @subscribers.each &.try_send?(nil)
    end
  end

  # Receives once the value changed since the last receive, see #unsubscribe
  def subscribe : Channel(Nil)
    Channel(Nil).new(1).tap { |ch| @lock.synchronize { @subscribers << ch } }
  end

  def unsubscribe(channel : Channel(Nil)) : Nil
    @lock.synchronize { @subscribers.delete(channel) }
    channel.close
  end
end
