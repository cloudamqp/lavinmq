require "../amqp/destination"

module LavinMQ
  module MQTT
    class PublishContext
      record Outcome, handled : Bool, counted_unroutable : Bool

      property? qos2 = false
      getter matches = Array({Subscriber, UInt8, String}).new
      # QoS 2 snapshots bindings in match order before routing. A nil
      # separates the destinations of each matching bridge filter.
      getter destinations = Deque(AMQP::Destination?).new
      getter pending : Hash(AMQP::Queue | Session, Tuple(UInt32, UInt64))?
      getter queues = Set(AMQP::Queue).new
      getter exchanges = Set(AMQP::Exchange).new
      getter outcomes = Hash(AMQP::Exchange, Outcome).new

      # Earlier matches of the same destination consume capacity too.
      # Only called for destinations that would refuse an overflow.
      def count_copy(destination, bytesize)
        pending = @pending ||= Hash(AMQP::Queue | Session, Tuple(UInt32, UInt64)).new
        count, bytes = pending.fetch(destination, {0u32, 0u64})
        pending[destination] = {count + 1, bytes + bytesize}
        {count, bytes}
      end

      def reset : self
        @matches.clear
        @outcomes.clear
        self
      end
    end
  end
end
