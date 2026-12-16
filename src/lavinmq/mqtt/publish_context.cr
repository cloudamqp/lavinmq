require "../amqp/destination"

module LavinMQ
  module MQTT
    class PublishContext
      record Outcome, handled : Bool, counted_unroutable : Bool

      property? qos2 = false
      getter matches = Array({Subscriber, UInt8, String}).new
      getter destinations = Array(AMQP::Destination).new
      getter queues = Set(AMQP::Queue).new
      getter exchanges = Set(AMQP::Exchange).new
      getter outcomes = Hash(AMQP::Exchange, Outcome).new

      def reset : self
        @matches.clear
        @outcomes.clear
        self
      end
    end
  end
end
