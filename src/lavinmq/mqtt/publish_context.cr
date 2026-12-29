require "../amqp/destination"
require "./subscription_options"

module LavinMQ
  module MQTT
    class PublishContext
      record Outcome, handled : Bool, counted_unroutable : Bool

      getter queues = Set(AMQP::Queue).new
      getter exchanges = Set(AMQP::Exchange).new
      getter outcomes = Hash(AMQP::Exchange, Outcome).new

      getter(matches) { Array({Subscriber, SubscriptionOptions, String}).new }

      def add_match(subscriber : Subscriber, options : SubscriptionOptions, filter : String) : Nil
        matches << {subscriber, options, filter}
      end

      def reset : self
        @matches.try &.clear
        @outcomes.clear
        self
      end
    end
  end
end
