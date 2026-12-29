require "../amqp"
require "./subscription_options"

module LavinMQ
  module MQTT
    # Identifies an MQTT subscription within an exchange's `@bindings`.
    #
    # Mirrors the interface of `LavinMQ::AMQP::BindingKey` (`routing_key`,
    # `arguments`, `properties_key`) so that `MQTT::SubscriptionDetails` and
    # `AMQP::BindingDetails` stay interchangeable through duck typing, while keeping
    # MQTT decoupled from the AMQP binding key type.
    #
    # The subscription topic filter is carried in `topic_filter` (also exposed as
    # `routing_key` for interface parity); the rest of the subscription is carried in
    # `options`. `arguments` exposes the options as the `AMQP::Table` the rest of the
    # system expects. It is nilable only for parity with
    # `AMQP::BindingKey#arguments`; it never is.
    struct SubscriptionKey
      getter topic_filter : String
      getter options : SubscriptionOptions

      def initialize(@topic_filter : String, @options : SubscriptionOptions)
      end

      # Kept for parity with `LavinMQ::AMQP::BindingKey#routing_key` (duck typing).
      def routing_key : String
        @topic_filter
      end

      def arguments : AMQP::Table?
        @options.arguments
      end

      def properties_key
        return "~" if topic_filter.empty?
        "#{topic_filter}~#{@options.qos}"
      end
    end
  end
end
