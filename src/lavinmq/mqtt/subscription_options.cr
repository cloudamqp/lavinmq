require "../amqp"
require "./consts"

module LavinMQ
  module MQTT
    # What a client asked for on one topic filter. Stored as binding arguments.
    record SubscriptionOptions, qos : UInt8 do
      def self.from_arguments(arguments : AMQP::Table?) : self
        new(MQTT.qos(arguments))
      end

      def arguments : AMQP::Table
        MQTT.qos_arguments(@qos)
      end
    end
  end
end
