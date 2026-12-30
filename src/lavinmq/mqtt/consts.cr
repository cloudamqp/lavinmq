require "../amqp"

module LavinMQ
  module MQTT
    EXCHANGE      = "mqtt.default"
    QOS_HEADER    = "mqtt.qos"
    RETAIN_HEADER = "mqtt.retain"

    SESSION_PREFIX = "mqtt."

    # Topics and filters must fit in AMQP short strings.
    MAX_TOPIC_BYTESIZE = UInt8::MAX

    # Session names are queue names, which are AMQP short strings
    MAX_CLIENT_ID_BYTESIZE = UInt8::MAX - SESSION_PREFIX.bytesize

    # Session expiry intervals in seconds, with the values MQTT 5 gives them.
    # Sessions can't expire after a delay yet, so these are the only two in use.
    EXPIRES_ON_DISCONNECT = 0u32
    NEVER_EXPIRES         = UInt32::MAX

    RETAIN_HEADERS = AMQP::Table.new({RETAIN_HEADER => true})

    QOS0_ARGUMENTS = AMQP::Table.new({QOS_HEADER => 0u8})
    QOS1_ARGUMENTS = AMQP::Table.new({QOS_HEADER => 1u8})
    QOS2_ARGUMENTS = AMQP::Table.new({QOS_HEADER => 2u8})

    # Callers must treat the shared tables as read-only.
    def self.qos_arguments(qos : UInt8) : AMQP::Table
      case qos
      when 0u8 then QOS0_ARGUMENTS
      when 1u8 then QOS1_ARGUMENTS
      else          QOS2_ARGUMENTS
      end
    end

    # HTTP and imported bindings can use any integer type for QoS.
    def self.qos(arguments : AMQP::Table?) : UInt8
      qos = arguments.try { |args| args[QOS_HEADER]?.as?(Int) } || 0
      qos.clamp(0, 2).to_u8
    end
  end
end
