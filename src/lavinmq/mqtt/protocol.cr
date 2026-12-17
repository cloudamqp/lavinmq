require "mqtt-protocol"

module LavinMQ::MQTT::Protocol
  # Just "copy" ::MQTT::Protocol to LavinMQ::MQTT::Protocol
  include ::MQTT::Protocol
end

# mqtt-protocol reads the id regardless of the advertised length on these
# packets. Reject a bad frame before it can settle a delivery.
module MQTT::Protocol
  {% for packet in ["PubAck", "PubRec", "PubRel"] %}
    struct {{ packet.id }}
      def self.from_io(io : MQTT::Protocol::IO, flags : Flags, remaining_length : UInt32)
        raise Error::PacketDecode.new("Invalid {{ packet.id }} length") unless remaining_length == 2
        previous_def
      end
    end
  {% end %}

  # The shard accepts the legacy 0x72 encoding. The broker requires the
  # reserved bits to be zero [MQTT-2.2.2-2].
  struct PubComp
    def self.from_io(io : MQTT::Protocol::IO, flags : Flags, remaining_length : UInt32)
      raise Error::InvalidFlags.new(flags) unless flags.zero?
      previous_def
    end
  end
end
