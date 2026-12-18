require "mqtt-protocol"

module LavinMQ::MQTT::Protocol
  # Just "copy" ::MQTT::Protocol to LavinMQ::MQTT::Protocol
  include ::MQTT::Protocol
end

# The pinned shard accepts legacy 0x72 PUBCOMP and skips the length check
# on the other acknowledgements. Reject both before reading any packet id.
module MQTT::Protocol
  {% for packet in %w[PubAck PubRec PubRel PubComp] %}
    struct {{ packet.id }}
      def self.from_io(io : MQTT::Protocol::IO, flags : Flags, remaining_length : UInt32)
        decode_assert remaining_length == 2, "invalid acknowledgement length"
        {% if packet == "PubComp" %}
          decode_assert flags.zero?, Error::InvalidFlags, flags
        {% end %}
        previous_def
      end
    end
  {% end %}
end
