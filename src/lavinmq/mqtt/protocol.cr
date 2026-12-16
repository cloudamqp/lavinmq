require "mqtt-protocol"

module LavinMQ::MQTT::Protocol
  # Just "copy" ::MQTT::Protocol to LavinMQ::MQTT::Protocol
  include ::MQTT::Protocol
end

# mqtt-protocol 0.3.1 uses PUBREL's flags for PUBCOMP, and doesn't check
# every remaining length. Remove these overrides when updating the shard.
module MQTT::Protocol
  struct PubComp
    def self.from_io(io : MQTT::Protocol::IO, flags : Flags, remaining_length : UInt32)
      decode_assert flags.zero?, Error::InvalidFlags, flags
      decode_assert remaining_length == 2, "invalid PUBCOMP length"
      new(io.read_int)
    end

    def to_io(io)
      io.write_byte(TYPE << 4)
      io.write_remaining_length remaining_length
      io.write_int packet_id
    end
  end

  {% for packet in %w[PubAck PubRec PubRel] %}
    struct {{ packet.id }}
      def self.from_io(io : MQTT::Protocol::IO, flags : Flags, remaining_length : UInt32)
        decode_assert remaining_length == 2, "invalid acknowledgement length"
        previous_def
      end
    end
  {% end %}
end
