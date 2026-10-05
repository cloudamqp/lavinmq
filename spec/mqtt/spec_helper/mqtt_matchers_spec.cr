require "./mqtt_helpers_spec"

module MqttMatchers
  struct ClosedExpectation
    include MqttHelpers

    def match(actual : MQTT::Protocol::IO)
      return true if actual.closed?
      MQTT::Protocol::Packet.from_io(actual)
      false
    rescue IO::TimeoutError
      false
    rescue IO::Error
      true
    rescue ex : MQTT::Protocol::Error::PacketDecode
      # The shard reports an EOF within a packet this way: the server closed
      # mid-send
      ex.message == "truncated packet"
    end

    def failure_message(actual_value)
      "Expected socket to be closed"
    end

    def negative_failure_message(actual_value)
      "Expected socket to be open"
    end
  end

  def be_closed
    ClosedExpectation.new
  end

  struct EmptyMatcher
    include MqttHelpers

    def match(actual)
      ping(actual)
      resp = read_packet(actual)
      resp.is_a?(MQTT::Protocol::PingResp)
    end

    def failure_message(actual_value)
      "Expected socket to be drained"
    end

    def negative_failure_message(actual_value)
      "Expected socket to not be drained"
    end
  end

  def be_drained
    EmptyMatcher.new
  end
end
