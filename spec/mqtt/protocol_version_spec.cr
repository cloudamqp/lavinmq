require "./spec_helper"

module MqttSpecs
  extend MqttHelpers
  extend MqttMatchers
  describe "MQTT protocol version" do
    it "reports MQTT 3.1.1 for protocol level 4" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          conn = wait_for { server.connections.first?.as?(LavinMQ::MQTT::Client) }
          conn.details_tuple[:protocol].should eq "MQTT 3.1.1"
        end
      end
    end

    it "reports MQTT 3.1 for protocol level 3 (MQIsdp)" do
      with_server do |server|
        with_client_io(server, MQTT::Protocol::Version::V3_1) do |io|
          connect(io)
          conn = wait_for { server.connections.first?.as?(LavinMQ::MQTT::Client) }
          conn.details_tuple[:protocol].should eq "MQTT 3.1"
        end
      end
    end

    it "keeps the negotiated version when the client id is auto-assigned" do
      with_server do |server|
        with_client_io(server, MQTT::Protocol::Version::V3_1) do |io|
          connect(io, client_id: "", clean_session: true)
          conn = wait_for { server.connections.first?.as?(LavinMQ::MQTT::Client) }
          conn.details_tuple[:protocol].should eq "MQTT 3.1"
        end
      end
    end

    it "refuses MQTT 5.0 with an MQTT 3.1.1 CONNACK and closes the connection [MQTT-3.1.2-2]" do
      with_server do |server|
        with_client_io(server, MQTT::Protocol::Version::V5) do |io|
          connect(io, expect_response: false)
          connack = Bytes.new(4)
          io.io.read_fully(connack)
          connack.should eq Bytes[0x20, 2, 0, 1]
          io.should be_closed
          server.connections.should be_empty
        end
      end
    end

    it "refuses MQTT 5.0 even if the rest of the CONNECT can't be decoded [MQTT-3.1.2-2]" do
      with_server do |server|
        with_client_io(server) do |io|
          connect = MQTT::Protocol::Connect.new("client_id", version: MQTT::Protocol::Version::V3_1_1).to_slice
          connect[8] = 5u8 # protocol level, without the properties that MQTT 5 requires
          io.write_bytes_raw connect
          connack = read_packet(io).should be_a(MQTT::Protocol::Connack)
          connack.reason_code.should eq MQTT::Protocol::Connack::ReasonCode::UnsupportedProtocolVersion
          io.should be_closed
        end
      end
    end
  end
end
