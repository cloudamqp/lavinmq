require "./spec_helper"

module MqttSpecs
  extend MqttHelpers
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

    it "refuses MQTT 5.0 with Unsupported Protocol Version and closes the connection" do
      with_server do |server|
        with_client_io(server, MQTT::Protocol::Version::V5) do |io|
          connack = connect(io).should be_a(MQTT::Protocol::Connack)
          connack.reason_code.should eq MQTT::Protocol::Connack::ReasonCode::UnsupportedProtocolVersion
          connack.session_present?.should be_false
          io.should be_closed
          server.connections.should be_empty
        end
      end
    end
  end
end
