require "./spec_helper"

module MqttSpecs
  extend MqttHelpers
  extend MqttMatchers

  describe "with keepalive" do
    it "client is disconnected after 1.5 * [keep alive] seconds", tags: "slow" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, clean_session: false, keepalive: 1u16)
          elapsed = Time.measure { io.should be_closed }
          elapsed.should be >= 1.4.seconds
          elapsed.should be < 2.seconds
        end
      end
    end

    it "sends a v5 client DISCONNECT KeepAliveTimeout (0x8D) before closing", tags: "slow" do
      with_server do |server|
        with_client_socket(server) do |socket|
          io = v5_connect(socket, keepalive: 1u16)
          pkt = MQTT::Protocol::Packet.from_io(io)
          pkt.should be_a(MQTT::Protocol::Disconnect)
          pkt.as(MQTT::Protocol::Disconnect).reason_code
            .should eq(MQTT::Protocol::Disconnect::ReasonCode::KeepAliveTimeout)
          io.should be_closed
        end
      end
    end
  end
end
