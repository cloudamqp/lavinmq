require "../spec_helper"

module MqttSpecs
  extend MqttHelpers
  extend MqttMatchers

  describe "MQTT default user loopback gate with PROXY protocol" do
    it "rejects the default user when a PROXY header claims a loopback source" do
      with_server do |server|
        with_proxy_protocol do
          with_client_socket(server) do |socket|
            socket.write "PROXY TCP4 127.0.0.1 127.0.0.1 54321 1883\r\n".to_slice
            io = MQTT::Protocol::IO.new(socket)
            connack = connect(io)
            connack.should be_a(MQTT::Protocol::Connack)
            connack.as(MQTT::Protocol::Connack).return_code.should eq(MQTT::Protocol::Connack::ReturnCode::NotAuthorized)
          end
        end
      end
    end

    it "accepts the default user from a real loopback connection without a PROXY header" do
      with_server do |server|
        with_proxy_protocol do
          with_client_io(server) do |io|
            connack = connect(io)
            connack.should be_a(MQTT::Protocol::Connack)
            connack.as(MQTT::Protocol::Connack).return_code.should eq(MQTT::Protocol::Connack::ReturnCode::Accepted)
            disconnect(io)
          end
        end
      end
    end
  end

  describe "MQTT default user loopback gate on a Unix socket" do
    {
      nil                                             => MQTT::Protocol::Connack::ReturnCode::Accepted,
      "PROXY TCP4 127.0.0.1 127.0.0.1 54321 1883\r\n" => MQTT::Protocol::Connack::ReturnCode::NotAuthorized,
    }.each do |header, return_code|
      it "#{header ? "rejects" : "accepts"} the default user #{header ? "with" : "without"} a PROXY header" do
        with_amqp_server do |server|
          path = File.tempname("lavinmq-mqtt", ".sock")
          server.mqtt_server.serve_for_specs(UNIXServer.new(path))
          Fiber.yield
          socket = UNIXSocket.new(path)
          socket.read_timeout = 5.seconds
          socket.write header.to_slice if header
          connack = connect(MQTT::Protocol::IO.new(socket))
          connack.should be_a(MQTT::Protocol::Connack)
          connack.as(MQTT::Protocol::Connack).return_code.should eq(return_code)
        ensure
          socket.try &.close
          path.try { |p| File.delete?(p) }
        end
      end
    end
  end
end
