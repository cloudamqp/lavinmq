require "./spec_helper"

private def connect_mqtt(port : Int32, client_id = "mqtt-server-spec")
  socket = TCPSocket.new("127.0.0.1", port, connect_timeout: 5)
  mqtt_io = MQTT::Protocol::IO.new(socket)
  MQTT::Protocol::Connect.new(
    client_id: client_id,
    clean_start: true,
    keep_alive: 30_u16,
    username: "guest",
    password: "guest".to_slice,
    version: MQTT::Protocol::Version::V3_1_1
  ).to_io(mqtt_io)
  connack = MQTT::Protocol::Packet.from_io(mqtt_io).as(MQTT::Protocol::Connack)
  connack.reason_code.should eq MQTT::Protocol::Connack::ReasonCode::Success
  {socket, mqtt_io}
end

describe LavinMQ::MQTT::Server do
  it "accepts connections on an adopted TCP listener" do
    tcp_server = TCPServer.new("127.0.0.1", 0)
    server = LavinMQ::Server.new(LavinMQ::Config.instance)
    mqtt_server = LavinMQ::MQTT::Server.new(server)
    begin
      mqtt_server.serve_for_specs(tcp_server)

      mqtt_socket, mqtt_io = connect_mqtt(tcp_server.local_address.port, "mqtt-direct-listen-spec")
      MQTT::Protocol::Disconnect.new.to_io(mqtt_io)
    ensure
      mqtt_socket.try &.close
      mqtt_server.close
      server.close unless server.closed?
    end
  end

  it "accepts connections after the server restarts and the frontend is replaced" do
    port = unused_port # bound again after the restart
    tcp_server = TCPServer.new("127.0.0.1", port)
    server = LavinMQ::Server.new(LavinMQ::Config.instance)
    mqtt_server = LavinMQ::MQTT::Server.new(server)
    begin
      mqtt_server.serve_for_specs(tcp_server)

      mqtt_server.close
      restart_server(server)
      mqtt_server = LavinMQ::MQTT::Server.new(server)
      tcp_server = 100.times do
        break TCPServer.new("127.0.0.1", port)
      rescue Socket::BindError
        sleep 10.milliseconds
      end || raise "Address already in use 127.0.0.1:#{port}"
      mqtt_server.serve_for_specs(tcp_server)

      mqtt_socket, mqtt_io = connect_mqtt(tcp_server.local_address.port, "mqtt-restart-spec")
      MQTT::Protocol::Disconnect.new.to_io(mqtt_io)
    ensure
      mqtt_socket.try &.close
      mqtt_server.close
      server.close unless server.closed?
    end
  end
end
