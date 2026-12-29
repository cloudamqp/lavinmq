require "../spec_helper"

describe LavinMQ::AMQP::Server do
  it "accepts connections on an adopted TCP listener" do
    tcp_server = TCPServer.new("127.0.0.1", 0)
    server = LavinMQ::Server.new(LavinMQ::Config.instance)
    amqp_server = LavinMQ::AMQP::Server.new(server)
    begin
      amqp_server.serve_for_specs(tcp_server)

      amqp_connection = AMQP::Client.new(host: "127.0.0.1", port: tcp_server.local_address.port).connect
    ensure
      amqp_connection.try &.close
      amqp_server.close
      server.close unless server.closed?
    end
  end

  it "sources url from the adopted TCP listener" do
    tcp_server = TCPServer.new("127.0.0.1", 0)
    server = LavinMQ::Server.new(LavinMQ::Config.instance)
    amqp_server = LavinMQ::AMQP::Server.new(server)
    begin
      amqp_server.adopt(tcp_server)
      amqp_server.url.should eq "amqp://#{tcp_server.local_address}"
    ensure
      amqp_server.close
      tcp_server.close
      server.close unless server.closed?
    end
  end

  it "closes idempotently and leaves adopted listeners open" do
    tcp_server = TCPServer.new("127.0.0.1", 0)
    server = LavinMQ::Server.new(LavinMQ::Config.instance)
    amqp_server = LavinMQ::AMQP::Server.new(server)
    begin
      amqp_server.adopt(tcp_server)

      amqp_server.close
      amqp_server.close

      amqp_server.closed?.should be_true
      amqp_server.listeners.should be_empty
      # ClientListeners hands it to the next server
      tcp_server.closed?.should be_false
    ensure
      tcp_server.close
      server.close unless server.closed?
    end
  end

  it "accepts connections after the server restarts and the frontend is replaced" do
    port = unused_port # bound again after the restart
    tcp_server = TCPServer.new("127.0.0.1", port)
    server = LavinMQ::Server.new(LavinMQ::Config.instance)
    amqp_server = LavinMQ::AMQP::Server.new(server)
    begin
      amqp_server.serve_for_specs(tcp_server)

      amqp_server.close
      restart_server(server)
      amqp_server = LavinMQ::AMQP::Server.new(server)
      tcp_server = 100.times do
        break TCPServer.new("127.0.0.1", port)
      rescue Socket::BindError
        sleep 10.milliseconds
      end || raise "Address already in use 127.0.0.1:#{port}"
      amqp_server.serve_for_specs(tcp_server)

      amqp_connection = AMQP::Client.new(host: "127.0.0.1", port: tcp_server.local_address.port).connect
    ensure
      amqp_connection.try &.close
      amqp_server.close
      server.close unless server.closed?
    end
  end
end
