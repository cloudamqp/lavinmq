require "../spec_helper"

module MqttSpecs
  extend MqttHelpers
  extend MqttMatchers

  # Yields the server's client and the test's connection to it, and returns
  # the close reason once the connection has been removed.
  def self.close_reason(server, clean_session = true, keepalive = 30u16, &)
    vhost = server.vhosts["/"]
    with_client_io(server) do |io|
      connect(io, client_id: "closing", clean_session: clean_session, keepalive: keepalive)
      client = wait_for { vhost.connections.find(&.as(LavinMQ::MQTT::Client).client_id.==("closing")) }
      client = client.as(LavinMQ::MQTT::Client)
      yield client, io
      wait_for { vhost.connections.none?(&.same?(client)) }
      client.close_reason
    end
  end

  describe LavinMQ::MQTT::CloseReason do
    it "is session taken over when the client id connects again" do
      with_server do |server|
        close_reason(server) do |_, _|
          with_client_io(server) { |io| connect(io, client_id: "closing") }
        end.should eq LavinMQ::MQTT::CloseReason::SessionTakenOver
      end
    end

    it "is administrative action when closed with only a message" do
      with_server do |server|
        close_reason(server) { |client, _| client.close("Closed via management plugin") }
          .should eq LavinMQ::MQTT::CloseReason::AdministrativeAction
      end
    end

    it "is server shutting down when the vhost closes" do
      with_server do |server|
        close_reason(server) { |_, _| server.vhosts["/"].close }
          .should eq LavinMQ::MQTT::CloseReason::ServerShuttingDown
      end
    end

    it "is administrative action when the vhost is deleted" do
      with_server do |server|
        close_reason(server) { |_, _| server.vhosts.delete("/") }
          .should eq LavinMQ::MQTT::CloseReason::AdministrativeAction
      end
    end

    it "is administrative action when the client's session is deleted" do
      with_server do |server|
        close_reason(server) do |_, io|
          subscribe(io, topic_filters: [subtopic("a/b", 0u8)])
          server.vhosts["/"].delete_queue("mqtt.closing")
        end.should eq LavinMQ::MQTT::CloseReason::AdministrativeAction
      end
    end

    it "is malformed packet when a packet can't be decoded" do
      with_server do |server|
        close_reason(server) { |_, io| publish(io, topic: "t", qos: 1u8, packet_id: 0u16, expect_response: false) }
          .should eq LavinMQ::MQTT::CloseReason::MalformedPacket
      end
    end

    it "is protocol error when a packet id awaiting PUBREL is reused" do
      with_server do |server|
        close_reason(server) do |_, io|
          publish(io, topic: "t", qos: 2u8, packet_id: 1u16).should be_a(MQTT::Protocol::PubRec)
          publish(io, topic: "t", qos: 1u8, packet_id: 1u16, expect_response: false)
        end.should eq LavinMQ::MQTT::CloseReason::ProtocolError
      end
    end

    it "is protocol error when the client sends a second CONNECT" do
      with_server do |server|
        close_reason(server) { |_, io| connect(io, client_id: "closing", expect_response: false) }
          .should eq LavinMQ::MQTT::CloseReason::ProtocolError
      end
    end

    it "is not authorized when the user may not publish" do
      LavinMQ::Config.instance.mqtt_permission_check_enabled = true
      with_server do |server|
        close_reason(server) do |_, io|
          server.users.add_permission("guest", "/", /.*/, /.*/, /^$/)
          publish(io, topic: "t", qos: 0u8, expect_response: false)
        end.should eq LavinMQ::MQTT::CloseReason::NotAuthorized
      end
    ensure
      LavinMQ::Config.instance.mqtt_permission_check_enabled = false
    end

    it "is quota exceeded when a publish is refused on low disk space" do
      # Keeps the stats loop from starting flow again
      LavinMQ::Config.instance.free_disk_min = Int64::MAX
      with_server do |server|
        close_reason(server) do |_, io|
          server.flow(false)
          publish(io, topic: "t", qos: 1u8, expect_response: false)
        end.should eq LavinMQ::MQTT::CloseReason::QuotaExceeded
      end
    ensure
      LavinMQ::Config.instance.free_disk_min = 0
    end

    it "is quota exceeded when the queue limit refuses the client's session" do
      with_server do |server|
        vhost = server.vhosts["/"]
        vhost.declare_queue("q", false, false)
        vhost.max_queues = 1
        # Only a durable session has to become a queue to publish at QoS 2
        close_reason(server, clean_session: false) do |_, io|
          publish(io, topic: "t", qos: 2u8, packet_id: 1u16, expect_response: false)
        end.should eq LavinMQ::MQTT::CloseReason::QuotaExceeded
      end
    end

    it "is keep alive timeout when the client is silent", tags: "slow" do
      with_server do |server|
        close_reason(server, keepalive: 1u16) { |_, io| io.should be_closed }
          .should eq LavinMQ::MQTT::CloseReason::KeepAliveTimeout
      end
    end

    it "is unspecified error when a client that pings doesn't read the responses", tags: "slow" do
      LavinMQ::Config.instance.tcp_send_timeout = 1
      with_server do |server|
        close_reason(server) do |_, io|
          pings = Bytes.new(64 * 1024) { |i| i.even? ? 0xC0u8 : 0u8 }
          # Fills the socket buffers with responses until the server gives up
          expect_raises(IO::Error) { loop { io.write(pings) } }
        end.should eq LavinMQ::MQTT::CloseReason::UnspecifiedError
      end
    end

    it "is unspecified error when a publisher doesn't read its PUBACKs", tags: "slow" do
      LavinMQ::Config.instance.tcp_send_timeout = 1
      with_server do |server|
        close_reason(server) do |_, io|
          publishes = IO::Memory.new
          5000.times { publish_packet(topic: "t", qos: 1u8, packet_id: 1u16).to_io(MQTT::Protocol::IO.new(publishes)) }
          expect_raises(IO::Error) { loop { io.write(publishes.to_slice) } }
        end.should eq LavinMQ::MQTT::CloseReason::UnspecifiedError
      end
    end

    it "is absent when the client disconnects" do
      with_server do |server|
        close_reason(server) { |_, io| disconnect(io) }.should be_nil
      end
    end

    it "is absent when the client drops the connection" do
      with_server do |server|
        close_reason(server) { |_, io| io.close }.should be_nil
      end
    end

    it "keeps the first reason" do
      with_server do |server|
        close_reason(server) do |client, _|
          client.close("first", :quota_exceeded)
          client.close("second", :not_authorized)
        end.should eq LavinMQ::MQTT::CloseReason::QuotaExceeded
      end
    end
  end
end
