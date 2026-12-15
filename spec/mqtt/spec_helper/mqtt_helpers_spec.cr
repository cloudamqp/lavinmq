require "mqtt-protocol"
require "./mqtt_client_spec"
require "../../spec_helper"

module MqttHelpers
  # From 1: a QoS 1 or 2 PUBLISH with id 0 is a protocol violation [MQTT-2.3.1-1]
  GENERATOR = (1u16..).each

  # The session of a connected client, also one that is not a queue yet
  def client_session(server, client_id, vhost = "/") : LavinMQ::MQTT::Session
    server.mqtt_server.broker(vhost).@clients.lock(&.[client_id]).session
  end

  def next_packet_id
    GENERATOR.next.as(UInt16)
  end

  def with_client_socket(server)
    tcp_listener = server.mqtt_server.@listeners.select(TCPServer).first.local_address

    socket = TCPSocket.new(
      tcp_listener.address,
      tcp_listener.port,
      connect_timeout: 30)
    socket.keepalive = true
    # Packets are written in pieces to an unbuffered socket. With Nagle each
    # piece after the first waits for the server's delayed ACK (40 ms or more).
    socket.tcp_nodelay = true
    socket.tcp_keepalive_idle = 60
    socket.tcp_keepalive_count = 3
    socket.tcp_keepalive_interval = 10
    socket.sync = true
    socket.read_buffering = false
    socket.buffer_size = 16384
    # Only caps expected packets; use expect_no_packet to assert that none arrive.
    # Two missing packets still fail at the read, before the 15 s example timeout.
    socket.read_timeout = 5.seconds
    socket
  end

  def with_client_socket(server, &)
    socket = with_client_socket(server)
    yield socket
  ensure
    socket.try &.close
  end

  def with_server(clean_dir = true, & : LavinMQ::Server -> Nil)
    mqtt_server = TCPServer.new("localhost", 0)
    amqp_server = TCPServer.new("localhost", 0)
    s = LavinMQ::Server.new(LavinMQ::Config.instance, nil)
    amqp = s.amqp_server
    mqtt = s.mqtt_server
    begin
      amqp.bind_tcp(amqp_server)
      mqtt.bind_tcp(mqtt_server)
      spawn(name: "amqp listener") { amqp.listen }
      spawn(name: "mqtt listener") { mqtt.listen }
      Fiber.yield
      yield s
    ensure
      s.close # also closes the protocol servers held by `s`
      FileUtils.rm_rf(LavinMQ::Config.instance.data_dir) if clean_dir
    end
  end

  def with_client_io(server)
    socket = with_client_socket(server)
    MQTT::Protocol::IO.v3(socket)
  end

  # The IO pins its version, so a 3.1 (MQIsdp) client has to ask for one.
  def with_client_io(server, version = MQTT::Protocol::Version::V3_1_1, &)
    with_client_socket(server) do |io|
      with MqttHelpers yield MQTT::Protocol::IO.v3(io, version: version)
    end
  end

  # Takes the v3 names for the two fields the shard renamed, so the specs read
  # in the version most of them test. Defaults to 3.1.1, where the shard
  # defaults to 5.0.
  def connect(io, expect_response = true, *, client_id = "client_id",
              clean_session = false, keepalive = 30u16, **args)
    MQTT::Protocol::Connect.new(client_id, **{
      clean_start: clean_session,
      keep_alive:  keepalive,
      username:    "guest",
      password:    "guest".to_slice,
      version:     MQTT::Protocol::Version::V3_1_1,
    }.merge(args)).to_io(io)
    read_packet(io) if expect_response
  end

  # A v5 IO over `socket`, connected with the same arguments as `connect`.
  def v5_connect(socket, **args)
    io = MQTT::Protocol::IO.v5(socket)
    connect(io, **{version: MQTT::Protocol::Version::V5}.merge(args))
    io
  end

  def disconnect(io)
    MQTT::Protocol::Disconnect.new.to_io(io)
  end

  def mk_topic_filters(*args) : Array(MQTT::Protocol::Subscribe::TopicFilter)
    ret = Array(MQTT::Protocol::Subscribe::TopicFilter).new
    args.each { |topic, qos| ret << subtopic(topic, qos) }
    ret
  end

  def subscribe(io, expect_response = true, **args)
    MQTT::Protocol::Subscribe.new(**{packet_id: next_packet_id}.merge(args)).to_io(io)
    MQTT::Protocol::Packet.from_io(io) if expect_response
  end

  def unsubscribe(io, topics : Array(String), expect_response = true, packet_id = next_packet_id)
    MQTT::Protocol::Unsubscribe.new(topics, packet_id).to_io(io)
    MQTT::Protocol::Packet.from_io(io) if expect_response
  end

  def subtopic(topic : String, qos = 0, no_local = false, retain_as_published = false,
               retain_handling : MQTT::Protocol::Subscribe::RetainHandling = :send_on_subscribe)
    MQTT::Protocol::Subscribe::TopicFilter.new(topic, qos.to_u8,
      no_local, retain_as_published, retain_handling)
  end

  def publish_packet(**args) : MQTT::Protocol::Publish
    pub_args = {
      packet_id: next_packet_id,
      payload:   "data".to_slice,
      dup:       false,
      qos:       0u8,
      retain:    false,
    }.merge(args)
    MQTT::Protocol::Publish.new(**pub_args)
  end

  def publish(io, expect_response = true, **args)
    packet = publish_packet(**args)
    packet.to_io(io)
    return unless expect_response
    # QoS 2 is answered with PUBREC, not PUBACK, so decoding blindly as a
    # PubAck would fail on the flags rather than on the assertion.
    case packet.qos
    when 1u8 then read_packet(io).should be_a(MQTT::Protocol::PubAck)
    when 2u8 then read_packet(io).should be_a(MQTT::Protocol::PubRec)
    end
  end

  # After a QoS 1 publish to a topic the same client subscribes to: the PUBACK
  # is sent once the publish is durable, so it can come after the delivery.
  def read_delivery_and_puback(io) : MQTT::Protocol::Publish
    packets = {read_packet(io), read_packet(io)}
    packets.count(&.is_a?(MQTT::Protocol::PubAck)).should eq 1
    packets.find(&.is_a?(MQTT::Protocol::Publish)).as(MQTT::Protocol::Publish)
  end

  def puback(io, packet_id : UInt16?)
    return if packet_id.nil?
    MQTT::Protocol::PubAck.new(packet_id).to_io(io)
  end

  def pubrec(io, packet_id : UInt16)
    MQTT::Protocol::PubRec.new(packet_id).to_io(io)
  end

  def pubrel(io, packet_id : UInt16)
    MQTT::Protocol::PubRel.new(packet_id).to_io(io)
  end

  def pubcomp(io, packet_id : UInt16)
    MQTT::Protocol::PubComp.new(packet_id).to_io(io)
  end

  # The receiver half of the QoS 2 flow: PUBLISH, PUBREC, PUBREL, PUBCOMP.
  #
  # Takes an explicit `packet_id`, so the spec can re-send or release it.
  def publish_qos2(io, packet_id : UInt16, **args)
    publish(io, **{packet_id: packet_id, qos: 2u8}.merge(args))
    pubrel(io, packet_id)
    read_packet(io).should be_a(MQTT::Protocol::PubComp)
  end

  def ping(io)
    MQTT::Protocol::PingReq.new.to_io(io)
  end

  def pingpong(io)
    MQTT::Protocol::PingReq.new.to_io(io)
    loop do
      if pkt = MQTT::Protocol::Packet.from_io(io).as?(MQTT::Protocol::PingResp)
        return pkt
      end
    end
  end

  def read_packet(io)
    MQTT::Protocol::Packet.from_io(io)
  rescue IO::TimeoutError
    nil
  end

  def expect_no_packet(io : MQTT::Protocol::IO, within = 300.milliseconds, file = __FILE__, line = __LINE__) : Nil
    socket = io.io.as(TCPSocket)
    timeout = socket.read_timeout
    socket.read_timeout = within
    read_packet(io).should be_nil, file: file, line: line
  ensure
    socket.try &.read_timeout = timeout
  end

  # Reads the next packet as a PUBLISH, asserting it carries a packet id when the
  # QoS needs one and none at QoS 0 [MQTT-2.2.1-3] [MQTT-2.2.1-2]. Use this
  # instead of casting `read_packet` when comparing packet ids: `packet_id` is
  # nilable, so a pair of nils would otherwise satisfy an equality assertion.
  def read_publish(io) : MQTT::Protocol::Publish
    # `should be_a` rather than `as`: on a read timeout `read_packet` returns nil,
    # and a cast would report "cast from Nil" instead of naming the PUBLISH that
    # never arrived.
    pub = read_packet(io).should be_a(MQTT::Protocol::Publish)
    if pub.qos.positive?
      pub.packet_id.should_not be_nil
      # [MQTT-2.2.1-4]. Free teeth for every delivery spec in the suite.
      pub.packet_id.should_not eq 0u16
    else
      pub.packet_id.should be_nil
    end
    pub
  end

  # Returns the PUBLISH `io` was delivered, unacknowledged, so the session still
  # owes it.
  def deliver_qos2(server, io, payload = "1", topic = "a/b")
    subscribe(io, topic_filters: mk_topic_filters({topic, 2u8}))
    with_client_io(server) do |pub_io|
      connect(pub_io, client_id: "publisher")
      publish(pub_io, topic: topic, payload: payload.to_slice, qos: 2u8, packet_id: 1u16)
      pubrel(pub_io, 1u16)
      read_packet(pub_io).should be_a(MQTT::Protocol::PubComp)
      disconnect(pub_io)
    end
    read_publish(io)
  end
end
