require "../spec_helper"
require "log/spec"

module MqttSpecs
  extend MqttHelpers
  extend MqttMatchers

  # Reads a PUBLISH from the raw socket up to its packet id, leaving the
  # payload unread. Returns the packet id and the payload size.
  def self.read_publish_up_to_packet_id(socket : IO) : {UInt16, Int32}
    (socket.read_bytes(UInt8) >> 4).should eq 3 # PUBLISH
    remaining = 0
    shift = 0
    loop do
      byte = socket.read_bytes(UInt8)
      remaining |= (byte & 0x7f).to_i << shift
      shift += 7
      break if byte < 0x80
    end
    topic_size = socket.read_bytes(UInt16, IO::ByteFormat::BigEndian)
    socket.skip(topic_size)
    packet_id = socket.read_bytes(UInt16, IO::ByteFormat::BigEndian)
    {packet_id, remaining - 2 - topic_size - 2}
  end

  describe "publish" do
    it "should return PubAck for QoS=1" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          payload = Bytes[1, 254, 200, 197, 123, 4, 87]
          ack = publish(io, topic: "test", payload: payload, qos: 1u8)
          ack.should be_a(MQTT::Protocol::PubAck)
        end
      end
    end

    it "closes the connection on a publish with a topic longer than 255 bytes" do
      with_server do |server|
        with_client_io(server) do |sub|
          connect(sub, client_id: "sub", clean_session: false)
          subscribe(sub, topic_filters: [subtopic("#", 1u8)])

          with_client_io(server) do |io|
            connect(io, client_id: "pub")
            expect_raises(IO::Error) do
              publish(io, topic: "a/#{"x" * 300}", qos: 1u8)
            end
          end

          with_client_io(server) do |io|
            connect(io, client_id: "pub")
            publish(io, topic: "a/b", qos: 1u8).should be_a(MQTT::Protocol::PubAck)
            disconnect(io)
          end

          pub = read_publish(sub)
          pub.topic.should eq "a/b"
          puback(sub, pub.packet_id)
          server.vhosts["/"].session("mqtt.sub").closed?.should be_false
        end
      end
    end

    it "logs a warning when closing a connection over a too long topic" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          Log.capture("lmq.mqtt.client", :warn) do |logs|
            expect_raises(IO::Error) do
              publish(io, topic: "a/#{"x" * 300}", qos: 1u8)
            end
            logs.check("a warning carrying the topic length") do |entry|
              ex = entry.exception
              entry.severity.warn? && ex.is_a?(LavinMQ::MQTT::TopicTooLong) &&
                ex.message == "topic is 302 bytes, max 255"
            end
          end
        end
      end
    end

    it "shouldn't return anything for QoS=0" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)

          payload = Bytes[1, 254, 200, 197, 123, 4, 87]
          ack = publish(io, topic: "test", payload: payload, qos: 0u8)
          ack.should be_nil
        end
      end
    end

    it "reads a PUBLISH that arrives in parts" do
      with_server do |server|
        payload = Bytes.new(1000) { |i| (i % 251).to_u8 }
        with_client_io(server) do |sub|
          connect(sub, client_id: "sub")
          subscribe(sub, topic_filters: mk_topic_filters({"a/b", 0u8}))
          with_client_io(server) do |pub|
            connect(pub, client_id: "pub")
            packet = publish_packet(topic: "a/b", payload: payload, qos: 1u8)
            buf = IO::Memory.new
            packet.to_io(MQTT::Protocol::IO.v3(buf))
            bytes = buf.to_slice
            # Split after the type byte, in the remaining length, in the topic
            # and in the payload, with a pause so the server reads each part
            # before the next arrives. Without Nagle, so the kernel sends each
            # part when it's written.
            pub.io.as(TCPSocket).tcp_nodelay = true
            {0, 1, 2, 6, 500, bytes.size}.each_cons_pair do |from, to|
              pub.io.write bytes[from, to - from]
              sleep 10.milliseconds
            end
            ack = read_packet(pub).should be_a(MQTT::Protocol::PubAck)
            ack.packet_id.should eq packet.packet_id
          end
          msg = read_publish(sub)
          msg.topic.should eq "a/b"
          msg.payload.should eq payload
        end
      end
    end

    it "stops the send before unmapping its payload when the session is closed during it" do
      with_server do |server|
        # Larger than the socket buffers, so the send blocks mid-payload
        payload = Bytes.new(32 * 1024 * 1024) { |i| (i % 251).to_u8 }
        with_client_io(server) do |sub|
          connect(sub, client_id: "slow")
          subscribe(sub, topic_filters: mk_topic_filters({"t", 0u8}))
          with_client_io(server) do |pub|
            connect(pub, client_id: "publisher")
            publish(pub, topic: "t", payload: payload, qos: 0u8)
            disconnect(pub)
          end
          session = server.vhosts["/"].session("mqtt.slow")
          # Published asynchronously, wait for it to be stored in its own segment
          wait_for { session.@msg_store.try { |store| store.@segments.last_value.size > payload.size } }
          store = session.@msg_store.should_not be_nil
          segment = store.@segments.last_value
          # Shifted, and the send is blocked as the subscriber doesn't read
          wait_for { session.message_count.zero? }
          # Closing the session closes its client, which must end the send
          # before the segment it reads from is unmapped
          session.close
          sub.should be_closed
          wait_for { segment.closed? }
        end
      end
    end

    it "accepts a PUBACK that arrives while the PUBLISH is still being sent" do
      with_server do |server|
        # Larger than the socket buffers, so the send blocks mid-payload
        payload = Bytes.new(32 * 1024 * 1024) { |i| (i % 251).to_u8 }
        with_client_io(server) do |sub|
          connect(sub, client_id: "fast")
          subscribe(sub, topic_filters: mk_topic_filters({"t", 1u8}))
          with_client_io(server) do |pub|
            connect(pub, client_id: "publisher")
            pub.io.as(TCPSocket).read_timeout = 10.seconds
            publish(pub, topic: "t", payload: payload, qos: 1u8)
            disconnect(pub)
          end
          # Ack before reading the payload, while the server is still
          # writing it
          packet_id, payload_size = read_publish_up_to_packet_id(sub.io)
          puback(sub, packet_id)
          received = Bytes.new(payload_size)
          sub.io.read_fully(received)
          received.should eq payload
          # Still connected, and the message was acked
          pingpong(sub)
          server.vhosts["/"].session("mqtt.fast").@packet_ids.in_window.should eq 0
          disconnect(sub)
        end
      end
    end

    it "doesn't requeue a message acked while its send was still running when the send fails" do
      with_server do |server|
        # Larger than the socket buffers, so the send blocks mid-payload
        payload = Bytes.new(32 * 1024 * 1024) { |i| (i % 251).to_u8 }
        session = nil
        with_client_io(server) do |sub|
          connect(sub, client_id: "acked", clean_session: false)
          subscribe(sub, topic_filters: mk_topic_filters({"t", 1u8}))
          with_client_io(server) do |pub|
            connect(pub, client_id: "publisher")
            pub.io.as(TCPSocket).read_timeout = 10.seconds
            publish(pub, topic: "t", payload: payload, qos: 1u8)
            disconnect(pub)
          end
          s = server.vhosts["/"].session("mqtt.acked")
          session = s
          packet_id, _ = read_publish_up_to_packet_id(sub.io)
          puback(sub, packet_id)
          wait_for { s.@packet_ids.in_window.zero? }
          # Gone without reading the payload, so the send fails
        end
        s = session.should_not be_nil
        wait_for { s.client.nil? }
        s.message_count.should eq 0
        s.unacked_count.should eq 0
      end
    end

    it "keeps a message whose PUBLISH can't be built" do
      with_server do |server|
        with_client_io(server) do |sub|
          connect(sub, client_id: "unbuildable", clean_session: false)
          subscribe(sub, topic_filters: mk_topic_filters({"a/#", 1u8}))
          session = server.vhosts["/"].session("mqtt.unbuildable")
          # A wildcard topic makes Protocol::Publish.new raise
          props = AMQ::Protocol::Properties.new(delivery_mode: 1u8)
          session.publish(LavinMQ::Message.new("mqtt.default", "a/+", "body", props))
          wait_for { session.client.nil? }
          session.message_count.should eq 1
        end
      end
    end

    it "routes to other subscribers and acks when a subscriber's session closes mid fan-out" do
      with_server do |server|
        with_client_io(server) do |early|
          connect(early, client_id: "early")
          subscribe(early, topic_filters: mk_topic_filters({"a/b", 1u8}))
          with_client_io(server) do |closing_io|
            connect(closing_io, client_id: "closing")
            subscribe(closing_io, topic_filters: mk_topic_filters({"a/b", 1u8}))
            closing = server.vhosts["/"].session("mqtt.closing")
            lock = closing.@msg_store_lock
            with_client_io(server) do |pub|
              connect(pub, client_id: "pub")
              lock.lock
              publish(pub, topic: "a/b", payload: "1".to_slice, qos: 1u8, expect_response: false)
              sleep 100.milliseconds # the publisher is parked on the store lock
              lock.unlock
              # Closed before the parked publisher runs, as nothing here yields
              closing.close
              read_publish(early).payload.should eq "1".to_slice
              # A failed fan-out closes the publisher without a PUBACK, and its
              # re-send is routed again to the subscribers that had it
              read_packet(pub).should be_a(MQTT::Protocol::PubAck)
              disconnect(pub)
            end
          end
          disconnect(early)
        end
      end
    end

    it "doesn't resend buffered data when disconnecting a subscriber that doesn't read" do
      LavinMQ::Config.instance.tcp_send_timeout = 1
      with_server do |server|
        with_client_io(server) do |sub|
          connect(sub, client_id: "stuck")
          subscribe(sub, topic_filters: mk_topic_filters({"t", 0u8}))
          with_client_io(server) do |pub|
            connect(pub, client_id: "publisher")
            payload = Bytes.new(1000)
            # more than the socket buffers can hold, so delivery to the
            # subscriber blocks
            20_000.times { publish(pub, topic: "t", payload: payload, qos: 0u8) }
            disconnect(pub)
          end
          session = server.vhosts["/"].session("mqtt.stuck")
          wait_for { session.message_count > 0 }
          wait_for { session.client.nil? } # the first write has timed out, the client is closed
          sub.io.as(TCPSocket).read_timeout = 10.seconds
          packets = 0
          loop do
            # raises on a duplicated, so misaligned, packet
            read_packet(sub).as(MQTT::Protocol::Publish)
            packets += 1
          rescue IO::EOFError
            break
          rescue ex : MQTT::Protocol::Error::PacketDecode
            # The shard reports an EOF within a packet this way
            raise ex unless ex.message == "truncated packet"
            break
          end
          packets.should be > 0
        end
      end
    end

    it "disconnects a publisher and doesn't route its message when the server is low on disk space" do
      # Keeps the stats loop from starting flow again
      LavinMQ::Config.instance.free_disk_min = Int64::MAX
      with_server do |server|
        with_client_io(server) do |sub|
          connect(sub, client_id: "sub")
          subscribe(sub, topic_filters: mk_topic_filters({"t", 1u8}))
          server.flow(false)
          Log.capture("lmq.*", :error) do |logs|
            with_client_io(server) do |pub|
              connect(pub, client_id: "pub")
              publish(pub, topic: "t", payload: "m".to_slice, qos: 1u8, expect_response: false)
              pub.should be_closed
            end
            # The read loop has ended once the connection is removed
            wait_for { server.vhosts["/"].connections_size == 1 }
            # An intentional close, not "Client unexpectedly closed connection"
            logs.empty
          end
          sub.should be_drained
        end
      end
    ensure
      LavinMQ::Config.instance.free_disk_min = 0
    end

    it "closes the connection on a QoS 1 PUBLISH with packet id 0 [MQTT-2.2.1-3]" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          publish(io, topic: "test", payload: "x".to_slice, qos: 1u8, packet_id: 0u16,
            expect_response: false)
          io.should be_closed
        end
      end
    end
  end

  describe "MQTT 5.0 PUBACK" do
    it "answers NoMatchingSubscribers when nothing is subscribed (§3.4.2.1)" do
      with_server do |server|
        with_client_socket(server) do |socket|
          io = v5_connect(socket)
          publish(io, false, topic: "no/subs", qos: 1u8, packet_id: 1u16)
          io.flush
          ack = MQTT::Protocol::Packet.from_io(io).as(MQTT::Protocol::PubAck)
          ack.packet_id.should eq 1u16
          ack.reason_code.should eq MQTT::Protocol::PubAck::ReasonCode::NoMatchingSubscribers
        end
      end
    end

    it "answers Success when the message matched a subscriber" do
      with_server do |server|
        with_client_socket(server) do |sub_socket|
          sub = v5_connect(sub_socket, client_id: "sub")
          subscribe(sub, topic_filters: [subtopic("has/subs", 1)], packet_id: 1u16)

          with_client_socket(server) do |pub_socket|
            pub = v5_connect(pub_socket, client_id: "pub")
            publish(pub, false, topic: "has/subs", qos: 1u8, packet_id: 2u16)
            pub.flush
            ack = MQTT::Protocol::Packet.from_io(pub).as(MQTT::Protocol::PubAck)
            ack.reason_code.should eq MQTT::Protocol::PubAck::ReasonCode::Success
          end
        end
      end
    end

    it "keeps the v3 PUBACK a bare packet id on the wire" do
      with_server do |server|
        with_client_socket(server) do |socket|
          io = MQTT::Protocol::IO.v3(socket)
          connect(io)
          publish(io, false, topic: "no/subs", qos: 1u8, packet_id: 7u16)
          io.flush
          # 0x40, remaining length 2, packet id - no reason byte, no property
          # length. A v5-only reason code must never leak onto a v3 connection.
          buf = Bytes.new(4)
          socket.read_fully(buf)
          buf.should eq Bytes[0x40, 0x02, 0x00, 0x07]
        end
      end
    end

    it "acks the message even when the client PUBACK carries an error reason" do
      with_server do |server|
        with_client_socket(server) do |sub_socket|
          sub = v5_connect(sub_socket, client_id: "sub")
          subscribe(sub, topic_filters: [subtopic("a/b", 1)], packet_id: 1u16)

          with_client_io(server) do |pub|
            connect(pub, client_id: "publisher")
            publish(pub, topic: "a/b", qos: 1u8)
            disconnect(pub)
          end

          delivered = MQTT::Protocol::Packet.from_io(sub).as(MQTT::Protocol::Publish)
          packet_id = delivered.packet_id.should_not be_nil
          MQTT::Protocol::PubAck.new(
            packet_id, MQTT::Protocol::PubAck::ReasonCode::UnspecifiedError).to_io(sub)
          sub.flush
          pingpong(sub)

          session = server.vhosts["/"].session("mqtt.sub")
          session.ack_count.should eq 1
          session.unacked_count.should eq 0
        end
      end
    end
  end

  describe "MQTT 5.0 publish" do
    it "passes v5 PUBLISH properties through to a v5 subscriber, preserving user-property order" do
      with_server do |server|
        with_client_socket(server) do |sub_socket|
          sub = MQTT::Protocol::IO.v5(sub_socket)
          connect(sub, version: MQTT::Protocol::Version::V5, client_id: "sub")
          subscribe(sub, topic_filters: [subtopic("test/topic", 1)], packet_id: 1u16)

          props = MQTT::Protocol::PublishProperties.new
          props.payload_format_indicator = true
          props.message_expiry_interval = 3600u32
          props.response_topic = "reply/here"
          props.correlation_data = Bytes[1, 2, 3]
          props.content_type = "application/json"
          # order + a duplicate key, both of which must survive [MQTT-3.3.2-17/18]
          props.user_properties = [{"a", "1"}, {"b", "2"}, {"a", "3"}]

          with_client_socket(server) do |pub_socket|
            pub = MQTT::Protocol::IO.v5(pub_socket)
            connect(pub, version: MQTT::Protocol::Version::V5, client_id: "pub")
            MQTT::Protocol::Publish.new(
              topic: "test/topic", payload: "hello".to_slice,
              packet_id: 2u16, dup: false, qos: 1u8, retain: false, properties: props,
            ).to_io(pub)
            pub.flush
            MQTT::Protocol::Packet.from_io(pub).should be_a(MQTT::Protocol::PubAck)
          end

          delivered = MQTT::Protocol::Packet.from_io(sub).as(MQTT::Protocol::Publish)
          dp = delivered.properties
          dp.payload_format_indicator?.should be_true
          dp.message_expiry_interval.should eq(3600u32)
          dp.response_topic.should eq("reply/here")
          dp.correlation_data.should eq(Bytes[1, 2, 3])
          dp.content_type.should eq("application/json")
          dp.user_properties.should eq([{"a", "1"}, {"b", "2"}, {"a", "3"}])
        end
      end
    end

    it "delivers a v5-published message to a v3 subscriber without leaking v5 properties" do
      with_server do |server|
        with_client_io(server) do |sub| # v3 subscriber
          connect(sub)
          subscribe(sub, topic_filters: [subtopic("test/topic", 1)], packet_id: 1u16)

          props = MQTT::Protocol::PublishProperties.new
          props.content_type = "application/json"
          props.user_properties = [{"a", "1"}]
          with_client_socket(server) do |pub_socket|
            pub = MQTT::Protocol::IO.v5(pub_socket)
            connect(pub, version: MQTT::Protocol::Version::V5, client_id: "pub")
            MQTT::Protocol::Publish.new(
              topic: "test/topic", payload: "hi".to_slice,
              packet_id: 2u16, dup: false, qos: 1u8, retain: false, properties: props,
            ).to_io(pub)
            pub.flush
            MQTT::Protocol::Packet.from_io(pub).should be_a(MQTT::Protocol::PubAck)
          end

          # v3 framing carries no properties section; the packet must still be
          # well-formed with the right payload/topic (properties must not corrupt it).
          delivered = MQTT::Protocol::Packet.from_io(sub).as(MQTT::Protocol::Publish)
          String.new(delivered.payload).should eq("hi")
          delivered.topic.should eq("test/topic")
          delivered.properties.user_properties.should be_empty
        end
      end
    end

    it "does not deliver a PUBLISH exceeding the subscriber's Maximum Packet Size" do
      with_server do |server|
        with_client_socket(server) do |sub_socket|
          sub = MQTT::Protocol::IO.v5(sub_socket)
          props = MQTT::Protocol::ConnectProperties.new
          props.maximum_packet_size = 50u32
          connect(sub, version: MQTT::Protocol::Version::V5, client_id: "sub", properties: props)
          subscribe(sub, topic_filters: [subtopic("t", 1)], packet_id: 1u16)

          with_client_socket(server) do |pub_socket|
            pub = MQTT::Protocol::IO.v5(pub_socket)
            connect(pub, version: MQTT::Protocol::Version::V5, client_id: "pub")
            publish(pub, topic: "t", payload: Bytes.new(200, 0u8), qos: 1u8) # over 50 -> dropped
            publish(pub, topic: "t", payload: "ok".to_slice, qos: 1u8)       # under 50 -> delivered
          end

          # The oversized message is discarded [MQTT-3.1.2-25]; the subscriber
          # receives only the small one, and the big one is not redelivered.
          delivered = MQTT::Protocol::Packet.from_io(sub).as(MQTT::Protocol::Publish)
          String.new(delivered.payload).should eq("ok")
          expect_no_packet(sub)
        end
      end
    end

    it "does not deliver an oversized QoS 0 PUBLISH exceeding the subscriber's Maximum Packet Size" do
      with_server do |server|
        with_client_socket(server) do |sub_socket|
          sub = MQTT::Protocol::IO.v5(sub_socket)
          props = MQTT::Protocol::ConnectProperties.new
          props.maximum_packet_size = 50u32
          connect(sub, version: MQTT::Protocol::Version::V5, client_id: "sub", properties: props)
          subscribe(sub, topic_filters: [subtopic("t", 0)], packet_id: 1u16)

          with_client_socket(server) do |pub_socket|
            pub = MQTT::Protocol::IO.v5(pub_socket)
            connect(pub, version: MQTT::Protocol::Version::V5, client_id: "pub")
            publish(pub, topic: "t", payload: Bytes.new(200, 0u8), qos: 0u8) # over 50 -> dropped
            publish(pub, topic: "t", payload: "ok".to_slice, qos: 0u8)       # under 50 -> delivered
          end

          delivered = MQTT::Protocol::Packet.from_io(sub).as(MQTT::Protocol::Publish)
          String.new(delivered.payload).should eq("ok")
        end
      end
    end

    it "keeps the Maximum Packet Size of a subscriber that connected without a client id" do
      with_server do |server|
        with_client_socket(server) do |sub_socket|
          sub = MQTT::Protocol::IO.v5(sub_socket)
          props = MQTT::Protocol::ConnectProperties.new
          # Room for the CONNACK, which echoes the assigned client id, but not
          # for the 200-byte payload.
          props.maximum_packet_size = 120u32
          # Empty client id: the server assigns one and rebuilds the CONNECT.
          # The rebuild must carry the properties over, or the limit is lost.
          connect(sub, version: MQTT::Protocol::Version::V5, client_id: "",
            clean_session: true, properties: props)
          subscribe(sub, topic_filters: [subtopic("t", 1)], packet_id: 1u16)

          with_client_socket(server) do |pub_socket|
            pub = MQTT::Protocol::IO.v5(pub_socket)
            connect(pub, version: MQTT::Protocol::Version::V5, client_id: "pub")
            publish(pub, topic: "t", payload: Bytes.new(200, 0u8), qos: 1u8) # over 120 -> dropped
            publish(pub, topic: "t", payload: "ok".to_slice, qos: 1u8)       # under 120 -> delivered
          end

          delivered = MQTT::Protocol::Packet.from_io(sub).as(MQTT::Protocol::Publish)
          String.new(delivered.payload).should eq("ok")
          expect_no_packet(sub)
        end
      end
    end

    it "delivers an oversized PUBLISH when the subscriber sets no Maximum Packet Size (v5)" do
      with_server do |server|
        with_client_socket(server) do |sub_socket|
          sub = MQTT::Protocol::IO.v5(sub_socket)
          connect(sub, version: MQTT::Protocol::Version::V5, client_id: "sub")
          subscribe(sub, topic_filters: [subtopic("t", 1)], packet_id: 1u16)

          with_client_socket(server) do |pub_socket|
            pub = MQTT::Protocol::IO.v5(pub_socket)
            connect(pub, version: MQTT::Protocol::Version::V5, client_id: "pub")
            publish(pub, topic: "t", payload: Bytes.new(200, 7u8), qos: 1u8)
          end

          delivered = MQTT::Protocol::Packet.from_io(sub).as(MQTT::Protocol::Publish)
          delivered.payload.size.should eq(200)
        end
      end
    end

    it "delivers a large PUBLISH to a v3 subscriber (no Maximum Packet Size in v3)" do
      with_server do |server|
        with_client_io(server) do |sub| # v3
          connect(sub, client_id: "sub")
          subscribe(sub, topic_filters: [subtopic("t", 1)], packet_id: 1u16)

          with_client_io(server) do |pub|
            connect(pub, client_id: "pub")
            publish(pub, topic: "t", payload: Bytes.new(200, 3u8), qos: 1u8)
          end

          delivered = MQTT::Protocol::Packet.from_io(sub).as(MQTT::Protocol::Publish)
          delivered.payload.size.should eq(200)
        end
      end
    end

    it "answers a QoS 2 publish with PUBREC and keeps the connection open" do
      with_server do |server|
        with_client_socket(server) do |socket|
          io = MQTT::Protocol::IO.v5(socket)
          connect(io, version: MQTT::Protocol::Version::V5)

          # The CONNACK carries no Maximum QoS, which means 2 (3.2.2.3.4).
          MQTT::Protocol::Publish.new(
            topic: "test/topic", payload: "x".to_slice,
            packet_id: 1u16, dup: false, qos: 2u8, retain: false,
          ).to_io(io)
          io.flush

          pubrec = MQTT::Protocol::Packet.from_io(io).as(MQTT::Protocol::PubRec)
          pubrec.packet_id.should eq 1u16
          pubrec.reason_code.should eq MQTT::Protocol::PubRec::ReasonCode::NoMatchingSubscribers
        end
      end
    end

    it "disconnects with ProtocolError (0x82) on an empty topic with no alias" do
      with_server do |server|
        with_client_socket(server) do |socket|
          io = MQTT::Protocol::IO.v5(socket)
          connect(io, version: MQTT::Protocol::Version::V5)

          # The shard refuses to encode an empty-topic PUBLISH, so send raw bytes
          # for a v5 QoS 0 PUBLISH with an empty topic, empty properties, payload
          # "x": [0x30, remaining=4, topic-len=0x0000, props-len=0x00, 'x'].
          io.write_bytes_raw(Bytes[0x30, 0x04, 0x00, 0x00, 0x00, 0x78])
          io.flush

          pkt = MQTT::Protocol::Packet.from_io(io)
          pkt.should be_a(MQTT::Protocol::Disconnect)
          pkt.as(MQTT::Protocol::Disconnect).reason_code
            .should eq(MQTT::Protocol::Disconnect::ReasonCode::ProtocolError)
        end
      end
    end

    it "disconnects with ProtocolError (0x82) on a PUBLISH carrying a Subscription Identifier [MQTT-3.3.4-6]" do
      with_server do |server|
        with_client_socket(server) do |socket|
          io = v5_connect(socket)
          props = MQTT::Protocol::PublishProperties.new
          props.subscription_identifiers = [1u32]
          publish(io, topic: "test/topic", qos: 1u8, properties: props, expect_response: false)

          pkt = MQTT::Protocol::Packet.from_io(io)
          pkt.should be_a(MQTT::Protocol::Disconnect)
          pkt.as(MQTT::Protocol::Disconnect).reason_code
            .should eq(MQTT::Protocol::Disconnect::ReasonCode::ProtocolError)
        end
      end
    end

    it "disconnects with ProtocolError (0x82) on a QoS 1 PUBLISH with packet id 0 [MQTT-2.2.1-3]" do
      with_server do |server|
        with_client_socket(server) do |socket|
          io = MQTT::Protocol::IO.v5(socket)
          connect(io, version: MQTT::Protocol::Version::V5)
          publish(io, topic: "test/topic", qos: 1u8, packet_id: 0u16, expect_response: false)

          pkt = MQTT::Protocol::Packet.from_io(io)
          pkt.should be_a(MQTT::Protocol::Disconnect)
          pkt.as(MQTT::Protocol::Disconnect).reason_code
            .should eq(MQTT::Protocol::Disconnect::ReasonCode::ProtocolError)
        end
      end
    end

    it "delivers at the minimum of publish and subscription qos [MQTT-3.8.4-8]" do
      with_server do |server|
        with_client_socket(server) do |sub_socket|
          sub = MQTT::Protocol::IO.v5(sub_socket)
          connect(sub, version: MQTT::Protocol::Version::V5, client_id: "sub")
          subscribe(sub, topic_filters: [subtopic("test/topic", 1)], packet_id: 1u16)

          with_client_socket(server) do |pub_socket|
            pub = MQTT::Protocol::IO.v5(pub_socket)
            connect(pub, version: MQTT::Protocol::Version::V5, client_id: "pub")
            publish(pub, topic: "test/topic", qos: 0u8)
            publish(pub, topic: "test/topic", qos: 1u8, packet_id: 2u16)
          end

          # The qos1 subscription must not upgrade the qos0 publish, so the first
          # delivery carries no packet id and is not ackable.
          first = MQTT::Protocol::Packet.from_io(sub).as(MQTT::Protocol::Publish)
          first.qos.should eq(0u8)
          first.packet_id.should be_nil
          second = MQTT::Protocol::Packet.from_io(sub).as(MQTT::Protocol::Publish)
          second.qos.should eq(1u8)
          second.packet_id.should_not be_nil
          puback(sub, second.packet_id)
        end
      end
    end
    it "delivers a message whose mqtt.* header is out of range instead of poisoning the queue" do
      with_server do |server|
        with_client_socket(server) do |socket|
          io = MQTT::Protocol::IO.v5(socket)
          connect(io, version: MQTT::Protocol::Version::V5, client_id: "sub")
          subscribe(io, topic_filters: [subtopic("a/b", 1)], packet_id: 1u16)

          # An AMQP client can bind mqtt.<client-id> to amq.topic and publish
          # anything, so a header `store` would never write must not raise inside
          # build_packet - that requeues and re-raises, force-closing the
          # subscriber, which re-poisons on reconnect.
          headers = LavinMQ::AMQP::Table.new({
            "mqtt.message_expiry_interval" => -1_i32,
            "mqtt.response_topic"          => "reply/#",
          })
          props = LavinMQ::AMQP::Properties.new(headers: headers, delivery_mode: 1u8)
          body = "poison"
          msg = LavinMQ::Message.new(RoughTime.unix_ms, LavinMQ::MQTT::EXCHANGE, "a/b",
            props, body.bytesize.to_u64, ::IO::Memory.new(body))
          server.vhosts["/"].session("mqtt.sub").publish(msg)

          delivered = MQTT::Protocol::Packet.from_io(io).as(MQTT::Protocol::Publish)
          delivered.payload.should eq("poison".to_slice)
          delivered.properties.message_expiry_interval.should be_nil
          delivered.properties.response_topic.should be_nil
          puback(io, delivered.packet_id)
          pingpong(io)

          session = server.vhosts["/"].session("mqtt.sub")
          session.unacked_count.should eq 0
          session.message_count.should eq 0
        end
      end
    end
  end
end
