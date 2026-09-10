require "../spec_helper"

module MqttSpecs
  extend MqttHelpers
  extend MqttMatchers

  describe "client will" do
    it "is not delivered on graceful disconnect [MQTT-3.14.4-3]" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          topic_filters = mk_topic_filters({"#", 0})
          subscribe(io, topic_filters: topic_filters)

          with_client_io(server) do |io2|
            will = MQTT::Protocol::Will.new(
              topic: "will/t", payload: "dead".to_slice, qos: 0u8, retain: false)
            connect(io2, client_id: "will_client", will: will, keepalive: 1u16)
            disconnect(io2)
          end

          # If the will has been published it should be received before this
          publish(io, topic: "a/b", payload: "alive".to_slice)

          pub = read_packet(io).should be_a(MQTT::Protocol::Publish)
          pub.payload.should eq("alive".to_slice)
          pub.topic.should eq("a/b")

          disconnect(io)
        end
      end
    end

    it "is not delivered when a PUBREL arrives for an unknown packet id" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          subscribe(io, topic_filters: mk_topic_filters({"will/t", 0}))

          with_client_io(server) do |io2|
            will = MQTT::Protocol::Will.new(
              topic: "will/t", payload: "dead".to_slice, qos: 0u8, retain: false)
            connect(io2, client_id: "will_client", will: will, keepalive: 30u16)

            # A PUBREL naming an id the broker is not holding is ordinary: the
            # held ids do not survive a restart, so every resuming QoS 2
            # publisher sends one. If it raised, read_loop would treat it as a
            # lost connection and publish this client's will [MQTT-3.1.2-8].
            pubrel(io2, 99u16)
            read_packet(io2).should be_a(MQTT::Protocol::PubComp)
            pingpong(io2)
            disconnect(io2)
          end

          read_packet(io).should be_nil

          disconnect(io)
        end
      end
    end

    describe "is delivered on ungraceful disconnect" do
      it "when client unexpected closes tcp connection" do
        with_server do |server|
          with_client_io(server) do |io|
            connect(io)
            topic_filters = mk_topic_filters({"will/t", 0})
            subscribe(io, topic_filters: topic_filters)

            with_client_io(server) do |io2|
              will = MQTT::Protocol::Will.new(
                topic: "will/t", payload: "dead".to_slice, qos: 0u8, retain: false)
              connect(io2, client_id: "will_client", will: will, keepalive: 1u16)
            end

            pub = read_packet(io).should be_a(MQTT::Protocol::Publish)
            pub.payload.should eq("dead".to_slice)
            pub.topic.should eq("will/t")

            disconnect(io)
          end
        end
      end

      it "when server closes connection because protocol error" do
        with_server do |server|
          with_client_io(server) do |io|
            connect(io)
            topic_filters = mk_topic_filters({"will/t", 0})
            subscribe(io, topic_filters: topic_filters)

            with_client_io(server) do |io2|
              will = MQTT::Protocol::Will.new(
                topic: "will/t", payload: "dead".to_slice, qos: 0u8, retain: false)
              connect(io2, client_id: "will_client", will: will, keepalive: 20u16)

              broken_packet_io = IO::Memory.new
              publish(MQTT::Protocol::IO.new(broken_packet_io), topic: "foo", qos: 1u8, expect_response: false)
              broken_packet = broken_packet_io.to_slice
              broken_packet[0] |= 0b0000_0110u8 # set both qos bits to 1
              io2.write broken_packet
            end

            pub = read_packet(io).should be_a(MQTT::Protocol::Publish)
            pub.payload.should eq("dead".to_slice)
            pub.topic.should eq("will/t")

            disconnect(io)
          end
        end
      end
    end

    it "can be retained [MQTT-3.1.2-17]" do
      with_server do |server|
        with_client_io(server) do |watcher|
          connect(watcher, client_id: "watcher")
          subscribe(watcher, topic_filters: mk_topic_filters({"will/t", 0}))
          with_client_io(server) do |io2|
            will = MQTT::Protocol::Will.new(
              topic: "will/t", payload: "dead".to_slice, qos: 0u8, retain: true)
            connect(io2, client_id: "will_client", will: will, keepalive: 1u16)
          end
          # The will is retained before it's routed, so it's stored once the watcher gets it
          read_packet(watcher).should be_a(MQTT::Protocol::Publish)
          disconnect(watcher)
        end

        with_client_io(server) do |io|
          connect(io)
          topic_filters = mk_topic_filters({"will/t", 0})
          subscribe(io, topic_filters: topic_filters)

          pub = read_packet(io).should be_a(MQTT::Protocol::Publish)
          pub.payload.should eq("dead".to_slice)
          pub.topic.should eq("will/t")
          pub.retain?.should be_true

          disconnect(io)
        end
      end
    end

    it "won't be published if missing permission" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          topic_filters = mk_topic_filters({"topic-without-permission/t", 0})
          subscribe(io, topic_filters: topic_filters)

          with_client_io(server) do |io2|
            will = MQTT::Protocol::Will.new(
              topic: "will/t", payload: "dead".to_slice, qos: 0u8, retain: false)
            connect(io2, client_id: "will_client", will: will, keepalive: 1u16)
          end

          # Send a ping to ensure we can read at least one packet, so we're not stuck
          # waiting here (since this spec verifies that nothing is sent)
          ping(io)

          pkt = read_packet(io)
          pkt.should be_a(MQTT::Protocol::PingResp)

          disconnect(io)
        end
      end
    end

    it "won't be published when the server is low on disk space" do
      # Keeps the stats loop from starting flow again
      LavinMQ::Config.instance.free_disk_min = Int64::MAX
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)
          subscribe(io, topic_filters: mk_topic_filters({"will/t", 0}))
          server.flow(false)
          with_client_io(server) do |io2|
            will = MQTT::Protocol::Will.new(
              topic: "will/t", payload: "dead".to_slice, qos: 0u8, retain: false)
            connect(io2, client_id: "will_client", will: will, keepalive: 1u16)
          end
          # The will is published before the connection is removed
          wait_for { server.vhosts["/"].connections_size == 1 }
          io.should be_drained
        end
      end
    ensure
      LavinMQ::Config.instance.free_disk_min = 0
    end

    it "qos can't be set of will flag is unset [MQTT-3.1.2-13]" do
      with_server do |server|
        with_client_io(server) do |io|
          temp_io = IO::Memory.new
          connect(MQTT::Protocol::IO.new(temp_io), client_id: "will_client", keepalive: 1u16, expect_response: false)
          temp_io.rewind
          connect_pkt = temp_io.to_slice
          connect_pkt[9] |= 0b0001_0000u8
          io.write connect_pkt

          expect_raises(IO::Error) do
            read_packet(io)
          end
        end
      end
    end

    it "qos must not be 3 [MQTT-3.1.2-14]" do
      with_server do |server|
        with_client_io(server) do |io|
          temp_io = IO::Memory.new
          will = MQTT::Protocol::Will.new(
            topic: "will/t", payload: "dead".to_slice, qos: 0u8, retain: false)
          connect(MQTT::Protocol::IO.new(temp_io), will: will, client_id: "will_client", keepalive: 1u16, expect_response: false)
          temp_io.rewind
          connect_pkt = temp_io.to_slice
          connect_pkt[9] |= 0b0001_1000u8
          io.write connect_pkt

          expect_raises(IO::Error) do
            read_packet(io)
          end
        end
      end
    end

    it "retain can't be set of will flag is unset [MQTT-3.1.2-15]" do
      with_server do |server|
        with_client_io(server) do |io|
          temp_io = IO::Memory.new
          connect(MQTT::Protocol::IO.new(temp_io), client_id: "will_client", keepalive: 1u16, expect_response: false)
          temp_io.rewind
          connect_pkt = temp_io.to_slice
          connect_pkt[9] |= 0b0010_0000u8
          io.write connect_pkt

          expect_raises(IO::Error) do
            read_packet(io)
          end
        end
      end
    end
  end
end
