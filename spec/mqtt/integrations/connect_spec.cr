require "../spec_helper"

module MqttSpecs
  extend MqttHelpers
  extend MqttMatchers
  describe "connect [MQTT-3.1.4-1]" do
    # As when the vhost closes while the client connects, e.g. on shutdown:
    # the client is added once it's closed, before its read loop has started
    it "disconnects a client added to a closed vhost" do
      with_server do |server|
        vhost = server.vhosts["/"]
        broker = server.mqtt_server.broker("/")
        vhost.close
        client_end, server_end = UNIXSocket.pair
        begin
          packet = MQTT::Protocol::Connect.new(client_id: "late", clean_session: true, keepalive: 30u16,
            username: "guest", password: "guest".to_slice, will: nil)
          added = Channel(Nil).new
          spawn do
            broker.add_client(MQTT::Protocol::IO.new(server_end), LavinMQ::ConnectionInfo.local,
              server.users["guest"], packet)
            added.close
          end
          select
          when added.receive?
          when timeout(5.seconds)
            fail "adding the client hung"
          end
          client_end.read_timeout = 5.seconds
          MQTT::Protocol::IO.new(client_end).should be_closed
        ensure
          client_end.close
          server_end.close
        end
      end
    end

    describe "when client already connected" do
      it "should replace the already connected client [MQTT-3.1.4-2]" do
        with_server do |server|
          with_client_io(server) do |io|
            connect(io)
            with_client_io(server) do |io2|
              connect(io2)
              io.should be_closed
            end
          end
        end
      end

      it "keeps the replacement client registered after the old client cleanup runs" do
        with_server do |server|
          client_id = "reconnect-race"
          broker = server.mqtt_server.broker("/")
          vhost = server.vhosts["/"]

          with_client_io(server) do |io|
            connect(io, client_id: client_id)
            old_client = broker.@clients.lock(&.[client_id])

            with_client_io(server) do |io2|
              connect(io2, client_id: client_id)
              new_client = wait_for do
                c = broker.@clients.lock(&.[client_id]?)
                c if c && !c.same?(old_client)
              end

              io.should be_closed
              wait_for { vhost.connections.none?(&.same?(old_client)) }

              broker.@clients.lock(&.[client_id]?).try(&.same?(new_client)).should be_true
              pingpong(io2).should be_a(MQTT::Protocol::PingResp)
            end
          end
        end
      end
    end

    describe "receives connack" do
      describe "with expected flags set" do
        it "no session present for a persistent client that only published at QoS 0 or 1" do
          with_server do |server|
            with_client_io(server) do |io|
              connect(io, clean_session: false)
              publish(io, topic: "a/b", qos: 0u8)
              publish(io, topic: "a/b", qos: 1u8)
              disconnect(io)
            end
            with_client_io(server) do |io|
              # It held no state, and like on main its session never became a queue
              connect(io, clean_session: false).as(MQTT::Protocol::Connack).session_present?.should be_false
            end
          end
        end

        # A CONNECT can run while a delete of its session waits for the
        # followers, before the directory is removed
        it "does not resume a session from the files of a deleted one" do
          with_server do |server|
            vhost = server.vhosts["/"]
            with_client_io(server) do |io|
              connect(io, client_id: "a", clean_session: false)
              subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
              publish(io, topic: "x/y", qos: 2u8, packet_id: 7u16, expect_response: false)
              read_packet(io).should be_a(MQTT::Protocol::PubRec)
              disconnect(io)
            end
            with_client_io(server) do |io|
              connect(io, client_id: "p")
              publish(io, topic: "a/b", qos: 1u8, packet_id: 1u16)
            end
            data_dir = vhost.session("mqtt.a").@data_dir
            FileUtils.cp_r(data_dir, "#{data_dir}.stash")
            vhost.delete_queue("mqtt.a")
            FileUtils.mv("#{data_dir}.stash", data_dir)
            with_client_io(server) do |io|
              connect(io, client_id: "a", clean_session: false).as(MQTT::Protocol::Connack).session_present?.should be_false
              expect_no_packet(io)
              # The delete finishes, as it does before a SUBSCRIBE can register
              FileUtils.rm_rf(data_dir)
              subscribe(io, topic_filters: mk_topic_filters({"a/c", 1u8}))
              expect_no_packet(io)
              # Packet id 7 is not held, so this is a new message
              publish(io, topic: "a/c", qos: 2u8, packet_id: 7u16, expect_response: false)
              packets = Array.new(2) { read_packet(io) }
              packets.count(&.is_a?(MQTT::Protocol::Publish)).should eq 1
            end
          end
        end

        it "session present after a durable QoS 2 publish [MQTT-3.2.2-2]" do
          with_server do |server|
            with_client_io(server) do |io|
              connect(io, clean_session: false)
              publish(io, topic: "a/b", qos: 2u8, packet_id: 7u16)
              disconnect(io)
            end
            with_client_io(server) do |io|
              connect(io, clean_session: false).as(MQTT::Protocol::Connack).session_present?.should be_true
              # Still held, so a re-send is answered without routing it again
              publish(io, topic: "a/b", qos: 2u8, packet_id: 7u16, dup: true)
              pubrel(io, 7u16)
              read_packet(io).should be_a(MQTT::Protocol::PubComp)
            end
          end
        end

        it "closes the connection when its session is deleted" do
          with_server do |server|
            vhost = server.vhosts["/"]
            with_client_io(server) do |io|
              connect(io, client_id: "a", clean_session: false)
              subscribe(io, topic_filters: mk_topic_filters({"a/b", 0u8}))
              # A deliberate delete, so the read fiber must not log an error.
              Log.capture("lmq.mqtt.client", :error) do |logs|
                vhost.delete_queue("mqtt.a")
                io.should be_closed
                wait_for { vhost.connections_size.zero? }
                logs.empty
              end
            end
            with_client_io(server) do |io|
              connack = connect(io, client_id: "a", clean_session: false)
              connack.should be_a(MQTT::Protocol::Connack)
              connack.as(MQTT::Protocol::Connack).session_present?.should be_false
            end
          end
        end

        it "refuses a reconnect to a session closed by a store error, until the session is deleted" do
          with_server do |server|
            vhost = server.vhosts["/"]
            with_client_io(server) do |io|
              connect(io, client_id: "a", clean_session: false)
              subscribe(io, topic_filters: mk_topic_filters({"a/b", 0u8}))
              # Simulate a session closing while its client is still attached.
              vhost.session("mqtt.a").close
              # Its QoS 2 ids are no longer recorded
              io.should be_closed
            end
            wait_for { vhost.connections_size.zero? }

            # A closed session has no state to resume, and attaching to it
            # would get no deliveries
            with_client_io(server) do |io|
              connack = connect(io, client_id: "a", clean_session: false).as(MQTT::Protocol::Connack)
              connack.return_code.should eq MQTT::Protocol::Connack::ReturnCode::ServerUnavailable
            end
            vhost.delete_queue("mqtt.a")
            with_client_io(server) do |io|
              connack = connect(io, client_id: "a", clean_session: false).as(MQTT::Protocol::Connack)
              connack.return_code.should eq MQTT::Protocol::Connack::ReturnCode::Accepted
              connack.session_present?.should be_false
              disconnect(io)
            end
          end
        end
        it "for a client id whose session name is taken by an AMQP queue" do
          with_server do |server|
            # What a definitions import of a plain `mqtt.a` queue creates; AMQP
            # and the HTTP API refuse the prefix.
            server.vhosts["/"].declare_queue("mqtt.a", true, false)
            with_client_io(server) do |io|
              connack = connect(io, client_id: "a")
              connack.should be_a(MQTT::Protocol::Connack)
              connack = connack.as(MQTT::Protocol::Connack)
              connack.return_code.should eq(MQTT::Protocol::Connack::ReturnCode::IdentifierRejected)
              io.should be_closed
            end
          end
        end

        it "no session present when reconnecting a non-clean session with a clean session [MQTT-3.1.2-6]" do
          with_server do |server|
            with_client_io(server) do |io|
              connect(io, clean_session: false)

              # LavinMQ won't save sessions without subscriptions
              subscribe(io,
                topic_filters: [subtopic("a/topic", 0u8)],
                packet_id: 1u16
              )
              disconnect(io)
            end
            with_client_io(server) do |io|
              connack = connect(io, clean_session: true)
              connack.should be_a(MQTT::Protocol::Connack)
              connack = connack.as(MQTT::Protocol::Connack)
              connack.session_present?.should be_false
            end
          end
        end

        it "no session present when reconnecting a clean session with a non-clean session [MQTT-3.1.2-6]" do
          with_server do |server|
            with_client_io(server) do |io|
              connect(io, clean_session: true)
              subscribe(io,
                topic_filters: [subtopic("a/topic", 0u8)],
                packet_id: 1u16
              )
              disconnect(io)
            end
            with_client_io(server) do |io|
              connack = connect(io, clean_session: false)
              connack.should be_a(MQTT::Protocol::Connack)
              connack = connack.as(MQTT::Protocol::Connack)
              connack.session_present?.should be_false
            end
          end
        end

        it "no session present when reconnecting a clean session [MQTT-3.1.2-6]" do
          with_server do |server|
            with_client_io(server) do |io|
              connect(io, clean_session: true)
              subscribe(io,
                topic_filters: [subtopic("a/topic", 0u8)],
                packet_id: 1u16
              )
              disconnect(io)
            end
            with_client_io(server) do |io|
              connack = connect(io, clean_session: true)
              connack.should be_a(MQTT::Protocol::Connack)
              connack = connack.as(MQTT::Protocol::Connack)
              connack.session_present?.should be_false
            end
          end
        end

        it "session present when reconnecting a non-clean session [MQTT-3.1.2-4]" do
          with_server do |server|
            with_client_io(server) do |io|
              connect(io, clean_session: false)
              subscribe(io,
                topic_filters: [subtopic("a/topic", 0u8)],
                packet_id: 1u16
              )
              disconnect(io)
            end
            with_client_io(server) do |io|
              connack = connect(io, clean_session: false)
              connack.should be_a(MQTT::Protocol::Connack)
              connack = connack.as(MQTT::Protocol::Connack)
              connack.session_present?.should be_true
            end
          end
        end
      end

      describe "with expected return code" do
        it "for valid credentials [MQTT-3.1.4-4]" do
          with_server do |server|
            with_client_io(server) do |io|
              connack = connect(io)
              connack.should be_a(MQTT::Protocol::Connack)
              connack = connack.as(MQTT::Protocol::Connack)
              connack.return_code.should eq(MQTT::Protocol::Connack::ReturnCode::Accepted)
            end
          end
        end

        # pending "for invalid credentials" do
        #   auth = SpecAuth.new({"a" => {password: "b", acls: ["a", "a/b", "/", "/a"] of String}})
        #   with_server(auth: auth) do |server|
        #     with_client_io(server) do |io|
        #       connack = connect(io, username: "nouser")

        #       connack.should be_a(MQTT::Protocol::Connack)
        #       connack = connack.as(MQTT::Protocol::Connack)
        #       connack.return_code.should eq(MQTT::Protocol::Connack::ReturnCode::NotAuthorized)
        #       # Verify that connection is closed [MQTT-3.1.4-1]
        #       io.should be_closed
        #     end
        #   end
        # end

        it "for invalid protocol version [MQTT-3.1.2-2]" do
          with_server do |server|
            with_client_io(server) do |io|
              temp_io = IO::Memory.new
              temp_mqtt_io = MQTT::Protocol::IO.new(temp_io)
              connect(temp_mqtt_io, expect_response: false)
              temp_io.rewind
              connect_pkt = temp_io.to_slice
              # This will overwrite the protocol level byte
              connect_pkt[8] = 9u8
              io.write_bytes_raw connect_pkt

              connack = MQTT::Protocol::Packet.from_io(io)

              connack.should be_a(MQTT::Protocol::Connack)
              connack = connack.as(MQTT::Protocol::Connack)
              connack.return_code.should eq(MQTT::Protocol::Connack::ReturnCode::UnacceptableProtocolVersion)
              # Verify that connection is closed [MQTT-3.1.4-1]
              io.should be_closed
            end
          end
        end

        it "client_id must be the first field of the connect packet [MQTT-3.1.3-3]" do
          with_server do |server|
            with_client_io(server) do |io|
              connect = MQTT::Protocol::Connect.new(
                client_id: "client_id",
                clean_session: true,
                keepalive: 30u16,
                username: "valid_user",
                password: "valid_password".to_slice,
                will: nil
              ).to_slice
              connect[0] = 'x'.ord.to_u8
              io.write_bytes_raw connect
              io.should be_closed
            end
          end
        end

        it "accepts zero byte client_id but is assigned a unique client_id [MQTT-3.1.3-6]" do
          with_server do |server|
            with_client_io(server) do |io|
              connect(io, client_id: "", clean_session: true)
              server.vhosts["/"].connections.select(LavinMQ::MQTT::Client).first.client_id.should_not eq("")
            end
          end
        end

        it "accepts zero-byte ClientId with CleanSession set to 1 [MQTT-3.1.3-7]" do
          with_server do |server|
            with_client_io(server) do |io|
              connack = connect(io, client_id: "", clean_session: true)
              connack.should be_a(MQTT::Protocol::Connack)
              connack = connack.as(MQTT::Protocol::Connack)
              connack.return_code.should eq(MQTT::Protocol::Connack::ReturnCode::Accepted)
              ping(io) # answered unless the connection is closed
              io.should_not be_closed
            end
          end
        end

        it "for a client id too long to name its session" do
          with_server do |server|
            with_client_io(server) do |io|
              connack = connect(io, client_id: "a" * 251, clean_session: false)
              connack.should be_a(MQTT::Protocol::Connack)
              connack = connack.as(MQTT::Protocol::Connack)
              connack.return_code.should eq(MQTT::Protocol::Connack::ReturnCode::IdentifierRejected)
              io.should be_closed
            end
            server.vhosts["/"].sessions_size.should eq 0
          end
        end

        it "for the longest client id that can name its session" do
          with_server do |server|
            with_client_io(server) do |io|
              connack = connect(io, client_id: "a" * 250, clean_session: false)
              connack.should be_a(MQTT::Protocol::Connack)
              connack = connack.as(MQTT::Protocol::Connack)
              connack.return_code.should eq(MQTT::Protocol::Connack::ReturnCode::Accepted)
              suback = subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
              suback.as(MQTT::Protocol::SubAck).return_codes.should eq [MQTT::Protocol::SubAck::ReturnCode::QoS1]
            end
            server.vhosts["/"].session?("mqtt.#{"a" * 250}").should_not be_nil
          end
        end

        it "for empty client id with non-clean session [MQTT-3.1.3-8]" do
          with_server do |server|
            with_client_io(server) do |io|
              connack = connect(io, client_id: "", clean_session: false)
              connack.should be_a(MQTT::Protocol::Connack)
              connack = connack.as(MQTT::Protocol::Connack)
              connack.return_code.should eq(MQTT::Protocol::Connack::ReturnCode::IdentifierRejected)
              io.should be_closed
            end
          end
        end

        it "for password flag set without username flag set [MQTT-3.1.2-22]" do
          with_server do |server|
            with_client_io(server) do |io|
              connect = MQTT::Protocol::Connect.new(
                client_id: "client_id",
                clean_session: true,
                keepalive: 30u16,
                username: nil,
                password: "valid_password".to_slice,
                will: nil
              ).to_slice
              # Set password flag
              connect[9] |= 0b0100_0000
              io.write_bytes_raw connect

              # Verify that connection is closed [MQTT-3.1.4-1]
              io.should be_closed
            end
          end
        end
      end

      describe "tcp socket is closed [MQTT-3.1.4-1]" do
        it "if first packet is not a CONNECT [MQTT-3.1.0-1]" do
          with_server do |server|
            with_client_io(server) do |io|
              payload = Bytes[1, 254, 200, 197, 123, 4, 87]
              publish(io, topic: "test", payload: payload, qos: 0u8)
              io.should be_closed
            end
          end
        end

        it "for a second CONNECT packet [MQTT-3.1.0-2]" do
          with_server do |server|
            with_client_io(server) do |io|
              connect(io)
              connect(io, expect_response: false)

              io.should be_closed
            end
          end
        end

        it "for invalid client id [MQTT-3.1.3-4]." do
          with_server do |server|
            with_client_io(server) do |io|
              MQTT::Protocol::Connect.new(
                client_id: "client\u0000_id",
                clean_session: true,
                keepalive: 30u16,
                username: "valid_user",
                password: "valid_user".to_slice,
                will: nil
              ).to_io(io)

              io.should be_closed
            end
          end
        end

        it "for invalid protocol name [MQTT-3.1.2-1]" do
          with_server do |server|
            with_client_io(server) do |io|
              connect = MQTT::Protocol::Connect.new(
                client_id: "client_id",
                clean_session: true,
                keepalive: 30u16,
                username: "valid_user",
                password: "valid_password".to_slice,
                will: nil
              ).to_slice

              # This will overwrite the last "T" in MQTT
              connect[7] = 'x'.ord.to_u8
              io.write_bytes_raw connect

              packet = MQTT::Protocol::Packet.from_io(io)
              packet.should be_a(MQTT::Protocol::Connack)
              packet.as(MQTT::Protocol::Connack).return_code.should eq(MQTT::Protocol::Connack::ReturnCode::UnacceptableProtocolVersion)
              io.should be_closed
            end
          end
        end

        it "for reserved bit set [MQTT-3.1.2-3]" do
          with_server do |server|
            with_client_io(server) do |io|
              connect = MQTT::Protocol::Connect.new(
                client_id: "client_id",
                clean_session: true,
                keepalive: 30u16,
                username: "valid_user",
                password: "valid_password".to_slice,
                will: nil
              ).to_slice
              connect[9] |= 0b0000_0001
              io.write_bytes_raw connect

              io.should be_closed
            end
          end
        end

        it "refuses a CONNECT with a will topic longer than 255 bytes" do
          with_server do |server|
            with_client_io(server) do |io|
              will = MQTT::Protocol::Will.new(topic: "a/#{"x" * 300}", payload: "dead".to_slice, qos: 0u8, retain: false)
              expect_raises(IO::Error) do
                connect(io, will: will)
              end
            end
          end
        end

        it "should not publish after disconnect" do
          with_server do |server|
            # Create a non-clean session with an active subscription
            with_client_io(server) do |io|
              connect(io, clean_session: false)
              topics = mk_topic_filters({"a/b", 1})
              subscribe(io, topic_filters: topics)
              disconnect(io)
            end
            sleep 100.milliseconds
            server.vhosts["/"].session("mqtt.client_id").consumer_count.should eq 0
          end
        end
      end
    end
  end
end
