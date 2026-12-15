require "../spec_helper"

module MqttSpecs
  extend MqttHelpers
  extend MqttMatchers

  describe "unsubscribe" do
    it "bits 3,2,1,0 must be set to 0,0,1,0 [MQTT-3.10.1-1]" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)

          temp_io = IO::Memory.new
          unsubscribe(MQTT::Protocol::IO.v3(temp_io), topics: ["a/b"], expect_response: false)
          temp_io.rewind
          unsubscribe_pkt = temp_io.to_slice
          # This will overwrite the protocol level byte
          unsubscribe_pkt[0] |= 0b0000_1010u8
          io.write_bytes_raw unsubscribe_pkt

          io.should be_closed
        end
      end
    end

    it "must contain at least one topic filter [MQTT-3.10.3-2]" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io)

          temp_io = IO::Memory.new
          unsubscribe(MQTT::Protocol::IO.v3(temp_io), topics: ["a/b"], expect_response: false)
          temp_io.rewind
          unsubscribe_pkt = temp_io.to_slice
          # Overwrite remaining length
          unsubscribe_pkt[1] = 2u8
          io.write_bytes_raw unsubscribe_pkt

          io.should be_closed
        end
      end
    end

    it "must stop adding any new messages for delivery to the Client, but completes delivery of previous messages [MQTT-3.10.4-2] and [MQTT-3.10.4-3]" do
      with_server do |server|
        with_client_io(server) do |pubio|
          connect(pubio, client_id: "publisher")

          # Create a non-clean session with an active subscription
          with_client_io(server) do |io|
            connect(io, clean_session: false)
            topics = mk_topic_filters({"a/b", 1})
            subscribe(io, topic_filters: topics)
            disconnect(io)
          end

          # Publish messages that will be stored for the subscriber
          2.times { |i| publish(pubio, topic: "a/b", payload: i.to_s.to_slice, qos: 1u8) }

          # Let the subscriber connect and read the messages, but don't ack. Then unsubscribe.
          # We must read the Publish packets before unsubscribe, else the "suback" will be stuck.
          with_client_io(server) do |io|
            connect(io, clean_session: false)
            2.times do
              pkt = read_packet(io)
              pkt.should be_a(MQTT::Protocol::Publish)
              # dont ack
            end

            unsubscribe(io, topics: ["a/b"])
            disconnect(io)
          end

          # Publish more messages
          2.times { |i| publish(pubio, topic: "a/b", payload: (2 + i).to_s.to_slice, qos: 1u8) }

          # Now, if unsubscribed worked, the last two publish packets shouldn't be held for the
          # session. Read the two we expect, then test that there is nothing more to read.
          with_client_io(server) do |io|
            connect(io, clean_session: false)
            2.times do |i|
              pkt = read_packet(io)
              pkt.should be_a(MQTT::Protocol::Publish)
              pkt = pkt.as(MQTT::Protocol::Publish)
              pkt.payload.should eq(i.to_s.to_slice)
            end

            io.should be_drained
            disconnect(io)
          end
          disconnect(pubio)
        end
      end
    end

    it "closes a client that sends an UNSUBSCRIBE with packet id 0 [MQTT-2.3.1-1]" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          subscribe(io, topic_filters: [subtopic("a/b")])
          unsubscribe(io, topics: ["a/b"], packet_id: 0u16, expect_response: false)
          io.should be_closed
        end
        server.vhosts["/"].mqtt_exchange.bindings_details.map(&.binding_key.routing_key).should eq ["a/b"]
      end
    end
  end

  describe "MQTT 5.0 unsubscribe" do
    it "UNSUBACK carries a reason code per topic filter, in order [MQTT-3.11.3-1]" do
      with_server do |server|
        with_client_socket(server) do |socket|
          io = MQTT::Protocol::IO.v5(socket)
          connect(io, version: MQTT::Protocol::Version::V5)
          subscribe(io, topic_filters: [subtopic("a/b", 0)], packet_id: 1u16)

          # "a/b" was subscribed -> Success (0x00); "x/y" never was ->
          # NoSubscriptionExisted (0x11). Order matches the topic filters.
          unsuback = unsubscribe(io, topics: ["a/b", "x/y"], packet_id: 2u16)
            .as(MQTT::Protocol::UnsubAck)
          unsuback.packet_id.should eq(2u16)
          unsuback.reason_codes.should eq([
            MQTT::Protocol::UnsubAck::ReasonCode::Success,
            MQTT::Protocol::UnsubAck::ReasonCode::NoSubscriptionExisted,
          ])
        end
      end
    end
  end
end
