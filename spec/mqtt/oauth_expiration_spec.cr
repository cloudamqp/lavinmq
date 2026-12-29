require "./spec_helper"
require "../oauth_spec"

module MqttSpecs
  extend MqttHelpers
  extend MqttMatchers

  describe "MQTT OAuth token expiration" do
    it "disconnects client when token expires" do
      with_server do |server|
        # Create a pipe pair to simulate the MQTT socket
        reader, writer = IO.pipe
        mqtt_io = MQTT::Protocol::IO.new(reader)
        conn_info = LavinMQ::ConnectionInfo.local

        # Create OAuthUser with a very short-lived token
        permissions = {"/" => {config: /.*/, read: /.*/, write: /.*/}}
        user = OAuthUserHelper.create_user(RoughTime.utc + 50.milliseconds, permissions)

        broker = server.mqtt_server.broker("/")
        packet = MQTT::Protocol::Connect.new(
          client_id: "oauth-expiry-test",
          clean_start: true,
          keep_alive: 60u16,
          username: "testuser",
          password: nil,
          version: MQTT::Protocol::Version::V3_1_1,
        )

        spawn { broker.run_client(mqtt_io, conn_info, user, packet) { } }
        Fiber.yield

        # Client should be connected
        reader.closed?.should be_false

        # Wait for token to expire and the on_expiration callback to fire
        wait_for { reader.closed? }.should be_true
      ensure
        writer.try &.close
      end
    end

    it "does not disconnect client when token is still valid" do
      with_server do |server|
        reader, writer = IO.pipe
        mqtt_io = MQTT::Protocol::IO.new(reader)
        conn_info = LavinMQ::ConnectionInfo.local

        # Create OAuthUser with a long-lived token
        permissions = {"/" => {config: /.*/, read: /.*/, write: /.*/}}
        user = OAuthUserHelper.create_user(RoughTime.utc + 1.hour, permissions)

        broker = server.mqtt_server.broker("/")
        packet = MQTT::Protocol::Connect.new(
          client_id: "oauth-valid-test",
          clean_start: true,
          keep_alive: 60u16,
          username: "testuser",
          password: nil,
          version: MQTT::Protocol::Version::V3_1_1,
        )

        spawn { broker.run_client(mqtt_io, conn_info, user, packet) { } }

        sleep 50.milliseconds

        # Client should still be connected
        reader.closed?.should be_false
      ensure
        reader.try &.close
        writer.try &.close
      end
    end
  end
end
