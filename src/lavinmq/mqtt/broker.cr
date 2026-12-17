require "./client"
require "./consts"
require "./exchange"
require "./protocol"
require "./session"
require "./sessions"
require "./retain_store"
require "../vhost"

module LavinMQ
  module MQTT
    # Raised for a topic that cannot become an AMQP routing key, so the
    # packet can never be processed, which the client read loop and the
    # connection factory handle like a packet that can't be decoded
    class TopicTooLong < ::MQTT::Protocol::Error::PacketDecode; end

    class Broker
      getter vhost, sessions
      Log = LavinMQ::Log.for "mqtt.broker"

      # The `Broker` class acts as an intermediary between the `Server` and MQTT connections.
      # It is initialized by the `Server` and manages client connections, sessions, and message exchange.
      # Responsibilities include:
      # - Handling client connections and disconnections
      # - Managing client sessions (clean and persistent)
      # - Publishing messages to the exchange
      # - Subscribing and unsubscribing clients to/from topics
      # - Handling the retain store
      # - Interfacing with the virtual host (vhost) and the exchange to route messages
      # The `Broker` class helps keep the MQTT client concise and focused on the protocol.
      def initialize(@vhost : VHost)
        @sessions = Sessions.new(@vhost)
        @clients = Hash(String, Client).new
        @clients_lock = Mutex.new
        @retain_store = RetainStore.new(File.join(@vhost.data_dir, "mqtt_retained_store"), @vhost.replicator, persister: @vhost.persister)
        @exchange = @vhost.mqtt_exchange
      end

      def permission_service : PermissionService
        @vhost.mqtt_permission_service
      end

      # A reconnecting client_id displaces the existing connection in
      # `add_client`, so the connection count doesn't grow
      def connection_limit_reached?(client_id : String) : Bool
        return false if @clients_lock.synchronize { @clients.has_key?(client_id) }
        @vhost.connection_limit_reached?
      end

      def add_client(io, connection_info, user, packet, & : Bool ->) : Client
        client = MQTT::Client.new(io,
          connection_info,
          user,
          self,
          packet.client_id,
          ProtocolVersion.from_value(packet.version),
          packet.clean_session?,
          packet.keepalive,
          packet.will)
        # Claim this id before waiting. A concurrent takeover then closes
        # this client and waits for it to detach, forming a chain per id.
        if prev_client = @clients_lock.synchronize { @clients.put(packet.client_id, client) { nil } }
          prev_client.wait_for_connect
          prev_client.close(
            "New client #{connection_info.remote_address} " \
            "(username=#{packet.username}) connected as #{packet.client_id}")
        end
        # The old reader can create its session during takeover. Resolve it
        # after detach, then send CONNACK before any resumed delivery.
        session, present = @sessions.resume(client)
        @vhost.add_connection client
        registered = true
        yield present
        client.attach(session) if session
        client
      rescue ex
        if client
          begin
            session.try &.detach(client)
          ensure
            @vhost.rm_connection(client) if registered
            unregister(client)
          end
        end
        raise ex
      ensure
        client.try &.finish_connect
      end

      def run_client(io, connection_info, user, packet, & : Bool ->) : Client
        client = add_client(io, connection_info, user, packet) { |present| yield present }
        begin
          client.run
        ensure
          remove_client(client)
        end
        client
      end

      def remove_client(client)
        if session = client.session
          session.detach(client)
          session.delete if session.clean_session?
        end
      ensure
        @vhost.rm_connection(client)
        unregister(client)
      end

      private def unregister(client : Client) : Nil
        @clients_lock.synchronize do
          @clients.delete(client.client_id) if @clients[client.client_id]? == client
        end
        client.removed
      end

      # Returns false, without storing or routing the packet, during a disk alarm
      def publish(packet : Protocol::Publish, ctx : PublishContext) : Bool
        if packet.topic.bytesize > MAX_TOPIC_BYTESIZE
          raise TopicTooLong.new("topic is #{packet.topic.bytesize} bytes, max #{MAX_TOPIC_BYTESIZE}")
        end
        return false unless @vhost.flow?
        @retain_store.retain(packet) if packet.retain?
        @exchange.publish(packet, ctx)
        true
      end

      def subscribe(client, topics) : Array(Protocol::SubAck::ReturnCode)
        session = client.session || sessions.declare(client)
        unless session
          Log.warn { "Rejecting subscribe from client_id=#{client.client_id}, session unavailable in vhost '#{@vhost.name}'" }
          return topics.map { Protocol::SubAck::ReturnCode::Failure }
        end
        topics.map { |tf| grant(session, tf) }
      end

      def grant(session : Session, tf) : Protocol::SubAck::ReturnCode
        qos = tf.qos
        return Protocol::SubAck::ReturnCode::Failure if tf.topic.bytesize > MAX_TOPIC_BYTESIZE
        return Protocol::SubAck::ReturnCode::Failure unless session.subscribe(tf.topic, qos)
        ts = RoughTime.unix_ms
        @retain_store.each(tf.topic) do |topic, body_io, body_bytesize, published_qos|
          props = AMQP::Properties.new(headers: RETAIN_HEADERS, delivery_mode: Math.min(published_qos, qos))
          msg = Message.new(ts, EXCHANGE, topic, props, body_bytesize, body_io)
          msg.needs_sync = props.delivery_mode != 0
          session.publish(msg)
        end
        Protocol::SubAck::ReturnCode.from_int(qos)
      end

      def close
        @retain_store.close
      end
    end
  end
end
