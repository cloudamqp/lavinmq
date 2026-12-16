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
        @clients = Sync::Exclusive(Hash(String, Client)).new(Hash(String, Client).new)
        @changes = Hash(String, ::Channel(Nil)).new
        @retain_store = RetainStore.new(File.join(@vhost.data_dir, "mqtt_retained_store"), @vhost.replicator, persister: @vhost.persister)
        @exchange = @vhost.mqtt_exchange
      end

      def permission_service : PermissionService
        @vhost.mqtt_permission_service
      end

      # A reconnecting client_id displaces the existing connection in
      # `add_client`, so the connection count doesn't grow
      def connection_limit_reached?(client_id : String) : Bool
        return false if @clients.lock(&.has_key?(client_id))
        @vhost.connection_limit_reached?
      end

      # Serialize only connects and disconnects for the same client id. Never
      # hold the registry lock while waiting for a socket or the old reader.
      private def change_client(id, &)
        done = ::Channel(Nil).new
        previous = @clients.lock do
          old = @changes[id]?
          @changes[id] = done
          old
        end
        begin
          previous.try &.receive?
          yield
        ensure
          @clients.lock { @changes.delete(id) if @changes[id]?.same?(done) }
          done.close
        end
      end

      def add_client(io, connection_info, user, packet) : Client
        add_client(io, connection_info, user, packet) { }
      end

      private def add_client(io, connection_info, user, packet, & : Bool ->) : Client
        id = packet.client_id
        change_client(id) do
          if previous = @clients.lock(&.[id]?)
            previous.stop_reader
            remove_client(previous)
          end
          client = MQTT::Client.new(io, connection_info, user, self, id,
            ProtocolVersion.from_value(packet.version), packet.clean_session?, packet.keepalive, packet.will)
          session = sessions[id]?
          if session && (client.clean_session? || session.clean_session?)
            session.delete
            session = nil
          end
          if session.try(&.unavailable?)
            raise Protocol::Error::ServerUnavailable.new("Session cannot be resumed")
          end
          if @vhost.synchronize_definitions { @vhost.queue?("#{SESSION_PREFIX}#{id}") }
            raise Protocol::Error::IdentifierRejected.new("Session name already in use")
          end
          @clients.lock { |clients| clients[id] = client }
          @vhost.add_connection client
          begin
            yield !session.nil? # CONNACK precedes every resumed delivery
            session.try &.client = client
          rescue ex
            remove_client(client)
            raise ex
          end
          client
        end
      end

      def run_client(io, connection_info, user, packet) : Client
        run_client(io, connection_info, user, packet) { }
      end

      def run_client(io, connection_info, user, packet, & : Bool ->) : Client
        client = add_client(io, connection_info, user, packet) { |present| yield present }
        begin
          client.run
        ensure
          change_client(client.client_id) { remove_client(client) }
        end
        client
      end

      private def remove_client(client)
        removed = @clients.lock do |clients|
          clients.delete(client.client_id) if clients[client.client_id]?.same?(client)
        end
        return unless removed
        @vhost.rm_connection(client)
        if session = client.session
          session.detach(client)
          session.delete if session.clean_session?
        end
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
        session = sessions.declare(client)
        unless session
          Log.warn { "Rejecting subscribe from client_id=#{client.client_id}, queue limit in vhost '#{@vhost.name}' (#{@vhost.max_queues}) is reached" }
          return topics.map { Protocol::SubAck::ReturnCode::Failure }
        end
        topics.map { |tf| grant(session, tf) }
      end

      def grant(session : Session, tf) : Protocol::SubAck::ReturnCode
        qos = tf.qos
        return Protocol::SubAck::ReturnCode::Failure if tf.topic.bytesize > MAX_TOPIC_BYTESIZE
        return Protocol::SubAck::ReturnCode::Failure unless session.subscribe(tf.topic, qos)
        ts = RoughTime.unix_ms
        @retain_store.each(tf.topic) do |topic, body_io, body_bytesize|
          props = AMQP::Properties.new(headers: RETAIN_HEADERS, delivery_mode: qos)
          msg = Message.new(ts, EXCHANGE, topic, props, body_bytesize, body_io)
          msg.needs_sync = qos == 2
          session.publish(msg)
        end
        Protocol::SubAck::ReturnCode.from_int(qos)
      end

      def unsubscribe(client_id, topics)
        session = sessions[client_id]? || return
        topics.each do |tf|
          session.unsubscribe(tf)
        end
      end

      def close
        @retain_store.close
      end
    end
  end
end
