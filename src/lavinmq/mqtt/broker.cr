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

      # Stop the previous reader outside both locks. If a third connection
      # got here first, it too must finish any publish or declaration before
      # we look up the session. A pending CONNACK has no reader to wait for.
      private def register(io, connection_info, user, packet) : Tuple(Client, Session?)
        id = packet.client_id
        client = MQTT::Client.new(io, connection_info, user, self, id,
          ProtocolVersion.from_value(packet.version), packet.clean_session?, packet.keepalive, packet.will)
        loop do
          previous = @clients.lock(&.[id]?)
          previous.try &.stop_reader
          change_client(id) do
            current = @clients.lock(&.[id]?)
            next if current && !current.same?(previous)
            remove_client(current) if current
            session = @vhost.session_for_connect("#{SESSION_PREFIX}#{id}")
            if session && (client.clean_session? || session.clean_session?)
              session.delete
              session = nil
            end
            if session.try(&.unavailable?)
              raise Protocol::Error::ServerUnavailable.new("Session for client #{id} cannot be resumed")
            end
            if @vhost.synchronize_definitions { @vhost.queue?("#{SESSION_PREFIX}#{id}") }
              raise Protocol::Error::IdentifierRejected.new("Session name already in use")
            end
            @clients.lock { |clients| clients[id] = client }
            @vhost.add_connection client
            return {client, session}
          end
        end
      end

      def add_client(io, connection_info, user, packet) : Client
        register(io, connection_info, user, packet).first
      end

      private def activate(client, session) : Bool
        id = client.client_id
        change_client(id) do
          next false unless @clients.lock(&.[id]?).same?(client)
          @vhost.synchronize_definitions do
            next false unless @vhost.session?("#{SESSION_PREFIX}#{id}").same?(session)
            next false if session.try(&.unavailable?)
            client.start_reader { session.try &.client = client }
          end
        end
      end

      def run_client(io, connection_info, user, packet) : Client
        run_client(io, connection_info, user, packet) { }
      end

      def run_client(io, connection_info, user, packet, & : Bool ->) : Client
        client, session = register(io, connection_info, user, packet)
        begin
          client.write_connack { yield !session.nil? }
          active = activate(client, session)
          client.run if active
        ensure
          client.force_close unless active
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
        @exchange.publish(packet, ctx, @retain_store)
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
        ts = RoughTime.unix_ms
        granted = @retain_store.subscribe(session, tf) do |topic, body_io, body_bytesize, published|
          delivery_qos = Math.min(qos, published)
          props = AMQP::Properties.new(headers: RETAIN_HEADERS, delivery_mode: delivery_qos)
          msg = Message.new(ts, EXCHANGE, topic, props, body_bytesize, body_io)
          msg.needs_sync = delivery_qos == 2
          session.publish(msg)
        end
        granted ? Protocol::SubAck::ReturnCode.from_int(qos) : Protocol::SubAck::ReturnCode::Failure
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
