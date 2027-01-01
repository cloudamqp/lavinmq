require "./client"
require "./consts"
require "./exchange"
require "./protocol"
require "./session"
require "./sessions"
require "./retain_store"
require "../vhost"
require "sync/exclusive"
require "sync/rw_lock"

module LavinMQ
  module MQTT
    class TopicTooLong < ::MQTT::Protocol::Error::PacketDecode; end

    class Broker
      getter vhost
      private getter sessions

      def initialize(@vhost : VHost)
        @sessions = Sessions.new(@vhost)
        # Release the registry lock before closing a client or detaching its session.
        @clients = Sync::Exclusive(Hash(String, Client)).new(Hash(String, Client).new, :unchecked)
        @client_locks = Sync::Exclusive(Hash(String, ClientLock)).new(Hash(String, ClientLock).new, :unchecked)
        @retain_store = RetainStore.new(File.join(@vhost.data_dir, "mqtt_retained_store"), @vhost.replicator, persister: @vhost.persister)
        @retain_lock = Sync::RWLock.new
        @exchange = @vhost.mqtt_exchange
      end

      def permission_service : PermissionService
        @vhost.mqtt_permission_service
      end

      def connection_limit_reached?(client_id : String) : Bool
        return false if @clients.lock(&.has_key?(client_id))
        @vhost.connection_limit_reached?
      end

      # Another CONNECT can take over while the broker sends CONNACK.
      def run_client(io, connection_info, user, packet, & : Bool ->) : Client
        client, session_present = add_client(io, connection_info, user, packet)
        begin
          yield session_present
          # Client#run also refuses to start once a takeover has closed the client.
          if client.closed? || client.session.closed?
            client.log.info { "Taken over or session closed before attaching, closing" }
            client.force_close
            return client
          end
          client.run
        ensure
          remove_client(client)
        end
        client
      end

      private def add_client(io, connection_info, user, packet) : {Client, Bool}
        with_client_lock(packet.client_id) { add_client_locked(io, connection_info, user, packet) }
      end

      private def add_client_locked(io, connection_info, user, packet) : {Client, Bool}
        client_id = packet.client_id
        if prev_client = @clients.lock(&.[client_id]?)
          prev_client.close(
            "New client #{connection_info.remote_address} " \
            "(username=#{packet.username}) connected as #{client_id}", :session_taken_over)
          remove_client_locked(prev_client)
        end
        # MQTT 3.1.1 sets both with its one clean session flag
        clean_start = packet.clean_session?
        expiry_interval = packet.clean_session? ? EXPIRES_ON_DISCONNECT : NEVER_EXPIRES
        existing = sessions[client_id]?
        if existing && (clean_start || existing.expires_on_disconnect?)
          existing.delete
          existing = nil
        end
        if existing && existing.closed?
          raise Protocol::Error::ServerUnavailable.new("session \"#{existing.name}\" in vhost \"#{@vhost.name}\" is closed")
        end
        if sessions.name_taken?(client_id)
          raise Protocol::Error::IdentifierRejected.new(
            "queue \"#{SESSION_PREFIX}#{client_id}\" in vhost \"#{@vhost.name}\" is not an MQTT session")
        end
        session = existing || sessions.build(client_id, expiry_interval)
        client = MQTT::Client.new(io,
          connection_info,
          user,
          self,
          session,
          client_id,
          ProtocolVersion.from_value(packet.version),
          packet.keepalive,
          packet.will)
        @clients.lock { |clients| clients[client_id] = client }
        @vhost.add_connection client
        {client, !existing.nil?}
      end

      # Count waiters too so they all get the same mutex.
      private record ClientLock, mutex : Mutex, users : Int32

      # Never take a client lock under the definitions lock.
      private def with_client_lock(client_id : String, &)
        lock = @client_locks.lock do |locks|
          existing = locks[client_id]?
          locks[client_id] = existing ? existing.copy_with(users: existing.users + 1) : ClientLock.new(Mutex.new, 1)
        end
        begin
          lock.mutex.synchronize { yield }
        ensure
          @client_locks.lock do |locks|
            # New waiters may have incremented users.
            current = locks[client_id]
            if current.users > 1
              locks[client_id] = current.copy_with(users: current.users - 1)
            else
              locks.delete(client_id)
            end
          end
        end
      end

      private def remove_client(client) : Nil
        with_client_lock(client.client_id) { remove_client_locked(client) }
      end

      # A displaced client must never detach its successor.
      private def remove_client_locked(client) : Nil
        client_id = client.client_id
        removed = @clients.lock do |clients|
          clients.delete(client_id) if clients[client_id]? == client
        end
        if removed
          session = client.session
          if session.client.nil? || (session.client == client)
            session.client = nil
            session.delete if session.expires_on_disconnect? || !session.registered?
          end
        end
      ensure
        @vhost.rm_connection(client)
      end

      # Returns false, without storing or routing the packet, during a disk alarm
      def publish(packet : Protocol::Publish, ctx : PublishContext) : Bool
        if packet.topic.bytesize > MAX_TOPIC_BYTESIZE
          raise TopicTooLong.new("topic is #{packet.topic.bytesize} bytes, max #{MAX_TOPIC_BYTESIZE}")
        end
        return false unless @vhost.flow?
        # Share the lock with retained replay to avoid duplicate live delivery.
        if packet.retain?
          @retain_lock.write do
            @retain_store.retain(packet)
            @exchange.snapshot(packet.topic, ctx)
          end
        else
          @exchange.snapshot(packet.topic, ctx)
        end
        @exchange.deliver_to_matches(packet, ctx)
        true
      ensure
        ctx.reset
      end

      def subscribe(client, topics) : Array(Protocol::SubAck::ReturnCode)
        session = client.session
        begin
          register_session(session)
        rescue ex : MQTT::Error
          client.log.warn { "Rejecting SUBSCRIBE, its session cannot become a queue: #{ex.message}" }
          return topics.map { Protocol::SubAck::ReturnCode::Failure }
        end
        topics.map { |tf| grant(session, tf) }
      end

      def register_session(session : Session) : Nil
        return if session.registered?
        if Config.instance.mqtt_permission_check_enabled?
          user = session.client.try(&.user)
          unless user && user.can_write?(@vhost.name, session.name)
            raise Sessions::NotPermitted.new("no write permission on queue \"#{session.name}\"")
          end
        end
        sessions.register(session)
      end

      def grant(session : Session, tf) : Protocol::SubAck::ReturnCode
        options = SubscriptionOptions.new(tf.qos)
        return Protocol::SubAck::ReturnCode::Failure if tf.topic.bytesize > MAX_TOPIC_BYTESIZE
        locked = false
        begin
          # Acquire the shared retain lock only after definitions are persisted,
          # right before the subscription enters the tree, then release the
          # definitions lock before replaying retained messages.
          ok = session.subscribe(tf.topic, options) do
            @retain_lock.lock_read
            locked = true
          end
          return Protocol::SubAck::ReturnCode::Failure unless ok
          replay_retained(session, tf.topic, options)
        ensure
          @retain_lock.unlock_read if locked
        end
        Protocol::SubAck::ReturnCode.from_int(options.qos)
      end

      private def replay_retained(session : Session, filter : String, options : SubscriptionOptions) : Nil
        ts = RoughTime.unix_ms
        @retain_store.each(filter) do |topic, body_io, body_bytesize, published_qos|
          delivery_qos = Math.min(options.qos, published_qos) # [MQTT-3.8.4-6]
          props = AMQP::Properties.new(headers: RETAIN_HEADERS, delivery_mode: delivery_qos)
          msg = Message.new(ts, EXCHANGE, topic, props, body_bytesize, body_io)
          msg.needs_sync = delivery_qos > 0
          session.publish(msg)
        end
      end

      def unsubscribe(client, topics)
        session = client.session
        topics.each do |tf|
          session.unsubscribe(tf)
        end
      end

      def close
        @retain_lock.write { @retain_store.close }
      end
    end
  end
end
