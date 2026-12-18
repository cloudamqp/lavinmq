require "./client"
require "./consts"
require "./exchange"
require "./protocol"
require "./session"
require "./sessions"
require "./retain_store"
require "../vhost"
require "sync/exclusive"

module LavinMQ
  module MQTT
    # Raised for a topic that cannot become an AMQP routing key, so the
    # packet can never be processed, which the client read loop and the
    # connection factory handle like a packet that can't be decoded
    class TopicTooLong < ::MQTT::Protocol::Error::PacketDecode; end

    class Broker
      getter vhost
      private getter sessions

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
      #
      # Connection lifecycle rules, which the takeover [MQTT-3.1.4-2] relies on:
      # 1. Registering, taking over and removing a client, and creating or
      #    deleting its session for it, happen under its client_id's lock.
      # 2. A registered client always reaches `run_client`'s `ensure`.
      # 3. `Client#close` waits for the read fiber once `Client#run` began, also
      #    when the client is already closing.
      # 4. A client lock is never taken while holding the definitions lock.
      # 5. Only the registered client detaches its session.
      # 6. Making a session a queue takes the definitions lock, never a client
      #    lock. A takeover then finds it a queue: `Client#close` waits for the
      #    read fiber that registers it.
      def initialize(@vhost : VHost)
        @sessions = Sessions.new(@vhost)
        # Different client ids can connect in parallel. Hold the registry
        # lock only for hash operations, never while closing or detaching.
        @clients = Sync::Exclusive(Hash(String, Client)).new(Hash(String, Client).new, :unchecked)
        @client_locks = Sync::Exclusive(Hash(String, ClientLock)).new(Hash(String, ClientLock).new, :unchecked)
        store = RetainStore.new(File.join(@vhost.data_dir, "mqtt_retained_store"), @vhost.replicator, persister: @vhost.persister)
        @retain_store = Sync::Exclusive(RetainStore).new(store)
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

      # Yields `session_present` for the caller to send CONNACK. The client is
      # registered before that, so a later CONNECT takes it over even
      # mid-CONNACK; it attaches to its session only in `Client#run`.
      def run_client(io, connection_info, user, packet, & : Bool ->) : Client
        client, session_present = add_client(io, connection_info, user, packet)
        begin
          yield session_present
          # No yield between this check and `Client#run` setting `@started`.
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

      # Every connection gets a session, which holds its inbound QoS 2 state.
      # Persistent sessions are present even before the first subscription
      # or QoS 2 publish makes them a queue. [MQTT-3.2.2-2]
      # Raises before anything is sent, so the CONNECT can still be refused.
      private def add_client(io, connection_info, user, packet) : {Client, Bool}
        with_client_lock(packet.client_id) { add_client_locked(io, connection_info, user, packet) }
      end

      private def add_client_locked(io, connection_info, user, packet) : {Client, Bool}
        client_id = packet.client_id
        if prev_client = @clients.lock(&.[client_id]?)
          prev_client.close(
            "New client #{connection_info.remote_address} " \
            "(username=#{packet.username}) connected as #{client_id}")
          remove_client_locked(prev_client)
        end
        existing = sessions[client_id]?
        # A clean session starts with no state at all [MQTT-3.1.2-6], and a
        # clean session's state lasts only as long as its connection.
        if existing && (packet.clean_session? || existing.clean_session?)
          existing.delete
          existing = nil
        end
        # A session that failed to load, or closed on a store error, has no
        # state to resume. A clean CONNECT replaces it above.
        if existing && existing.closed?
          raise Protocol::Error::ServerUnavailable.new("session \"#{existing.name}\" in vhost \"#{@vhost.name}\" is closed")
        end
        if sessions.name_taken?(client_id)
          # Retrying cannot help until an operator removes that queue.
          raise Protocol::Error::IdentifierRejected.new(
            "queue \"#{SESSION_PREFIX}#{client_id}\" in vhost \"#{@vhost.name}\" is not an MQTT session")
        end
        session = existing || sessions.build(client_id, packet.clean_session?)
        present = !existing.nil? || @vhost.connect_empty_session(session.name, packet.clean_session?)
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
        {client, present}
      end

      # One entry per client_id being connected or removed, so the map is empty
      # in between. `users` counts the holder and its waiters, a
      # record so the entry costs no allocation besides the `Mutex`. A `Hash`
      # never shrinks, so the map keeps the capacity of its largest burst.
      private record ClientLock, mutex : Mutex, users : Int32

      # The map is only held to look up and count, never while waiting for
      # a client's lock
      private def with_client_lock(client_id : String, &)
        lock = @client_locks.lock do |locks|
          existing = locks[client_id]?
          locks[client_id] = existing ? existing.copy_with(users: existing.users + 1) : ClientLock.new(Mutex.new, 1)
        end
        begin
          lock.mutex.synchronize { yield }
        ensure
          @client_locks.lock do |locks|
            # Re-read: waiters that arrived meanwhile have raised the count.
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

      # Only the registered client detaches the session. A taken-over one was
      # removed by the takeover, and removing it again could detach its
      # successor: `Session#client=` can park before it assigns.
      private def remove_client_locked(client) : Nil
        client_id = client.client_id
        removed = @clients.lock do |clients|
          clients.delete(client_id) if clients[client_id]? == client
        end
        if removed
          session = client.session
          if session.client.nil? || (session.client == client)
            session.client = nil
            # One that is not a queue holds no state, and nothing else has it
            session.delete if session.clean_session? || !session.registered?
          end
        end
      ensure
        # Also when detaching raises, e.g. on a store closed meanwhile
        @vhost.rm_connection(client)
      end

      # Returns false, without storing or routing the packet, during a disk alarm
      def publish(packet : Protocol::Publish, ctx : PublishContext) : Bool
        if packet.topic.bytesize > MAX_TOPIC_BYTESIZE
          raise TopicTooLong.new("topic is #{packet.topic.bytesize} bytes, max #{MAX_TOPIC_BYTESIZE}")
        end
        return false unless @vhost.flow?
        if packet.retain?
          publish_retained(packet, ctx)
        else
          @exchange.publish(packet, ctx)
        end
        true
      end

      # A new subscriber gets the update either live or during replay.
      # Take the snapshot under the same lock as binding and replay, then
      # release it before delivering to potentially slow subscribers.
      private def publish_retained(packet, ctx) : Nil
        matches = ctx.retained_matches
        begin
          @retain_store.lock do |store|
            store.retain(packet)
            @exchange.snapshot(packet.topic, matches)
          end
          @exchange.publish(packet, ctx, matches)
        ensure
          matches.clear
        end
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

      # Makes the session a queue, at its first SUBSCRIBE or a durable
      # session's first QoS 2 PUBLISH. Raises a `Sessions` error if it can't.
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
        # `Subscribe.from_io` has already rejected anything above 2.
        qos = tf.qos
        return Protocol::SubAck::ReturnCode::Failure if tf.topic.bytesize > MAX_TOPIC_BYTESIZE
        @retain_store.lock do |store|
          return Protocol::SubAck::ReturnCode::Failure unless session.subscribe(tf.topic, qos)
          ts = RoughTime.unix_ms
          store.each(tf.topic) do |topic, body_io, body_bytesize, published_qos|
            delivery_qos = Math.min(qos, published_qos) # [MQTT-3.8.4-6]
            props = AMQP::Properties.new(headers: RETAIN_HEADERS, delivery_mode: delivery_qos)
            msg = Message.new(ts, EXCHANGE, topic, props, body_bytesize, body_io)
            msg.needs_sync = delivery_qos > 0
            session.publish(msg)
          end
        end
        Protocol::SubAck::ReturnCode.from_int(qos)
      end

      def unsubscribe(client, topics)
        session = client.session
        topics.each do |tf|
          session.unsubscribe(tf)
        end
      end

      def close
        @retain_store.lock(&.close)
      end
    end
  end
end
