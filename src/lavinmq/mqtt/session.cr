require "digest/sha1"
require "./protocol"
require "../mqtt"
require "../amqp/queue/queue"
require "../error"
require "../sortable_json"
require "./client"
require "../policy"
require "../queue_stats"
require "../vhost"
require "./consts"
require "./permission_service"
require "./session_message_store"
require "./subscriber"
require "./packet_id_log"
require "./outbound_packet_ids"
require "../persister"

module LavinMQ
  module MQTT
    class Session
      class ClosedError < MQTT::Error; end

      # A known packet id acknowledged with the wrong packet type. The client
      # must be disconnected [MQTT-4.8.0-1]; an unknown id is not this, because
      # QoS 1 ids, and a clean session's, do not survive a restart.
      class ProtocolViolation < MQTT::Error; end

      # 3.1.1 has no way to refuse one publish, so going over the cap closes
      # the connection; the client re-sends its PUBRELs on reconnect.
      class AwaitingPubrelLimitReached < MQTT::Error; end

      include SortableJSON
      include PolicyTarget
      include AMQP::QueueStats
      include MQTT::Subscriber
      include Persister::ConfirmTarget
      Log = ::LavinMQ::Log.for "mqtt.session"

      ARGUMENTS      = AMQP::Table.new({"x-queue-type" => "mqtt"})
      EFFECTIVE_ARGS = {"x-queue-type"}

      getter name : String
      getter vhost : VHost
      getter? internal = false
      getter? auto_delete

      @max_length : Int64? = nil
      @max_length_bytes : Int64? = nil
      # Guards the message store and every packet id: `@packet_ids`,
      # `@awaiting_pubrel` and `@unrecorded_publish_received`. A transition of
      # an id and the store operation that goes with it happen in one hold, so
      # no other fiber or thread sees one without the other. Never held across
      # a socket write or a wait for the persister.
      @msg_store_lock = Mutex.new(:reentrant)
      # Created by the first subscription, see #msg_store
      @msg_store : SessionMessageStore? = nil
      @data_dir : String
      @metadata : ::Log::Metadata
      @closed = Atomic(Bool).new(false)
      @deleted = Atomic(Bool).new(false)
      # Closed once a delete has removed the session from the vhost
      @deletion_done = ::Channel(Nil).new
      @client : MQTT::Client? = nil
      @client_lock = Mutex.new
      @permission_service : PermissionService
      # Derived from the queue name, so a restored session with no client
      # attached still knows its client id.
      @client_id : String
      # Carries the user of the last attached client. The username is kept in
      # the .metadata file so a restored session keeps its member rules until a
      # client reconnects.
      @permission_context : PermissionService::Context
      @metadata_file : String
      # Written while an operator has paused the session, and kept over a
      # restart of the broker, like a queue's
      @paused_file : String
      @replicator : Clustering::Replicator?
      @has_client = BoolChannel.new(false)
      # True while the deliveries are paused: by an operator, see #pause!, or by
      # a store error, see #pause_on_store_error. Set under @state_lock.
      @paused = BoolChannel.new(false)
      # Guards @paused and the paused file. Taken last: a store error pauses
      # the session under @msg_store_lock. Not @msg_store_lock itself, which
      # every publish to the session takes, as the paused file is written
      # and replicated under it.
      @state_lock = Mutex.new
      # A store error is logged at ERROR once: a failure for good, a temporary
      # error until #resume! tries the store again
      @failure_logged = false
      @store_error_logged = false
      # Counts the store errors that paused the session, see #resume!
      @store_errors = Atomic(UInt32).new(0)
      @has_capacity = BoolChannel.new(true)
      # This session's topic filters and their QoS, kept by the MQTT exchange
      # as it binds and unbinds them, so finding a session's subscriptions
      # doesn't walk every subscription in the vhost
      @subscriptions = Hash(String, UInt8).new
      # The packet ids handed to the subscriber [MQTT-4.3.2-1] [MQTT-4.3.3-1]
      @packet_ids = OutboundPacketIds.new
      # Packet ids of QoS 2 PUBLISHes answered with PUBREC and not yet released.
      # Holding the id is the whole of the guarantee: a re-sent PUBLISH carrying
      # one is answered again and not routed twice [MQTT-4.3.3-2]. Not derived
      # from the log's set: a clean session has no log.
      @awaiting_pubrel = Set(UInt16).new
      # Durable sessions only: a clean session's state ends with its
      # connection [MQTT-3.1.2-6].
      @packet_id_log : PacketIdLog?
      # Durable sessions only: holds a QoS 2 PUBLISH until its packet id is
      # durable, since a subscriber holding an id we forgot dedupes the next
      # message we send under it [MQTT-4.3.3-2]. Only the deliver_loop waits.
      @durable_mailbox : ::Channel(UInt64)?
      @durable_seq = 0u64
      # Reused by `get_packet`, so a batch allocates nothing once grown. Each
      # message with its packet id, nil for QoS 0, and whether it is the one
      # the client already knows.
      @batch = Array({Envelope, UInt16?, Bool}).new
      # Routed inbound ids whose PUBLISH_RECEIVED record waits for a drain, by
      # routing generation: a barrier left by an older connection must not
      # record an id the client released and reused since.
      @unrecorded_publish_received = Hash(UInt16, UInt32).new
      @routing_generation = 0u32
      # Set once a wait fails while open: only a shutdown stops the persister
      @persister_stopped = false
      @deliver_loop_started = false
      @packet_ids_exhausted = false
      # The username in the .metadata file, see #persist_username
      @metadata_username : String? = nil

      def to_s(io : IO) : Nil
        io << @name
      end

      def inspect(io : IO) : Nil
        io << "#<" << self.class << ": @name="
        @name.inspect(io)
        io << ", @vhost="
        @vhost.name.inspect(io)
        io << ", @state=" << state.to_s << ">"
      end

      # Whether the session is a queue: in the definitions, counted towards
      # max-queues and visible in the API. A connection's session becomes one
      # only once it needs one, see `Sessions#register`.
      getter? registered : Bool

      protected def initialize(@vhost : VHost,
                               @name : String,
                               @auto_delete = false,
                               arguments : ::AMQ::Protocol::Table = AMQP::Table.new,
                               @registered = true)
        @client_id = @name.lchop(SESSION_PREFIX)
        @permission_service = @vhost.mqtt_permission_service

        @metadata = ::Log::Metadata.new(nil, {queue: @name, vhost: @vhost.name})
        @log = Logger.new(Log, @metadata)
        @data_dir = File.join(
          durable? ? @vhost.data_dir : File.join(@vhost.data_dir, "transient"),
          Digest::SHA1.hexdigest(@name)
        )
        @replicator = durable? ? @vhost.@replicator : nil
        @durable_mailbox = durable? ? ::Channel(UInt64).new(1) : nil
        @metadata_file = File.join(@data_dir, ".metadata")
        @paused_file = File.join(@data_dir, "paused")
        @permission_context = PermissionService::Context.new(nil, @client_id)
        if @registered
          load_from_disk
        elsif durable?
          # Held ids are recorded from the first QoS 2 PUBLISH, which first
          # makes the session a queue
          @packet_id_log = PacketIdLog.new(File.join(@data_dir, "packet_ids.log"), @replicator, @vhost.persister, read_file: false)
        end
      end

      # Only a queue has state on disk. Until a session is one, a directory
      # under its name can belong to a same-named queue still being deleted,
      # so `#registered!` loads it, once that delete has finished.
      private def load_from_disk : Nil
        if File.exists?(@paused_file)
          @paused.set(true)
          @replicator.try &.register_file(@paused_file)
        end
        if File.exists?(@metadata_file)
          @replicator.try &.register_file(@metadata_file)
          username = @metadata_username = read_metadata_file
          # An attached client's own username takes precedence
          @permission_context = PermissionService::Context.new(username, @client_id) if @permission_context.username.nil?
        end
        load_state
      end

      # Like a queue whose store fails to load, the session is closed rather
      # than raising, so the rest of the vhost still loads. A persistent
      # CONNECT to it is refused, see `Broker#add_client_locked`.
      private def load_state : Nil
        # The store first, as it registers its files with the replicator
        @msg_store = open_msg_store if segments_on_disk?
        if durable?
          log = @packet_id_log ||= PacketIdLog.new(File.join(@data_dir, "packet_ids.log"), @replicator, @vhost.persister)
          @awaiting_pubrel.concat(log.awaiting_pubrel)
        end
        restore_publish_sent
        ensure_deliver_loop unless message_count.zero?
      rescue ex
        @log.error(exception: ex) { "Failed to load session, closing it" }
        close_unloaded
      end

      # Files it could not load are registered by path, or a follower's full
      # sync would delete them
      private def close_unloaded : Nil
        if (replicator = @replicator) && Dir.exists?(@data_dir)
          Dir.each_child(@data_dir) do |name|
            # Left by a crash mid-write; never read, so not replicated
            next if name.ends_with?(".tmp")
            path = File.join(@data_dir, name)
            replicator.register_file(path) if File.file?(path)
          end
        end
        close
      end

      # Created by the first subscription, see #subscription_bound, as only a
      # subscription routes messages to a session. Raises rather than creating
      # it, to keep the creation out of the publish path.
      private def msg_store : SessionMessageStore
        @msg_store || raise "Session #{@name} has no message store"
      end

      # A session without a store has nothing that can fail to load
      private def store_failed? : Bool
        @msg_store.try(&.failed?) || false
      end

      private def open_msg_store : SessionMessageStore
        raise MessageStore::ClosedError.new if closed?
        created = durable? && !Dir.exists?(@data_dir)
        Dir.mkdir_p(@data_dir)
        # Like a queue's, the directory's entry is fsynced with the next
        # confirm, see Queue#make_data_dir. A clean session's directory is
        # wiped at boot, so it needs none.
        @vhost.persister.mark_dirty(@vhost.data_dir) if created
        store = SessionMessageStore.new(@data_dir, @replicator, durable?, metadata: @metadata, persister: @vhost.persister)
        if store.failed?
          @log.error { "Failed, message data can't be loaded. #{unreadable_advice}" }
          @failure_logged = true
          @paused.set(true)
        end
        store
      end

      # The store's first segment is created with it, so a session that ever
      # had a store has one
      private def segments_on_disk? : Bool
        # Checked first: a new session has no directory, and raising for it
        # would cost every CONNECT an exception
        return false unless Dir.exists?(@data_dir)
        Dir.children(@data_dir).any?(&.starts_with?("msgs."))
      rescue File::NotFoundError
        false
      end

      # Started by the first message, as a fiber's stack costs mappings too.
      # Only messages need it: requeues come from deliveries it made.
      private def ensure_deliver_loop : Nil
        return if @deliver_loop_started
        @deliver_loop_started = true
        spawn deliver_loop, name: "Session#deliver_loop"
      end

      def closed?
        @closed.get(:acquire)
      end

      # Booked like a requeued message, so the re-send keeps its id
      # [MQTT-4.4.0-1]. A message gone from the store was deleted at PUBREC (or
      # dropped), so only the PUBREL is owed.
      private def restore_publish_sent : Nil
        log = @packet_id_log || return
        @msg_store_lock.synchronize do
          log.publish_sent.each do |id, sp|
            live = (store = @msg_store) && store.includes?(sp)
            @packet_ids.restore(id, live ? sp : nil)
          end
          refresh_capacity
        end
      end

      def consumer_count : UInt32
        @client.nil? ? 0u32 : 1u32
      end

      def message_count : UInt32
        @msg_store.try(&.size.to_u32) || 0u32
      end

      def exclusive? : Bool
        false
      end

      def arguments : AMQP::Table
        ARGUMENTS
      end

      def close : Bool
        return false if @closed.swap(true)
        # Its QoS 2 ids are no longer recorded, so an attached client would get
        # PUBRECs that do not survive a restart. A reconnect is refused.
        @client.try &.force_close
        @has_capacity.close
        @has_client.close
        @paused.close
        @msg_store_lock.synchronize do
          @msg_store.try &.close
        end
        @durable_mailbox.try &.close
        record_publish_received_on_close unless deleting?
        @packet_id_log.try &.close
        true
      end

      # At shutdown the persister closes before the sessions, so the drain
      # these wait for may never come. Write order is enough for a restart
      # and a failover; only power loss can still drop one. Connections close
      # before sessions, so no PUBREL is handled while these are written.
      private def record_publish_received_on_close : Nil
        log = @packet_id_log || return
        @msg_store_lock.synchronize do
          @unrecorded_publish_received.each_key { |id| log.publish_received(id) }
          @unrecorded_publish_received.clear
        end
      rescue ex : PacketIdLog::Error
        @log.error(exception: ex) { "Failed to record held QoS 2 packet ids" }
      end

      def delete : Bool
        return false if @deleted.swap(true)
        begin
          # Every connection has a session, so one left without it has nowhere to
          # hold its state. Only the socket is closed: this can run under the
          # definitions lock, which the read fiber may be waiting on, and leaving
          # `@closed` unset keeps a takeover waiting for that fiber to exit.
          if client = @client
            @log.info { "Session deleted, disconnecting client '#{client.name}'" }
            client.force_close
          end
          close
          # An attach parked on the store lock that `close` waited for has set
          # its client by now
          if (late = @client) && !late.same?(client)
            @log.info { "Session deleted, disconnecting client '#{late.name}'" }
            late.force_close
          end
          # One that never became a queue wrote nothing, and its directory can
          # belong to a queue imported under the same name since
          return true unless @registered
          begin
            @msg_store_lock.synchronize do
              @msg_store.try &.delete
            end
            @packet_id_log.try &.delete
            # A session without a store can still have a directory, for its
            # packet_ids.log
            FileUtils.rm_rf(@data_dir)
          rescue ex
            # Left in the definitions, the name could not be registered again
            # until a restart. What is left on disk is removed when it is.
            @log.error(exception: ex) { "Failed to delete session files" }
          end
          # Every file registered under it, also those `close_unloaded`
          # registered: a stale packet_ids.log left on a follower would be
          # loaded by a new session with this name after a failover. Under the
          # lock, so a concurrent #pause! can't replicate the paused file after
          # this delete.
          @state_lock.synchronize { @replicator.try &.delete_dir(@data_dir) }
          @vhost.delete_queue(@name)
        ensure
          @deletion_done.close
        end
        true
      end

      def deleting? : Bool
        @deleted.get
      end

      # Returns once a delete in progress has removed the session from the vhost
      def wait_for_deletion : Nil
        @deletion_done.receive?
      end

      def clean_session?
        @auto_delete
      end

      # Called once `DefinitionsStore#register_session` has released the
      # definitions lock, which a delete of a same-named queue holds until its
      # directory is gone. Nothing yields in between.
      protected def registered! : Nil
        @registered = true
        load_from_disk
      end

      private def deliver_loop
        delivered_bytes = 0_i32
        loop do
          break if closed?
          # Above every `next`: `loop` is inlined, so a raise from a guard below
          # would leave the rescue holding the previous iteration's connection.
          client = @client
          if msg_store.empty?
            client.try &.flush
            next msg_store.empty.when_false.receive?
          end
          next @has_client.when_true.receive? if client.nil?
          unless @has_capacity.value
            client.flush
            next @has_capacity.when_true.receive?
          end
          if @paused.value
            client.flush
            next @paused.when_false.receive?
          end
          get_packet do |pub_packet, bytesize|
            client.send(pub_packet, flush: false)
            # Per message, also within a QoS 2 batch
            if (delivered_bytes &+= bytesize) > Config.instance.yield_each_delivered_bytes
              delivered_bytes = 0
              client.flush
              Fiber.yield
            end
          end
          # Nothing is confirmed again, so every QoS 2 delivery would park
          break if @persister_stopped
        rescue ex : MessageStore::Error
          # The client stays connected: it would only reconnect to the same store
          pause_on_store_error(ex)
        rescue ex : PacketIdLog::Error
          # As for the store: a reconnect fails the same way
          pause_on_store_error(ex)
        rescue ex
          @log.error(exception: ex) { "Failed to deliver message in deliver_loop" }
          if client
            client.close("Server force closed client")
            detach(client)
          end
        end
      end

      # Nothing more is delivered when the message store fails. Publishes are
      # still stored, unless the store has data it can't read, see #publish.
      # #resume! tries again, unless the store has data it can't read: then the
      # session has to be deleted. Like a queue's, this pause isn't kept over a
      # restart of the broker.
      private def pause_on_store_error(ex : MessageStore::Error | PacketIdLog::Error) : Nil
        @store_errors.add(1, :release)
        failed = store_failed?
        log_error = @state_lock.synchronize do
          next false if closed?
          @paused.set(true)
          if failed
            next false if @failure_logged
            @failure_logged = true
          else
            next false if @store_error_logged
            @store_error_logged = true
          end
          true
        end
        if log_error
          @log.error(exception: ex) do
            if failed
              "Failed, message data can't be read. #{unreadable_advice}"
            else
              "Paused due to a temporary message store error, resume the session to try again"
            end
          end
        else
          @log.debug(exception: ex) { "Message store error while paused" }
        end
      end

      # `@has_capacity` mirrors "the in-flight window has room". Recomputed
      # rather than written as a literal, since a stale `false` parks the
      # deliver_loop with no ack left to reopen the gate. `swap` rather than
      # `set` because this runs per delivery and per ack, and `set` takes both
      # channel locks even when the value is unchanged. Under the lock.
      private def refresh_capacity : Nil
        @has_capacity.swap(@packet_ids.in_window < Config.instance.max_inflight_messages)
      end

      def client : MQTT::Client?
        @client
      end

      # A takeover's `Client#close` joins the old read fiber before the new
      # `Client#run` reaches this, so no `puback`/`pubrec` of the old client is
      # in flight while the deliveries are requeued.
      def client=(client : MQTT::Client?)
        @client_lock.synchronize { attach(client) }
      end

      # Detaches *client*, unless another connection has replaced it
      def detach(client : MQTT::Client) : Nil
        @client_lock.synchronize do
          attach(nil) if @client.same?(client)
        end
      end

      private def attach(client : MQTT::Client?)
        # A closed store can't be touched, but `delete` still has to know which
        # connection to close.
        return @client = client if closed?
        @last_get_time = RoughTime.instant
        # Ids past PUBREC, which owe a PUBREL rather than a message
        pubrels = Array(UInt16).new
        @msg_store_lock.synchronize do
          # A clean session carries nothing between connections [MQTT-3.1.2-6].
          # A persistent one requeues what it owes, to resend under the ids the
          # client already knows [MQTT-4.4.0-1]. Also when detaching: doing it
          # only for an attached client would drop the obligation on the
          # disconnect it exists to survive.
          if clean_session?
            @packet_ids.clear
          else
            @packet_ids.requeue_all { |sp| msg_store.requeue(sp) }
          end
          @unacked_count.set(0, :release)
          @unacked_bytesize.set(0, :release)
          refresh_capacity
          # Under the lock, so a `pubrec` or a drop sends its PUBREL to the
          # connection whose PUBRELs are collected here, or to the next one
          @client = client
          @packet_ids.each_pubrel { |id| pubrels << id } if client
        end
        if client && !pubrels.empty?
          # Queued, so each leaves once the delete at its PUBREC is durable;
          # `Client#run` attaches after CONNACK. [MQTT-4.4.0-1] does not order
          # them against the replayed PUBLISHes.
          @log.info { "resending #{pubrels.size} PUBREL" }
          pubrels.each { |id| client.queue_ack(Client::PendingAck::PacketType::PubRel, id) }
        end
        @has_client.set(!client.nil?)
        if client && (username = client.user.name) != @permission_context.username
          @permission_context = PermissionService::Context.new(username, @client_id)
        end
        persist_username if client

        @log.debug { "client set to '#{client.try &.name}'" }
      end

      def durable?
        !clean_session?
      end

      # The .metadata file holds the last attached username, so a restored
      # session keeps its member rules. It only exists for a durable session a
      # client has attached to; nothing else has a username to restore.
      # Anything that is not a JSON object with a string username is treated
      # as an unknown user; a bad file must never stop the session from loading.
      private def read_metadata_file : String?
        JSON.parse(File.read(@metadata_file)).as_h?.try(&.["username"]?).try(&.as_s?)
      rescue ex : JSON::ParseException | IO::Error
        @log.warn(exception: ex) { "Could not read #{@metadata_file}, session user unknown until a client connects" }
        nil
      end

      # The username decides which messages a session gets while no client is
      # attached, after a restart too. Only a session with a subscription gets
      # messages, so it is kept from the first one on, which also created the
      # session's store: a publish-only client's session writes no file.
      private def persist_username : Nil
        return unless durable? && @msg_store
        username = @permission_context.username || return
        return if username == @metadata_username
        write_metadata_file(username)
        @metadata_username = username
      end

      # Written to a temporary file and renamed into place, so it's never read
      # half written. A crash before the next confirm can lose it, which leaves
      # the user unknown until a client connects, as with an unreadable file.
      # Only for a durable session: a lost username refuses the offline
      # messages its member rules allow.
      private def write_metadata_file(username : String) : Nil
        tmp = "#{@metadata_file}.tmp"
        begin
          File.write(tmp, {name: @name, client_id: @client_id, username: username}.to_json.to_slice)
          File.rename(tmp, @metadata_file)
        rescue ex
          File.delete?(tmp)
          raise ex
        end
        @replicator.try &.replace_file(@metadata_file)
        @vhost.persister.mark_dirty(@metadata_file)
        @vhost.persister.mark_dirty(File.dirname(@metadata_file))
      end

      # A concurrent API deletion can make the bind fail.
      # TODO: Check session identity under the definitions lock before binding.
      # @subscriptions is only written under the definitions lock, by the MQTT
      # exchange, so the lookup and the bind it decides on happen under it too
      def subscribe(tf, qos) : Bool
        @vhost.synchronize_definitions do
          if current = @subscriptions[tf]?
            next true if current == qos
            unbind(tf, MQTT.qos_arguments(current))
          end
          @vhost.bind_queue(@name, EXCHANGE, tf, MQTT.qos_arguments(qos))
        end
      end

      def unsubscribe(tf)
        @vhost.synchronize_definitions do
          if qos = @subscriptions[tf]?
            unbind(tf, MQTT.qos_arguments(qos))
          end
        end
      end

      # Not for binding or unbinding from the block: the MQTT exchange changes
      # the hash as it does
      def each_subscription(& : String, UInt8 ->) : Nil
        @subscriptions.each { |filter, qos| yield filter, qos }
      end

      # Called for every binding, whether from a SUBSCRIBE, the HTTP API, a
      # definitions import or a restore at startup
      #
      # False if the store cannot be created, e.g. at `vm.max_map_count`, so the
      # bind fails: a SUBSCRIBE gets Failure and a restore skips the binding.
      protected def subscription_bound(filter : String, qos : UInt8) : Bool
        unless closed?
          begin
            # Creating the store here keeps it out of the publish that first
            # routes to it, which a fanout to many new subscribers would pay for
            # each of them. First, so a failure leaves the subscription unrecorded.
            @msg_store_lock.synchronize { @msg_store ||= open_msg_store }
            persist_username
          rescue ex
            @log.error(exception: ex) { "Could not bind '#{filter}'" }
            return false
          end
        end
        @subscriptions[filter] = qos
        true
      end

      protected def subscription_unbound(filter : String) : Nil
        @subscriptions.delete(filter)
      end

      protected def clear_subscriptions : Nil
        @subscriptions.clear
      end

      def deliver(msg : Message, filter : String, ctx : PublishContext) : Bool
        publish(msg)
      end

      # Returns whether the message was accepted, so the exchange only counts
      # deliveries that happened.
      def publish(msg : Message) : Bool
        unless @permission_service.can_read?(@permission_context, msg.routing_key)
          @log.debug { "Message refused: no topic permission rule allows user '#{@permission_context.username}' to read topic '#{msg.routing_key}'" }
          return false
        end
        return true if msg.properties.delivery_mode == 0 && @client.nil?
        return false if deleting? || closed?
        @msg_store_lock.synchronize do
          # Again under the lock: the fiber that held it can close the session
          # before this one runs, and raising here would fail the whole fan-out
          return false if closed?
          # It would be lost with the rest when the session is deleted
          return false if store_failed?
          msg_store.push(msg)
          drop_overflow
          ensure_deliver_loop
        end
        @publish_count.add(1, :relaxed)
        true
      end

      def bindings
        @vhost.queue_bindings(self)
      end

      private def unbind(rk, arguments)
        @vhost.unbind_queue(@name, EXCHANGE, rk, arguments || AMQP::Table.new)
      end

      MAX_QOS2_BATCH = 128

      # Sends the next message, or a batch of durable QoS 2 ones. The batch is
      # taken and booked in one hold of the lock, so a reattach requeues all of
      # it or none. The payload is sent straight from the segment, which a
      # close or delete of the session can unmap while the send is suspended,
      # so each message stays leased until sent.
      private def get_packet(& : Protocol::Publish, UInt32 -> Nil) : Nil
        raise ClosedError.new if closed?
        batch = @batch
        sent = 0
        begin
          @msg_store_lock.synchronize { take_batch(batch) }
          return if batch.empty?
          # A durable session's QoS 2 PUBLISH waits for its packet id record,
          # since a subscriber holding an id we forgot dedupes the next message
          # we send under it [MQTT-4.3.3-2]. One wait for the whole batch.
          waited = recorded?(batch.first[0])
          if waited && !wait_until_durable
            # Nothing is confirmed any more. Back in the store under the ids
            # the log holds, so a restart re-sends them.
            @persister_stopped = true
            rollback(batch, 0)
            return
          end
          batch.each do |(env, id, original)|
            sp = env.segment_position
            # `client=` requeued it while we waited or sent the ones before it;
            # the next connection gets it. A batch of more than one has waited.
            if waited && id && !@msg_store_lock.synchronize { @packet_ids.booked?(id, sp) }
              sent += 1
              next
            end
            yield build_packet(env, id, original), sp.bytesize
            sent += 1
            count_delivery(env, id)
            delete_message(sp) unless id
          end
        rescue ex
          rollback(batch, sent)
          raise ex
        ensure
          batch.each { |(env, _, _)| env.release }
          # A burst's buffer is not kept by an idle session, but is reused
          # while there is more to send
          if batch.size > 16 && @msg_store.try(&.empty?) != false
            @batch = Array({Envelope, UInt16?, Bool}).new
          else
            batch.clear
          end
        end
      end

      # The next message, booked unless it is QoS 0. A durable QoS 2 one is
      # followed by up to `MAX_QOS2_BATCH` more, each recorded in the log.
      # Under the lock.
      private def take_batch(batch) : Nil
        env = msg_store.shift_leased? || return
        qos = delivery_qos(env)
        if qos.zero?
          batch << {env, nil, false}
          return
        end
        sp = env.segment_position
        id, original = book(sp, qos) || begin
          env.release
          requeue_without_packet_id(sp)
          return
        end
        batch << {env, id, original}
        if recorded?(env)
          loop do
            log_packet_id &.publish_sent(id, sp)
            break if batch.size >= MAX_QOS2_BATCH
            # Booked before it is shifted: one requeued for lack of an id would
            # go out marked as a re-send
            next_env = msg_store.first?
            break unless next_env && recorded?(next_env)
            sp = next_env.segment_position
            id, original = book(sp, 2u8) || break
            # `first?` and `shift?` read the same message under the lock
            env = msg_store.shift_leased?.not_nil! # ameba:disable Lint/NotNil
            batch << {env, id, original}
          end
        end
        refresh_capacity
      end

      # A durable session's QoS 2 delivery, recorded in the log before it is sent
      private def recorded?(env : Envelope) : Bool
        !@packet_id_log.nil? && delivery_qos(env) == 2u8
      end

      # `nil` counts as QoS 0. `delivery_mode` is read off disk unvalidated, so
      # anything above 2 counts as 2 rather than making a poison message.
      private def delivery_qos(env : Envelope) : UInt8
        Math.min(env.message.properties.delivery_mode || 0u8, 2u8)
      end

      # Under the lock
      private def book(sp : SegmentPosition, qos : UInt8) : {UInt16, Bool}?
        booked = @packet_ids.book(sp, qos, Config.instance.max_inflight_messages) || return
        @packet_ids_exhausted = false
        @unacked_count.add(1, :relaxed)
        @unacked_bytesize.add(sp.bytesize, :relaxed)
        booked
      end

      # Puts what was not sent back in the store: under the id it was booked
      # with, as the client may hold it and a QoS 2 one is in the log
      # [MQTT-4.4.0-1]. Only what is still ours: requeueing an entry `client=`
      # already requeued hands the message out twice. A closed store has
      # nothing to requeue into.
      private def rollback(batch, from : Int32) : Nil
        return if closed?
        @msg_store_lock.synchronize do
          batch.each(start: from, count: batch.size - from) do |(env, id, _)|
            sp = env.segment_position
            if id
              next unless @packet_ids.unsend(id, sp)
              @unacked_count.sub(1, :relaxed)
              @unacked_bytesize.sub(sp.bytesize, :relaxed)
            end
            msg_store.requeue(sp)
          end
          refresh_capacity
        end
      end

      private def count_delivery(env : Envelope, id : UInt16?) : Nil
        if env.redelivered
          @redeliver_count.add(1, :relaxed)
        elsif id
          @deliver_count.add(1, :relaxed)
        else
          @deliver_no_ack_count.add(1, :relaxed)
        end
      end

      # Without a packet id the message is requeued for the next attempt.
      # Under the lock.
      private def requeue_without_packet_id(sp : SegmentPosition) : Nil
        msg_store.requeue(sp)
        # Without this the deliver_loop spins: the store is non-empty and
        # capacity still reads true
        refresh_capacity
        return if @packet_ids.free_id?
        # The window has room, but ids owed to requeued messages hold the
        # rest. Parked until an acknowledgement frees one.
        # Logged once per pause: every ack reopens the gate for another try
        @log.warn { "No free packet id, delivery paused" } unless @packet_ids_exhausted
        @packet_ids_exhausted = true
        @has_capacity.swap(false)
      end

      # Cumulative confirms suit a single waiter, the deliver_loop: any id at
      # or past our seq covers it, and an older one left in the mailbox is
      # skipped. False when the persister stopped or the session closed.
      private def wait_until_durable : Bool
        mailbox = @durable_mailbox || return false
        seq = @durable_seq &+= 1
        return false unless @vhost.enqueue_ack(self, seq)
        while confirmed = mailbox.receive?
          return !closed? if confirmed >= seq
        end
        false
      end

      # Called from the persister's thread
      def enqueue_confirm_ack(msgid : UInt64) : Nil
        Persister::ConfirmTarget.offer(@durable_mailbox, msgid)
      end

      # A message loaded from disk is not `redelivered`, so a re-send under the
      # original id is marked by `dup` [MQTT-3.3.1-1].
      def build_packet(env, packet_id, dup = false) : Protocol::Publish
        msg = env.message
        retained = msg.properties.try &.headers.try &.["mqtt.retain"]? == true
        qos = msg.properties.delivery_mode || 0u8
        # `delivery_mode` is read off disk unvalidated and `Publish.new` raises
        # above QoS 2, which would make one bad byte a poison message.
        qos = 2u8 if qos > 2
        dup = qos.zero? ? false : (dup || env.redelivered)
        Protocol::Publish.new(
          packet_id: packet_id,
          payload: msg.body,
          dup: dup,
          qos: qos,
          retain: retained,
          topic: msg.routing_key
        )
      end

      private def apply_policy_argument(key : String, value : JSON::Any) : Bool
        @log.debug { "Applying policy #{key}: #{value}" }
        case key
        when "max-length"
          if @max_length.nil?
            @max_length = value.as_i64
            return true
          end
        when "max-length-bytes"
          if @max_length_bytes.nil?
            @max_length_bytes = value.as_i64
            return true
          end
        end
        false
      end

      def after_policy_applied
        drop_overflow
      end

      def puback(packet : Protocol::PubAck) : Nil
        id = packet.packet_id
        @msg_store_lock.synchronize do
          # Nil for an id owed to a requeued message: a client acking a message
          # it got on its previous connection. It is re-sent and acked again.
          # Nothing re-sends a PUBACK, so an unknown one raises.
          unless sp = @packet_ids.puback(id)
            @log.debug { "PUBACK for packet id '#{id}', which is not in flight" }
            return
          end
          @ack_count.add(1, :relaxed)
          @unacked_count.sub(1, :relaxed)
          @unacked_bytesize.sub(sp.bytesize, :relaxed)
          refresh_capacity
          begin
            msg_store.delete(sp)
          rescue ex : MessageStore::Error
            # The client isn't disconnected for it. The message stays in its
            # segment, so it can come back after a restart of the broker.
            @log.debug(exception: ex) { "Failed to delete #{sp}" }
            pause_on_store_error(ex)
          rescue ex
            raise ::IO::Error.new("Could not acknowledge packet with id '#{id}'", ex)
          end
        end
      end

      # The receiver owns the message from PUBREC on [MQTT-4.3.3-2], so it is
      # deleted here, not at PUBCOMP; the id stays booked until then.
      #
      # Returns rather than raises for an unknown id: a clean session's window
      # does not survive a restart, a client may still answer for it, and
      # raising would publish its will. It is answered with PUBREL, the only
      # packet that lets the client release the id, as an unknown PUBREL is
      # answered with PUBCOMP.
      def pubrec(packet : Protocol::PubRec) : Bool
        id = packet.packet_id
        @msg_store_lock.synchronize do
          entry = @packet_ids[id]
          if entry.nil?
            @log.debug { "PUBREC for unknown packet id '#{id}', answering PUBREL" }
            # Held until PUBCOMP: the PUBREL waits for a drain, and a new
            # PUBLISH under this id before it would be released in its place.
            @packet_ids.unknown_pubrec(id)
            send_pubrel(id)
            return false
          end
          state = entry.state
          case state
          when .awaiting_pub_comp?, .unknown_pub_rec?
            # A repeat of a PUBREC we already answered, so our PUBREL was lost.
            # Answering again is the only way the client can release the id.
            send_pubrel(id)
            return false
          when .resend?
            # Its PUBLISH is about to be re-sent under it, and a PUBREL now
            # would let the client take that re-send for a new message
            @log.debug { "PUBREC for packet id '#{id}', which is not in flight" }
            return false
          when .awaiting_pub_ack?
            raise ProtocolViolation.new("PUBREC for QoS 1 packet id '#{id}'")
          end
          # Awaiting PUBREC, which always has its message
          return false unless sp = entry.sp
          begin
            msg_store.delete(sp)
          rescue ex : MessageStore::Error
            # Still owed: requeued on the next attach, like a failed PUBACK
            @log.debug(exception: ex) { "Failed to delete #{sp}" }
            pause_on_store_error(ex)
            return false
          rescue MessageStore::ClosedError
            # Closed under the read fiber, e.g. by a delete: nothing is owed
            return false
          end
          # Only once the delete succeeded, as a PUBREL lets the client release
          # the id. A failed send still leaves the correct state, and `attach`
          # re-sends the PUBREL. The window is unchanged: the id stays.
          @packet_ids.pubrec_done(id)
          msg_store.mark_delete_dirty(sp)
          @ack_count.add(1, :relaxed)
          @unacked_count.sub(1, :relaxed)
          @unacked_bytesize.sub(sp.bytesize, :relaxed)
          send_pubrel(id)
          true
        end
      end

      def pubcomp(packet : Protocol::PubComp) : Bool
        id = packet.packet_id
        @msg_store_lock.synchronize do
          entry = @packet_ids[id]
          if entry.nil? || entry.state.resend?
            @log.debug { "PUBCOMP for unknown packet id '#{id}'" }
            return false
          end
          if entry.state.unknown_pub_rec?
            @packet_ids.delete(id)
            # Can reopen a delivery paused for lack of a free id
            refresh_capacity
            return false
          end
          unless entry.state.awaiting_pub_comp?
            raise ProtocolViolation.new("PUBCOMP for packet id '#{id}' that has not been PUBRECed")
          end
          # No wait: a lost record costs one spare PUBREL, answered with
          # PUBCOMP. Before the id is freed, so a reuse is recorded after it.
          log_packet_id &.pubcomp_received(id)
          @packet_ids.delete(id)
          # Load-bearing: for a window full of ids awaiting PUBCOMP, this is the
          # only event that can reopen the capacity gate.
          refresh_capacity
          true
        end
      end

      # Records `packet_id`, returning false if it was already held, i.e. this
      # PUBLISH is a re-send of one already routed.
      def publish_received(packet_id : UInt16) : Bool
        @msg_store_lock.synchronize do
          return false if @awaiting_pubrel.includes?(packet_id)
          if @awaiting_pubrel.size >= Config.instance.max_awaiting_pubrel
            raise AwaitingPubrelLimitReached.new("Holding #{@awaiting_pubrel.size} QoS 2 packet ids, max_awaiting_pubrel is #{Config.instance.max_awaiting_pubrel}")
          end
          @awaiting_pubrel.add(packet_id)
          true
        end
      end

      # After routing `packet_id`: the generation its PUBREC's barrier records
      # against, nil when the PUBREC need not wait (a clean session). Tracked
      # until written, so a close can write it if the confirm never comes.
      def publish_routed(packet_id : UInt16) : UInt32?
        return unless durable?
        @msg_store_lock.synchronize do
          generation = @routing_generation &+= 1
          @unrecorded_publish_received[packet_id] = generation
          generation
        end
      end

      # Called by the ack writer once the routed message is durable, so the id
      # is never durable without the message it dedupes. Skipped if a PUBREL
      # already released it (a client that did not wait for our PUBREC), or
      # if the id was routed again since: that routing has its own barrier.
      def record_publish_received(packet_id : UInt16, generation : UInt32) : Nil
        @msg_store_lock.synchronize do
          return unless @unrecorded_publish_received[packet_id]? == generation
          @unrecorded_publish_received.delete(packet_id)
          log_packet_id &.publish_received(packet_id)
        end
      end

      # Undoes `publish_received` when routing failed. Memory only: nothing was
      # recorded for the id yet.
      def forget_publish_received(packet_id : UInt16) : Nil
        @msg_store_lock.synchronize { @awaiting_pubrel.delete(packet_id) }
      end

      # Releases `packet_id` on PUBREL. False if we were not holding it.
      # The log is written before the id is released, so a failed write
      # leaves it held in both. An unrecorded id is not in the log.
      def pubrel_received(packet_id : UInt16) : Bool
        @msg_store_lock.synchronize do
          unrecorded = @unrecorded_publish_received.delete(packet_id)
          held = @awaiting_pubrel.includes?(packet_id)
          log_packet_id &.pubrel_received(packet_id) if held && !unrecorded
          @awaiting_pubrel.delete(packet_id)
        end
      end

      # The log raises once closed, and a client's ack writer or read fiber can
      # still be running when the session closes under it.
      private def log_packet_id(& : PacketIdLog ->) : Nil
        return if closed?
        log = @packet_id_log || return
        yield log
      rescue ex : PacketIdLog::Error
        raise ex unless closed?
      end

      # Through the ack writer, after the PUBREC's delete is durable. With no
      # client the id stays booked, so the next attach re-sends [MQTT-4.4.0-1].
      private def send_pubrel(id : UInt16) : Nil
        @client.try &.queue_ack(Client::PendingAck::PacketType::PubRel, id)
      end

      private def delete_message(sp : SegmentPosition) : Nil
        @msg_store_lock.synchronize do
          msg_store.delete(sp)
        end
      end

      # Deletes a message that was never acknowledged: dropped by a limit or a
      # purge. An id owed for it is released after the delete succeeded: a
      # PUBREL before it would let the client release an id the message is
      # still stored under. Under the lock.
      private def drop_message(sp : SegmentPosition) : Nil
        msg_store.delete(sp)
        dropped(sp)
      end

      # After the delete of `sp`, see `drop_message`
      private def dropped(sp : SegmentPosition) : Nil
        return if @packet_ids.resend_size.zero?
        if id = @packet_ids.dropped(sp)
          msg_store.mark_delete_dirty(sp)
          send_pubrel(id)
        end
        # A freed id can reopen a delivery paused for lack of one
        refresh_capacity
      end

      private def drop_overflow : Nil
        return unless (ml = @max_length) || (mlb = @max_length_bytes)
        store = @msg_store || return
        return if store.failed? # nothing can be read
        if ml = @max_length
          @msg_store_lock.synchronize do
            while store.size > ml
              env = store.shift? || break
              drop_message(env.segment_position)
            end
          end
        end
        if mlb = @max_length_bytes
          @msg_store_lock.synchronize do
            while store.bytesize > mlb
              env = store.shift? || break
              drop_message(env.segment_position)
            end
          end
        end
      rescue ex : MessageStore::Error
        # The publish is stored, the limit is enforced again once resumed
        pause_on_store_error(ex)
      end

      private def clear_policy_arguments
        @max_length = nil
        @max_length_bytes = nil
      end

      private def handle_arguments
      end

      # Kept over a restart of the broker, unlike a pause by a store error, so
      # the file is written also when the session is paused already
      def pause! : Nil
        @state_lock.synchronize do
          return if closed?
          Dir.mkdir_p(@data_dir)
          # Not empty: a follower applies a replaced file of zero bytes as a delete
          File.write(@paused_file, @name)
          @replicator.try &.replace_file(@paused_file)
          @paused.set(true)
        end
        @log.debug { "Paused" }
      end

      # Ends a pause by an operator, and one by a store error, which tries the
      # store again. Refused for a session with data it can't read, which can
      # only be deleted, though an operator's pause of it is removed.
      def resume! : Nil
        resume = @state_lock.synchronize do
          next false unless @paused.value
          if File.delete?(@paused_file)
            @replicator.try &.delete_file(@paused_file)
          end
          if store_failed?
            raise LavinMQ::Error::PreconditionFailed.new("Message data in session '#{@name}' can't be read, it can't be resumed. #{unreadable_advice}")
          end
          @store_error_logged = false
          true
        end
        return unless resume
        # The limits first, which a store error can have stopped: nothing is
        # delivered that they would drop
        errors = @store_errors.get(:acquire)
        drop_overflow
        resumed = @state_lock.synchronize do
          # Not if a store error came meanwhile, from the limits or another
          # path, the store failed, or an operator paused it
          next false if closed? || store_failed? || File.exists?(@paused_file)
          next false unless @store_errors.get(:acquire) == errors
          @paused.set(false)
          true
        end
        @log.info { "Resumed" } if resumed
      end

      def state : QueueState
        return QueueState::Closed if closed?
        return QueueState::Failed if store_failed? # until it's deleted
        @paused.value ? QueueState::Paused : QueueState::Running
      end

      # Why the session is paused, like Queue#paused_reason
      def paused_reason : String?
        return unless state.paused?
        File.exists?(@paused_file) ? "operator" : "store_error"
      end

      def state_match?(states : Array(QueueState)) : Bool
        states.includes?(state)
      end

      def purge(max_count : Int = UInt32::MAX) : UInt32
        count = @msg_store_lock.synchronize do
          store = @msg_store || next 0u32
          # What can be read can't be told from what can't, so the session has
          # to be deleted
          raise_unreadable if store.failed?
          purged = store.purge(max_count) { |sp| dropped(sp) }
          raise_unreadable if store.failed?
          purged
        end
        @log.info { "Purged #{count} messages" }
        count
      rescue ex : MessageStore::Error
        pause_on_store_error(ex)
        # The purge reached data that can't be read
        raise_unreadable if store_failed?
        raise ex
      end

      # Pauses the session, if the purge was the first to reach the data
      private def unreadable_advice : String
        MessageStore::UnreadableError.advice("session")
      end

      private def raise_unreadable : NoReturn
        @state_lock.synchronize { @paused.set(true) unless closed? }
        raise LavinMQ::Error::PreconditionFailed.new("Message data in session '#{@name}' can't be read. #{unreadable_advice}")
      end

      def in_use? : Bool
        !(message_count.zero? && @client.nil?)
      end

      def match?(durable, exclusive, auto_delete, arguments) : Bool
        durable? == durable && @auto_delete == auto_delete
      end

      def unacked_messages
        Array(LavinMQ::UnackedMessage).new
      end

      def to_json(json : JSON::Builder, consumer_limit : Int32 = -1)
        json.object do
          details_tuple.each do |k, v|
            next if k == :message_stats
            json.field(k, v) unless v.nil?
          end
          json.field("message_stats") do
            json.object do
              stats_details.each do |k, v|
                json.field(k, v) unless v.nil?
              end
            end
          end
          json.field("messages_ready_details", {log: message_count_log})
          json.field("messages_unacknowledged_details", {log: unacked_count_log})
        end
      end

      def details_tuple
        stats = queue_stats_details
        ready = message_count
        ready_bytes = @msg_store.try(&.bytesize) || 0u64
        {
          name:                         @name,
          durable:                      durable?,
          exclusive:                    false,
          auto_delete:                  @auto_delete,
          arguments:                    NamedTuple.new, # "empty" AMQP::Table
          consumers:                    consumer_count,
          vhost:                        @vhost.name,
          messages:                     ready + stats[:messages_unacknowledged],
          total_bytes:                  ready_bytes + stats[:message_bytes_unacknowledged],
          messages_persistent:          durable? ? ready + stats[:messages_unacknowledged] : 0,
          ready:                        ready,
          messages_ready:               ready,
          ready_bytes:                  ready_bytes,
          message_bytes_ready:          ready_bytes,
          ready_avg_bytes:              @msg_store.try(&.avg_bytesize) || 0u32,
          unacked:                      stats[:unacked],
          messages_unacknowledged:      stats[:messages_unacknowledged],
          unacked_bytes:                stats[:unacked_bytes],
          message_bytes_unacknowledged: stats[:message_bytes_unacknowledged],
          unacked_avg_bytes:            stats[:unacked_avg_bytes],
          operator_policy:              operator_policy.try &.name,
          policy:                       policy.try &.name,
          exclusive_consumer_tag:       nil,
          single_active_consumer_tag:   nil,
          state:                        state,
          paused_reason:                paused_reason,
          effective_policy_definition:  Policy.merge_definitions(policy, operator_policy),
          message_stats:                current_stats_details,
          effective_arguments:          EFFECTIVE_ARGS,
          effective_policy_arguments:   effective_policy_args,
          internal:                     false,
        }
      end
    end
  end
end
