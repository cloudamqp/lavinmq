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
require "./subscription_options"
require "./packet_id_log"
require "./outbound_packet_ids"
require "../persister"

module LavinMQ
  module MQTT
    class Session
      class ClosedError < MQTT::Error; end

      class ProtocolViolation < MQTT::Error; end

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
      getter expiry_interval : UInt32
      # Set once, as a session on disk must stay durable for its deletion to be recorded
      getter? durable : Bool

      @max_length : Int64? = nil
      @max_length_bytes : Int64? = nil
      # Change packet ids and stored messages together.
      # Release this lock before socket writes or waits for the persister.
      @msg_store_lock = Mutex.new(:reentrant)
      @msg_store : SessionMessageStore? = nil
      @data_dir : String
      @metadata : ::Log::Metadata
      @closed = Atomic(Bool).new(false)
      @deleted = Atomic(Bool).new(false)
      # Closed once a delete has removed the session from the vhost
      @deletion_done = ::Channel(Nil).new
      @client = Atomic(MQTT::Client?).new(nil)
      @client_lock = Mutex.new
      @permission_service : PermissionService
      @client_id : String
      @permission_context : PermissionService::Context
      @metadata_file : String
      @paused_file : String
      @replicator : Clustering::Replication::Replicator?
      @has_client = BoolChannel.new(false)
      @paused = BoolChannel.new(false)
      # Take @state_lock last. A store error can pause the session under @msg_store_lock.
      @state_lock = Mutex.new
      @failure_logged = false
      @store_error_logged = false
      @store_errors = Atomic(UInt32).new(0)
      @has_capacity = BoolChannel.new(true)
      @subscriptions = Hash(String, SubscriptionOptions).new
      @packet_ids = OutboundPacketIds.new
      # Zero means no log write is pending. Other values identify the pending receipt.
      @awaiting_pubrel = Hash(UInt16, UInt32).new
      @generation = 0u32
      @packet_id_log : PacketIdLog?
      @durable_mailbox : ::Channel(UInt64)?
      @durable_seq = 0u64
      @batch = Array(Delivery).new
      @persister_stopped = false
      @deliver_loop_started = false
      @packet_ids_exhausted = false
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

      getter? registered : Bool

      protected def initialize(@vhost : VHost,
                               @name : String,
                               @expiry_interval : UInt32 = NEVER_EXPIRES,
                               arguments : ::AMQ::Protocol::Table = AMQP::Table.new,
                               @registered = true)
        @durable = @expiry_interval != EXPIRES_ON_DISCONNECT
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
          @packet_id_log = PacketIdLog.new(File.join(@data_dir, "packet_ids.log"), @replicator, @vhost.persister, read_file: false)
        end
      end

      # Before registration, the directory may still belong to a queue under deletion.
      private def load_from_disk : Nil
        if File.exists?(@paused_file)
          @paused.set(true)
          @replicator.try &.register_file(@paused_file)
        end
        if File.exists?(@metadata_file)
          @replicator.try &.register_file(@metadata_file)
          username = @metadata_username = read_metadata_file
          @permission_context = PermissionService::Context.new(username, @client_id) if @permission_context.username.nil?
        end
        load_state
      end

      private def load_state : Nil
        @msg_store = open_msg_store if segments_on_disk?
        if durable?
          log = @packet_id_log ||= PacketIdLog.new(File.join(@data_dir, "packet_ids.log"), @replicator, @vhost.persister)
          log.awaiting_pubrel.each { |id| @awaiting_pubrel[id] = 0u32 }
        end
        restore_outbound_deliveries
        ensure_deliver_loop unless message_count.zero?
      rescue ex
        @log.error(exception: ex) { "Failed to load session, closing it" }
        close_unloaded
      end

      # A full sync would delete unregistered copies on followers.
      private def close_unloaded : Nil
        if (replicator = @replicator) && Dir.exists?(@data_dir)
          Dir.each_child(@data_dir) do |name|
            next if name.ends_with?(".tmp")
            path = File.join(@data_dir, name)
            replicator.register_file(path) if File.file?(path)
          end
        end
        close
      end

      private def msg_store : SessionMessageStore
        @msg_store || raise "Session #{@name} has no message store"
      end

      private def store_failed? : Bool
        @msg_store.try(&.failed?) || false
      end

      private def open_msg_store : SessionMessageStore
        raise MessageStore::ClosedError.new if closed?
        created = durable? && !Dir.exists?(@data_dir)
        Dir.mkdir_p(@data_dir)
        @vhost.persister.mark_dirty(@vhost.data_dir) if created
        store = SessionMessageStore.new(@data_dir, @replicator, durable?, metadata: @metadata, persister: @vhost.persister)
        if store.failed?
          @log.error { "Failed, message data can't be loaded. #{unreadable_advice}" }
          @failure_logged = true
          @paused.set(true)
        end
        store
      end

      # Each store creates a segment, even when empty.
      private def segments_on_disk? : Bool
        return false unless Dir.exists?(@data_dir)
        Dir.children(@data_dir).any?(&.starts_with?("msgs."))
      rescue File::NotFoundError
        false
      end

      private def ensure_deliver_loop : Nil
        return if @deliver_loop_started
        @deliver_loop_started = true
        spawn deliver_loop, name: "Session#deliver_loop"
      end

      def closed?
        @closed.get(:acquire)
      end

      private def restore_outbound_deliveries : Nil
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
        client.nil? ? 0u32 : 1u32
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
        client.try &.force_close
        @has_capacity.close
        @has_client.close
        @paused.close
        @msg_store_lock.synchronize do
          @msg_store.try &.close
        end
        @durable_mailbox.try &.close
        @packet_id_log.try &.close
        true
      end

      def delete : Bool
        return false if @deleted.swap(true)
        begin
          # Waiting for the read fiber here can deadlock on the definitions lock.
          if c = client
            @log.info { "Session deleted, disconnecting client '#{c.name}'" }
            c.disconnect(:administrative_action)
          end
          close
          # An attach can replace the client while close waits for the store lock.
          if (late = client) && !late.same?(c)
            @log.info { "Session deleted, disconnecting client '#{late.name}'" }
            late.disconnect(:administrative_action)
          end
          # An imported queue may own this directory.
          return true unless @registered
          begin
            @msg_store_lock.synchronize do
              @msg_store.try &.delete
            end
            @packet_id_log.try &.delete
            FileUtils.rm_r(@data_dir) if Dir.exists?(@data_dir)
          rescue ex
            # A later registration can delete leftover files.
            @log.error(exception: ex) { "Failed to delete session files" }
          end
          # Keep pause! from recreating the pause marker during deletion.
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

      def expires_on_disconnect? : Bool
        @expiry_interval == EXPIRES_ON_DISCONNECT
      end

      # The definitions file and the HTTP API describe a session as a queue
      def auto_delete? : Bool
        expires_on_disconnect?
      end

      protected def registered! : Nil
        @registered = true
        load_from_disk
      end

      private def deliver_loop
        delivered_bytes = 0_i32
        loop do
          break if done_delivering?
          # Assign first so rescue cannot close the previous iteration's client.
          client = self.client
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
          deliver_batch(client) do |pub_packet, bytesize|
            client.send(pub_packet, flush: false)
            if (delivered_bytes &+= bytesize) > Config.instance.yield_each_delivered_bytes
              delivered_bytes = 0
              client.flush
              Fiber.yield
            end
          end
          break if @persister_stopped
        rescue ex : MessageStore::Error
          pause_on_store_error(ex)
        rescue ex : PacketIdLog::Error
          pause_on_store_error(ex)
        rescue ex
          @log.error(exception: ex) { "Failed to deliver message in deliver_loop" }
          if client
            client.close("Server force closed client", :unspecified_error)
            detach(client)
          end
        end
      end

      private def done_delivering? : Bool
        # Once fenced another node leads, and may have older messages to deliver first
        closed? || @vhost.replicator.try(&.fenced?) || false
      end

      # Only an operator's pause survives a restart.
      private def pause_on_store_error(ex : MessageStore::Error | PacketIdLog::Error) : Nil
        if ex.is_a?(MessageStore::PartialDeleteError)
          @log.error(exception: ex) { "Delete failed after writing the ack, closing session" }
          close
          return
        end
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

      # Hold the store lock. A stale false can stall delivery indefinitely.
      private def refresh_capacity : Nil
        @has_capacity.swap(@packet_ids.in_window < Config.instance.max_inflight_messages)
      end

      def client : MQTT::Client?
        @client.get(:acquire)
      end

      def client=(client : MQTT::Client?)
        @client_lock.synchronize { attach(client) }
      end

      def detach(client : MQTT::Client) : Nil
        @client_lock.synchronize do
          attach(nil) if self.client.same?(client)
        end
      end

      private def attach(client : MQTT::Client?)
        # Session#delete still needs the client to close its connection.
        if closed?
          @client.set(client)
          return
        end
        @last_get_time = RoughTime.instant
        pubrels = Array(UInt16).new
        @msg_store_lock.synchronize do
          if expires_on_disconnect?
            @packet_ids.clear
          else
            @packet_ids.requeue_all { |sp| msg_store.requeue(sp) }
          end
          @unacked_count.set(0, :release)
          @unacked_bytesize.set(0, :release)
          refresh_capacity
          # Clear @has_client before @client on detach so deliver_loop parks instead of spinning.
          @has_client.set(false) unless client
          # Collect PUBRELs under the same lock so drops target the right client.
          @client.set(client)
          @packet_ids.each_pubrel { |id| pubrels << id } if client
          @packet_id_log.try &.release_mapping unless client
        end
        if client && !pubrels.empty?
          @log.info { "resending #{pubrels.size} PUBREL" }
          pubrels.each { |id| client.queue_ack(Client::PendingAck::PacketType::PubRel, id) }
        end
        @has_client.set(true) if client
        if client && (username = client.user.name) != @permission_context.username
          @permission_context = PermissionService::Context.new(username, @client_id)
        end
        persist_username if client

        @log.debug { "client set to '#{client.try &.name}'" }
      end

      private def read_metadata_file : String?
        JSON.parse(File.read(@metadata_file)).as_h?.try(&.["username"]?).try(&.as_s?)
      rescue ex : JSON::ParseException | IO::Error
        @log.warn(exception: ex) { "Could not read #{@metadata_file}, session user unknown until a client connects" }
        nil
      end

      # Offline delivery checks the last subscriber's permissions after a restart.
      private def persist_username : Nil
        return unless durable? && @msg_store
        username = @permission_context.username || return
        return if username == @metadata_username
        write_metadata_file(username)
        @metadata_username = username
      end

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

      # A single bind replaces the options without a gap in the subscription.
      # The block runs under the definitions lock right before the binding
      # becomes visible in the subscription tree.
      def subscribe(tf, options : SubscriptionOptions, &) : Bool
        @vhost.synchronize_definitions do
          next false unless @vhost.session?(@name) == self
          if @subscriptions[tf]? == options
            yield
            next true
          end
          @vhost.bind_queue(@name, EXCHANGE, tf, options.arguments) { yield }
        end
      end

      def subscribe(tf, options : SubscriptionOptions) : Bool
        subscribe(tf, options) { }
      end

      # The caller holds the definitions lock.
      def subscribed?(filter : String) : Bool
        @subscriptions.has_key?(filter)
      end

      def unsubscribe(tf)
        @vhost.synchronize_definitions do
          next unless @vhost.session?(@name) == self
          if options = @subscriptions[tf]?
            unbind(tf, options.arguments)
          end
        end
      end

      # A bind or unbind would change @subscriptions during iteration.
      def each_subscription(& : String, SubscriptionOptions ->) : Nil
        @subscriptions.each { |filter, options| yield filter, options }
      end

      def prepare_subscription(filter : String) : Bool
        return true if closed?
        @msg_store_lock.synchronize { @msg_store ||= open_msg_store }
        persist_username
        true
      rescue ex
        @log.error(exception: ex) { "Could not bind '#{filter}'" }
        false
      end

      protected def subscription_bound(filter : String, options : SubscriptionOptions) : Nil
        @subscriptions[filter] = options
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

      def publish(msg : Message) : Bool
        unless @permission_service.can_read?(@permission_context, msg.routing_key)
          @log.debug { "Message refused: no topic permission rule allows user '#{@permission_context.username}' to read topic '#{msg.routing_key}'" }
          return false
        end
        return true if msg.properties.delivery_mode == 0 && client.nil?
        return false if deleting? || closed?
        @msg_store_lock.synchronize do
          # The session can close while we wait for the lock.
          return false if closed?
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

      private record Delivery, envelope : Envelope, packet_id : UInt16? = nil,
        reusing_packet_id : Bool = false

      # Keep segments leased across socket writes so a concurrent close cannot unmap them.
      private def deliver_batch(client : Client, & : Protocol::Publish, UInt32 -> Nil) : Nil
        raise ClosedError.new if closed?
        batch = @batch
        processed = 0
        begin
          @msg_store_lock.synchronize { prepare_batch(batch, client) }
          return if batch.empty?

          requires_sync = requires_durability?(batch.first.envelope)
          if requires_sync && !wait_until_durable(client)
            @persister_stopped = true
            rollback(batch, 0)
            return
          end

          batch.each do |delivery|
            env = delivery.envelope
            id = delivery.packet_id
            sp = env.segment_position
            # A reconnect may requeue this delivery during a sync or send.
            if requires_sync && id
              if @paused.value
                rollback(batch, processed)
                return
              end
              reserved = @msg_store_lock.synchronize { self.client.same?(client) && @packet_ids.reserved?(id, sp) }
              unless reserved
                processed += 1
                next
              end
            end
            yield build_packet(env, id, delivery.reusing_packet_id), sp.bytesize
            processed += 1
            count_delivery(env, id)
            delete_message(sp) unless id
          end
        rescue ex
          rollback(batch, processed)
          raise ex
        ensure
          release_batch(batch)
        end
      end

      private def prepare_batch(batch : Array(Delivery), client : Client) : Nil
        return unless self.client.same?(client)
        env = msg_store.shift_leased? || return
        qos = delivery_qos(env)
        if qos.zero?
          batch << Delivery.new(env)
          return
        end

        sp = env.segment_position
        id, reusing_packet_id = reserve(sp, qos) || begin
          env.release
          requeue_without_packet_id(sp)
          return
        end
        batch << Delivery.new(env, id, reusing_packet_id)
        if requires_durability?(env)
          log_packet_id &.publish_sent(id, sp)
          extend_qos2_batch(batch)
        end
        refresh_capacity
      end

      private def extend_qos2_batch(batch : Array(Delivery)) : Nil
        while batch.size < MAX_QOS2_BATCH
          next_env = msg_store.first?
          break unless next_env && requires_durability?(next_env)

          # A requeue on id exhaustion would mark the first delivery as a retry.
          sp = next_env.segment_position
          id, reusing_packet_id = reserve(sp, 2u8) || break
          # The store lock keeps the same message at the head of the queue.
          env = msg_store.shift_leased?.not_nil! # ameba:disable Lint/NotNil
          batch << Delivery.new(env, id, reusing_packet_id)
          log_packet_id &.publish_sent(id, sp)
        end
      end

      private def release_batch(batch : Array(Delivery)) : Nil
        batch.each(&.envelope.release)
        if batch.size > 16 && @msg_store.try(&.empty?) != false
          @batch = Array(Delivery).new
        else
          batch.clear
        end
      end

      private def requires_durability?(env : Envelope) : Bool
        !@packet_id_log.nil? && delivery_qos(env) == 2u8
      end

      private def delivery_qos(env : Envelope) : UInt8
        Math.min(env.message.properties.delivery_mode || 0u8, 2u8)
      end

      private def reserve(sp : SegmentPosition, qos : UInt8) : {UInt16, Bool}?
        reservation = @packet_ids.reserve(sp, qos, Config.instance.max_inflight_messages) || return
        @packet_ids_exhausted = false
        @unacked_count.add(1, :relaxed)
        @unacked_bytesize.add(sp.bytesize, :relaxed)
        reservation
      end

      # A reconnect can requeue part of the batch before rollback.
      private def rollback(batch : Array(Delivery), from : Int32) : Nil
        return if closed?
        @msg_store_lock.synchronize do
          batch.each(start: from, count: batch.size - from) do |delivery|
            sp = delivery.envelope.segment_position
            if id = delivery.packet_id
              next unless @packet_ids.rollback_delivery(id, sp)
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

      private def requeue_without_packet_id(sp : SegmentPosition) : Nil
        msg_store.requeue(sp)
        # Without a capacity update the delivery loop can spin on a nonempty store.
        refresh_capacity
        return if @packet_ids.free_id?
        # Requeued messages can hold every id even when the window has room.
        @log.warn { "No free packet id, delivery paused" } unless @packet_ids_exhausted
        @packet_ids_exhausted = true
        @has_capacity.swap(false)
      end

      private def wait_until_durable(client : Client) : Bool
        mailbox = @durable_mailbox || return false
        # A previous batch may still be in the socket buffer.
        client.flush
        seq = @durable_seq &+= 1
        return false unless @vhost.enqueue_ack(self, seq)
        while confirmed = mailbox.receive?
          return !closed? if confirmed >= seq
        end
        false
      end

      def enqueue_confirm_ack(msgid : UInt64) : Nil
        Persister::ConfirmTarget.offer(@durable_mailbox, msgid)
      end

      # A restart loses the redelivery flag. A reused id still requires DUP.
      def build_packet(env, packet_id, dup = false) : Protocol::Publish
        msg = env.message
        retained = msg.properties.try &.headers.try &.["mqtt.retain"]? == true
        qos = delivery_qos(env)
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

      def pubrec(packet : Protocol::PubRec) : Bool
        id = packet.packet_id
        @msg_store_lock.synchronize do
          entry = @packet_ids[id]
          if entry.nil?
            @log.debug { "PUBREC for unknown packet id '#{id}', answering PUBREL" }
            # A late PUBREL could otherwise release a new PUBLISH with the same id.
            @packet_ids.unknown_pubrec(id)
            send_pubrel(id)
            return false
          end
          state = entry.state
          case state
          when .awaiting_pub_comp?, .unknown_pub_rec?
            send_pubrel(id)
            return false
          when .resend?
            # PUBREL would make the subscriber treat the pending retry as a new message.
            @log.debug { "PUBREC for packet id '#{id}', which is not in flight" }
            return false
          when .awaiting_pub_ack?
            raise ProtocolViolation.new("PUBREC for QoS 1 packet id '#{id}'")
          end
          return false unless sp = entry.sp
          finish_pubrec(id, sp)
        end
      end

      private def finish_pubrec(id : UInt16, sp : SegmentPosition) : Bool
        begin
          msg_store.delete(sp)
        rescue ex : MessageStore::Error
          @packet_ids.pending_delete(id, sp)
          pause_on_store_error(ex)
          return false
        rescue MessageStore::ClosedError
          return false
        end
        @packet_ids.pubrec_done(id)
        msg_store.mark_delete_dirty(sp)
        @ack_count.add(1, :relaxed)
        @unacked_count.sub(1, :relaxed)
        @unacked_bytesize.sub(sp.bytesize, :relaxed)
        @vhost.event_tick(EventType::ClientAck)
        send_pubrel(id)
        true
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
            refresh_capacity
            return false
          end
          unless entry.state.awaiting_pub_comp?
            raise ProtocolViolation.new("PUBCOMP for packet id '#{id}' that has not been PUBRECed")
          end
          # The log must record PUBCOMP before the next use of the id.
          log_packet_id &.pubcomp_received(id)
          @packet_ids.delete(id)
          refresh_capacity
          true
        end
      end

      # The client and the broker have separate packet id spaces.
      def check_inbound_id(id : UInt16) : Nil
        if @msg_store_lock.synchronize { @awaiting_pubrel.has_key?(id) }
          raise ProtocolViolation.new("Packet id #{id} awaiting PUBREL")
        end
      end

      # If the id reaches disk before the message, recovery can discard a valid retry.
      def publish_received(packet_id : UInt16) : {Bool, UInt32}
        @msg_store_lock.synchronize do
          if generation = @awaiting_pubrel[packet_id]?
            return {false, generation}
          end
          if @awaiting_pubrel.size >= Config.instance.max_awaiting_pubrel
            raise AwaitingPubrelLimitReached.new("Holding #{@awaiting_pubrel.size} QoS 2 packet ids, max_awaiting_pubrel is #{Config.instance.max_awaiting_pubrel}")
          end
          @generation = @generation == UInt32::MAX ? 1u32 : @generation + 1 if durable?
          @awaiting_pubrel[packet_id] = @generation
          {true, @generation}
        end
      end

      def confirm_receipts(receipts : Array(Client::PendingAck)) : Nil
        @msg_store_lock.synchronize do
          log_packet_id do |log|
            receipts.each do |ack|
              id = ack.packet_id
              # An old ack writer can outlive the reservation.
              next unless @awaiting_pubrel[id]? == ack.generation
              log.publish_received(id)
              @awaiting_pubrel[id] = 0u32
            end
          ensure
            log.release_mapping unless client
          end
        end
      end

      # A client that still reads can hold an id it hasn't routed yet.
      def pending_receipts? : Bool
        return false if closed? || client.try { |c| !c.read_loop_done? }
        @msg_store_lock.synchronize { @awaiting_pubrel.each_value.any?(&.positive?) }
      end

      # Includes receipts that an ack writer has logged but not synced yet.
      def awaiting_pubrel? : Bool
        durable? && @msg_store_lock.synchronize { !@awaiting_pubrel.empty? }
      end

      # The routed messages must be durable first, see #publish_received.
      def record_pending_receipts : Nil
        @msg_store_lock.synchronize do
          log_packet_id do |log|
            @awaiting_pubrel.each do |id, generation|
              next if generation.zero?
              log.publish_received(id)
              @awaiting_pubrel[id] = 0u32
            end
          end
        end
      rescue ex : PacketIdLog::Error
        @log.error(exception: ex) { "Failed to record pending QoS 2 receipts" }
      end

      def forget_publish_received(packet_id : UInt16) : Nil
        @msg_store_lock.synchronize { @awaiting_pubrel.delete(packet_id) }
      end

      # A failed log write must leave the id reserved.
      def pubrel_received(packet_id : UInt16) : Bool
        @msg_store_lock.synchronize do
          generation = @awaiting_pubrel[packet_id]? || return false
          log_packet_id &.pubrel_received(packet_id) if generation.zero?
          @awaiting_pubrel.delete(packet_id)
          true
        end
      end

      # The read fiber can outlive the session.
      private def log_packet_id(& : PacketIdLog ->) : Nil
        return if closed?
        log = @packet_id_log || return
        yield log
      rescue ex : PacketIdLog::Error
        raise ex unless closed?
      end

      private def send_pubrel(id : UInt16) : Nil
        client.try &.queue_ack(Client::PendingAck::PacketType::PubRel, id)
      end

      private def delete_message(sp : SegmentPosition) : Nil
        @msg_store_lock.synchronize do
          msg_store.delete(sp)
        end
      end

      # A premature PUBREL can release the id while the message is still on disk.
      private def drop_message(env : Envelope) : Nil
        msg_store.delete_ready(env)
        dropped(env.segment_position)
      end

      private def dropped(sp : SegmentPosition) : Nil
        return if @packet_ids.resend_size.zero?
        if id = @packet_ids.dropped(sp)
          msg_store.mark_delete_dirty(sp)
          send_pubrel(id)
        end
        refresh_capacity
      end

      private def drop_overflow : Nil
        return unless (ml = @max_length) || (mlb = @max_length_bytes)
        store = @msg_store || return
        return if store.failed?
        if ml = @max_length
          @msg_store_lock.synchronize do
            while store.size > ml
              env = store.shift? || break
              drop_message(env)
            end
          end
        end
        if mlb = @max_length_bytes
          @msg_store_lock.synchronize do
            while store.bytesize > mlb
              env = store.shift? || break
              drop_message(env)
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

      def resume! : Nil
        resume = @state_lock.synchronize do
          next false unless @paused.value
          # Clear the operator's pause even if the store cannot resume.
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
        # A new store error during resume must keep the session paused.
        errors = @store_errors.get(:acquire)
        @msg_store_lock.synchronize do
          return if closed?
          @packet_ids.each_pending_delete do |id, sp|
            return unless finish_pubrec(id, sp)
          end
        end
        drop_overflow
        resumed = @state_lock.synchronize do
          next false if closed? || store_failed? || File.exists?(@paused_file)
          next false unless @store_errors.get(:acquire) == errors
          @paused.set(false)
          true
        end
        @log.info { "Resumed" } if resumed
      end

      def state : QueueState
        return QueueState::Closed if closed?
        return QueueState::Failed if store_failed?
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
        !(message_count.zero? && client.nil?)
      end

      def match?(durable, exclusive, auto_delete, arguments) : Bool
        durable? == durable && auto_delete? == auto_delete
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
          auto_delete:                  auto_delete?,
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
