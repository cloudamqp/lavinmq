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

module LavinMQ
  module MQTT
    class Session
      class ClosedError < MQTT::Error; end

      include SortableJSON
      include PolicyTarget
      include AMQP::QueueStats
      include MQTT::Subscriber
      Log = ::LavinMQ::Log.for "mqtt.session"

      ARGUMENTS      = AMQP::Table.new({"x-queue-type" => "mqtt"})
      EFFECTIVE_ARGS = {"x-queue-type"}

      getter name : String
      getter vhost : VHost
      getter? internal = false
      getter? auto_delete

      @max_length : Int64? = nil
      @max_length_bytes : Int64? = nil
      # Guards the store, the attached client and both directions of in-flight state.
      @msg_store_lock = Mutex.new(:reentrant)
      @msg_store : SessionMessageStore
      @metadata : ::Log::Metadata
      @closed = Atomic(Bool).new(false)
      @client = Atomic(MQTT::Client?).new(nil)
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

      protected def initialize(@vhost : VHost,
                               @name : String,
                               @auto_delete = false,
                               arguments : ::AMQ::Protocol::Table = AMQP::Table.new)
        @client_id = @name.lchop(SESSION_PREFIX)
        @permission_service = @vhost.mqtt_permission_service

        @metadata = ::Log::Metadata.new(nil, {queue: @name, vhost: @vhost.name})
        @log = Logger.new(Log, @metadata)
        data_dir = File.join(
          durable? ? @vhost.data_dir : File.join(@vhost.data_dir, "transient"),
          Digest::SHA1.hexdigest(@name)
        )
        created = durable? && !Dir.exists?(data_dir)
        Dir.mkdir_p(data_dir)
        # Like a queue's, the directory's entry is fsynced with the next
        # confirm, see Queue#make_data_dir
        @vhost.persister.mark_dirty(@vhost.data_dir) if created
        @replicator = durable? ? @vhost.@replicator : nil
        @msg_store = SessionMessageStore.new(data_dir, @replicator, durable?, metadata: @metadata, persister: @vhost.persister)
        @ids = @msg_store.packet_ids
        if @msg_store.failed?
          @log.error { "Failed, message data can't be loaded. #{unreadable_advice}" }
          @failure_logged = true
          @paused.set(true)
        end
        @metadata_file = File.join(data_dir, ".metadata")
        @paused_file = File.join(data_dir, "paused")
        if File.exists?(@paused_file)
          @paused.set(true)
          @replicator.try &.register_file(@paused_file)
        end
        username = nil
        if File.exists?(@metadata_file)
          @replicator.try &.register_file(@metadata_file)
          username = read_metadata_file
        else
          write_metadata_file(nil)
        end
        @permission_context = PermissionService::Context.new(username, @client_id)

        if @msg_store.journal_failed?
          close
        else
          spawn deliver_loop, name: "Session#deliver_loop"
        end
      end

      def closed?
        @closed.get(:acquire)
      end

      def consumer_count : UInt32
        @has_client.value ? 1u32 : 0u32
      end

      def message_count : UInt32
        @msg_store.size.to_u32
      end

      def exclusive? : Bool
        false
      end

      def arguments : AMQP::Table
        ARGUMENTS
      end

      def close : Bool
        return false if @closed.swap(true)
        # Interrupt a blocked write before waiting for the store lock.
        client.try &.force_close
        @has_capacity.close
        @has_client.close
        @paused.close
        @msg_store_lock.synchronize do
          @client.set(nil, :release)
          @delivery_confirm.try &.close
          @msg_store.close
        end
        true
      end

      def delete : Bool
        close
        @vhost.synchronize_definitions do
          return false unless @vhost.session?(@name).same?(self)
          @vhost.delete_queue(@name)
          true
        end
      end

      # Called by the definitions store after it has removed the session.
      # Never leave a deleted session registered if unlinking a file fails.
      def delete_store : Nil
        close
        @msg_store_lock.synchronize { @msg_store.delete }
        @replicator.try do |r|
          r.delete_file(@metadata_file)
          @state_lock.synchronize { r.delete_file(@paused_file) }
        end
      end

      def clean_session?
        @auto_delete
      end

      private def deliver_loop
        delivered_bytes = 0_i32
        loop do
          break if closed?
          client = self.client
          if @msg_store.empty.value
            client.try &.flush
            next @msg_store.empty.when_false.receive?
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
          delivered_bytes &+= deliver_one(client).to_i32!
          if delivered_bytes > Config.instance.yield_each_delivered_bytes
            delivered_bytes = 0
            client.flush
            Fiber.yield
          end
        rescue ex : MessageStore::Error
          # The client stays connected: it would only reconnect to the same store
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
      private def pause_on_store_error(ex : MessageStore::Error) : Nil
        @store_errors.add(1, :release)
        failed = @msg_store.failed?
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

      private def refresh_capacity : Nil
        @has_capacity.swap(@ids.in_flight < Config.instance.max_inflight_messages)
      end

      def client : MQTT::Client?
        @client.get(:acquire)
      end

      def client=(client : MQTT::Client?)
        @msg_store_lock.synchronize { attach(client) }
        # The session can close while the broker writes CONNACK.
        client.try &.force_close if closed?
      end

      # Detaches *client*, unless another connection has replaced it
      def detach(client : MQTT::Client) : Nil
        finish_receipts(client) if durable?
        @msg_store_lock.synchronize do
          attach(nil) if self.client.same?(client)
        end
      end

      # The reader is done, but the writer may have stopped before its
      # first confirmation. Finish recording routed publishes before a
      # takeover. Never wait for disk while holding the session lock.
      private def finish_receipts(client : Client) : Nil
        return unless @msg_store_lock.synchronize { !closed? && self.client.same?(client) && @ids.pending_receipts? }
        @vhost.persister.sync_marked
        @msg_store_lock.synchronize do
          @ids.record_pending_receipts if !closed? && self.client.same?(client)
        end
      rescue ex
        # The in-memory reservations still suppress retries on reconnect.
        @log.error(exception: ex) { "Could not finish recording incoming QoS 2 packet IDs" }
      end

      private def attach(client : MQTT::Client?)
        return if closed?
        @last_get_time = RoughTime.instant

        # A clean session carries nothing between connections [MQTT-3.1.2-6]. A
        # persistent one requeues what it owes and remembers the packet ids, to
        # resend under the ids the client already knows [MQTT-4.4.0-1].
        @ids.requeue { |sp| @msg_store.requeue(sp) } unless clean_session?
        @unacked_count.set(0, :release)
        @unacked_bytesize.set(0, :release)
        refresh_capacity

        if client
          @client.set(client, :release)
          @ids.each_pubrel { |id| client.queue_pubrel(id) }
          @has_client.set(true)
        else
          # A nil client makes the delivery fiber wait on this signal.
          # Deactivate it first so the fiber cannot spin while close yields.
          @has_client.set(false)
          @client.set(nil, :release)
          @delivery_confirm.try &.close
          @delivery_confirm = nil
          @ids.release_mapping
        end
        if client && (username = client.user.name) != @permission_context.username
          @permission_context = PermissionService::Context.new(username, @client_id)
          write_metadata_file(username)
        end

        @log.debug { "client set to '#{client.try &.name}'" }
      end

      def durable?
        !clean_session?
      end

      # The .metadata file is to a session what .queue is to a queue: it names
      # the owner of a data directory. It also holds the last attached username.
      # Anything that is not a JSON object with a string username is treated
      # as an unknown user; a bad file must never stop the session from loading.
      private def read_metadata_file : String?
        JSON.parse(File.read(@metadata_file)).as_h?.try(&.["username"]?).try(&.as_s?)
      rescue ex : JSON::ParseException | IO::Error
        @log.warn(exception: ex) { "Could not read #{@metadata_file}, session user unknown until a client connects" }
        nil
      end

      # Written to a temporary file and renamed into place, so it's never read
      # half written. A crash before the next confirm can lose it, which leaves
      # the user unknown until a client connects, as with an unreadable file.
      private def write_metadata_file(username : String?) : Nil
        tmp = "#{@metadata_file}.tmp"
        begin
          File.write(tmp, {name: @name, client_id: @client_id, username: username}.to_json.to_slice)
          File.rename(tmp, @metadata_file)
        rescue ex
          File.delete?(tmp)
          raise ex
        end
        return unless durable?
        @replicator.try &.replace_file(@metadata_file)
        @vhost.persister.mark_dirty(@metadata_file)
        @vhost.persister.mark_dirty(File.dirname(@metadata_file))
      end

      # A concurrent API deletion can make the bind fail.
      # @subscriptions is only written under the definitions lock, by the MQTT
      # exchange, so the lookup and the bind it decides on happen under it too
      def subscribe(tf, qos) : Bool
        @vhost.synchronize_definitions do
          return false if closed? || !@vhost.session?(@name).same?(self)
          if current = @subscriptions[tf]?
            next true if current == qos
            unbind(tf, MQTT.qos_arguments(current))
          end
          @vhost.bind_queue(@name, EXCHANGE, tf, MQTT.qos_arguments(qos))
        end
      end

      def unsubscribe(tf)
        @vhost.synchronize_definitions do
          return if closed? || !@vhost.session?(@name).same?(self)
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

      # Called by the MQTT exchange for every binding, whether from a
      # SUBSCRIBE, the HTTP API, a definitions import or a restore at startup
      protected def subscription_bound(filter : String, qos : UInt8) : Nil
        @subscriptions[filter] = qos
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
        return false if closed?
        @msg_store_lock.synchronize do
          # The session may have closed while this publisher waited.
          return false if closed? || @msg_store.failed?
          unless @permission_service.can_read?(@permission_context, msg.routing_key)
            @log.debug { "Message refused: no topic permission rule allows user '#{@permission_context.username}' to read topic '#{msg.routing_key}'" }
            return false
          end
          return true if msg.properties.delivery_mode == 0 && client.nil?
          @msg_store.push(msg)
          drop_overflow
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

      # Keep just the MQTT fields while the journal syncs. An Envelope also
      # carries AMQP properties that the subscriber will never see.
      private struct Delivery
        getter position : SegmentPosition
        getter? redelivered : Bool
        @qos : UInt8
        @retain : Bool
        getter id : UInt16?
        @topic : String
        @payload : Bytes
        @segment : MFile

        def initialize(env : Envelope, @id : UInt16?)
          @position = env.segment_position
          @redelivered = env.redelivered
          @topic = env.message.routing_key
          @payload = env.message.body
          @qos = env.message.properties.delivery_mode || 0u8
          @retain = env.message.properties.headers.try(&.[RETAIN_HEADER]?) == true
          @segment = env.lease_segment
        end

        def packet : Protocol::Publish
          Protocol::Publish.new(topic: @topic, payload: @payload, packet_id: @id,
            dup: !@id.nil? && @redelivered, qos: @qos, retain: @retain)
        end

        def release : Nil
          @segment.release_lease
        end
      end

      # The pool keeps large batches off the stack in the common case.
      # Subscribers never wait for another connection to release a buffer.
      private struct DeliveryBatch
        LOCAL_SIZE =  64
        LIMIT      = 256

        private POOL = Sync::Exclusive.new(Array.new(32) { Slice(Delivery?).new(LIMIT, nil) }, :unchecked)

        @borrowed : Slice(Delivery?)?
        @size = 0

        def initialize(@entries : Slice(Delivery?))
        end

        def prepare?(ready : UInt32) : Bool
          return true if ready <= @entries.size || @entries.size == LIMIT
          buffer = POOL.lock(&.pop?) || return false
          @entries = buffer
          @borrowed = buffer
          true
        end

        def start(first : Delivery) : Nil
          @entries[0] = first
          @size = 1
        end

        def fill(& : -> Delivery?) : Nil
          while @size < @entries.size
            entry = yield || break
            @entries[@size] = entry
            @size += 1
          end
        end

        def each(& : Delivery ->) : Nil
          # Only the filled prefix of the stack buffer is initialized.
          @size.times { |i| yield @entries[i] || raise "Missing MQTT delivery" }
        end

        def release : Nil
          each &.release
          if buffer = @borrowed
            buffer.fill(nil, 0, @size)
            POOL.lock &.push(buffer)
          end
        end
      end

      # A late confirmation must stay with its original connection.
      @delivery_confirm : Persister::Confirmation?

      private def deliver_one(client : Client) : UInt64
        local = uninitialized StaticArray(Delivery?, DeliveryBatch::LOCAL_SIZE)
        deliver_batch(client, local.to_slice) || deliver_large_batch(client)
      end

      # Keep the extra stack pages off the common path. Under contention
      # each subscriber still books a full batch before the next disk sync.
      @[NoInline]
      private def deliver_large_batch(client : Client) : UInt64
        local = uninitialized StaticArray(Delivery?, DeliveryBatch::LIMIT)
        deliver_batch(client, local.to_slice) || raise "Insufficient MQTT batch capacity"
      end

      private def deliver_batch(client : Client, entries : Slice(Delivery?)) : UInt64?
        batch = DeliveryBatch.new(entries)
        confirm = @msg_store_lock.synchronize do
          return 0u64 if closed? || !self.client.same?(client)
          # On a pool miss, retry with a full stack buffer before shifting anything.
          return if durable? && !batch.prepare?(@msg_store.size)
          first = book_delivery || return 0u64
          batch.start(first)
          next unless durable? && first.id

          begin
            batch.fill { book_delivery(batch: true) if @has_capacity.value }
          rescue ex : MessageStore::Error
            # Finish the entries already booked before pausing.
            pause_on_store_error(ex)
          end
          @delivery_confirm ||= Persister::Confirmation.new
        end
        send_batch(client, batch, confirm)
      ensure
        batch.try &.release
      end

      private def send_batch(client : Client, batch : DeliveryBatch, confirm : Persister::Confirmation?) : UInt64
        if confirm
          return 0u64 unless confirm.sync(@vhost.persister)
          return 0u64 if closed? || !self.client.same?(client)
        end
        bytes = 0u64
        batch.each { |entry| bytes += send_delivery(client, entry) }
        bytes
      end

      # Shift, reserve the packet id and lease the mmap under the same lock.
      private def book_delivery(*, batch = false) : Delivery?
        env = @msg_store.shift_delivery?(batch) || return
        qos = env.message.properties.delivery_mode || 0u8
        return Delivery.new(env, nil) if qos.zero?
        sp = env.segment_position
        unless reservation = @msg_store.reserve_delivery(env, qos)
          @msg_store.requeue(sp)
          @has_capacity.set(false)
          return
        end
        id, resend = reservation
        env = env.as_redelivered if resend
        @unacked_count.add(1, :relaxed)
        @unacked_bytesize.add(sp.bytesize, :relaxed)
        refresh_capacity
        Delivery.new(env, id)
      end

      private def send_delivery(client : Client, delivery : Delivery) : UInt32
        # A subscriber can finish an earlier attempt during the sync.
        if delivery.redelivered? && (id = delivery.id)
          return 0u32 unless @msg_store_lock.synchronize { @ids.outgoing?(id).try(&.phase.awaiting_ack?) }
        end
        sp = delivery.position
        begin
          client.send(delivery.packet, flush: false)
        rescue ex
          # Detach requeues all deliveries with packet ids.
          @msg_store_lock.synchronize { @msg_store.requeue(sp) } unless delivery.id
          raise ex
        end
        delete_message(sp) unless delivery.id
        if delivery.redelivered?
          @redeliver_count.add(1, :relaxed)
        elsif delivery.id
          @deliver_count.add(1, :relaxed)
        else
          @deliver_no_ack_count.add(1, :relaxed)
        end
        sp.bytesize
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

      # Routing may enter other sessions, including our own. Keep the
      # store lock off that path. Only one reader owns this session at a time.
      def receive_publish(id : UInt16, & : -> Bool) : Bool
        @msg_store_lock.synchronize do
          return false if closed?
          return true unless @ids.reserve_publish(id)
        end
        begin
          routed = yield
        ensure
          @msg_store_lock.synchronize do
            unless closed?
              routed ? @ids.routed(id) : @ids.cancel_publish(id)
            end
          end
        end
      end

      # The writer calls this only for publishes covered by a completed
      # drain. A late writer must never record a replacement client's IDs.
      def record_receipts(client : Client, ids : Array(UInt16)) : Bool
        @msg_store_lock.synchronize do
          raise IO::Error.new("Publisher detached") if closed? || !self.client.same?(client)
          changed = false
          ids.each { |id| changed = true if @ids.record_receipt(id) }
          changed
        end
      rescue ex
        @log.error(exception: ex) { "Could not record incoming QoS 2 packet IDs" }
        raise ex
      end

      def release_publish(id : UInt16) : Nil
        @msg_store_lock.synchronize { @ids.release(id) unless closed? }
      end

      def pubrec(id : UInt16) : Nil
        @msg_store_lock.synchronize do
          return if closed? || @msg_store.failed?
          return client.try &.queue_pubrel(id) if @ids.outgoing?(id).try &.released?
          settle(id, 2u8)
        end
      end

      def ack(packet : Protocol::PubAck | Protocol::PubComp) : Nil
        @msg_store_lock.synchronize do
          return if closed? || @msg_store.failed?
          if packet.is_a?(Protocol::PubComp)
            @ids.complete(packet.packet_id)
            refresh_capacity
          else
            settle(packet.packet_id, 1u8)
          end
        end
      end

      private def settle(id : UInt16, qos : UInt8) : Nil
        sp = @ids.acknowledge(id, qos) do |position, first_ack|
          # PUBACK is final. A failed PUBREC can still cause redelivery,
          # so only count it once the payload has actually been removed.
          count_ack(position) if qos == 1 && first_ack
          @msg_store.delete(position)
          count_ack(position) if qos == 2
        end
        return unless sp
        @msg_store.mark_delete_dirty(sp)
        refresh_capacity
        client.try &.queue_pubrel(id) if qos == 2
      rescue ex : MessageStore::PartialDeleteError
        # The ack is already on disk. A second delete can corrupt the segment.
        @log.error(exception: ex) { "Closing session after a partial message deletion" }
        close
      rescue ex : MessageStore::Error
        pause_on_store_error(ex)
      end

      private def count_ack(position : SegmentPosition) : Nil
        @ack_count.add(1, :relaxed)
        @unacked_count.sub(1, :relaxed)
        @unacked_bytesize.sub(position.bytesize, :relaxed)
      end

      private def dropped(sp : SegmentPosition) : Nil
        @ids.dropped(sp) do |id, qos|
          @msg_store.mark_delete_dirty(sp)
          client.try &.queue_pubrel(id) if qos == 2
          refresh_capacity
        end
      end

      private def delete_message(sp : SegmentPosition) : Nil
        @msg_store_lock.synchronize do
          @msg_store.delete(sp)
        end
      end

      private def drop_overflow : Nil
        limit, bytes = @max_length, @max_length_bytes
        return unless limit || bytes
        @msg_store_lock.synchronize do
          return if @msg_store.failed?
          while (limit && @msg_store.size > limit) || (bytes && @msg_store.bytesize > bytes)
            break if @msg_store.purge(1) { |sp| dropped(sp) }.zero?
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
          if @msg_store.failed?
            raise LavinMQ::Error::PreconditionFailed.new("Message data in session '#{@name}' can't be read, it can't be resumed. #{unreadable_advice}")
          end
          @store_error_logged = false
          true
        end
        return unless resume
        # The limits first, which a store error can have stopped: nothing is
        # delivered that they would drop
        errors = @store_errors.get(:acquire)
        @msg_store_lock.synchronize do
          @ids.each_pending_delete { |id, qos| settle(id, qos) unless @msg_store.failed? }
        end
        drop_overflow
        resumed = @state_lock.synchronize do
          # Not if a store error came meanwhile, from the limits or another
          # path, the store failed, or an operator paused it
          next false if closed? || @msg_store.failed? || File.exists?(@paused_file)
          next false unless @store_errors.get(:acquire) == errors
          @paused.set(false)
          true
        end
        @log.info { "Resumed" } if resumed
      end

      def state : QueueState
        return QueueState::Closed if closed?
        return QueueState::Failed if @msg_store.failed? # until it's deleted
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
          # What can be read can't be told from what can't, so the session has
          # to be deleted
          raise_unreadable if @msg_store.failed?
          purged = @msg_store.purge(max_count) { |sp| dropped(sp) }
          raise_unreadable if @msg_store.failed?
          purged
        end
        @log.info { "Purged #{count} messages" }
        count
      rescue ex : MessageStore::Error
        pause_on_store_error(ex)
        # The purge reached data that can't be read
        raise_unreadable if @msg_store.failed?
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
        !(@msg_store.empty? && !@has_client.value)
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
        {
          name:                         @name,
          durable:                      durable?,
          exclusive:                    false,
          auto_delete:                  @auto_delete,
          arguments:                    NamedTuple.new, # "empty" AMQP::Table
          consumers:                    consumer_count,
          vhost:                        @vhost.name,
          messages:                     @msg_store.size + stats[:messages_unacknowledged],
          total_bytes:                  @msg_store.bytesize + stats[:message_bytes_unacknowledged],
          messages_persistent:          durable? ? @msg_store.size + stats[:messages_unacknowledged] : 0,
          ready:                        @msg_store.size,
          messages_ready:               @msg_store.size,
          ready_bytes:                  @msg_store.bytesize,
          message_bytes_ready:          @msg_store.bytesize,
          ready_avg_bytes:              @msg_store.avg_bytesize,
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
