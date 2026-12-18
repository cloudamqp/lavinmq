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
require "./qos2_journal"
require "./packet_ids"
require "./session_delivery"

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
      @msg_store_lock = Mutex.new(:reentrant)
      @msg_store : SessionMessageStore?
      @data_dir : String
      @packet_ids = PacketIds.new
      @metadata : ::Log::Metadata
      @closed = Atomic(Bool).new(false)
      @deleted = Atomic(Bool).new(false)
      @deliver_loop_started = false
      @client : MQTT::Client? = nil
      @journal : QoS2Journal?
      @journal_path : String
      @recovery_error : Symbol?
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
        @data_dir = data_dir
        created = durable? && !Dir.exists?(data_dir)
        Dir.mkdir_p(data_dir)
        # Like a queue's, the directory's entry is fsynced with the next
        # confirm, see Queue#make_data_dir
        @vhost.persister.mark_dirty(@vhost.data_dir) if created
        @replicator = durable? ? @vhost.@replicator : nil
        @journal_path = File.join(data_dir, "qos2")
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

        recover if durable? && !created
      end

      private def recover : Nil
        segments = Dir.children(@data_dir).any?(&.starts_with?("msgs."))
        recover_journal(segments) if File.exists?(@journal_path)
        # Even a quarantined queue must register all its segments and acks
        # for full sync. Assume mixed-segment retirement if replay failed.
        if segments && !@msg_store && @recovery_error != :store
          recover_store(!!@recovery_error || !!@journal.try(&.outbound?))
        end
        return unless @recovery_error == :store
        # The store closed any partial mappings. Advertise the immutable
        # files by path, including those it never reached. A read error
        # during full sync must abort the join.
        if replica = @replicator
          Dir.each_child(@data_dir) do |name|
            next unless name.starts_with?("msgs.") || name.starts_with?("acks.") || name.starts_with?("meta.")
            replica.register_file(File.join(@data_dir, name))
          end
        end
      end

      private def recover_store(durable_acks)
        message_store(durable_acks: durable_acks)
      rescue ex
        @recovery_error = :store
        @paused.set(true)
        @log.error(exception: ex) { "Cannot open message store for #{@name}. #{recovery_advice}" }
        nil
      end

      private def recover_journal(segments) : Nil
        log = QoS2Journal.new(@journal_path, @vhost.persister, @replicator)
        log.open do |id, sp|
          raise IO::Error.new("Missing MQTT message store") unless segments
          store = @msg_store || recover_store(true) || raise IO::Error.new("Cannot open MQTT message store")
          restore_delivery(store, id, sp)
        end
        @journal = log
      rescue ex
        @replicator.try &.register_file(@journal_path) if File.file?(@journal_path)
        return if @recovery_error == :store
        @recovery_error = :journal
        @log.error(exception: ex) { "Cannot recover journal for #{@name}. #{recovery_advice}" }
        @paused.set(true)
      end

      # A publish-only session does not need a segment or delivery fiber.
      # Created on recovery or first binding, under the store lock.
      private def message_store(durable_acks = !!@journal.try(&.outbound?)) : SessionMessageStore
        if store = @msg_store
          return store
        end
        store = SessionMessageStore.new(@data_dir, @replicator, durable?, metadata: @metadata,
          persister: @vhost.persister, durable_acks: durable_acks)
        @msg_store = store
        if store.failed?
          @log.error { "Failed, message data can't be loaded. #{unreadable_advice}" }
          @failure_logged = true
          @paused.set(true)
        end
        store
      end

      private def start_delivery : Nil
        return if @deliver_loop_started || !@client
        store = @msg_store || return
        return if store.empty? || store_failed?
        @deliver_loop_started = true
        spawn deliver_loop(store), name: "Session#deliver_loop"
      end

      private def journal : QoS2Journal
        raise IO::Error.new("Session unavailable") if closed? || recovery_failed?
        @journal ||= QoS2Journal.new(@journal_path, @vhost.persister, @replicator).tap do |log|
          log.open { raise IO::Error.new("Unexpected live MQTT delivery") }
        end
      end

      def held?(id) : Bool
        @msg_store_lock.synchronize { !!@journal.try(&.held?(id)) }
      end

      # check_publish skips unpaused sessions. If the reader leaves a journal
      # failed, pause before releasing the store lock. A retryable open
      # error leaves the journal healthy.
      private def with_journal_write(&)
        @msg_store_lock.synchronize do
          yield
        rescue ex
          if @journal.try(&.failed?)
            @state_lock.synchronize { @paused.set(true) unless closed? }
          end
          raise ex
        end
      end

      # One reader per session, including during takeover. Don't nest locks
      # between sessions when routing to another subscriber (or ourselves).
      def receive(client, id, & : ->) : Nil
        with_journal_write do
          raise ClosedError.new unless @client.same?(client)
          log = journal
          return if log.held?(id)
          raise PublishRefused.new("Too many outstanding publishes") if log.size >= Config.instance.max_awaiting_pubrel
          log.prepare
        end
        yield
        with_journal_write { journal.receive(id) }
      end

      def release(client, ids) : Nil
        with_journal_write do
          raise ClosedError.new if closed? || recovery_failed? || !@client.same?(client)
          @journal.try &.release(ids)
        end
      end

      private def restore_delivery(store, id, sp)
        case store.binding(sp)
        in .live?
          raise IO::Error.new("Duplicate MQTT delivery position") if @packet_ids.resend(sp)
          @packet_ids.restore(id, sp)
        in .released?
          @packet_ids.release(id)
        in .corrupt?
          raise IO::Error.new("Cannot recover MQTT packet #{id} at #{sp}")
        end
      end

      def closed?
        @closed.get(:acquire)
      end

      def consumer_count : UInt32
        client.nil? ? 0u32 : 1u32
      end

      def message_count : UInt32
        @msg_store_lock.synchronize { @msg_store.try(&.size.to_u32) || 0u32 }
      end

      def exclusive? : Bool
        false
      end

      def arguments : AMQP::Table
        ARGUMENTS
      end

      def close : Bool
        return false if @closed.swap(true)
        @has_capacity.close
        @has_client.close
        @paused.close
        @msg_store_lock.synchronize do
          @journal.try &.close
          @outbound.try &.close
          @msg_store.try &.close
          # Never wait for the reader under a session or definitions lock.
          if client = @client
            spawn(name: "MQTT session #{@name} close client") do
              # A normal close lets the current leased send finish. An
              # explicit delete must also interrupt a blocked socket.
              client.flush unless @deleted.get
            rescue IO::Error | OpenSSL::SSL::Error
            ensure
              client.close("Session closed")
            end
          end
        end
        true
      end

      def delete : Bool
        close if clean_session?
        @vhost.delete_queue(@name, expected: self)
      end

      # Called once, after the definition has been removed. The definitions
      # store reserves the name until this method returns.
      def dispose : Nil
        @deleted.set(true)
        if recovery_failed?
          @log.warn { "Deleting failed session #{@name} discards #{message_count} queued messages and pending packet IDs" }
        end
        close
        @vhost.persister.flush_unlinks(@data_dir) if durable?
        @msg_store_lock.synchronize do
          @msg_store.try &.delete
          @replicator.try &.delete_dir(@data_dir) if @recovery_error == :store
          FileUtils.rm_rf(@data_dir) unless @msg_store
        end
        @replicator.try do |r|
          # A failed first append can register the path before assigning
          # @journal. Deletion on the replica is idempotent.
          r.delete_file(@journal_path)
          r.delete_file(@metadata_file)
          # Under the lock, so a concurrent #pause! can't replicate the file
          # after this delete. Removed locally with the store's directory.
          @state_lock.synchronize { r.delete_file(@paused_file) }
        end
      end

      def unavailable? : Bool
        @msg_store_lock.synchronize { closed? || recovery_failed? }
      end

      def clean_session?
        @auto_delete
      end

      # Nothing more is delivered when the message store fails. Publishes are
      # still stored, unless the store has data it can't read, see #publish.
      # Resume retries temporary errors. Ambiguous writes require recovery
      # on restart. Only an operator pause is persisted.
      private def pause_on_store_error(ex : MessageStore::Error) : Nil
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
            if recovery_failed?
              "Journal failure in #{@name}. #{recovery_advice}"
            elsif failed
              "Failed, message data can't be read. #{unreadable_advice}"
            else
              "Paused due to a temporary message store error, resume the session to try again"
            end
          end
        else
          @log.debug(exception: ex) { "Message store error while paused" }
        end
      end

      private def recovery_failed? : Bool
        !!@recovery_error || !!@journal.try(&.failed?)
      end

      private def store_failed? : Bool
        recovery_failed? || !!@msg_store.try(&.failed?)
      end

      def client : MQTT::Client?
        @msg_store_lock.synchronize { @client }
      end

      def client=(client : MQTT::Client?)
        @msg_store_lock.synchronize { attach(client) }
      end

      # Detaches *client*, unless another connection has replaced it
      def detach(client : MQTT::Client) : Nil
        @msg_store_lock.synchronize do
          return unless @client.same?(client)
          @journal.try &.close
          attach(nil)
        end
      end

      private def attach(client : MQTT::Client?)
        return if closed?
        @last_get_time = RoughTime.instant

        if durable? && (store = @msg_store)
          @packet_ids.requeue(store)
        end
        @retry_deletes.try &.clear
        @unacked_count.set(0, :release)
        @unacked_bytesize.set(0, :release)
        @client = client
        @delivery_batch = nil unless client
        @replaying = 0
        if client
          client.session = self
          unless store_failed?
            @packet_ids.each_release do |id|
              @replaying += 1
              client.enqueue_reply(Client::Reply::Replay, id)
            end
          end
          # This connection already received its replies before subscribing.
          client.take_unknown_ids { |id| @packet_ids.reserve_unknown(id) }
        end
        refresh_capacity
        @has_client.set(!client.nil?)
        start_delivery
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
        @msg_store_lock.synchronize { message_store unless closed? || @recovery_error }
        @subscriptions[filter] = qos
      end

      protected def subscription_unbound(filter : String) : Nil
        @subscriptions.delete(filter)
      end

      protected def clear_subscriptions : Nil
        @subscriptions.clear
      end

      def check_publish(msg : Message, qos : UInt8, filter : String, ctx : PublishContext) : Nil
        # Recovery failures always pause delivery. Only inspect a paused
        # session under its lock, and never hold it across another enqueue.
        return unless @paused.value
        @msg_store_lock.synchronize do
          return unless store_failed?
          return if closed? || @deleted.get || (!@client && (qos.zero? || msg.properties.delivery_mode == 0))
          return unless @permission_service.can_read?(@permission_context, msg.routing_key)
          # A skip or safe QoS 1 buffer is fine. Only a refusal raises.
          can_buffer_after_failure?(msg, ctx.qos2?, ctx)
        end
      end

      def deliver(msg : Message, filter : String, ctx : PublishContext) : Bool
        publish(msg, ctx.qos2?)
      end

      # Returns whether the message was accepted, so the exchange only counts
      # deliveries that happened.
      def publish(msg : Message, qos2 = false) : Bool
        @msg_store_lock.synchronize do
          return false if closed? || @deleted.get
          return false unless @permission_service.can_read?(@permission_context, msg.routing_key)
          return true if msg.properties.delivery_mode == 0 && @client.nil?
          return false if store_failed? && !can_buffer_after_failure?(msg, qos2)
          message_store.push(msg)
          drop_overflow
          start_delivery unless @deliver_loop_started
        end
        @publish_count.add(1, :relaxed)
        true
      end

      # After an ambiguous runtime append, a healthy queue can still
      # accept QoS 1 for delivery after recovery. Never append over a
      # missing binding on disk or evict an unknown reservation.
      private def can_buffer_after_failure?(msg, qos2, ctx = nil) : Bool
        if qos2 || msg.properties.delivery_mode == 2 || @recovery_error == :store
          raise IO::Error.new("Cannot enqueue in failed MQTT session #{@name}")
        end
        # No QoS 2 receipt depends on this copy. Skip a quarantined
        # journal just like an unreadable queue, without touching its IDs.
        return false if @recovery_error == :journal || @msg_store.try(&.failed?)
        check_buffer_limits(msg, ctx) if @max_length || @max_length_bytes
        true
      end

      private def check_buffer_limits(msg, ctx) : Nil
        count, bytes = ctx.try(&.count_copy(self, msg.bytesize)) || {0u32, 0u64}
        if message_store.size.to_u64 + count >= (@max_length || Int64::MAX) ||
           message_store.bytesize + bytes + msg.bytesize > (@max_length_bytes || Int64::MAX)
          raise IO::Error.new("Cannot enforce queue limits with failed MQTT journal #{@name}")
        end
      end

      def bindings
        @vhost.queue_bindings(self)
      end

      private def unbind(rk, arguments)
        @vhost.unbind_queue(@name, EXCHANGE, rk, arguments || AMQP::Table.new)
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

      private def drop_overflow : Nil
        return unless @max_length || @max_length_bytes
        @msg_store_lock.synchronize do
          store = @msg_store || return
          return if store_failed?
          while store.size > (@max_length || Int64::MAX) || store.bytesize > (@max_length_bytes || Int64::MAX)
            break unless discard(store)
          end
        end
      rescue ex : MessageStore::Error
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
          if recovery_failed?
            raise LavinMQ::Error::PreconditionFailed.new("Cannot recover #{@name}. #{recovery_advice}")
          end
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
        retry_deletes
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
          # An ambiguous binding may still reserve a queued position.
          raise_unreadable if store_failed?
          store = @msg_store || return 0u32
          purged = 0u32
          while purged < max_count && discard(store)
            purged += 1
            Fiber.yield if purged % 1024 == 0
          end
          raise_unreadable if store_failed?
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

      private def recovery_advice
        source = @recovery_error == :store ? "message store" : "journal"
        "Check storage and restart to recover the #{source}. Deleting the session discards queued messages."
      end

      private def unreadable_advice : String
        MessageStore::UnreadableError.advice("session")
      end

      # A purge can be the first operation to encounter unreadable data.
      private def raise_unreadable : NoReturn
        @state_lock.synchronize { @paused.set(true) unless closed? }
        if recovery_failed?
          raise LavinMQ::Error::PreconditionFailed.new("Cannot recover #{@name}. #{recovery_advice}")
        end
        raise LavinMQ::Error::PreconditionFailed.new("Message data in session '#{@name}' can't be read. #{unreadable_advice}")
      end

      def in_use? : Bool
        !message_count.zero? || !client.nil?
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
        bytes = @msg_store.try(&.bytesize) || 0u64
        avg = @msg_store.try(&.avg_bytesize) || 0u32
        {
          name:                         @name,
          durable:                      durable?,
          exclusive:                    false,
          auto_delete:                  @auto_delete,
          arguments:                    NamedTuple.new, # "empty" AMQP::Table
          consumers:                    consumer_count,
          vhost:                        @vhost.name,
          messages:                     ready + stats[:messages_unacknowledged],
          total_bytes:                  bytes + stats[:message_bytes_unacknowledged],
          messages_persistent:          durable? ? ready + stats[:messages_unacknowledged] : 0,
          ready:                        ready,
          messages_ready:               ready,
          ready_bytes:                  bytes,
          message_bytes_ready:          bytes,
          ready_avg_bytes:              avg,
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
