require "digest/sha1"
require "./protocol"
require "./publish_headers"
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
require "./pending_will"

module LavinMQ
  module MQTT
    class Session
      class ClosedError < MQTT::Error; end

      include SortableJSON
      include PolicyTarget
      include AMQP::QueueStats
      include MQTT::Subscriber
      include Persister::ConfirmTarget
      Log = ::LavinMQ::Log.for "mqtt.session"

      ARGUMENTS = AMQP::Table.new({"x-queue-type" => "mqtt"})
      # The arguments a session actually acts on, reported as `effective_arguments`
      # over the HTTP API. Both are honoured whether declared by a client or read
      # back from the definitions file.
      EFFECTIVE_ARGS = {"x-queue-type", SESSION_EXPIRY_ARG}

      # Per-instance, not the ARGUMENTS constant: definitions_store persists a
      # session as a Queue::Declare frame carrying this table, so it is the only
      # place session state can survive a restart. Never mutated, so sharing the
      # constant as the default is safe - but it MUST keep x-queue-type, or
      # QueueFactory rebuilds the session as a plain AMQP queue on the next boot.
      @arguments : AMQP::Table

      getter name : String
      getter vhost : VHost
      getter? internal = false
      # Seconds the session outlives its connection [MQTT-3.1.2.11.2]. 0 means it
      # ends when the connection closes, UInt32::MAX means it never expires.
      # Single source for auto_delete? and the expiry clock.
      getter session_expiry_interval : UInt32

      # Derived from the interval once, at construction: it selects the data dir,
      # the replicator and the message store's durability, none of which can be
      # re-derived once that store exists.
      @durable : Bool

      @max_length : Int64? = nil
      @max_length_bytes : Int64? = nil
      # Keep packet id transitions and their message store operations atomic.
      # Store and log appends can wait for replication while we hold this lock.
      # Release it before writing to a client or waiting for the persister.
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
      # Set by `arm_will`, published by this session's fiber (§3.1.3.2.2).
      getter pending_will : PendingWill? = nil
      # A connection for this client id is registered but not attached yet
      # (`Broker#add_client_locked`, then `Client#run`). Expiry waits for it:
      # a session is only deleted under the client-id lock (rule 1 in broker.cr).
      @resuming = BoolChannel.new(false)
      # The expiry clock of the current offline window, fixed when it starts:
      # neither a will firing mid-wait nor a resuming connection narrowing the
      # interval before it attaches may move it.
      @offline_since = Time.instant
      @offline_ttl : UInt32
      # This session's topic filters and their QoS, kept by the MQTT exchange
      # as it binds and unbinds them, so finding a session's subscriptions
      # doesn't walk every subscription in the vhost
      @subscriptions = Hash(String, SubscriptionOptions).new
      # Outbound ids belong to deliveries to the subscriber. [MQTT-4.3.2-1] [MQTT-4.3.3-1]
      @packet_ids = OutboundPacketIds.new
      # Reserve each inbound QoS 2 id before routing. Until PUBREL, a repeated
      # PUBLISH gets another PUBREC without routing again. [MQTT-4.3.3-2]
      # Clean sessions also need this set, even though they have no log.
      @awaiting_pubrel = Set(UInt16).new
      # Only durable sessions keep packet ids across connections. [MQTT-3.1.2-6]
      @packet_id_log : PacketIdLog?
      # Only the delivery loop waits here for confirmation that the outbound
      # packet ids are durable. A subscriber that remembers an id we lost
      # would discard the next message sent under that id. [MQTT-4.3.3-2]
      @durable_mailbox : ::Channel(UInt64)?
      @durable_seq = 0u64
      # The delivery loop reuses this buffer across batches.
      @batch = Array(Delivery).new
      # A stopped persister cannot confirm any more deliveries.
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

      # Registered sessions appear in the definitions and the API and count
      # towards max-queues. See Sessions#register.
      getter? registered : Bool

      protected def initialize(@vhost : VHost,
                               @name : String,
                               auto_delete = false,
                               arguments : ::AMQ::Protocol::Table = ARGUMENTS,
                               @registered = true)
        @arguments = arguments
        @session_expiry_interval = self.class.expiry_from(@name, arguments, auto_delete)
        @offline_ttl = @session_expiry_interval
        @durable = !@session_expiry_interval.zero?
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
          # Defer file creation until the first QoS 2 publish registers the session.
          @packet_id_log = PacketIdLog.new(File.join(@data_dir, "packet_ids.log"), @replicator, @vhost.persister, read_file: false)
        end
      end

      # Wait for registration before reading the session directory. Until
      # then it may belong to a same-named queue that is being deleted.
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

      # Close an unreadable session so the rest of the vhost can load.
      # Broker#add_client_locked refuses attempts to resume a closed session.
      private def load_state : Nil
        # The store first, as it registers its files with the replicator
        @msg_store = open_msg_store if segments_on_disk?
        if durable?
          log = @packet_id_log ||= PacketIdLog.new(File.join(@data_dir, "packet_ids.log"), @replicator, @vhost.persister,
            after_reboot: @vhost.loading_after_reboot?)
          @awaiting_pubrel.concat(log.awaiting_pubrel)
        end
        restore_outbound_deliveries
        ensure_deliver_loop if message_count.positive? || expires?
      rescue ex
        @log.error(exception: ex) { "Failed to load session, closing it" }
        # If recovery failed after a reboot, the next startup must retry it
        # even if the host hasn't rebooted again.
        @vhost.recovery_incomplete! if durable? && @vhost.loading_after_reboot?
        close_unloaded
      end

      # Register even the files we couldn't load. Otherwise a full sync
      # would delete the follower's copies.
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

      # The first subscription creates the store in #subscription_bound.
      # Creating it here would put that cost on the publish path.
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

      # Creating a store always creates its first segment.
      private def segments_on_disk? : Bool
        # Avoid raising on every CONNECT for a new session.
        return false unless Dir.exists?(@data_dir)
        Dir.children(@data_dir).any?(&.starts_with?("msgs."))
      rescue File::NotFoundError
        false
      end

      # Start the delivery fiber on the first message so idle sessions don't
      # need a stack mapping. Only this fiber can produce deliveries to requeue.
      private def ensure_deliver_loop : Nil
        return if @deliver_loop_started
        @deliver_loop_started = true
        spawn deliver_loop, name: "Session#deliver_loop"
      end

      def closed?
        @closed.get(:acquire)
      end

      # Restore outstanding QoS 2 deliveries after a restart. Resend each
      # message with its original id. If the message is already gone,
      # resend only PUBREL. [MQTT-4.4.0-1]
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
        @client.nil? ? 0u32 : 1u32
      end

      def message_count : UInt32
        @msg_store.try(&.size.to_u32) || 0u32
      end

      def exclusive? : Bool
        false
      end

      def arguments : AMQP::Table
        @arguments
      end

      # The argument wins when usable. Bounds-checked rather than cast, and warned
      # about rather than swallowed, because an AMQP client can declare mqtt.<id>
      # by hand with any int type in there - or something that is not an int.
      #
      # Without a usable one, fall back to what the declare flag meant before
      # Session Expiry Interval existed - auto_delete was clean_session, so a
      # durable session meant "keep forever". That covers both a definitions file
      # written by an older LavinMQ and a caller declaring a session directly.
      protected def self.expiry_from(name : String,
                                     arguments : ::AMQ::Protocol::Table,
                                     auto_delete : Bool) : UInt32
        v = arguments[SESSION_EXPIRY_ARG]?
        if v.is_a?(Int)
          return v.to_u32 if v >= 0 && v <= UInt32::MAX
          Log.warn { "#{name}: ignoring out-of-range #{SESSION_EXPIRY_ARG}=#{v}" }
        elsif !v.nil?
          Log.warn { "#{name}: ignoring non-integer #{SESSION_EXPIRY_ARG}=#{v.inspect}" }
        end
        auto_delete ? 0u32 : UInt32::MAX
      end

      def close : Bool
        return false if @closed.swap(true)
        # Once the session closes we can no longer persist its QoS 2 ids.
        # Disconnect the client before it can receive more PUBRECs.
        @client.try &.force_close
        @has_capacity.close
        @has_client.close
        @paused.close
        @resuming.close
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
          # Close only the socket. We may hold the definitions lock while
          # the read fiber waits for it. Leaving the client's @closed flag
          # unset lets a takeover wait for that fiber to exit.
          if client = @client
            @log.info { "Session deleted, disconnecting client '#{client.name}'" }
            client.force_close
          end
          close
          # An attach waiting for the store lock may have replaced the
          # client while close was waiting for the same lock.
          if (late = @client) && !late.same?(client)
            @log.info { "Session deleted, disconnecting client '#{late.name}'" }
            late.force_close
          end
          # An unregistered session owns no files. An imported queue may
          # already be using this directory.
          return true unless @registered
          begin
            @msg_store_lock.synchronize do
              @msg_store.try &.delete
            end
            @packet_id_log.try &.delete
            # A session can have a packet id log without a message store.
            # Use rm_r so we can log failures.
            FileUtils.rm_r(@data_dir) if Dir.exists?(@data_dir)
          rescue ex
            # Remove the definition even on failure so a new session can
            # register the name and clean up any leftover files.
            @log.error(exception: ex) { "Failed to delete session files" }
          end
          # Remove all replicated files, including those from close_unloaded.
          # A stale log could otherwise restore old ids after failover.
          # Serialize this with pause! so it can't recreate the paused file.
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

      def auto_delete? : Bool
        @session_expiry_interval.zero?
      end

      # Whether the expiry clock has to run while no client is attached
      private def expires? : Bool
        !@session_expiry_interval.zero? && @session_expiry_interval != UInt32::MAX
      end

      # A reconnecting client may name a different interval, and so may its
      # DISCONNECT (§3.14.2.2.2). @arguments carries it, but the definitions
      # log has no update frame for an existing queue, so it only reaches disk at
      # the next compaction.
      #
      # auto_delete? and the expiry clock follow this; durable? deliberately does
      # not, so narrowing to 0 still writes a persisted deletion frame rather than
      # leaving the original declare to replay.
      def session_expiry_interval=(interval : UInt32) : Nil
        return if interval == @session_expiry_interval
        @session_expiry_interval = interval
        # clone, never mutate: @arguments may be the shared ARGUMENTS constant.
        args = @arguments.clone
        args[SESSION_EXPIRY_ARG] = interval
        @arguments = args
      end

      # Registration waits for any previous queue deletion under the
      # definitions lock. Sessions#register calls this immediately after
      # releasing that lock, without yielding.
      protected def registered! : Nil
        @registered = true
        load_from_disk
      end

      # ameba:disable Metrics/CyclomaticComplexity
      private def deliver_loop
        delivered_bytes = 0_i32
        loop do
          break if closed?
          # Above every `next`: `loop` is inlined, so a raise from a guard below
          # would leave the rescue holding the previous iteration's connection.
          # Client before store: an offline session has to park on @has_client,
          # both so the expiry clock runs and so it does not wake on a publish it
          # cannot deliver.
          client = @client
          next wait_for_client if client.nil?
          # Started for the expiry clock alone, so there may be no store yet.
          # The first publish starts the loop again.
          unless store = @msg_store
            @deliver_loop_started = false
            break
          end
          if store.empty?
            client.flush
            next wait_for_messages(store)
          end
          unless @has_capacity.value
            client.flush
            next @has_capacity.when_true.receive?
          end
          if @paused.value
            client.flush
            next @paused.when_false.receive?
          end
          deliver_batch do |pub_packet, bytesize|
            client.send(pub_packet, flush: false)
            # Per message, also within a QoS 2 batch
            if (delivered_bytes &+= bytesize) > Config.instance.yield_each_delivered_bytes
              delivered_bytes = 0
              client.flush
              Fiber.yield
            end
          end
          # No further QoS 2 delivery can complete without a confirm.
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
        # Every delete, expiry included, ends the loop here. The session has
        # ended, so a will still waiting out its delay is due [MQTT-3.1.2-8].
        # A plain close (shutdown) drops it (§3.1.2.5).
        publish_pending_will if deleting?
      end

      # Nothing more is delivered when the message store fails. Publishes are
      # still stored, unless the store has data it can't read, see #publish.
      # #resume! tries again, unless the store has data it can't read: then the
      # session has to be deleted. Like a queue's, this pause isn't kept over a
      # restart of the broker.
      private def pause_on_store_error(ex : MessageStore::Error | PacketIdLog::Error) : Nil
        if ex.is_a?(MessageStore::PartialDeleteError)
          # Only recovery can reconcile the recorded ack with the segment.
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

      # Recompute capacity under the store lock. A stale false could leave
      # the delivery loop waiting with no acknowledgements left to wake it.
      # On the delivery and ack paths, swap avoids taking both channel locks
      # when the value is unchanged.
      private def refresh_capacity : Nil
        @has_capacity.swap(@packet_ids.in_window < inflight_limit)
      end

      # The client's Receive Maximum caps unacknowledged QoS 1 and 2 PUBLISHes,
      # counting a QoS 2 one until PUBCOMP [MQTT-3.3.4-9], which is exactly what
      # the window counts. Our own limit still applies when it is lower.
      private def inflight_limit : UInt16
        limit = Config.instance.max_inflight_messages
        if (receive_maximum = @client.try(&.receive_maximum)) && receive_maximum < limit
          limit = receive_maximum
        end
        limit
      end

      # Parks until there is something to deliver. The detach arm matters: on its
      # own, a park on @msg_store.empty never wakes when the client leaves, so the
      # loop would never reach the top again to start the expiry clock.
      private def wait_for_messages(store : SessionMessageStore) : Nil
        select
        when store.empty.when_false.receive?
        when @has_client.when_false.receive?
        end
      end

      # Parks until a client attaches, the session expires, or a pending will
      # is due. This is the only place the expiry clock runs - exactly the
      # window in which the session has no connection (§3.1.2.11.2). Measured
      # from `@offline_since`, so re-entering the wait does not restart it.
      private def wait_for_client : Nil
        return wait_for_claim if @resuming.value
        ttl = @offline_ttl
        # 0 needs no timer: `Broker#remove_client` ends that session with its
        # connection, under the client-id lock.
        expires_at = @offline_since + ttl.seconds unless ttl.zero? || ttl == UInt32::MAX
        deadline = expires_at
        # A tie goes to expiry, which publishes the will on its way out.
        if (will_at = @pending_will.try &.deadline) && (deadline.nil? || will_at < deadline)
          deadline = will_at
        end
        if deadline.nil?
          @has_client.when_true.receive?
          return
        end
        select
        when @has_client.when_true.receive?
        when timeout({deadline - Time.instant, Time::Span.zero}.max)
          deadline == expires_at ? expire : publish_pending_will
        end
      end

      # Runs on the session's own fiber. `delete` closes @has_client and the
      # message store, so deliver_loop's `break if closed?` exits on the next
      # pass; the re-entrant q.delete from @vhost.delete_queue is a no-op via
      # @deleted.
      # Parks until the claiming connection attaches or goes away.
      private def wait_for_claim : Nil
        select
        when @has_client.when_true.receive?
        when @resuming.when_false.receive?
        end
      end

      private def expire : Nil
        # The timer can fire just before a reconnect claims the session, and
        # this fiber only runs after that connection's CONNACK.
        return if @resuming.value || @client
        @log.info { "Session expired after #{@session_expiry_interval}s offline" }
        delete
      end

      # The closing connection's delayed will. A deleted session has ended, so
      # the will is due now [MQTT-3.1.2-8]: this fiber may already have exited.
      def arm_will(will : PendingWill) : Nil
        if deleting?
          publish_will(will)
        else
          @pending_will = will
          # The timer runs in the deliver_loop, which a session with nothing
          # to deliver has not started
          ensure_deliver_loop
        end
      end

      # A connection opened for this session: it cancels the will
      # [MQTT-3.1.3-9] and holds off expiry until it attaches or goes away.
      def resume : Nil
        @pending_will = nil
        @resuming.set(true)
      end

      private def publish_pending_will : Nil
        will = @pending_will || return
        @pending_will = nil
        publish_will(will)
      end

      private def publish_will(will : PendingWill) : Nil
        # A fresh context: this fiber publishes no other way
        published = will.broker.publish(will.packet, @name, PublishContext.new)
        @log.warn { "Will publish refused, server low on disk space" } unless published
      rescue ex
        @log.warn { "Failed to publish will: #{ex.message}" }
      end

      def client : MQTT::Client?
        @client
      end

      # On takeover, Client#close waits for the old read fiber to exit before
      # the new client attaches. This lets us requeue outstanding deliveries
      # without racing an acknowledgement from the old connection.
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
        # Collect outstanding PUBRELs under the lock and queue them after releasing it.
        pubrels = Array(UInt16).new
        unknown_pubrecs = Array(UInt16).new
        @msg_store_lock.synchronize do
          # Requeue on detach as well as attach so a durable session keeps
          # the original ids across a disconnect. [MQTT-4.4.0-1]
          # A clean session ends with its connection. [MQTT-3.1.2-6]
          if durable?
            @packet_ids.requeue_all { |sp| msg_store.requeue(sp) }
          else
            @packet_ids.clear
          end
          @unacked_count.set(0, :release)
          @unacked_bytesize.set(0, :release)
          start_offline_window if client.nil?
          # Switch clients and collect PUBRELs together so concurrent PUBRECs
          # and drops always target the right connection.
          @client = client
          # After the assignment: the window depends on the client's Receive
          # Maximum.
          refresh_capacity
          if client
            @packet_ids.each_pubrel { |id, unknown| (unknown ? unknown_pubrecs : pubrels) << id }
          end
          @packet_id_log.try &.release_mapping unless client
        end
        resend_pubrels(client, pubrels, unknown_pubrecs) if client
        @resuming.set(false)
        @has_client.set(!client.nil?)
        start_offline_timers if client.nil?
        if client && (username = client.user.name) != @permission_context.username
          @permission_context = PermissionService::Context.new(username, @client_id)
        end
        persist_username if client

        @log.debug { "client set to '#{client.try &.name}'" }
      end

      # A detach, or a claim that ends without attaching, starts the offline
      # window with the interval of this moment: a DISCONNECT has applied its own.
      private def start_offline_window : Nil
        return unless @client || @resuming.value
        @offline_since = Time.instant
        @offline_ttl = @session_expiry_interval
      end

      # The expiry clock and a pending will's timer run in the deliver_loop,
      # which a session with nothing to deliver has not started
      private def start_offline_timers : Nil
        ensure_deliver_loop if @registered && (expires? || @pending_will)
      end

      # The ack writer waits for each deletion to become durable.
      # Client#run attaches after CONNACK. MQTT allows these PUBRELs
      # and replayed PUBLISHes in either order. [MQTT-4.4.0-1]
      private def resend_pubrels(client : MQTT::Client, pubrels : Array(UInt16), unknown_pubrecs : Array(UInt16)) : Nil
        unless pubrels.empty?
          @log.info { "resending #{pubrels.size} PUBREL" }
          pubrels.each { |id| client.queue_ack(Client::PendingAck::PacketType::PubRel, id) }
        end
        not_found = Protocol::PubRel::ReasonCode::PacketIdentifierNotFound.value
        unknown_pubrecs.each { |id| client.queue_ack(Client::PendingAck::PacketType::PubRel, id, reason: not_found) }
      end

      def durable? : Bool
        @durable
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

      # Offline routing uses the last subscriber's permissions after a
      # restart. We only need a username once the session has a subscription.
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

      # What a SUBSCRIBE did to the subscription for one topic filter
      enum SubscribeResult
        New
        # Existence is by topic filter alone: [MQTT-3.8.4-3] replaces a
        # subscription whose filter is identical, so a re-subscribe that
        # changes the QoS or the options is a replacement, not a new one.
        Replaced
        # A concurrent API deletion can make the bind fail
        Failed
      end

      # TODO: Check session identity under the definitions lock before binding.
      # @subscriptions is only written under the definitions lock, by the MQTT
      # exchange, so the lookup and the bind it decides on happen under it too
      def subscribe(tf, options : SubscriptionOptions) : SubscribeResult
        @vhost.synchronize_definitions do
          if current = @subscriptions[tf]?
            next SubscribeResult::Replaced if current == options
            unbind(tf, MQTT.subscription_arguments(current))
          end
          next SubscribeResult::Failed unless @vhost.bind_queue(@name, EXCHANGE, tf, MQTT.subscription_arguments(options))
          current ? SubscribeResult::Replaced : SubscribeResult::New
        end
      end

      # Returns whether a matching subscription existed, so the v5 UNSUBACK can
      # report Success vs NoSubscriptionExisted per topic filter [MQTT-3.11.3-2].
      def unsubscribe(tf) : Bool
        @vhost.synchronize_definitions do
          if options = @subscriptions[tf]?
            unbind(tf, MQTT.subscription_arguments(options))
            true
          else
            false
          end
        end
      end

      # Not for binding or unbinding from the block: the MQTT exchange changes
      # the hash as it does
      def each_subscription(& : String, SubscriptionOptions ->) : Nil
        @subscriptions.each { |filter, options| yield filter, options }
      end

      # SUBSCRIBE, the HTTP API, imports and startup recovery all bind here.
      # If store creation fails, return false so SUBSCRIBE reports failure
      # and recovery skips the binding.
      protected def subscription_bound(filter : String, options : SubscriptionOptions) : Bool
        unless closed?
          begin
            # Open the store before recording the subscription. Otherwise
            # the first publish would pay this cost for every new subscriber.
            @msg_store_lock.synchronize { @msg_store ||= open_msg_store }
            persist_username
          rescue ex
            @log.error(exception: ex) { "Could not bind '#{filter}'" }
            return false
          end
        end
        @subscriptions[filter] = options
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

      private record Delivery, envelope : Envelope, packet_id : UInt16? = nil,
        reusing_packet_id : Bool = false

      # Reserve the whole batch under the store lock so a reconnect sees
      # either all of it or none of it. Keep each segment leased through the
      # send because closing the session can unmap it while the socket blocks.
      private def deliver_batch(& : Protocol::Publish, UInt32 -> Nil) : Nil
        raise ClosedError.new if closed?
        batch = @batch
        processed = 0
        begin
          @msg_store_lock.synchronize { prepare_batch(batch) }
          return if batch.empty?

          # One confirmation covers all the packet ids in a durable QoS 2 batch.
          requires_sync = requires_durability?(batch.first.envelope)
          if requires_sync && !wait_until_durable
            # Requeue under the recorded ids so a restart can retry the batch.
            @persister_stopped = true
            rollback(batch, 0)
            return
          end

          batch.each do |delivery|
            env = delivery.envelope
            id = delivery.packet_id
            sp = env.segment_position
            # A reconnect may have requeued this delivery while we waited
            # for persistence or sent an earlier message in the batch.
            if requires_sync && id
              reserved = @msg_store_lock.synchronize { @packet_ids.reserved?(id, sp) }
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

      # Take one message under the store lock. For durable QoS 2, reserve
      # and log up to MAX_QOS2_BATCH consecutive deliveries in total.
      private def prepare_batch(batch : Array(Delivery)) : Nil
        env = msg_store.shift_leased? || return
        if expired_undelivered?(env) || exceeds_max_packet_size?(env)
          # Dropped before an id is reserved, so never redelivered [MQTT-3.1.2-25]
          sp = env.segment_position
          env.release
          msg_store.delete(sp)
          dropped(sp)
          return
        end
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
          # Left for `prepare_batch` to drop
          break if expired_undelivered?(next_env) || exceeds_max_packet_size?(next_env)

          # Reserve before shifting. Requeueing a message for lack of an
          # id would incorrectly mark its first delivery as a retry.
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
        # Release a large buffer when the session becomes idle.
        if batch.size > 16 && @msg_store.try(&.empty?) != false
          @batch = Array(Delivery).new
        else
          batch.clear
        end
      end

      # Only durable QoS 2 deliveries need a packet id log entry before sending.
      private def requires_durability?(env : Envelope) : Bool
        !@packet_id_log.nil? && delivery_qos(env) == 2u8
      end

      # Clamp unvalidated values from disk so one bad byte can't prevent
      # delivery. A missing delivery mode means QoS 0.
      private def delivery_qos(env : Envelope) : UInt8
        Math.min(env.message.properties.delivery_mode || 0u8, 2u8)
      end

      # Under the lock
      private def reserve(sp : SegmentPosition, qos : UInt8) : {UInt16, Bool}?
        reservation = @packet_ids.reserve(sp, qos, inflight_limit) || return
        @packet_ids_exhausted = false
        @unacked_count.add(1, :relaxed)
        @unacked_bytesize.add(sp.bytesize, :relaxed)
        reservation
      end

      # Requeue unsent messages and preserve their packet ids. [MQTT-4.4.0-1]
      # A reconnect may have already requeued them while we waited for
      # persistence or wrote to the socket.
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

      # Called under the store lock when we couldn't reserve an id.

      # A v5 client's Maximum Packet Size caps the packets we may send it
      # [MQTT-3.1.2-24]. Only v5 clients set it, so size against v5 framing.
      private def exceeds_max_packet_size?(env : Envelope) : Bool
        max = @client.try(&.max_packet_size) || return false
        id = delivery_qos(env).zero? ? nil : 1u16
        return false unless build_packet(env, id).bytesize(Protocol::Version::V5) > max
        @log.debug { "Dropping PUBLISH exceeding client Maximum Packet Size (#{max} bytes)" }
        true
      end

      private def requeue_without_packet_id(sp : SegmentPosition) : Nil
        msg_store.requeue(sp)
        # Without this the deliver_loop spins: the store is non-empty and
        # capacity still reads true
        refresh_capacity
        return if @packet_ids.free_id?
        # Requeued messages can reserve all remaining ids even with room
        # in the window. Wait for an acknowledgement and log once per pause.
        @log.warn { "No free packet id, delivery paused" } unless @packet_ids_exhausted
        @packet_ids_exhausted = true
        @has_capacity.swap(false)
      end

      # Only the delivery loop waits here. Confirms are cumulative, so skip
      # stale values and accept any sequence at or above the requested one.
      # Return false if the persister stops or the session closes.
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

      # [MQTT-3.3.2-5] deletes an expired message only while onward delivery has
      # not started. A message held for resend under its original id was sent
      # before, so [MQTT-4.4.0-1] still owes it. Not `env.redelivered`: a
      # message requeued for want of a packet id was never sent.
      # Under the store lock.
      private def expired_undelivered?(env : Envelope) : Bool
        msg = env.message
        return false unless PublishHeaders.expired?(msg.properties.headers, msg.timestamp)
        return false if @packet_ids.resend?(env.segment_position)
        @log.debug { "Dropping message past its Message Expiry Interval" }
        true
      end

      # A restart loses the envelope's redelivery flag. Set DUP when reusing
      # the original packet id even in that case. [MQTT-3.3.1-1]
      def build_packet(env, packet_id, dup = false) : Protocol::Publish
        msg = env.message
        retained = msg.properties.try &.headers.try &.[RETAIN_HEADER]? == true
        qos = delivery_qos(env)
        dup = qos.zero? ? false : (dup || env.redelivered)
        # IO::Framing::V3#write_properties discards these, so a v3 subscriber
        # should not pay six Table#fetch linear scans per delivery to build them.
        properties = if @client.try(&.version.v5?)
                       PublishHeaders.restore(msg.properties.headers)
                     else
                       Protocol::PublishProperties.new
                     end
        if interval = properties.message_expiry_interval
          # Less the time spent here [MQTT-3.3.2-6]. 0 for an expired message
          # we still owe, and never above the original if the clock went back.
          remaining = interval.to_i64 - (RoughTime.unix_ms - msg.timestamp) // 1000
          properties.message_expiry_interval = remaining.clamp(0_i64, interval.to_i64).to_u32
        end
        Protocol::Publish.new(
          packet_id: packet_id,
          payload: msg.body,
          dup: dup,
          qos: qos,
          retain: retained,
          topic: msg.routing_key,
          properties: properties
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
          # Ignore a late PUBACK for a requeued delivery. The client will
          # acknowledge it again after redelivery. An unknown id raises.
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

      # PUBREC transfers ownership to the subscriber. Delete the message
      # now and reserve the id until PUBCOMP. [MQTT-4.3.3-2]
      #
      # A client can still send PUBREC after we lose its session state.
      # Reply with PUBREL so it can release the id without disconnecting
      # and publishing its Will.
      def pubrec(packet : Protocol::PubRec) : Bool
        id = packet.packet_id
        @msg_store_lock.synchronize do
          entry = @packet_ids[id]
          if entry.nil?
            if packet.reason_code.value >= 0x80
              # The client already ended this exchange, so nothing is owed
              # [MQTT-4.3.3-4]. Only v5 PUBREC carries one.
              @log.debug { "Refusing PUBREC for unknown packet id '#{id}'" }
              return false
            end
            @log.debug { "PUBREC for unknown packet id '#{id}', answering PUBREL" }
            # Reserve the id until PUBCOMP. Otherwise the queued PUBREL
            # could release a new PUBLISH that reused the same id.
            @packet_ids.unknown_pubrec(id)
            # v5 sees 0x92 (3.6.2.1); the shard drops the reason tail on v3.
            send_pubrel(id, Protocol::PubRel::ReasonCode::PacketIdentifierNotFound)
            return false
          end
          state = entry.state
          case state
          when .awaiting_pub_comp?
            # The previous PUBREL may have been lost.
            send_pubrel(id)
            return false
          when .unknown_pub_rec?
            send_pubrel(id, Protocol::PubRel::ReasonCode::PacketIdentifierNotFound)
            return false
          when .resend?
            # Sending PUBREL now would make the subscriber treat the
            # pending retransmission as a new message.
            @log.debug { "PUBREC for packet id '#{id}', which is not in flight" }
            return false
          when .awaiting_pub_ack?
            raise ProtocolViolation.new(Protocol::Disconnect::ReasonCode::ProtocolError, "PUBREC for QoS 1 packet id '#{id}'")
          end
          return false unless sp = entry.sp
          # A reason code of 0x80 or above refuses the message, which ends the
          # delivery like a PUBACK: the id is freed and no PUBREL follows
          # [MQTT-4.3.3-4]. Only v5 PUBREC carries one.
          return finish_refused_pubrec(id, sp) if packet.reason_code.value >= 0x80
          finish_pubrec(id, sp)
        end
      end

      # Under the store lock. Ends the exchange like PUBCOMP, so the log
      # owes no PUBREL after a restart. Like a PUBACK, a failed delete leaves
      # the message to come back after a restart of the broker.
      private def finish_refused_pubrec(id : UInt16, sp : SegmentPosition) : Bool
        log_packet_id &.pubcomp_received(id)
        @packet_ids.delete(id)
        @ack_count.add(1, :relaxed)
        @unacked_count.sub(1, :relaxed)
        @unacked_bytesize.sub(sp.bytesize, :relaxed)
        @vhost.event_tick(EventType::ClientAck)
        refresh_capacity
        begin
          msg_store.delete(sp)
        rescue ex : MessageStore::Error
          @log.debug(exception: ex) { "Failed to delete #{sp}" }
          pause_on_store_error(ex)
        rescue MessageStore::ClosedError
        end
        true
      end

      # Under the store lock. A retry on resume must follow the same
      # durability and accounting rules as the original PUBREC.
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
            # Can reopen a delivery paused for lack of a free id
            refresh_capacity
            return false
          end
          unless entry.state.awaiting_pub_comp?
            raise ProtocolViolation.new(Protocol::Disconnect::ReasonCode::ProtocolError, "PUBCOMP for packet id '#{id}' that has not been PUBRECed")
          end
          # Log PUBCOMP before freeing the id so a reuse follows it in the
          # log. A lost record only causes an extra PUBREL after restart.
          log_packet_id &.pubcomp_received(id)
          @packet_ids.delete(id)
          # If every id is waiting for PUBCOMP, only PUBCOMP can free a slot.
          refresh_capacity
          true
        end
      end

      # Reserve an inbound QoS 2 id in memory. Return false for a duplicate.
      def publish_received(packet_id : UInt16) : Bool
        @msg_store_lock.synchronize do
          return false if @awaiting_pubrel.includes?(packet_id)
          # Advertised as Receive Maximum, so on v5 this is the client's error
          # (3.3.4). 3.1.1 has no way to refuse one publish and no DISCONNECT, so
          # the connection just closes; the client re-sends its PUBRELs on reconnect.
          if @awaiting_pubrel.size >= Config.instance.max_awaiting_pubrel
            raise ProtocolViolation.new(Protocol::Disconnect::ReasonCode::ReceiveMaximumExceeded,
              "Holding #{@awaiting_pubrel.size} QoS 2 packet ids, max_awaiting_pubrel is #{Config.instance.max_awaiting_pubrel}")
          end
          @awaiting_pubrel.add(packet_id)
          true
        end
      end

      # Log the id after routing so the same sync covers both writes before
      # PUBREC. A crash between routing and logging can cause a duplicate.
      # Logging first could lose the message by suppressing the retry.
      # PacketIdLog#load handles writes that reach disk out of order on reboot.
      def publish_routed(packet_id : UInt16) : Nil
        @msg_store_lock.synchronize do
          log_packet_id &.publish_received(packet_id)
        end
      end

      # If the first log write failed, retry it before acknowledging the
      # duplicate PUBLISH. The session still has the id in memory.
      def publish_resent(packet_id : UInt16) : Nil
        @msg_store_lock.synchronize do
          log_packet_id do |log|
            log.publish_received(packet_id) unless log.awaiting_pubrel.includes?(packet_id)
          end
        end
      end

      # Routing failed before we wrote the id to the log. Allow a retry.
      def forget_publish_received(packet_id : UInt16) : Nil
        @msg_store_lock.synchronize { @awaiting_pubrel.delete(packet_id) }
      end

      # Log PUBREL before releasing the id so a failed write leaves it
      # reserved. Return false for an unknown id.
      def pubrel_received(packet_id : UInt16) : Bool
        @msg_store_lock.synchronize do
          return false unless @awaiting_pubrel.includes?(packet_id)
          log_packet_id &.pubrel_received(packet_id)
          @awaiting_pubrel.delete(packet_id)
        end
      end

      # The read fiber can still be processing a packet when the session
      # closes. Ignore log errors only if the session has closed.
      private def log_packet_id(& : PacketIdLog ->) : Nil
        return if closed?
        log = @packet_id_log || return
        yield log
      rescue ex : PacketIdLog::Error
        raise ex unless closed?
      end

      # The ack writer waits until the deletion is durable. If the client
      # disconnected, attach will resend PUBREL. [MQTT-4.4.0-1]
      private def send_pubrel(id : UInt16, reason = Protocol::PubRel::ReasonCode::Success) : Nil
        @client.try &.queue_ack(Client::PendingAck::PacketType::PubRel, id, reason: reason.value)
      end

      private def delete_message(sp : SegmentPosition) : Nil
        @msg_store_lock.synchronize do
          msg_store.delete(sp)
        end
      end

      # Under the store lock, delete the message before queuing PUBREL.
      # Otherwise the subscriber could release an id while we still have
      # the message on disk.
      private def drop_message(env : Envelope) : Nil
        msg_store.delete_ready(env)
        dropped(env.segment_position)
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
        # Finish pending acknowledgements and enforce limits before allowing
        # new deliveries. A new error during either step must leave us paused.
        errors = @store_errors.get(:acquire)
        @msg_store_lock.synchronize do
          return if closed?
          @packet_ids.each_pending_delete do |id, sp|
            return unless finish_pubrec(id, sp)
          end
        end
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
