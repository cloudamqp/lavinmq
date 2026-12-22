require "file_utils"
require "./logger"
require "./filesystem"
require "./schema"
require "./event_type"
require "./queue_factory"
require "./amqp/exchange/*"
require "./amqp/queue"
require "./mqtt/exchange"

module LavinMQ
  class DefinitionsStore
    Log = LavinMQ::Log.for "definitions_store"

    @definitions_file : File

    # The vhost's MQTT exchange. Created with the store rather than declared, so
    # that it's always there when the definitions are loaded — bindings with it
    # as source would be dropped otherwise. It isn't durable, which is what keeps
    # it out of the definitions file.
    getter mqtt_exchange : MQTT::Exchange

    def initialize(@vhost : VHost, @data_dir : String, @replicator : Clustering::Replication::Replicator?, @log : Logger)
      @exchanges = Hash(String, Exchange).new
      @queues = Hash(String, AMQP::Queue).new
      @sessions = Hash(String, MQTT::Session).new
      @mqtt_exchange = MQTT::Exchange.new(@vhost, MQTT::EXCHANGE)
      @exchanges[MQTT::EXCHANGE] = @mqtt_exchange
      @definitions_lock = Mutex.new(:reentrant)
      @definitions_file_path = File.join(@data_dir, "definitions.amqp")
      # Unbuffered (sync) writes: replication offsets (store_definition) and a
      # joining follower's cut + full_sync (Clustering::Replication::Server#snapshot_sizes,
      # #files_with_hash) read this file's size and content through separate
      # fds, so a frame must never sit in a user-space write buffer where they
      # can't see it — a follower joining in that window would be marked
      # synced while permanently missing the frame.
      created = !File.exists?(@definitions_file_path)
      @definitions_file = File.open(@definitions_file_path, "a+").tap &.sync = true
      FileSystem.fsync_dir(@data_dir) if created
      @replicator.try &.register_file(@definitions_file)
      @definitions_deletes = 0
    end

    # Flush buffered definition writes to disk. Used after a bulk operation
    # (e.g. import) that stored its definitions with fsync: false; the whole
    # batch is acknowledged after this, so it waits for follower acks like
    # the per-frame path does.
    def fsync
      @definitions_lock.synchronize do
        @definitions_file.fsync
        if replicator = @replicator
          replicator.request_fsync({@definitions_file_path})
          replicator.wait_for_followers
        end
      end
    end

    # Exchange accessors

    def exchange?(name : String) : Exchange?
      @exchanges[name]?
    end

    def exchange(name : String) : Exchange
      @exchanges[name]
    end

    def exchange_exists?(name : String) : Bool
      @exchanges.has_key?(name)
    end

    def each_exchange(& : Exchange ->) : Nil
      @exchanges.each_value { |v| yield v }
    end

    def exchanges : Array(Exchange)
      @exchanges.values
    end

    def exchanges_size : Int32
      @exchanges.size
    end

    def exchanges_any?(& : {String, Exchange} -> Bool) : Bool
      @exchanges.any? { |kv| yield kv }
    end

    # Insert a pre-built exchange (e.g. MQTT or other internal types that
    # `declare_exchange` can't construct). Locked; idempotent so callers
    # like `init_delayed_queue` can re-register on exchange re-creation. Skips
    # persistence and event ticks since these aren't replayed from frames.
    def register_exchange(exchange : Exchange) : Nil
      @definitions_lock.synchronize do
        @exchanges[exchange.name] = exchange
      end
    end

    # Queue accessors

    def queue?(name : String) : AMQP::Queue?
      @queues[name]?
    end

    def queue(name : String) : AMQP::Queue
      @queues[name]
    end

    def queue_exists?(name : String) : Bool
      @queues.has_key?(name)
    end

    def each_queue(& : AMQP::Queue ->) : Nil
      @queues.each_value { |v| yield v }
    end

    def queues : Array(AMQP::Queue)
      @queues.values
    end

    def queues_size : Int32
      @queues.size
    end

    # Insert a pre-built queue (e.g. DelayedExchangeQueue) that
    # `declare_queue` can't construct. Locked; idempotent so it can be
    # called when an exchange is re-imported and a delayed queue with the same
    # name already exists. Skips persistence and event ticks since these aren't
    # replayed from frames.
    def register_queue(queue : AMQP::Queue) : Nil
      @definitions_lock.synchronize do
        @queues[queue.name] = queue
      end
    end

    def synchronize(&)
      @definitions_lock.synchronize { yield }
    end

    def queues_clear : Nil
      @queues.clear
    end

    # Session accessors

    def register_session(session : MQTT::Session, fsync = true) : Bool
      @definitions_lock.synchronize do
        name = session.name
        return false if @queues.has_key?(name) || @sessions.has_key?(name)
        # Registrations can wait for replication before they count toward the limit.
        if @vhost.queue_limit_reached?
          raise MQTT::Sessions::LimitReached.new("queue limit (#{@vhost.max_queues}) reached in vhost \"#{@vhost.name}\"")
        end
        # Persist the definition first so a failed write leaves no session in memory.
        if session.durable?
          remove_leftover_queue_dir(name)
          store_definition(AMQP::Frame::Queue::Declare.new(0_u16, 0_u16, name, false, true, false,
            session.auto_delete?, false, MQTT::Session::ARGUMENTS), fsync: fsync)
        end
        @sessions[name] = session
        @vhost.apply_policies([session] of Queue)
        @vhost.event_tick(EventType::QueueDeclared)
      end
      true
    end

    def session?(name : String) : MQTT::Session?
      @sessions[name]?
    end

    def session(name : String) : MQTT::Session
      @sessions[name]
    end

    def session_exists?(name : String) : Bool
      @sessions.has_key?(name)
    end

    def each_session(& : MQTT::Session ->) : Nil
      @sessions.each_value { |v| yield v }
    end

    def sessions : Array(MQTT::Session)
      @sessions.values
    end

    def sessions_size : Int32
      @sessions.size
    end

    def sessions_clear : Nil
      @sessions.clear
    end

    def declare_exchange(f : AMQP::Frame::Exchange::Declare, *, fsync = true) : Bool
      @definitions_lock.synchronize do
        e = add_exchange(f) || return false
        @vhost.apply_policies([e] of Exchange)
        store_definition(f, fsync: fsync) if f.durable
        true
      end
    end

    def delete_exchange(f : AMQP::Frame::Exchange::Delete) : Bool
      @definitions_lock.synchronize do
        x = @exchanges.delete(f.exchange_name) || return false
        unless @vhost.closed?
          @exchanges.each_value do |ex|
            ex.bindings_details.each do |binding|
              next unless binding.destination == x
              ex.unbind(x, binding.routing_key, binding.arguments)
            end
          end
        end
        x.delete
        store_definition(f, dirty: true) if x.durable?
        true
      end
    end

    def bind_exchange(f : AMQP::Frame::Exchange::Bind, *, fsync = true) : Bool
      @definitions_lock.synchronize do
        src = @exchanges[f.source]? || return false
        dst = @exchanges[f.destination]? || return false
        if dst.is_a?(AMQP::MqttTopicExchange)
          raise Error::PreconditionFailed.new("Exchange '#{dst.name}' of type x-mqtt-topic only receives MQTT publishes and cannot be a binding destination")
        end
        return false unless src.bind(dst, f.routing_key, f.arguments)
        store_definition(f, fsync: fsync) if src.durable? && dst.durable?
        true
      end
    end

    def unbind_exchange(f : AMQP::Frame::Exchange::Unbind) : Bool
      @definitions_lock.synchronize do
        src = @exchanges[f.source]? || return false
        dst = @exchanges[f.destination]? || return false
        return false unless src.unbind(dst, f.routing_key, f.arguments)
        store_definition(f, dirty: true) if src.durable? && dst.durable?
        true
      end
    end

    def declare_queue(f : AMQP::Frame::Queue::Declare, *, fsync = true) : Bool
      @definitions_lock.synchronize do
        return false if queue_or_session?(f.queue_name)
        remove_leftover_queue_dir(f.queue_name) if f.durable
        q = add_queue(f)
        @vhost.apply_policies([q] of Queue)
        store_definition(f, fsync: fsync) if f.durable && !f.exclusive
        @vhost.event_tick(EventType::QueueDeclared)
        true
      end
    end

    def delete_queue(f : AMQP::Frame::Queue::Delete) : Bool
      @definitions_lock.synchronize do
        q = @queues.delete(f.queue_name) || @sessions.delete(f.queue_name) || return false
        unless @vhost.closed?
          if q.is_a?(MQTT::Session)
            # Only the MQTT exchange binds a session, and the session
            # knows its filters, so a session delete, which every clean
            # disconnect does, doesn't walk every binding in the vhost
            @mqtt_exchange.unbind_all(q)
          else
            @exchanges.each_value do |ex|
              ex.bindings_details.each do |binding|
                next unless binding.destination == q
                ex.unbind(q, binding.routing_key, binding.arguments)
              end
            end
          end
        end
        begin
          store_definition(f, dirty: true) if q.durable? && !q.exclusive?
        rescue ex
          # E.g. replication was fenced. VHost#close can't reach the queue
          # anymore, so close it here: its expiry fibers must not act on its
          # files once a follower syncs new ones to the same paths.
          q.close
          raise ex
        end
        @vhost.event_tick(EventType::QueueDeleted)
        q.delete
        true
      end
    end

    def bind_queue(f : AMQP::Frame::Queue::Bind, *, fsync = true) : Bool
      bind_queue(f, fsync: fsync) { }
    end

    def bind_queue(f : AMQP::Frame::Queue::Bind, *, fsync = true, &) : Bool
      @definitions_lock.synchronize do
        x = @exchanges[f.exchange_name]? || return false
        q = @queues[f.queue_name]? || @sessions[f.queue_name]? || return false
        if x.is_a?(MQTT::Exchange) && q.is_a?(MQTT::Session)
          replacing = q.subscribed?(f.routing_key)
          options = MQTT::SubscriptionOptions.from_arguments(f.arguments)
          return false unless q.prepare_subscription(f.routing_key)
          if persist_binding?(x, q)
            # Compact before persisting so compaction runs without the retain lock
            # and never drops the new binding before it is added to the tree.
            if replacing && (@definitions_deletes += 1) >= Config.instance.max_deleted_definitions
              compact!
              @definitions_deletes = 1
            end
            store_definition(f, fsync: fsync)
          end
          yield
          x.bind_prepared(q, f.routing_key, options)
        else
          return false unless x.bind(q, f.routing_key, f.arguments)
          store_definition(f, fsync: fsync) if persist_binding?(x, q)
          yield
        end
        true
      end
    end

    def unbind_queue(f : AMQP::Frame::Queue::Unbind) : Bool
      @definitions_lock.synchronize do
        x = @exchanges[f.exchange_name]? || return false
        q = @queues[f.queue_name]? || @sessions[f.queue_name]? || return false
        return false unless x.unbind(q, f.routing_key, f.arguments)
        if persist_binding?(x, q)
          store_unbinds_for_other_qos(f) if q.is_a?(MQTT::Session)
          store_definition(f, dirty: true)
        end
        true
      end
    end

    # A QoS change stores a bind only, and versions without QoS 2 match an unbind on its arguments.
    private def store_unbinds_for_other_qos(f : AMQP::Frame::Queue::Unbind) : Nil
      {0u8, 1u8, 2u8}.each do |qos|
        arguments = MQTT.qos_arguments(qos)
        next if arguments == f.arguments
        store_definition(AMQP::Frame::Queue::Unbind.new(0_u16, 0_u16, f.queue_name, f.exchange_name, f.routing_key, arguments), fsync: false)
      end
    end

    private def queue_or_session?(name : String) : Bool
      @queues.has_key?(name) || @sessions.has_key?(name)
    end

    # The in-memory part of a declare, also used when loading the definitions
    private def add_exchange(f : AMQP::Frame::Exchange::Declare) : Exchange?
      return if @exchanges.has_key? f.exchange_name
      refuse_delayed_mqtt_topic!(f.exchange_type, f.arguments)
      @exchanges[f.exchange_name] =
        make_exchange(@vhost, f.exchange_name, f.exchange_type, f.durable, f.auto_delete, f.internal, f.arguments)
    end

    # The in-memory part of a declare, also used when loading the definitions.
    # The name must be free, or the queue that has it is lost.
    private def add_queue(f : AMQP::Frame::Queue::Declare) : Queue
      q = QueueFactory.make(@vhost, f)
      if q.is_a?(MQTT::Session)
        @sessions[f.queue_name] = q
      else
        @queues[f.queue_name] = q.as(AMQP::Queue)
      end
      q
    end

    # Bindings are stored so they can be restored on boot. The MQTT exchange is
    # not durable — it's created with the store, never declared — but bindings
    # from durable sessions to it must survive a restart.
    private def persist_binding?(x : Exchange, q : Queue) : Bool
      q.durable? && !q.exclusive? && (x.durable? || x.same?(@mqtt_exchange))
    end

    def queue_bindings(queue : Queue)
      default_binding = AMQP::BindingDetails.new("", @vhost.name, AMQP::BindingKey.new(queue.name), queue)
      if queue.is_a?(MQTT::Session)
        bindings = [default_binding] of AMQP::BindingDetails | MQTT::SubscriptionDetails
        # The MQTT exchange changes the session's filters under this lock
        @definitions_lock.synchronize do
          queue.each_subscription do |filter, options|
            bindings << MQTT::SubscriptionDetails.new(@mqtt_exchange.name, @vhost.name, MQTT::SubscriptionKey.new(filter, options), queue)
          end
        end
        return bindings
      end
      bindings = @exchanges.values.flat_map do |ex|
        ex.bindings_details.select { |binding| binding.destination == queue }
      end
      [default_binding] + bindings
    end

    # ameba:disable Metrics/CyclomaticComplexity
    def load!
      exchanges = Hash(String, AMQP::Frame::Exchange::Declare).new
      queues = Hash(String, AMQP::Frame::Queue::Declare).new
      queue_bindings = Hash(String, Array(AMQP::Frame::Queue::Bind)).new { |h, k| h[k] = Array(AMQP::Frame::Queue::Bind).new }
      exchange_bindings = Hash(String, Array(AMQP::Frame::Exchange::Bind)).new { |h, k| h[k] = Array(AMQP::Frame::Exchange::Bind).new }
      # Destinations each source exchange has bindings to. Deleting an
      # exchange stores no unbinds, so its bindings are dropped through these.
      queues_bound_from = Hash(String, Set(String)).new { |h, k| h[k] = Set(String).new }
      exchanges_bound_from = Hash(String, Set(String)).new { |h, k| h[k] = Set(String).new }
      should_compact = false
      io = @definitions_file
      if io.size.zero?
        load_default_definitions
        compact!
        return
      end

      @log.info { "Loading definitions" }
      @definitions_lock.synchronize do
        @log.debug { "Verifying schema" }
        SchemaVersion.verify(io, :definition)
        stream = AMQ::Protocol::Stream.new(io, format: IO::ByteFormat::SystemEndian)
        loop do
          break if io.peek.empty?
          f = stream.next_frame
          @log.trace { "Reading frame #{f.inspect}" }
          case f
          when AMQP::Frame::Exchange::Declare
            exchanges[f.exchange_name] = f
          when AMQP::Frame::Exchange::Delete
            name = f.exchange_name
            exchanges.delete name
            exchange_bindings.delete name
            queues_bound_from.delete(name).try &.each do |queue_name|
              queue_bindings[queue_name]?.try &.reject! { |b| b.exchange_name == name }
            end
            exchanges_bound_from.delete(name).try &.each do |destination|
              exchange_bindings[destination]?.try &.reject! { |b| b.source == name }
            end
            should_compact = true
          when AMQP::Frame::Exchange::Bind
            exchange_bindings[f.destination] << f
            exchanges_bound_from[f.source] << f.destination
          when AMQP::Frame::Exchange::Unbind
            exchange_bindings[f.destination].reject! do |b|
              b.source == f.source &&
                b.routing_key == f.routing_key &&
                b.arguments == f.arguments
            end
            should_compact = true
          when AMQP::Frame::Queue::Declare
            queues[f.queue_name] = f
          when AMQP::Frame::Queue::Delete
            queues.delete f.queue_name
            queue_bindings.delete f.queue_name
            should_compact = true
          when AMQP::Frame::Queue::Bind
            queue_bindings[f.queue_name] << f
            queues_bound_from[f.exchange_name] << f.queue_name
          when AMQP::Frame::Queue::Unbind
            # MQTT subscriptions match by filter even when the granted QoS changes.
            queue_bindings[f.queue_name].reject! do |b|
              b.exchange_name == f.exchange_name &&
                b.routing_key == f.routing_key &&
                (f.exchange_name == MQTT::EXCHANGE || b.arguments == f.arguments)
            end
            should_compact = true
          else
            raise "Cannot apply frame #{f.class} in vhost #{@vhost.name}"
          end
        rescue IO::EOFError
          # An append could complete a torn frame with unrelated bytes.
          should_compact = true
          break
        end
      end

      @log.info { "Applying #{exchanges.size} exchanges" }
      exchanges.each_value { |f| restore(f) { add_exchange(f) } }
      @log.info { "Applying #{queues.size} queues" }
      queues.each_value { |f| restore(f) { add_queue(f) unless queue_or_session?(f.queue_name) } }
      @log.info { "Applying #{exchange_bindings.each_value.sum(0, &.size)} exchange bindings" }
      exchange_bindings.each_value &.each { |f| restore(f) { restore_exchange_binding(f) } }
      @log.info { "Applying #{queue_bindings.each_value.sum(0, &.size)} queue bindings" }
      queue_bindings.each_value &.each { |f| restore(f) { restore_queue_binding(f) } }

      @log.info { "Definitions loaded" }
      compact! if should_compact
    end

    # Under the lock, as an ongoing compaction would reopen the file
    def close : Nil
      @definitions_lock.synchronize { @definitions_file.close }
    end

    # Drops the exchanges, bindings, queues and sessions of a closed vhost. A
    # stale pointer to the vhost, a queue or an exchange would otherwise keep all
    # of them from being garbage collected. The hashes are emptied, not replaced,
    # as there can be stale pointers to them too. Call it after #close, or a
    # compaction could write the definitions file without them.
    def clear : Nil
      @definitions_lock.synchronize do
        @exchanges.each_value &.clear_bindings
        @exchanges.clear
        @queues.clear
        @sessions.clear
      end
    end

    # A definition that can't be restored is logged and skipped, so it
    # doesn't stop the vhost from loading
    private def restore(frame : AMQP::Frame, &) : Nil
      @definitions_lock.synchronize { yield }
    rescue ex : LavinMQ::Error
      @log.error(exception: ex) { "Failed to apply frame #{frame.inspect}" }
    end

    private def restore_exchange_binding(f : AMQP::Frame::Exchange::Bind) : Nil
      src = @exchanges[f.source]? || return
      dst = @exchanges[f.destination]? || return
      # Can't be a binding destination, see #bind_exchange
      return if dst.is_a?(AMQP::MqttTopicExchange)
      src.bind(dst, f.routing_key, f.arguments)
    end

    private def restore_queue_binding(f : AMQP::Frame::Queue::Bind) : Nil
      x = @exchanges[f.exchange_name]? || return
      q = @queues[f.queue_name]? || @sessions[f.queue_name]? || return
      x.bind(q, f.routing_key, f.arguments)
    end

    private def load_default_definitions
      @log.info { "Loading default definitions" }
      @exchanges[""] = AMQP::DefaultExchange.new(@vhost, "", true, false, false)
      @exchanges["amq.direct"] = AMQP::DirectExchange.new(@vhost, "amq.direct", true, false, false)
      @exchanges["amq.fanout"] = AMQP::FanoutExchange.new(@vhost, "amq.fanout", true, false, false)
      @exchanges["amq.topic"] = AMQP::TopicExchange.new(@vhost, "amq.topic", true, false, false)
      @exchanges["amq.headers"] = AMQP::HeadersExchange.new(@vhost, "amq.headers", true, false, false)
      @exchanges["amq.match"] = AMQP::HeadersExchange.new(@vhost, "amq.match", true, false, false)
    end

    private def compact!
      @definitions_lock.synchronize do
        @log.info { "Compacting definitions" }
        # sync = true for the same reason as in #initialize: this file becomes
        # @definitions_file after the rename.
        io = File.open("#{@definitions_file_path}.tmp", "a+").tap &.sync = true
        SchemaVersion.prefix(io, :definition)
        # Durable only, which is what keeps the MQTT exchange out: it's created
        # with the store, and `make_exchange` can't build its type from a frame.
        @exchanges.each_value.select(&.durable?).each do |e|
          f = AMQP::Frame::Exchange::Declare.new(0_u16, 0_u16, e.name, e.type,
            false, e.durable?, e.auto_delete?, e.internal?,
            false, e.arguments)
          io.write_bytes f
        end
        @queues.each_value.select { |q| q.durable? && !q.internal? }.each do |q|
          f = AMQP::Frame::Queue::Declare.new(0_u16, 0_u16, q.name, false, q.durable?, q.exclusive?,
            q.auto_delete?, false, q.arguments)
          io.write_bytes f
        end
        @sessions.each_value.select(&.durable?).each do |s|
          f = AMQP::Frame::Queue::Declare.new(0_u16, 0_u16, s.name, false, s.durable?, s.exclusive?,
            s.auto_delete?, false, s.arguments)
          io.write_bytes f
        end
        # Not filtered on the source being durable: the bindings written here
        # are the ones `bind_queue` and `bind_exchange` would have stored, which
        # includes bindings from durable sessions to the (non-durable) MQTT exchange.
        @exchanges.each_value do |e|
          e.bindings_details.each do |binding|
            args = binding.arguments || AMQP::Table.new
            frame = case d = binding.destination
                    when Queue
                      if persist_binding?(e, d)
                        AMQP::Frame::Queue::Bind.new(0_u16, 0_u16, d.name, e.name,
                          binding.routing_key, false, args)
                      end
                    when Exchange
                      if e.durable? && d.durable?
                        AMQP::Frame::Exchange::Bind.new(0_u16, 0_u16, d.name, e.name,
                          binding.routing_key, false, args)
                      end
                    end
            if f = frame
              io.write_bytes f
            end
          end
        end
        FileSystem.durable_rename(io, @definitions_file_path)
        @replicator.try &.replace_file @definitions_file_path
        @definitions_file.close
        @definitions_file = io
      end
    end

    # A queue that is declared, not loaded from the definitions, has no
    # messages. A directory with its name is what a crash left of a deleted
    # queue, whose messages must not come back.
    private def remove_leftover_queue_dir(name : String) : Nil
      dir = AMQP::Queue.data_dir(@vhost, name, durable: true)
      return unless Dir.exists?(dir)
      @log.info { "Removing the directory left by a deleted queue named #{name}" }
      # Segments the deleted queue emptied can still be about to be unlinked,
      # by their paths
      @vhost.persister.flush_unlinks(dir)
      # rm_rf hides errors that could restore messages from a deleted queue.
      FileUtils.rm_r dir
    end

    private def store_definition(frame, dirty = false, fsync = true)
      @log.debug { "Storing definition: #{frame.inspect}" }
      bytes = frame.to_slice
      offset = @definitions_file.size.to_i64
      # The write goes straight to the file (sync = true), so by dispatch time
      # the frame is readable at `offset` through any fd: a follower joining
      # between write and dispatch gets it via its full_sync cut, and
      # already_synced then skips (or tail-slices) this append against the
      # baseline instead of duplicating it.
      @definitions_file.write bytes
      @replicator.try &.append_bytes @definitions_file_path, bytes, offset
      if fsync
        @definitions_file.fsync
        # The caller acknowledges the change to the client right after this
        # returns (Declare-Ok etc.), so like a publish confirm it must be
        # durable on every in-sync follower first — otherwise a leader crash
        # could elect a follower lacking the acknowledged change. A follower
        # that doesn't ack within its deadline is disconnected and its ISR
        # removal committed before this returns.
        if replicator = @replicator
          replicator.request_fsync({@definitions_file_path})
          replicator.wait_for_followers
        end
      end
      if dirty
        if (@definitions_deletes += 1) >= Config.instance.max_deleted_definitions
          compact!
          @definitions_deletes = 0
        end
      end
    end

    # An x-mqtt-topic exchange only routes MQTT publishes, which can't carry
    # an x-delay, so it would ignore x-delayed-exchange and only look delayed.
    # Any value but false is refused, not only true, since the intent is clear.
    def self.delayed_mqtt_topic?(type : String, arguments : AMQP::Table) : Bool
      if type.in?("x-delayed-message", "x-delayed-exchange")
        arguments["x-delayed-type"]? == "x-mqtt-topic"
      else
        type == "x-mqtt-topic" && !arguments["x-delayed-exchange"]?.in?(nil, false)
      end
    end

    private def refuse_delayed_mqtt_topic!(type : String, arguments : AMQP::Table) : Nil
      return unless DefinitionsStore.delayed_mqtt_topic?(type, arguments)
      raise Error::ExchangeTypeError.new("An x-mqtt-topic exchange can't be delayed: it only routes MQTT publishes")
    end

    private def make_exchange(vhost, name, type, durable, auto_delete, internal, arguments)
      case type
      when "direct"
        if name.empty?
          AMQP::DefaultExchange.new(vhost, name, durable, auto_delete, internal, arguments)
        else
          AMQP::DirectExchange.new(vhost, name, durable, auto_delete, internal, arguments)
        end
      when "fanout"
        AMQP::FanoutExchange.new(vhost, name, durable, auto_delete, internal, arguments)
      when "topic"
        AMQP::TopicExchange.new(vhost, name, durable, auto_delete, internal, arguments)
      when "headers"
        AMQP::HeadersExchange.new(vhost, name, durable, auto_delete, internal, arguments)
      when "x-delayed-message", "x-delayed-exchange"
        arguments = arguments.clone
        type = arguments.delete("x-delayed-type")
        raise Error::ExchangeTypeError.new("Missing required argument 'x-delayed-type'") unless type
        arguments["x-delayed-exchange"] = true
        make_exchange(vhost, name, type, durable, auto_delete, internal, arguments)
      when "x-federation-upstream"
        AMQP::FederationExchange.new(vhost, name, arguments.clone)
      when "x-consistent-hash"
        AMQP::ConsistentHashExchange.new(vhost, name, durable, auto_delete, internal, arguments)
      when "x-mqtt-topic"
        AMQP::MqttTopicExchange.new(vhost, name, durable, auto_delete, internal, arguments)
      else raise Error::ExchangeTypeError.new("unknown exchange type '#{type}'")
      end
    end
  end
end
