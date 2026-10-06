require "file_utils"
require "./logger"
require "./filesystem"
require "./schema"
require "./event_type"
require "./queue_factory"
require "./amqp/exchange/*"
require "./amqp/queue"
require "./mqtt/definitions_store"

module LavinMQ
  class DefinitionsStore
    Log = LavinMQ::Log.for "definitions_store"

    @definitions_file : File

    # MQTT sessions and subscriptions live in `@mqtt`; this store owns the file
    # they are still persisted to, as `Queue::Declare` and `Queue::Bind` frames.
    def initialize(@vhost : VHost, @data_dir : String, @replicator : Clustering::Replicator?,
                   @log : Logger, @mqtt : MQTT::DefinitionsStore)
      @exchanges = Hash(String, Exchange).new
      @queues = Hash(String, AMQP::Queue).new
      @definitions_lock = Mutex.new(:reentrant)
      @definitions_file_path = File.join(@data_dir, "definitions.amqp")
      # Unbuffered (sync) writes: replication offsets (store_definition) and a
      # joining follower's cut + full_sync (Clustering::Server#snapshot_sizes,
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
        q = add_queue(f) || return false
        @vhost.apply_policies([q] of Queue)
        store_definition(f, fsync: fsync) if f.durable && !f.exclusive
        @vhost.event_tick(EventType::QueueDeclared)
        true
      end
    end

    def delete_queue(f : AMQP::Frame::Queue::Delete) : Bool
      @definitions_lock.synchronize do
        if q = @queues.delete(f.queue_name)
          unless @vhost.closed?
            @exchanges.each_value do |ex|
              ex.bindings_details.each do |binding|
                next unless binding.destination == q
                ex.unbind(q, binding.routing_key, binding.arguments)
              end
            end
          end
          store_definition(f, dirty: true) if q.durable? && !q.exclusive?
          @vhost.event_tick(EventType::QueueDeleted)
          q.delete
        elsif s = @mqtt.delete_session(f.queue_name)
          # delete_session has already dropped the session's subscriptions
          store_definition(f, dirty: true) if persist_subscription?(s)
          @vhost.event_tick(EventType::QueueDeleted)
          s.delete
        else
          return false
        end
        true
      end
    end

    def bind_queue(f : AMQP::Frame::Queue::Bind, *, fsync = true) : Bool
      @definitions_lock.synchronize do
        if f.exchange_name == MQTT::EXCHANGE
          s = @mqtt.session?(f.queue_name) || return false
          return false unless @mqtt.subscribe(s, f.routing_key, MQTT.qos(f.arguments))
          store_definition(f, fsync: fsync) if persist_subscription?(s)
        else
          x = @exchanges[f.exchange_name]? || return false
          q = @queues[f.queue_name]? || @mqtt.session?(f.queue_name) || return false
          return false unless x.bind(q, f.routing_key, f.arguments)
          store_definition(f, fsync: fsync) if persist_binding?(x, q)
        end
        true
      end
    end

    def unbind_queue(f : AMQP::Frame::Queue::Unbind) : Bool
      @definitions_lock.synchronize do
        if f.exchange_name == MQTT::EXCHANGE
          s = @mqtt.session?(f.queue_name) || return false
          return false unless @mqtt.unsubscribe(s, f.routing_key)
          store_definition(f, dirty: true) if persist_subscription?(s)
        else
          x = @exchanges[f.exchange_name]? || return false
          q = @queues[f.queue_name]? || @mqtt.session?(f.queue_name) || return false
          return false unless x.unbind(q, f.routing_key, f.arguments)
          store_definition(f, dirty: true) if persist_binding?(x, q)
        end
        true
      end
    end

    private def queue_or_session?(name : String) : Bool
      @queues.has_key?(name) || @mqtt.session_exists?(name)
    end

    # The in-memory part of a declare, also used when loading the definitions
    private def add_exchange(f : AMQP::Frame::Exchange::Declare) : Exchange?
      return if @exchanges.has_key? f.exchange_name
      # Taken by the MQTT exchange, which isn't held in @exchanges
      return if f.exchange_name == MQTT::EXCHANGE
      refuse_delayed_mqtt_topic!(f.exchange_type, f.arguments)
      @exchanges[f.exchange_name] =
        make_exchange(@vhost, f.exchange_name, f.exchange_type, f.durable, f.auto_delete, f.internal, f.arguments)
    end

    # The in-memory part of a declare, also used when loading the definitions.
    # The name must be free, or the queue that has it is lost.
    private def add_queue(f : AMQP::Frame::Queue::Declare) : Queue?
      if mqtt_session? f
        @mqtt.declare_session(f.queue_name, f.auto_delete)
      else
        @queues[f.queue_name] = QueueFactory.make(@vhost, f)
      end
    end

    private def persist_binding?(x : Exchange, q : Queue) : Bool
      x.durable? && q.durable? && !q.exclusive?
    end

    # A durable (non-clean) session and its subscriptions must survive a
    # restart. Unlike an AMQP binding there's no source durability to check: the
    # MQTT exchange is created with the vhost, never declared, and is never
    # itself persisted.
    private def persist_subscription?(session : MQTT::Session) : Bool
      session.durable?
    end

    # How both the MQTT broker and definition imports declare a session.
    private def mqtt_session?(frame) : Bool
      frame.arguments["x-queue-type"]? == "mqtt"
    end

    def queue_bindings(queue : AMQP::Queue)
      default_binding = AMQP::BindingDetails.new("", @vhost.name, AMQP::BindingKey.new(queue.name), queue)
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
            queue_bindings[f.queue_name].reject! do |b|
              b.exchange_name == f.exchange_name &&
                b.routing_key == f.routing_key &&
                b.arguments == f.arguments
            end
            should_compact = true
          else
            raise "Cannot apply frame #{f.class} in vhost #{@vhost.name}"
          end
        rescue IO::EOFError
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

    def close : Nil
      @definitions_file.close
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
      if f.exchange_name == MQTT::EXCHANGE
        s = @mqtt.session?(f.queue_name) || return
        @mqtt.subscribe(s, f.routing_key, MQTT.qos(f.arguments))
      else
        x = @exchanges[f.exchange_name]? || return
        q = @queues[f.queue_name]? || @mqtt.session?(f.queue_name) || return
        x.bind(q, f.routing_key, f.arguments)
      end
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
        @mqtt.each_session do |s|
          next unless persist_subscription?(s)
          f = AMQP::Frame::Queue::Declare.new(0_u16, 0_u16, s.name, false, s.durable?, s.exclusive?,
            s.auto_delete?, false, s.arguments)
          io.write_bytes f
        end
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
        # MQTT subscriptions, written in the same shape `bind_queue` stores
        # them: bindings from the MQTT exchange, which is itself never written here.
        @mqtt.each_subscription do |session, topic_filter, qos|
          next unless persist_subscription?(session)
          io.write_bytes AMQP::Frame::Queue::Bind.new(0_u16, 0_u16, session.name, MQTT::EXCHANGE,
            topic_filter, false, MQTT.qos_arguments(qos))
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
      FileUtils.rm_rf dir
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
