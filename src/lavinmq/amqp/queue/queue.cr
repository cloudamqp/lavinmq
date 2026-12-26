require "../../filesystem"
require "digest/sha1"
require "sync/exclusive"
require "../../logger"
require "../../segment_position"
require "../../policy"
require "../../sortable_json"
require "../../client/channel/consumer"
require "../../message"
require "../../error"
require "./state"
require "../../message_store"
require "../../unacked_message"
require "../../deduplication"
require "../../bool_channel"
require "../argument_target"
require "../argument"
require "../argument/dead_lettering"
require "../../queue_stats"

module LavinMQ::AMQP
  class Queue
    include PolicyTarget
    include SortableJSON
    include QueueStats

    include ArgumentTarget
    include Argument::DeadLettering

    VALIDATOR_INT_ZERO  = ArgumentValidator::IntValidator.new(min_value: 0)
    VALIDATOR_INT_ONE   = ArgumentValidator::IntValidator.new(min_value: 1)
    VALIDATOR_INT32_ONE = ArgumentValidator::IntValidator.new(min_value: 1, max_value: Int32::MAX)
    VALIDATOR_STRING    = ArgumentValidator::StringValidator.new
    VALIDATOR_BOOL      = ArgumentValidator::BoolValidator.new

    DELAYED_RETRY_MAX_DELAY_MS = UInt32::MAX.to_i64

    add_argument_validator "x-expires", VALIDATOR_INT_ONE
    add_argument_validator "x-max-length", VALIDATOR_INT_ZERO
    add_argument_validator "x-max-length-bytes", VALIDATOR_INT_ZERO
    add_argument_validator "x-message-ttl", VALIDATOR_INT_ZERO
    add_argument_validator "x-overflow", VALIDATOR_STRING
    add_argument_validator "x-delivery-limit", VALIDATOR_INT_ZERO
    add_argument_validator "x-consumer-timeout", VALIDATOR_INT_ZERO
    add_argument_validator "x-single-active-consumer", VALIDATOR_BOOL
    add_argument_validator "x-message-deduplication", VALIDATOR_BOOL
    add_argument_validator "x-cache-size", VALIDATOR_INT_ZERO
    add_argument_validator "x-cache-ttl", VALIDATOR_INT_ZERO
    add_argument_validator "x-deduplication-header", VALIDATOR_STRING
    add_argument_validator "x-delayed-retry-min", VALIDATOR_INT_ONE
    add_argument_validator "x-delayed-retry-max", VALIDATOR_INT_ONE
    add_argument_validator "x-delayed-retry-multiplier", VALIDATOR_INT32_ONE

    def self.create(vhost : VHost, name : String,
                    exclusive : Bool = false, auto_delete : Bool = false,
                    arguments : AMQP::Table = AMQP::Table.new)
      validate_arguments!(arguments)
      new vhost, name, exclusive, auto_delete, arguments
    end

    # Settings derived from the queue's arguments and its policies. A new
    # instance is built off to the side every time they are (re)applied and
    # published with a single reference store, so readers never see a policy
    # half-applied, limits missing while a policy is re-applied, or a torn
    # value. A published instance is never mutated.
    class Settings
      property max_length : Int64?
      property max_length_bytes : Int64?
      property message_ttl : Int64?
      property expires : Int64?
      property delivery_limit : Int64?
      property? reject_on_overflow = false
      property consumer_timeout : UInt64?
      property dlx : String?
      property dlrk : String?
      property max_age : (Time::Span | Time::MonthSpan)?
      property delayed_retry_min : Int64?
      property delayed_retry_max : Int64?
      property delayed_retry_multiplier : Int32?
      # Set when the policy tightened limits that existing messages must be
      # checked against
      property? enforce_limits = false
      # Only set by policies; federation has no queue argument
      property federation_upstream : String?
      property federation_upstream_set : String?
      getter effective_args = Array(String).new

      def initialize(@consumer_timeout = nil)
      end

      # Deliveries are counted for x-delivery-limit and x-delayed-retry-min
      def counts_deliveries? : Bool
        !!(@delivery_limit || @delayed_retry_min)
      end
    end

    # Published with release and read with acquire ordering, so that a reader
    # on another thread sees the fields as they were when it was published
    @settings = Atomic(Settings).new(Settings.new(Config.instance.consumer_timeout))
    # Built by clear_policy_arguments/apply_policy_argument, published by
    # commit_policy_arguments
    @staged_settings = Settings.new
    # Set by clear_policy_arguments so that only policy passes reconcile
    # federation links, not handle_arguments commits on queue start
    @federation_staged = false
    @delayed_retry_queue : DelayedRetryQueue?
    @retry_queue_lock = Mutex.new
    # Guards @state, the paused flag and the "paused" file. Taken last: a store
    # error pauses the queue under @msg_store_lock.
    @state_lock = Mutex.new
    # A temporary store error is logged at ERROR once, until #resume! tries the store again
    @store_error_logged = false
    # Counts the store errors that paused the queue, see #resume!
    @store_errors = Atomic(UInt32).new(0)
    @exclusive_consumer = false
    @deliveries = Hash(SegmentPosition, Int32).new
    # Mutated, and decided on (exclusivity, auto-delete), under @consumers_lock
    @consumers = Set(Client::Channel::Consumer).new
    @consumers_lock = Mutex.new
    # @consumers.size, readable without the lock (e.g. on the delivery path)
    @consumer_count = Atomic(Int32).new(0)
    @priority_consumer_count = Atomic(Int32).new(0)
    # Set under @consumers_lock when the queue is going away (closed,
    # auto-deleted or expired), so no consumer can be added after that decision
    @consumers_closed = false
    @message_ttl_change = ::Channel(Nil).new

    # Leaf lock: basic.get, acks/closes of any channel and stats all touch
    # the list, and Channel#close holds its @unack_lock meanwhile. The Deque
    # is only reachable through the lock.
    @basic_get_unacked = Sync::Exclusive(Deque(UnackedMessage)).new(Deque(UnackedMessage).new, :unchecked)

    # Consumer accessors

    def consumers : Array(Client::Channel::Consumer)
      @consumers_lock.synchronize { @consumers.to_a }
    end

    def consumers_size : Int32
      @consumer_count.get(:relaxed)
    end

    # False for a standby consumer of a single active consumer queue
    def deliver_to?(consumer : Client::Channel::Consumer) : Bool
      return true unless @single_active_consumer_queue
      @consumers_lock.synchronize do
        sac = @single_active_consumer
        sac.nil? || sac == consumer
      end
    end

    def consumers_empty? : Bool
      consumers_size.zero?
    end

    # BasicGet unacked accessors

    def basic_get_unacked_push(msg : UnackedMessage) : Nil
      @basic_get_unacked.lock(&.push(msg))
    end

    def basic_get_unacked_reject!(& : UnackedMessage -> Bool) : Nil
      @basic_get_unacked.lock(&.reject! { |u| yield u })
    end

    def basic_get_unacked_size : Int32
      @basic_get_unacked.lock(&.size)
    end

    @msg_store_lock = Mutex.new(:reentrant)
    @msg_store : MessageStore
    getter deliver_loop_wg = WaitGroup.new

    getter paused = BoolChannel.new(false)

    def settings : Settings
      @settings.get(:acquire)
    end

    def consumer_timeout : UInt64?
      settings.consumer_timeout
    end

    getter consumers_empty = BoolChannel.new(true)
    @queue_expiration_ttl_change = ::Channel(Nil).new

    # Idle fiber management
    @message_expire_fiber_active = Atomic(Bool).new(false)
    @queue_expire_fiber_active = Atomic(Bool).new(false)
    @policy_limits_fiber_active = Atomic(Bool).new(false)
    @policy_limits_pending = Atomic(Bool).new(false)

    def message_expire_fiber_active?
      @message_expire_fiber_active.get(:relaxed)
    end

    private EXPIRE_FIBER_IDLE_THRESHOLD = 30.seconds

    # The expire loop wakes on deadlines rounded up to this many ms, so
    # messages published close together expire in one batch instead of
    # one wakeup per millisecond. Messages are never expired early.
    EXPIRE_WAKEUP_GRANULARITY_MS = 10_i64

    # The latest deadline (unix ms) that can be rounded up to the granularity
    # without overflowing. A message whose TTL ends later never expires.
    MAX_EXPIRE_AT = Int64::MAX - EXPIRE_WAKEUP_GRANULARITY_MS

    # Time until the expire loop should wake up for a message expiring at
    # *expire_at* (unix ms)
    def self.time_to_expiration_wakeup(expire_at : Int64) : Time::Span
      now = RoughTime.unix_ms
      return Time::Span.zero if expire_at <= now
      g = EXPIRE_WAKEUP_GRANULARITY_MS
      wake_at = (expire_at + g - 1) // g * g
      (wake_at - now).milliseconds
    end

    getter? internal = false

    private def queue_expire_loop
      @vhost.closed.when_false.receive?
      loop do
        break if closed? || !settings.expires
        select
        when @consumers_empty.when_true.receive
        when @queue_expiration_ttl_change.receive
          next
        end
        break unless ttl = settings.expires
        @log.debug { "Queue expires in #{ttl}ms" }
        select
        when @queue_expiration_ttl_change.receive
        when @consumers_empty.when_false.receive
        when timeout ttl.milliseconds
          # A consumer added as the TTL fired keeps the queue alive
          next unless expire_queue
          close
          break
        end
      end
    rescue ::Channel::ClosedError
    end

    private def message_expire_loop
      @vhost.closed.when_false.receive?
      loop do
        break unless wait_for_consumers_empty
        break unless wait_for_messages
        next unless consumers_empty?
        break unless wait_for_message_expiration
      rescue ex : MessageStore::Error
        pause_on_store_error(ex)
        wait_for_resume
      end
    rescue ::Channel::ClosedError
    ensure
      @message_expire_fiber_active.set(false, :release)
      ensure_expire_fiber # restart if msg arrived during teardown
    end

    # The wait_for_* helpers below return false once the fiber has been idle
    # long enough to stop, and true when the loop should keep going.

    private def wait_for_consumers_empty : Bool
      select
      when @consumers_empty.when_true.receive
        @log.debug { "Consumers empty" }
        true
      when timeout EXPIRE_FIBER_IDLE_THRESHOLD
        @log.debug { "Idle timeout while waiting for consumers empty, stopping fiber" }
        false
      end
    end

    private def wait_for_messages : Bool
      select
      when @msg_store.empty.when_false.receive
        @log.debug { "Message store not empty" }
        true
      when timeout EXPIRE_FIBER_IDLE_THRESHOLD
        @log.debug { "Idle timeout while waiting for messages, stopping fiber" }
        false
      end
    end

    private def wait_for_message_expiration : Bool
      if ttl = time_to_message_expiration
        @log.debug { "Next message TTL: #{ttl}" }
        select
        when @message_ttl_change.receive
          @log.debug { "Message TTL changed" }
        when @msg_store.empty.when_true.receive # might be empty now (from basic get)
          @log.debug { "Message store is empty" }
        when @consumers_empty.when_false.receive
          @log.debug { "Got consumers" }
        when timeout ttl
          @log.debug { "Message TTL reached" }
          expire_messages
        end
        true
      else
        # first message in queue should not be expired
        # wait for empty queue or TTL change
        select
        when @message_ttl_change.receive
          @log.debug { "Message TTL changed" }
          true
        when @msg_store.empty.when_true.receive
          @log.debug { "Msg store is empty" }
          true
        when timeout EXPIRE_FIBER_IDLE_THRESHOLD
          @log.debug { "Idle timeout while no messages need expiring, stopping fiber" }
          false
        end
      end
    end

    getter name, arguments, vhost
    getter? auto_delete, exclusive
    # The connection that declared this exclusive queue, told when the queue is deleted
    property exclusive_owner : AMQP::Client?
    # Changed under @state_lock, together with its side effects (the paused
    # channel and file), as pause/resume/close/delete can be called from
    # different threads at once, but atomic so that it's read without the lock
    @state = Atomic(QueueState).new(QueueState::Running)

    def closed? : Bool
      s = state
      s.closed? || s.deleted?
    end

    def state : QueueState
      @state.get(:acquire)
    end

    getter empty : BoolChannel
    getter single_active_consumer : Client::Channel::Consumer? = nil
    @single_active_consumer_queue = false
    @data_dir : String
    Log = LavinMQ::Log.for "queue"
    @metadata : ::Log::Metadata
    @deduper : Deduplication::Deduper?

    protected def initialize(@vhost : VHost, @name : String,
                             @exclusive : Bool = false, @auto_delete : Bool = false,
                             @arguments : AMQP::Table = AMQP::Table.new)
      @data_dir = make_data_dir
      @metadata = ::Log::Metadata.new(nil, {queue: @name, vhost: @vhost.name})
      @log = Logger.new(Log, @metadata)
      dotqueue_file = File.join(@data_dir, ".queue")
      dotqueue_info = File.info?(dotqueue_file)
      fresh = dotqueue_info.nil?
      # It isn't fsynced, so a crash can leave it empty
      if dotqueue_info.nil? || dotqueue_info.size != @name.bytesize
        File.open(dotqueue_file, "w") { |f| f.sync = true; f.print @name }
        @vhost.replicator.try &.replace_file(dotqueue_file) if durable?
      elsif durable?
        @vhost.replicator.try &.register_file(dotqueue_file)
      end
      @msg_store = init_msg_store(@data_dir)
      @empty = @msg_store.empty
      @dead_letter = Argument::DeadLettering::DeadLetterer.new(@vhost, @name, @log)
      # Dispatch through Queue+ so the compiler instantiates these once, not per subclass
      # The cast hides self from the ivar initialization check: keep this last
      queue = self.as(Queue)
      begin
        queue.start
      rescue ex
        fresh ? queue.delete : queue.close
        raise ex
      end
    end

    protected def start : Nil
      restore_state
      handle_arguments
      init_retry_queue if settings.delayed_retry_min
      ensure_queue_expire_fiber
      start_message_expire_loop if should_start_expire_fiber?
    end

    private def restore_state : Nil
      restore_paused
      if @msg_store.failed?
        @log.error { "Failed, message data can't be loaded. #{unreadable_advice}" }
        @state_lock.synchronize { set_failed }
      end
    end

    private def unreadable_advice : String
      MessageStore::UnreadableError.advice("queue")
    end

    # A pause by an operator is kept over a restart of the broker
    private def restore_paused : Nil
      if File.exists?(File.join(@data_dir, ".paused")) # Migrate '.paused' files to 'paused'
        FileSystem.durable_rename(File.join(@data_dir, ".paused"), File.join(@data_dir, "paused"))
      end
      if File.exists?(paused_file)
        @state.set(QueueState::Paused, :release)
        @paused.set(true)
        @vhost.replicator.try &.register_file(paused_file) if durable?
      end
    end

    protected def start_message_expire_loop
      return if @message_expire_fiber_active.swap(true)
      @log.debug { "Starting message expire loop" }
      spawn message_expire_loop, name: "Queue#message_expire_loop #{@vhost.name}/#{@name}"
    end

    private def ensure_queue_expire_fiber
      return if closed? || !settings.expires
      return if @queue_expire_fiber_active.swap(true)
      spawn(name: "Queue#queue_expire_loop #{@vhost.name}/#{@name}") do
        queue_expire_loop
      rescue ex
        @log.error(ex) { "queue_expire_loop failed" }
      ensure
        @queue_expire_fiber_active.set(false, :release)
        ensure_queue_expire_fiber
      end
    end

    private def schedule_policy_limits
      @policy_limits_pending.set(true, :release)
      ensure_policy_limits_fiber
    end

    private def ensure_policy_limits_fiber
      return if closed? || !@policy_limits_pending.get(:acquire)
      return if @policy_limits_fiber_active.swap(true)
      spawn apply_policy_limits, name: "Queue#apply_policy_limits #{@vhost.name}/#{@name}"
    end

    private def apply_policy_limits
      @vhost.closed.when_false.receive?
      while !closed? && @policy_limits_pending.swap(false)
        @msg_store_lock.synchronize do
          break if closed?
          # Read the current limits after acquiring the lock. Policy churn while
          # this pass yields requests another pass, without spawning more fibers.
          # A failed operation must not skip the other limit check or discard
          # another policy update that arrived during this pass.
          begin
            drop_overflow
          rescue ex
            @log.error(ex) { "drop_overflow failed" }
          end
          begin
            drop_redelivered
          rescue ex
            @log.error(ex) { "drop_redelivered failed" }
          end
        end
      end
    rescue ::Channel::ClosedError
    ensure
      @policy_limits_fiber_active.set(false, :release)
      ensure_policy_limits_fiber
    end

    # Ensure the expire fiber is running if there are messages that need expiring
    private def ensure_expire_fiber
      if !closed? && !@message_expire_fiber_active.get(:acquire)
        # Through Queue+, or delayed queues get their own copies of the expire loop fiber
        self.as(Queue).start_message_expire_loop if should_start_expire_fiber?
      end
    end

    # Check if we need the expire fiber running
    private def should_start_expire_fiber? : Bool
      return false if @msg_store.size == 0 # No messages to expire
      return false unless consumers_empty? # Expire loop can't run with consumers present; rm_consumer will restart it
      return true if settings.message_ttl  # Queue-level TTL means all messages need expiring
      return false if @msg_store.failed?

      # Check if first message has TTL (including expiration: "0" for immediate expiry)
      @msg_store_lock.synchronize do
        @msg_store.first?.try { |env| !env.message.ttl.nil? } || false
      end
    rescue ex : MessageStore::Error
      pause_on_store_error(ex)
      false
    end

    # own method so that it can be overriden in other queue implementations
    private def init_msg_store(data_dir)
      replicator = durable? ? @vhost.replicator : nil
      MessageStore.new(data_dir, replicator, durable?, metadata: @metadata, persister: @vhost.persister)
    end

    # Where a queue, or an MQTT session, named *name* keeps its files
    def self.data_dir(vhost : VHost, name : String, durable : Bool) : String
      if durable
        File.join(vhost.data_dir, Digest::SHA1.hexdigest name)
      else
        File.join(vhost.data_dir, "transient", Digest::SHA1.hexdigest name)
      end
    end

    private def make_data_dir : String
      data_dir = Queue.data_dir(@vhost, @name, durable?)
      if Dir.exists? data_dir
        # delete left over files from transient queues
        unless durable?
          FileUtils.rm_r data_dir
          Dir.mkdir_p data_dir
        end
      elsif durable?
        Dir.mkdir_p data_dir
        # Nothing in the queue's directory is durable before a confirmed
        # publish, and a lost directory is recreated from the definitions on
        # start, so its entry is fsynced with the next confirm instead of on
        # every declare
        @vhost.persister.mark_dirty(@vhost.data_dir)
      else
        Dir.mkdir_p data_dir
      end
      data_dir
    end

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

    def self.generate_name
      "amq.gen-#{Random::Secure.urlsafe_base64(24)}"
    end

    def bindings
      @vhost.queue_bindings(self)
    end

    def redeclare
      @queue_expiration_ttl_change.try_send? nil
    end

    def has_exclusive_consumer?
      @exclusive_consumer
    end

    # A queue with an exclusive consumer refuses all other consumers, and an
    # exclusive consumer is refused while the queue has any consumers
    private def in_exclusive_use?(new_consumer_exclusive : Bool) : Bool
      @exclusive_consumer || (new_consumer_exclusive && !@consumers.empty?)
    end

    private def apply_policy_argument(key : String, value : JSON::Any) : Bool # ameba:disable Metrics/CyclomaticComplexity
      @log.debug { "Applying policy #{key}: #{value}" }
      settings = @staged_settings
      case key
      when "max-length"
        unless settings.max_length.try &.< value.as_i64
          settings.max_length = value.as_i64
          settings.effective_args.delete("x-max-length")
          settings.enforce_limits = true
          return true
        end
      when "max-length-bytes"
        unless settings.max_length_bytes.try &.< value.as_i64
          settings.max_length_bytes = value.as_i64
          settings.effective_args.delete("x-max-length-bytes")
          settings.enforce_limits = true
          return true
        end
      when "message-ttl"
        unless settings.message_ttl.try &.< value.as_i64
          settings.message_ttl = value.as_i64
          settings.effective_args.delete("x-message-ttl")
          return true
        end
      when "expires"
        unless settings.expires.try &.< value.as_i64
          settings.expires = value.as_i64
          settings.effective_args.delete("x-expires")
          return true
        end
      when "overflow"
        overflow = value.as_s
        if overflow.in?("reject-publish", "drop-head")
          settings.reject_on_overflow = overflow == "reject-publish"
          settings.effective_args.delete("x-overflow")
          return true
        end
      when "dead-letter-exchange"
        if settings.dlx.nil?
          settings.dlx = value.as_s
          settings.effective_args.delete("x-dead-letter-exchange")
          return true
        end
      when "dead-letter-routing-key"
        if settings.dlrk.nil?
          settings.dlrk = value.as_s
          settings.effective_args.delete("x-dead-letter-routing-key")
          return true
        end
      when "delivery-limit"
        unless settings.delivery_limit.try &.< value.as_i64
          settings.delivery_limit = value.as_i64
          settings.effective_args.delete("x-delivery-limit")
          settings.enforce_limits = true
          return true
        end
      when "delayed-retry-min", "delayed-retry-multiplier", "delayed-retry-max"
        return apply_delayed_retry_policy(key, value.as_i64)
      when "federation-upstream"
        settings.federation_upstream = value.as_s
        return true
      when "federation-upstream-set"
        settings.federation_upstream_set = value.as_s
        return true
      when "consumer-timeout"
        unless settings.consumer_timeout.try &.< value.as_i64
          settings.consumer_timeout = value.as_i64.to_u64
          settings.effective_args.delete("x-consumer-timeout")
          return true
        end
      end
      false
    end

    # A policy only tunes the retries of a queue declared with
    # x-delayed-retry-min; it never enables or disables them, so the retry
    # queue is created and deleted with the queue only
    private def apply_delayed_retry_policy(key : String, value : Int64) : Bool
      settings = @staged_settings
      return false unless settings.delayed_retry_min
      return false if value < 1
      case key
      when "delayed-retry-min"
        return false if settings.delayed_retry_min.try &.< value
        settings.delayed_retry_min = value
      when "delayed-retry-multiplier"
        return false if value > Int32::MAX
        return false if settings.delayed_retry_multiplier.try &.< value
        settings.delayed_retry_multiplier = value.to_i32
      when "delayed-retry-max"
        return false if settings.delayed_retry_max.try &.< value
        settings.delayed_retry_max = value
      end
      settings.effective_args.delete("x-#{key}")
      true
    end

    private def clear_policy_arguments
      @staged_settings = settings_from_arguments
      @federation_staged = true
    end

    private def handle_arguments
      @policy_lock.synchronize do
        @staged_settings = settings_from_arguments
        commit_policy_arguments
      end
    end

    # Publish the staged settings, then act on them
    private def commit_policy_arguments
      settings = @staged_settings
      @dead_letter.set_target(settings.dlx, settings.dlrk)
      @settings.set(settings, :release)
      @queue_expiration_ttl_change.try_send? nil
      ensure_queue_expire_fiber
      @message_ttl_change.try_send? nil
      ensure_expire_fiber if settings.message_ttl
      schedule_policy_limits if settings.enforce_limits?
      if @federation_staged
        @federation_staged = false
        @vhost.upstreams.try &.reconcile_link(self, settings.federation_upstream, settings.federation_upstream_set)
      end
    end

    private def settings_from_arguments : Settings # ameba:disable Metrics/CyclomaticComplexity
      settings = Settings.new
      effective_args = settings.effective_args
      settings.dlx = parse_header("x-dead-letter-exchange", String)
      effective_args << "x-dead-letter-exchange" if settings.dlx
      settings.dlrk = parse_header("x-dead-letter-routing-key", String)
      effective_args << "x-dead-letter-routing-key" if settings.dlrk
      settings.expires = parse_header("x-expires", Int).try &.to_i64
      effective_args << "x-expires" if settings.expires
      settings.max_length = parse_header("x-max-length", Int).try &.to_i64
      effective_args << "x-max-length" if settings.max_length
      settings.max_length_bytes = parse_header("x-max-length-bytes", Int).try &.to_i64
      effective_args << "x-max-length-bytes" if settings.max_length_bytes
      settings.message_ttl = parse_header("x-message-ttl", Int).try &.to_i64
      effective_args << "x-message-ttl" if settings.message_ttl
      settings.delivery_limit = parse_header("x-delivery-limit", Int).try &.to_i64
      effective_args << "x-delivery-limit" if settings.delivery_limit
      overflow = parse_header("x-overflow", String)
      settings.reject_on_overflow = overflow == "reject-publish"
      effective_args << "x-overflow" if settings.reject_on_overflow? || overflow == "drop-head"
      @single_active_consumer_queue = parse_header("x-single-active-consumer", Bool) == true
      effective_args << "x-single-active-consumer" if @single_active_consumer_queue
      settings.consumer_timeout = parse_header("x-consumer-timeout", Int).try &.to_u64
      effective_args << "x-consumer-timeout" if settings.consumer_timeout
      if parse_header("x-message-deduplication", Bool)
        effective_args << "x-message-deduplication"
        size = parse_header("x-cache-size", Int).try(&.to_u32)
        effective_args << "x-cache-size" if size
        ttl = parse_header("x-cache-ttl", Int).try(&.to_u32)
        effective_args << "x-cache-ttl" if ttl
        header_key = parse_header("x-deduplication-header", String)
        effective_args << "x-deduplication-header" if header_key
        @deduper ||= begin
          cache = Deduplication::MemoryCache(AMQ::Protocol::Field).new(size)
          Deduplication::Deduper.new(cache, ttl, header_key)
        end
      end
      settings.delayed_retry_min = parse_header("x-delayed-retry-min", Int).try(&.to_i64)
      if settings.delayed_retry_min
        if @deduper
          raise LavinMQ::Error::PreconditionFailed.new(
            "x-delayed-retry-min cannot be combined with x-message-deduplication")
        end
        effective_args << "x-delayed-retry-min"
        settings.delayed_retry_multiplier = parse_header("x-delayed-retry-multiplier", Int).try(&.to_i32)
        effective_args << "x-delayed-retry-multiplier" if settings.delayed_retry_multiplier
        settings.delayed_retry_max = parse_header("x-delayed-retry-max", Int).try(&.to_i64)
        effective_args << "x-delayed-retry-max" if settings.delayed_retry_max
      end
      settings
    end

    private macro parse_header(header, type)
      if value = @arguments["{{ header.id }}"]?
        value.as?({{ type }}) || raise LavinMQ::Error::PreconditionFailed.new("{{ header.id }} header not a {{ type.id }}")
      end
    end

    # Creates the retry queue when this queue starts, and nowhere else. It
    # only closes with this queue.
    private def init_retry_queue : Nil
      # The definitions lock first, as a delete through the definitions takes them
      @vhost.synchronize_definitions do
        @retry_queue_lock.synchronize do
          return if closed?
          return if @delayed_retry_queue
          queue = DelayedRetryQueue.create(@vhost, self)
          @delayed_retry_queue = queue
          @vhost.register_queue(queue)
        end
      end
    rescue ex : LavinMQ::Error::PreconditionFailed
      raise ex
    rescue ex
      @log.error(ex) { "Failed to create retry queue, rejected messages are requeued instantly until the broker is restarted" }
    end

    # The message keeps its original timestamp while delayed, so x-message-ttl
    # keeps applying to the message's total age; the delayed store expires at
    # timestamp + x-delay, so the age since publish is folded into the delay
    private def route_to_retry_queue(sp : SegmentPosition, msg : BytesMessage, retry_queue : DelayedRetryQueue, base_delay : Int64) : Bool
      delivery_count = @msg_store_lock.synchronize { @deliveries.fetch(sp, 1) }
      delay_ms = calculate_retry_delay(base_delay, delivery_count)
      props = msg.properties
      h = props.headers || AMQP::Table.new
      h["x-delay"] = delay_from(msg, delay_ms)
      h["x-delivery-count"] = delivery_count
      props.headers = h
      retry_msg = Message.moved_copy(msg, properties: props)
      return false unless retry_queue.delay(retry_msg)
      delete_moved(sp)
      true
    end

    # Deletes a message that is acked, dropped, or stored where it was moved
    # to: the retry queue or the queues it was dead-lettered to. If the delete
    # fails the message isn't put back, which would deliver it again. It's
    # still in its segment, so it can come back after a restart.
    private def delete_moved(sp : SegmentPosition) : Nil
      delete_moved(sp) { }
    end

    private def delete_moved(sp : SegmentPosition, &) : Nil
      delete_message(sp) { yield }
    rescue ex : MessageStore::Error
      @log.debug(ex) { "Failed to delete #{sp}" }
      pause_on_store_error(ex)
    end

    # The delay never extends past the message's TTL, so a message whose TTL
    # runs out while delayed is released, and expired, at that time
    protected def delay_from(msg : BytesMessage, backoff : Int64) : UInt32
      age = RoughTime.unix_ms - msg.timestamp
      age = 0_i64 if age < 0
      delay = backoff + age
      if expire_at = expire_at(msg)
        delay = Math.min(delay, expire_at - msg.timestamp)
      end
      delay.clamp(0_i64, DELAYED_RETRY_MAX_DELAY_MS).to_u32
    end

    # Whether a message of this queue held by the retry queue has outlived its TTL
    protected def expired_while_delayed?(msg : BytesMessage) : Bool
      has_expired?(msg, requeue: true)
    end

    # Dead-letters a message of this queue that the retry queue holds. The
    # block removes it from the retry queue once routed
    protected def dead_letter_delayed(msg : BytesMessage, reason : Symbol, &routed : Bool -> Nil) : Nil
      @vhost.count_dead_lettered(reason, dlx: !(msg.dlx || @dead_letter.dlx).nil?)
      @dead_letter.route(msg, reason, &routed)
    end

    protected def retry_delay_for(delivery_count : Int32) : Int64
      calculate_retry_delay(settings.delayed_retry_min || 1_i64, delivery_count)
    end

    # Delay for attempt n: base × n, or base × multiplier^(n-1) with a multiplier,
    # clamped at x-delayed-retry-max and the UInt32 range of x-delay. The cap
    # never ends retries; termination is governed by x-delivery-limit only.
    private def calculate_retry_delay(base_delay : Int64, delivery_count : Int32) : Int64
      settings = self.settings
      cap = Math.min(settings.delayed_retry_max || DELAYED_RETRY_MAX_DELAY_MS, DELAYED_RETRY_MAX_DELAY_MS)
      delay = Math.min(base_delay, cap)
      if mult = settings.delayed_retry_multiplier
        # Without a delivery limit the count is unbounded, and a constant
        # delay would otherwise loop once per attempt
        return delay if mult == 1
        (delivery_count - 1).times do
          if delay > cap // mult
            delay = cap
            break
          end
          delay *= mult
        end
      elsif delivery_count > cap // delay
        delay = cap
      else
        delay *= delivery_count
      end
      Math.min(delay, cap)
    end

    def immediate_delivery?
      @consumers_lock.synchronize do
        @consumers.any? &.accepts?
      end
    end

    def message_count
      @msg_store.size.to_u32
    end

    def empty? : Bool
      @msg_store.empty?
    end

    def consumer_count
      consumers_size.to_u32
    end

    def state_match?(states : Array(QueueState)) : Bool
      states.includes?(state)
    end

    # Kept over a restart of the broker, unlike a pause by a store error, so
    # the file is written also when the queue is paused or failed already
    def pause! : Nil
      @state_lock.synchronize do
        return unless state.running? || state.paused? || state.failed?
        # Not empty: a follower applies a replaced file of zero bytes as a delete
        File.write(paused_file, @name)
        @vhost.replicator.try &.replace_file(paused_file) if durable?
        set_paused
      end
    end

    # Under @state_lock. Returns true if the queue was running.
    private def set_paused : Bool
      return false unless state.running?
      @state.set(QueueState::Paused, :release)
      @paused.set(true)
      @log.debug { "Paused" }
      true
    end

    # Under @state_lock. The store has data it can't read: nothing is
    # delivered until the queue is deleted. Returns true if it wasn't failed.
    private def set_failed : Bool
      state = self.state
      return false unless state.running? || state.paused?
      @state.set(QueueState::Failed, :release)
      @paused.set(true)
      true
    end

    # The queue is paused, not closed, when its message store fails: nothing
    # more is delivered, and publishes are still stored. This pause isn't kept
    # over a restart of the broker, which loads the store again. If the store
    # has data it can't read the queue is failed instead, see #set_failed, and
    # publishes are nacked, see #publish_internal.
    private def pause_on_store_error(ex : MessageStore::Error) : Nil
      @store_errors.add(1, :release)
      return if closed?
      failed = @msg_store.failed?
      log_error = @state_lock.synchronize do
        next set_failed if failed
        set_paused
        next false if @store_error_logged
        @store_error_logged = true
        true
      end
      if log_error
        @log.error(ex) do
          if failed
            "Failed, message data can't be read. #{unreadable_advice}"
          else
            "Paused due to a temporary message store error, resume the queue to try again"
          end
        end
      else
        @log.debug(ex) { "Message store error while paused" }
      end
    end

    # For a loop that a store error paused, raises when the queue is closed
    private def wait_for_resume : Nil
      @paused.when_false.receive
    end

    # Refused for a failed queue, which can only be deleted. An operator's
    # pause of it is removed all the same.
    def resume! : Nil
      errors = @state_lock.synchronize do
        return unless state.paused? || state.failed?
        if File.delete?(paused_file)
          @vhost.replicator.try &.delete_file(paused_file) if durable?
        end
        if state.failed?
          raise LavinMQ::Error::PreconditionFailed.new("Message data in queue '#{@name}' can't be read, it can't be resumed. #{unreadable_advice}")
        end
        @store_error_logged = false
        @store_errors.get(:acquire)
      end
      # The limits first, which a store error can have stopped: nothing is
      # delivered that they would drop
      @msg_store_lock.synchronize do
        drop_overflow
        drop_redelivered
      end
      resumed = @state_lock.synchronize do
        # Not if a store error came meanwhile, from the limits or another
        # path, an operator paused it, or it failed or closed
        next false if !state.paused? || File.exists?(paused_file)
        next false unless @store_errors.get(:acquire) == errors
        @state.set(QueueState::Running, :release)
        @paused.set(false)
        true
      end
      return unless resumed
      @log.debug { "Resumed" }
      @msg_store.empty.signal_one(false)
      ensure_expire_fiber
    end

    # Why the queue is paused, nil if it isn't: "operator" if it was paused
    # through the API, else "store_error", which a resume tries again
    def paused_reason : String?
      return unless state.paused?
      File.exists?(paused_file) ? "operator" : "store_error"
    end

    private def paused_file : String
      File.join(@data_dir, "paused")
    end

    def close : Bool
      # Under @state_lock so that a pause!/resume! in progress finishes its
      # side effects before the queue is torn down
      @state_lock.synchronize do
        return false if closed?
        @state.set(QueueState::Closed, :release)
      end
      tear_down
    end

    private def tear_down : Bool
      # Before yielding or deleting, so a redeclared queue can't get this link
      @vhost.upstreams.try &.stop_link(self)
      @queue_expiration_ttl_change.close
      @message_ttl_change.close
      @paused.close
      @consumers_empty.close
      @consumers_lock.synchronize do
        @consumers_closed = true
        @consumers.each &.cancel
        @consumers.clear
        @consumer_count.set(0, :relaxed)
        @exclusive_consumer = false
        @priority_consumer_count.set(0, :relaxed)
      end
      Fiber.yield           # Let deliver_loop fibers start and react to closed channels
      @deliver_loop_wg.wait # Wait for all deliver loops to exit before closing mmap:s
      @msg_store_lock.synchronize do
        @msg_store.close
        @deliveries.clear
      end
      @basic_get_unacked.lock(&.clear)
      @deduper = nil
      delete if !durable? || @exclusive
      @retry_queue_lock.synchronize { @delayed_retry_queue }.try &.close
      Fiber.yield
      @log.debug { "Closed" }
      true
    end

    def delete : Bool
      was_closed = @state_lock.synchronize do
        s = state
        return false if s.deleted?
        @state.set(QueueState::Deleted, :release)
        s.closed?
      end
      # Outside @retry_queue_lock: the delete takes the definitions lock, which
      # #init_retry_queue holds while it takes @retry_queue_lock
      retry_queue = @retry_queue_lock.synchronize do
        @delayed_retry_queue.tap { @delayed_retry_queue = nil }
      end
      retry_queue.try &.delete
      tear_down unless was_closed
      @msg_store_lock.synchronize do
        @msg_store.delete
      end
      if durable?
        @vhost.replicator.try do |r|
          dotqueue_file = File.join(@data_dir, ".queue")
          r.delete_file(dotqueue_file)
          # Removed locally with the store's directory. Under the lock, so a
          # concurrent #pause! can't replicate the file after this delete
          @state_lock.synchronize { r.delete_file(paused_file) }
        end
      end
      @vhost.delete_queue(@name)
      @log.info { "(messages=#{message_count}) Deleted" }
      @exclusive_owner.try &.exclusive_queue_deleted(self)
      true
    end

    def details_tuple
      stats = queue_stats_details
      {
        name:                         @name,
        durable:                      durable?,
        exclusive:                    @exclusive,
        auto_delete:                  @auto_delete,
        arguments:                    @arguments,
        consumers:                    consumers_size,
        vhost:                        @vhost.name,
        messages:                     @msg_store.size + stats[:messages_unacknowledged],
        total_bytes:                  @msg_store.bytesize + stats[:message_bytes_unacknowledged],
        messages_persistent:          durable? ? @msg_store.size + stats[:messages_unacknowledged] : 0,
        ready:                        @msg_store.size, # Deprecated, to be removed in next major version
        messages_ready:               @msg_store.size,
        ready_bytes:                  @msg_store.bytesize, # Deprecated, to be removed in next major version
        message_bytes_ready:          @msg_store.bytesize,
        ready_avg_bytes:              @msg_store.avg_bytesize,
        unacked:                      stats[:unacked], # Deprecated, to be removed in next major version
        messages_unacknowledged:      stats[:messages_unacknowledged],
        unacked_bytes:                stats[:unacked_bytes], # Deprecated, to be removed in next major version
        message_bytes_unacknowledged: stats[:message_bytes_unacknowledged],
        unacked_avg_bytes:            stats[:unacked_avg_bytes],
        operator_policy:              operator_policy.try &.name,
        policy:                       policy.try &.name,
        exclusive_consumer_tag:       exclusive_consumer_tag,
        single_active_consumer_tag:   @single_active_consumer.try &.tag,
        state:                        state,
        paused_reason:                paused_reason,
        effective_policy_definition:  Policy.merge_definitions(policy, operator_policy),
        message_stats:                current_stats_details,
        effective_arguments:          settings.effective_args,
        effective_policy_arguments:   effective_policy_args,
        internal:                     internal?,
        delayed_retry:                delayed_retry_details,
        primary_queue:                primary_queue_name,
      }
    end

    def primary_queue_name : String?
    end

    private def delayed_retry_details
      settings = self.settings
      return unless min = settings.delayed_retry_min
      # Nil when the retry queue couldn't be created, e.g. a name too long
      retry_queue = @retry_queue_lock.synchronize { @delayed_retry_queue }
      {
        min:              min,
        multiplier:       settings.delayed_retry_multiplier,
        max:              settings.delayed_retry_max,
        delivery_limit:   settings.delivery_limit,
        messages_delayed: retry_queue.try(&.message_count) || 0_u32,
        retry_queue:      retry_queue.try(&.name),
      }
    end

    private def exclusive_consumer_tag : String?
      return unless @exclusive_consumer
      @consumers_lock.synchronize { @consumers.find(&.exclusive?).try(&.tag) }
    end

    enum PublishResult
      Ok       # message accepted and stored
      Dropped  # message was a duplicate
      Overflow # rejected by max-length / max-length-bytes (overflow=reject-publish)
      Closed   # queue closed, the message wasn't stored
      Failed   # the store has data it can't read, nothing more is stored in it
    end

    class Closed < Exception; end

    def publish(msg : Message) : PublishResult
      strip_delivery_count(msg)
      publish_internal(msg)
    end

    # On retry-enabled queues the x-delivery-count header carries the retry
    # budget through the retry queue round trip, so it must not be settable
    # from outside: not by publishers and not inherited from an upstream
    # queue's dead-lettering. The retry queue itself bypasses this by
    # republishing through #publish_internal.
    protected def strip_delivery_count(msg : Message) : Nil
      return unless settings.delayed_retry_min
      if (headers = msg.properties.headers) && headers.has_key?("x-delivery-count")
        headers.delete("x-delivery-count")
        msg.properties.headers = headers
      end
    end

    protected def publish_internal(msg : Message, dlx_tasks : Argument::DeadLettering::Tasks? = nil) : PublishResult
      return PublishResult::Closed if closed?
      # Every message stored now would be lost, with the rest, when the queue
      # is deleted. Before the deduplication, which would drop a retry.
      return PublishResult::Failed if @msg_store.failed?
      if d = @deduper
        if d.duplicate?(msg)
          dedup_count_atomic_add!
          return PublishResult::Dropped
        end
        d.add(msg)
      end
      was_empty = false
      pushed = false
      @msg_store_lock.synchronize do
        # Checked under the lock: other publishers can fill the queue while
        # this one waits for it, and a message pushed past the limit would
        # make drop_overflow drop the confirmed head
        return PublishResult::Overflow if reject_on_overflow?(msg)
        # Again under the lock: a read can have failed the store meanwhile
        return PublishResult::Failed if @msg_store.failed?
        was_empty = @msg_store.empty?
        @msg_store.push(msg)
        pushed = true
        publish_count_add!
        drop_overflow(dlx_tasks)
      end
      ensure_consumers_deliver_loops if was_empty

      # Record activity if message has TTL (needs expiration)
      if settings.message_ttl || msg.properties.expiration
        ensure_expire_fiber
      end

      PublishResult::Ok
    rescue MessageStore::ClosedError
      # A racing delete closed the store. If push hadn't stored the message it's
      # not stored (avoids an HTTP 500); if it had, a later ClosedError from the
      # post-publish expire-fiber check still means the publish succeeded.
      pushed ? PublishResult::Ok : PublishResult::Closed
    end

    private def reject_on_overflow?(msg) : Bool
      settings = self.settings
      return false unless settings.reject_on_overflow?
      if ml = settings.max_length
        if @msg_store.size >= ml
          @log.debug { "Overflow reject message #{msg}" }
          return true
        end
      end

      if mlb = settings.max_length_bytes
        if @msg_store.bytesize + msg.bytesize >= mlb
          @log.debug { "Overflow reject message #{msg}" }
          return true
        end
      end
      false
    end

    private def ensure_consumers_deliver_loops : Nil
      @consumers_lock.synchronize do
        if sac = @single_active_consumer
          sac.ensure_deliver_loop
        else
          @consumers.each do |consumer|
            consumer.ensure_deliver_loop
          end
        end
      end
    end

    # ameba:disable Metrics/CyclomaticComplexity
    private def drop_overflow(dlx_tasks : Argument::DeadLettering::Tasks? = nil) : Nil
      settings = self.settings
      # In reject-publish mode publishes past the limit are refused instead,
      # and a stored message is never dropped for the limit
      return if settings.reject_on_overflow?
      ml = settings.max_length
      mlb = settings.max_length_bytes
      return unless ml || mlb
      # Nothing can be read, and nothing more is stored, until the queue is deleted
      return if @msg_store.failed?
      # Special case when a limit is set to 0 and a consumer accepts, the messages
      # should be delivered instantly
      return if ((ml == 0) || (mlb == 0)) && immediate_delivery?

      counter = 0
      if ml
        @msg_store_lock.synchronize do
          while @msg_store.size > ml
            env = @msg_store.shift? || break
            @log.debug { "Overflow drop head sp=#{env.segment_position}" }
            expire_msg(env, :maxlen, dlx_tasks)
            counter &+= 1
            if counter >= 16 * 1024
              Fiber.yield
              counter = 0
            end
          end
        end
      end

      if mlb
        @msg_store_lock.synchronize do
          while @msg_store.bytesize > mlb
            env = @msg_store.shift? || break
            @log.debug { "Overflow drop head sp=#{env.segment_position}" }
            expire_msg(env, :maxlenbytes, dlx_tasks)
            counter &+= 1
            if counter >= 16 * 1024
              Fiber.yield
              counter = 0
            end
          end
        end
      end
    rescue ex : MessageStore::Error
      # The limit is enforced again once the queue is resumed
      pause_on_store_error(ex)
    end

    private def drop_redelivered : Nil
      counter = 0
      return if @msg_store.failed?
      if limit = settings.delivery_limit
        @msg_store_lock.synchronize do
          loop do
            env = @msg_store.first? || break
            delivery_count = @deliveries.fetch(env.segment_position, 0) || break
            break unless delivery_count > limit
            env = @msg_store.shift? || break
            @log.debug { "Over delivery limit, drop sp=#{env.segment_position}" }
            expire_msg(env, :delivery_limit)
            counter &+= 1
            if counter >= 16 * 1024
              Fiber.yield
              counter = 0
            end
          end
        end
      end
    rescue ex : MessageStore::Error
      pause_on_store_error(ex)
    end

    private def time_to_message_expiration : Time::Span?
      # The message is a view into its segment, which a purge or delete on
      # another thread can unmap as soon as the lock is released
      expire_at = @msg_store_lock.synchronize do
        env = @msg_store.first? || return
        @log.debug { "Checking if message #{env.message} has to be expired" }
        expire_at(env.message)
      end
      if expire_at
        Queue.time_to_expiration_wakeup(expire_at)
      end
    end

    private def has_expired?(msg : BytesMessage, requeue = false) : Bool
      return false if zero_ttl?(msg) && !requeue && !consumers_empty?
      if expire_at = expire_at(msg)
        expire_at <= RoughTime.unix_ms
      else
        false
      end
    end

    private def zero_ttl?(msg) : Bool
      msg.ttl == 0 || settings.message_ttl == 0
    end

    private def expire_at(msg : BytesMessage) : Int64?
      if ttl = settings.message_ttl
        ttl = (mttl = msg.ttl) ? Math.min(ttl, mttl) : ttl
      else
        ttl = msg.ttl || return
      end
      # a deadline past MAX_EXPIRE_AT never expires; the expire fiber then sleeps,
      # but messages behind it still expire on delivery via has_expired?
      expire_at = msg.timestamp &+ ttl
      return if expire_at > MAX_EXPIRE_AT || expire_at < 0
      expire_at
    end

    private def expire_messages : Nil
      i = 0
      @msg_store_lock.synchronize do
        loop do
          env = @msg_store.first? || break
          msg = env.message
          @log.debug { "Checking if next message #{msg} has expired" }
          if has_expired?(msg)
            # shift it out from the msgs store, first time was just a peek
            env = @msg_store.shift? || break
            expire_msg(env, :expired)
            i += 1
          else
            break
          end
        end
      end
      @log.info { "Expired #{i} messages" } if i > 0
    end

    private def expire_msg(env : Envelope, reason : Symbol, dlx_tasks : Argument::DeadLettering::Tasks? = nil)
      expire_msg(env.segment_position, reason, dlx_tasks)
    end

    private def expire_msg(sp : SegmentPosition, reason : Symbol, dlx_tasks : Argument::DeadLettering::Tasks? = nil)
      dlx = sp.has_dlx? || !@dead_letter.dlx.nil?
      @vhost.count_dead_lettered(reason, dlx: dlx)
      if dlx
        @log.debug { "Expiring #{sp} now due to #{reason}" }
        # The message is published into other queues outside @msg_store_lock,
        # while a concurrent purge or queue/vhost delete can delete or close
        # its segment, so the segment is leased until the routed callback has
        # run. That can be after #route returns, when an outer dead-lettering
        # chain publishes the queued copies (see DeadLetterer#route).
        env = begin
          @msg_store_lock.synchronize { @msg_store.envelope(sp).lease }
        rescue KeyError | MessageStore::ClosedError
          # The segment (or whole store) is already gone: a racing purge or
          # delete removed the message, so there is nothing left to route.
          return
        end
        routed = false
        begin
          @dead_letter.route(env.message, reason, dlx_tasks) do |stored|
            routed = true
            begin
              delete_moved sp if stored
            ensure
              env.release
            end
          end
        rescue ex
          env.release unless routed
          raise ex
        end
      else
        # Not requeued if the delete fails, it was dropped on purpose
        delete_moved sp
      end
    end

    private def expire_queue : Bool
      @log.debug { "Trying to expire queue" }
      @consumers_lock.synchronize do
        return false unless @consumers.empty?
        @consumers_closed = true
      end
      @log.debug { "Queue expired" }
      @vhost.delete_queue(@name)
      true
    end

    def basic_get(no_ack, force = false, & : Envelope -> Nil) : Bool
      state = self.state
      return false if !state.running? && (state.paused? && !force)
      return false if state.failed? # nothing can be read
      @queue_expiration_ttl_change.try_send? nil
      no_ack ? get_no_ack_count_atomic_add! : get_count_atomic_add!
      get(no_ack) do |env|
        yield env
      end.tap { ensure_expire_fiber }
    rescue ClosedError | MessageStore::ClosedError
      # The queue was closed/deleted concurrently with the get (its state
      # or the message store). Report no message available (Basic.GetEmpty)
      # rather than letting the error escape into the connection's read loop.
      false
    end

    # If nil is returned it means that the delivery limit is reached
    def consume_get(no_ack, & : Envelope -> Nil) : Bool
      get(no_ack) do |env|
        yield env
        if env.redelivered
          redeliver_count_atomic_add!
        else
          no_ack ? deliver_no_ack_count_atomic_add! : deliver_count_atomic_add!
        end
      end
    end

    # Delivers up to `buf.size` messages (at most 64), shifted under one
    # acquisition of @msg_store_lock, by yielding each to the block. Expired
    # messages are dead-lettered instead. Returns false if the queue had no
    # message or is paused, true if it shifted any (even if all expired).
    def consume_get(no_ack : Bool, buf : Slice(Envelope), & : Envelope -> Nil) : Bool
      count = shift_batch_for_consume(no_ack, buf)
      return false if count.zero?
      settings = self.settings
      batch = buf[0, count]
      delivered = 0_u64
      redelivered = 0
      expired_count = 0_u32
      expired_bytes = 0_u64
      begin
        batch.each_with_index do |env, i|
          if has_expired?(env.message) # guarantee to not deliver expired messages
            unless no_ack
              expired_count += 1
              expired_bytes &+= env.segment_position.bytesize
            end
            begin
              expire_msg(env, :expired)
            rescue ex
              rollback_batch(batch, i + 1, delivered, redelivered, expired_count, expired_bytes, no_ack)
              raise ex
            end
            next
          end
          env = begin
            prepare_envelope(env, settings, no_ack)
          rescue ex
            rollback_batch(batch, i, delivered, redelivered, expired_count, expired_bytes, no_ack)
            raise ex
          end
          begin
            yield env # deliver the message
          rescue ex : AMQP::Consumer::ClosedError | AMQP::Channel::UnrecordedError
            rollback_delivery(batch, i, settings, delivered, redelivered, expired_count, expired_bytes, no_ack, unrecorded: true)
            raise ex
          rescue ex
            # When acked, message i is already recorded on the channel and requeued from there
            rollback_delivery(batch, i, settings, delivered, redelivered, expired_count, expired_bytes, no_ack, unrecorded: false)
            raise ex
          end
          delivered |= 1_u64 << i
          redelivered += 1 if env.redelivered
        end
        release_unacked_batch(Slice(Envelope).empty, expired_count, expired_bytes) unless no_ack
        finish_batch(batch, delivered, redelivered, no_ack)
        signal_message_ttl_change
        true
      ensure
        batch.each &.release
      end
    rescue ex : MessageStore::Error
      pause_on_store_error(ex)
      false
    end

    private def shift_batch_for_consume(no_ack : Bool, buf : Slice(Envelope)) : Int32
      raise ArgumentError.new("Batch size #{buf.size} exceeds 64") if buf.size > 64
      raise ClosedError.new if closed?
      @msg_store_lock.synchronize do
        raise ClosedError.new if closed?
        return 0 unless state.running?
        n = @msg_store.shift_batch_locked(buf)
        if !no_ack && n > 0
          batch_bytes = 0_u64
          n.times { |i| batch_bytes &+= buf[i].segment_position.bytesize }
          @unacked_count.add(n.to_u32, :relaxed)
          @unacked_bytesize.add(batch_bytes, :relaxed)
        end
        n
      end
    end

    private def prepare_envelope(env : Envelope, settings : Settings, no_ack : Bool) : Envelope
      if settings.counts_deliveries? && !no_ack
        with_delivery_count_header(env, settings)
      elsif delivery_count_from_header(env.message.properties.headers, settings)
        env.as_redelivered
      else
        env
      end
    end

    private def rollback_delivery(batch : Slice(Envelope), i : Int32, settings : Settings,
                                  delivered : UInt64, redelivered : Int32, expired_count : UInt32,
                                  expired_bytes : UInt64, no_ack : Bool, unrecorded : Bool) : Nil
      if unrecorded
        uncount_delivery(batch[i].segment_position) if !no_ack && settings.counts_deliveries?
        rollback_batch(batch, i, delivered, redelivered, expired_count, expired_bytes, no_ack)
      else
        rollback_batch(batch, no_ack ? i : i + 1, delivered, redelivered, expired_count, expired_bytes, no_ack)
      end
    end

    private def rollback_batch(batch : Slice(Envelope), requeue_from : Int32, delivered : UInt64,
                               redelivered : Int32, expired_count : UInt32, expired_bytes : UInt64,
                               no_ack : Bool) : Nil
      release_unacked_batch(batch[requeue_from..], expired_count, expired_bytes) unless no_ack
      requeue_undelivered(batch[requeue_from..])
      finish_batch(batch, delivered, redelivered, no_ack)
    end

    private def release_unacked_batch(requeued : Slice(Envelope), expired_count : UInt32, expired_bytes : UInt64) : Nil
      count = expired_count + requeued.size.to_u32
      return if count.zero?
      bytes = expired_bytes
      requeued.each { |env| bytes &+= env.segment_position.bytesize }
      @unacked_count.sub(count, :relaxed)
      @unacked_bytesize.sub(bytes, :relaxed)
    end

    # Counts the delivered messages of a batch, once per batch, and deletes
    # them under one acquisition of @msg_store_lock if no_ack
    private def finish_batch(batch : Slice(Envelope), delivered : UInt64, redelivered : Int32, no_ack : Bool) : Nil
      count = delivered.popcount
      return if count.zero?
      redeliver_count_atomic_add!(redelivered) if redelivered > 0
      if count > redelivered
        no_ack ? deliver_no_ack_count_atomic_add!(count - redelivered) : deliver_count_atomic_add!(count - redelivered)
      end
      return unless no_ack
      return if closed? # see delete_message
      @msg_store_lock.synchronize do
        return if closed?
        batch.each_with_index do |env, i|
          next if delivered.bit(i).zero?
          sp = env.segment_position
          @deliveries.delete(sp) unless @deliveries.empty?
          @msg_store.delete(sp)
        end
      end
    rescue ex : MessageStore::Error
      pause_on_store_error(ex)
    end

    # The requeued store keeps publish order, so the order of the requeues
    # doesn't matter
    private def requeue_undelivered(envs : Slice(Envelope)) : Nil
      return if envs.empty?
      @msg_store_lock.synchronize do
        envs.each { |env| @msg_store.requeue(env.segment_position) }
      end
    rescue MessageStore::ClosedError
    end

    # yield the next message in the ready queue
    # returns true if a message was deliviered, false otherwise
    # A message that can't be read pauses the queue, and isn't delivered
    private def get(no_ack : Bool, & : Envelope -> Nil) : Bool
      raise ClosedError.new if closed?
      settings = self.settings
      loop do # retry if msg expired or deliver limit hit
        # The message can be acked or purged, and its segment deleted, while
        # the delivery is suspended in a socket write
        @msg_store.shift_with_lease?(@msg_store_lock) do |env|
          if has_expired?(env.message) # guarantee to not deliver expired messages
            expire_msg(env, :expired)
            next
          end
          env = prepare_envelope(env, settings, no_ack)
          sp = env.segment_position
          if no_ack
            begin
              yield env # deliver the message
            rescue ex   # requeue failed delivery
              @msg_store_lock.synchronize { @msg_store.requeue(sp) }
              raise ex
            end
            # Delivered: a failed delete pauses the queue, and the message
            # isn't reported as not delivered
            delete_moved(sp)
          else
            @unacked_count.add(1, :relaxed)
            @unacked_bytesize.add(sp.bytesize, :relaxed)
            begin
              yield env # deliver the message
            rescue ex : AMQP::Channel::UnrecordedError
              # No client got it, so it's put back as if never shifted: not
              # counted as a delivery attempt or a reject
              @unacked_count.sub(1, :relaxed)
              @unacked_bytesize.sub(sp.bytesize, :relaxed)
              uncount_delivery(sp) if settings.counts_deliveries?
              # A store error mustn't replace this one
              keep_on_store_error(sp) { redeliver_message(sp, route_to_retry: false) }
              raise ex
            end
            # requeuing of other failed deliveries is up to the consumer
          end
          # Signal expire loop to recalculate wait time for next message
          signal_message_ttl_change
          return true
        end || break
      end
      false
    rescue ex : MessageStore::Error
      pause_on_store_error(ex)
      false
    end

    private def signal_message_ttl_change : Nil
      @message_ttl_change.try_send? nil if message_expire_fiber_active?
    end

    def unacked_messages : Array(UnackedMessage)
      # Each channel once, as it can have several consumers of the queue
      result = consumers.select(AMQP::Consumer).map(&.channel).uniq!.flat_map do |ch|
        ch.unacked.compact_map do |u|
          next unless u.queue == self
          if consumer = u.consumer
            UnackedMessage.new(ch, u.tag, u.delivered_at, consumer.tag)
          end
        end
      end
      @basic_get_unacked.lock { |unacked| result.concat(unacked) }
    end

    private def with_delivery_count_header(env, settings : Settings) : Envelope
      sp = env.segment_position
      headers = env.message.properties.headers || AMQP::Table.new
      # Acks and rejects on other threads update @deliveries too
      delivery_count = @msg_store_lock.synchronize do
        count = @deliveries[sp]? || delivery_count_from_header(headers, settings) || 0
        # Saturates, since without a delivery limit the count is unbounded
        @deliveries[sp] = count == Int32::MAX ? count : count + 1
        count
      end
      headers["x-delivery-count"] = delivery_count if delivery_count > 0 # x-delivery-count not included in first delivery
      env.message.properties.headers = headers
      delivery_count > 0 ? env.as_redelivered : env
    end

    # Undoes the count #with_delivery_count_header added
    private def uncount_delivery(sp : SegmentPosition) : Nil
      @msg_store_lock.synchronize do
        if count = @deliveries[sp]?
          count > 1 ? (@deliveries[sp] = count - 1) : @deliveries.delete(sp)
        end
      end
    end

    # See #strip_delivery_count for why the header can be trusted here
    private def delivery_count_from_header(headers, settings : Settings) : Int32?
      return unless settings.delayed_retry_min
      headers.try &.["x-delivery-count"]?.try(&.as?(Int)).try(&.to_i32)
    end

    def ack(sp : SegmentPosition) : Nil
      return if closed?
      @log.debug { "Acking #{sp}" }
      @unacked_count.sub(1, :relaxed)
      @unacked_bytesize.sub(sp.bytesize, :relaxed)
      delete_moved(sp) { ack_count_add! }
    end

    protected def delete_message(sp : SegmentPosition) : Nil
      delete_message(sp) { }
    end

    # Yields under @msg_store_lock, for bookkeeping that is kept under it
    protected def delete_message(sp : SegmentPosition, &) : Nil
      # Close tears down @msg_store under @msg_store_lock; a dead-letter routed
      # callback (or any other in-flight delete) racing with close would hit
      # MessageStore::ClosedError on @msg_store.delete. The store is gone
      # anyway, so the per-sp bookkeeping is a no-op.
      return if closed?
      {% unless flag?(:release) %}
        @log.debug { "Deleting: #{sp}" }
      {% end %}
      @msg_store_lock.synchronize do
        yield
        # The message may have been counted before its delivery-limit
        # policy was removed
        @deliveries.delete(sp) unless @deliveries.empty?
        @msg_store.delete(sp)
      end
    end

    # Consumer-initiated reject (basic.reject and basic.nack): delays via the retry queue if configured
    def reject(sp : SegmentPosition, requeue : Bool)
      return if closed?
      @log.debug { "Rejecting #{sp}, requeue: #{requeue}" }
      reject_count_atomic_add!
      @unacked_count.sub(1, :relaxed)
      @unacked_bytesize.sub(sp.bytesize, :relaxed)
      keep_on_store_error(sp) do
        if requeue
          redeliver_message(sp, route_to_retry: true)
        else
          expire_msg(sp, :rejected)
        end
      end
    end

    # For a message that is rejected or requeued: if it can't be read the
    # queue is paused, or failed, and the message goes back in the store as it
    # is. A paused queue reads it again once it's resumed, a failed one never.
    private def keep_on_store_error(sp : SegmentPosition, &) : Nil
      yield
    rescue ex : MessageStore::Error
      pause_on_store_error(ex)
      begin
        @msg_store_lock.synchronize { @msg_store.requeue(sp) }
      rescue MessageStore::ClosedError
      end
    end

    # Broker-initiated requeue (channel close, basic.recover): always instant, never via the retry queue
    def requeue(sp : SegmentPosition)
      return if closed?
      @log.debug { "Requeuing #{sp}" }
      reject_count_atomic_add!
      @unacked_count.sub(1, :relaxed)
      @unacked_bytesize.sub(sp.bytesize, :relaxed)
      keep_on_store_error(sp) { redeliver_message(sp, route_to_retry: false) }
    end

    private def redeliver_message(sp : SegmentPosition, route_to_retry : Bool)
      # The message is a view into its segment, only valid while the lock is held
      expired = @msg_store_lock.synchronize { has_expired?(@msg_store[sp], requeue: true) }
      if expired # guarantee to not deliver expired messages
        return expire_msg(sp, :expired)
      end
      settings = self.settings
      if delivery_limit = settings.delivery_limit
        if @msg_store_lock.synchronize { @deliveries.fetch(sp, 0) } > delivery_limit
          return expire_msg(sp, :delivery_limit)
        end
      end
      if route_to_retry && (delayed_retry_min = settings.delayed_retry_min)
        if retry_queue = @retry_queue_lock.synchronize { @delayed_retry_queue }
          # DelayedRetryQueue#delay writes the message to its own store before
          # returning, so the lease only has to cover the call
          env = @msg_store_lock.synchronize { @msg_store.envelope(sp).lease }
          begin
            return if route_to_retry_queue(sp, env.message, retry_queue, delayed_retry_min)
          ensure
            env.release
          end
        end
      end
      was_empty = false
      @msg_store_lock.synchronize do
        was_empty = @msg_store.empty?
        @msg_store.requeue(sp)
      end
      drop_overflow
      ensure_consumers_deliver_loops if was_empty
      ensure_expire_fiber
    end

    # Adds the consumer unless the queue is in exclusive use, checked atomically
    # with the add. Returns false if the consumer was refused for that reason,
    # raises ClosedError if the queue is closed or about to be deleted.
    def add_consumer(consumer : Client::Channel::Consumer) : Bool
      add_consumer(consumer) { }
    end

    # Register on the channel after the queue accepts the consumer. A channel
    # close can then always find it and remove it under this same queue lock.
    def add_consumer(consumer : Client::Channel::Consumer, &) : Bool
      active = false
      consumers_size = @consumers_lock.synchronize do
        # close and delete set the state before tear_down clears the consumers
        # under this lock
        raise ClosedError.new if @consumers_closed || closed?
        return false if in_exclusive_use?(consumer.exclusive?)
        yield
        was_empty = @consumers.empty?
        return true unless @consumers.add?(consumer)
        @consumer_count.set(@consumers.size, :relaxed)
        @exclusive_consumer = true if consumer.exclusive?
        @priority_consumer_count.add(1, :relaxed) unless consumer.priority.zero?
        if was_empty
          @single_active_consumer = consumer if @single_active_consumer_queue
          notify_consumers_empty(false)
        end
        sac = @single_active_consumer
        active = sac.nil? || sac == consumer
        @consumers.size
      end
      consumer.ensure_deliver_loop if active && !@msg_store.empty?
      @log.debug { "Adding consumer (now #{consumers_size})" }
      @vhost.event_tick(EventType::ConsumerAdded)
      true
    end

    def has_priority_consumers? : Bool
      @priority_consumer_count.get(:relaxed) > 0
    end

    def rm_consumer(consumer : Client::Channel::Consumer)
      return if closed?
      now_empty = delete_queue = false
      @consumers_lock.synchronize do
        if @consumers.delete(consumer)
          @consumer_count.set(@consumers.size, :relaxed)
          @priority_consumer_count.sub(1, :relaxed) unless consumer.priority.zero?
          @exclusive_consumer = false if consumer.exclusive?
          @log.debug { "Removing consumer with #{consumer.unacked} unacked messages (#{@consumers.size} consumers left)" }
          if @single_active_consumer == consumer
            @single_active_consumer = @consumers.first?
            if new_consumer = @single_active_consumer
              new_consumer.ensure_deliver_loop unless @msg_store.empty?
            end
          end
          @vhost.event_tick(EventType::ConsumerRemoved)
        end
        # Decide while holding the lock, so that a consumer added concurrently
        # either keeps the queue or is refused because it's being deleted
        if @consumers.empty?
          if @auto_delete
            delete_queue = !@consumers_closed
            @consumers_closed = true
          else
            now_empty = true
            notify_consumers_empty(true)
          end
        end
      end
      if delete_queue
        delete
      elsif now_empty
        # Check if fiber needs to restart for message expiration
        ensure_expire_fiber
        release_idle_memory
      end
    end

    # Called when nothing is expected to read the queue soon: a consumer's
    # deliver loop idled out on the empty queue, or the last consumer left.
    # Not per message: a caught-up consumer empties the queue on every take.
    def release_idle_memory : Nil
      @msg_store_lock.synchronize do
        @msg_store.release_idle_pages unless closed?
      end
    rescue ex : IO::Error
      @log.warn(exception: ex) { "Releasing idle pages failed" }
    end

    private def notify_consumers_empty(is_empty)
      @consumers_empty.set(is_empty)
    end

    def purge(max_count : Int = UInt32::MAX) : UInt32
      return 0_u32 if closed?
      delete_count = purge_store do
        # Checked under the lock, so that a message published or shifted for
        # delivery between the check and the purge isn't purged uncounted
        if unacked_count == 0 && max_count >= @msg_store.size
          # If there's no unacked and we're purging all messages, we can purge faster by deleting files
          size = @msg_store.size
          @msg_store.purge_all { |sp| @deliveries.delete(sp) unless @deliveries.empty? }
          size
        else
          @msg_store.purge(max_count) { |sp| @deliveries.delete(sp) unless @deliveries.empty? }
        end
      end
      @log.info { "Purged #{delete_count} messages" }
      # Signal expire loop to recalculate wait time for next message, and
      # restart it if it had stopped while the (now purged) head message had no TTL
      if delete_count > 0
        signal_message_ttl_change
        ensure_expire_fiber
      end
      delete_count += purge_delayed(max_count - delete_count)
      delete_count
    rescue ex : MessageStore::Error
      pause_on_store_error(ex)
      # The purge reached data that can't be read
      raise_unreadable if @msg_store.failed?
      raise ex
    end

    # Purges under @msg_store_lock, 0 if a close took the lock first. Raises
    # if the store has, or the purge reached, data it can't read, which
    # #purge_all doesn't raise for, see #raise_unreadable.
    private def purge_store(& : -> UInt32) : UInt32
      @msg_store_lock.synchronize do
        next 0_u32 if @msg_store.closed
        raise_unreadable if @msg_store.failed?
        count = yield
        raise_unreadable if @msg_store.failed?
        count
      end
    end

    # A store with data it can't read isn't purged: what can be read can't be
    # told from what can't, so the queue has to be deleted. Pauses the queue,
    # if the purge was the first to reach the data.
    private def raise_unreadable : NoReturn
      if @state_lock.synchronize { set_failed }
        @log.error { "Failed, message data can't be read. #{unreadable_advice}" }
      end
      raise LavinMQ::Error::PreconditionFailed.new("Message data in queue '#{@name}' can't be read. #{unreadable_advice}")
    end

    # Delayed messages would otherwise be republished after their backoff,
    # resurrecting messages the user just purged
    private def purge_delayed(max_count) : UInt32
      retry_queue = @delayed_retry_queue
      return 0_u32 unless retry_queue && max_count > 0
      retry_queue.purge(max_count)
    rescue ex : MessageStore::Error | LavinMQ::Error::PreconditionFailed
      @log.error(ex) { "Failed to purge retry queue" }
      0_u32
    end

    def match?(frame)
      durable? == frame.durable &&
        @exclusive == frame.exclusive &&
        @auto_delete == frame.auto_delete &&
        @arguments == frame.arguments
    end

    def match?(durable, exclusive, auto_delete, arguments)
      durable? == durable &&
        @exclusive == exclusive &&
        @auto_delete == auto_delete &&
        @arguments == arguments
    end

    def in_use?
      !(empty? && consumers_empty?)
    end

    def to_json(json : JSON::Builder, consumer_limit : Int32 = -1)
      json.object do
        details_tuple.each do |k, v|
          next if k == :message_stats # rewritten below with the rate-history log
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
        json.field("consumer_details") do
          json.array do
            @consumers_lock.synchronize do
              @consumers.each do |c|
                c.to_json(json)
                consumer_limit -= 1
                break if consumer_limit.zero?
              end
            end
          end
        end
      end
    end

    # Used for when channel recovers without requeue
    # eg. redelivers messages it already has unacked. The segment is kept
    # mapped until the block returns, as the delivery can be suspended in a
    # socket write while the queue is closed or deleted.
    # Returns false, without yielding, if the message can't be read, which
    # pauses the queue, or if the queue is failed.
    def read(sp : SegmentPosition, & : Envelope -> _) : Bool
      env = @msg_store_lock.synchronize do
        # Nothing is delivered from a failed store, also not a message that
        # can still be read: the channel requeues it instead
        return false if @msg_store.failed?
        @msg_store.envelope(sp, redelivered: true).lease
      end
      begin
        yield env
      ensure
        env.release
      end
      true
    rescue ex : MessageStore::Error
      pause_on_store_error(ex)
      false
    end

    def durable?
      false
    end

    class Error < Exception; end

    class ReadError < Exception; end

    class ClosedError < Error; end
  end
end

# Required after the class: DelayedQueue and its children subclass Queue, so a top require would fail on the not-yet-defined superclass.
require "./delayed_queue"
