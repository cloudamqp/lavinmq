require "../sortable_json"
require "../rough_time"
require "./constants"
require "./destination"
require "./source"

module LavinMQ
  module Shovel
    class Runner
      include SortableJSON
      include OutcomeListener
      @state = State::Stopped
      @error : String?
      @message_count : UInt64 = 0
      @retries : Int64 = 0
      @stop_generation = Atomic(UInt64).new(0_u64)
      # Keeps the state, the paused file and its replication in step when
      # #pause, #resume and #delete race
      @pause_lock = Mutex.new
      # Held while the source and destination stop, which can take long: a
      # stalled source connection never answers its close. #pause stops them
      # outside @pause_lock, so #resume doesn't wait for it, and a run started
      # meanwhile starts them only once they are stopped.
      @stop_lock = Mutex.new
      # Consecutive failing rounds of transient (Retry) deliveries (see
      # extend_backoff), written by the outcome handler (confirm fiber) and
      # read by the consuming loop for backoff.
      @delivery_failures = Atomic(Int32).new(0)
      # Consecutive Abort outcomes; past ABORT_THRESHOLD the shovel aborts.
      @delivery_aborts = Atomic(Int32).new(0)
      # Cumulative per-disposition counters, for the runtime view.
      @confirmed_total = Atomic(UInt64).new(0_u64)
      @retried_total = Atomic(UInt64).new(0_u64)
      @rejected_total = Atomic(UInt64).new(0_u64)
      @aborted_total = Atomic(UInt64).new(0_u64)
      RETRY_THRESHOLD    =  10
      ABORT_THRESHOLD    =  10
      MAX_DELAY          = 300
      MAX_DELIVERY_DELAY =  30

      getter name, vhost

      def initialize(@source : Source, @destination : Destination,
                     @name : String, @vhost : VHost, @reconnect_delay : Time::Span = DEFAULT_RECONNECT_DELAY,
                     @delivery_backoff : Time::Span = DEFAULT_DELIVERY_BACKOFF)
        filename = "shovels.#{Digest::SHA1.hexdigest @name}.paused"
        @paused_file_path = File.join(Config.instance.data_dir, filename)
        if File.exists?(@paused_file_path)
          @state = State::Paused
          @vhost.replicator.try &.register_file(@paused_file_path)
        end
      end

      def to_s(io : IO) : Nil
        io << @name
      end

      # Leaves out the source and destination, whose URIs hold passwords
      def inspect(io : IO) : Nil
        io << "#<" << self.class << ": @name="
        @name.inspect(io)
        io << ", @vhost="
        @vhost.name.inspect(io)
        io << ", @state=" << @state << ">"
      end

      def state
        @state
      end

      def run
        Log.context.set(name: @name, vhost: @vhost.name)
        run_generation = @stop_generation.get(:acquire)
        reset_delivery_state
        register_outcome_handler
        loop do
          break if should_stop_loop?(run_generation)
          @state = State::Starting
          @stop_lock.synchronize { } # until a #pause has stopped both ends
          break if should_stop_loop?(run_generation)
          @source.start
          @destination.start

          break if should_stop_loop?(run_generation)
          Log.info { "started" }
          @state = State::Running
          @retries = 0
          # The error describes the run that ended, not this one; a resumed or
          # reconnected shovel would otherwise show Running next to a stale reason.
          @error = nil
          @source.each do |msg|
            @message_count += 1
            # Paused/terminated/aborted: start no new delivery. An already
            # in-flight push can't be interrupted, but we don't begin another one.
            next if should_stop_loop?(run_generation)
            next if abort_if_unusable
            backoff_if_failing
            next if should_stop_loop?(run_generation)
            @destination.push(msg)
          end
          break if should_stop_loop?(run_generation) # Don't delete shovel if paused/terminated/aborted
          @vhost.delete_parameter("shovel", @name) if @source.delete_after.queue_length?
          break
        rescue ex
          break if handle_run_error(ex, run_generation)
        end
      ensure
        terminate_if_needed(run_generation)
      end

      # A run starts with clean delivery state. The consecutive-failure and
      # abort counters describe the previous run; a resumed shovel must get a
      # real delivery attempt rather than abort again on its first message or
      # inherit a 30s backoff.
      private def reset_delivery_state
        clear_backoff
        @delivery_aborts.set(0)
      end

      # Register this Runner as the destination's outcome listener, once per run.
      private def register_outcome_handler
        @destination.listener = self
      end

      # The single place a delivery Outcome becomes a source action: a confirmed
      # delivery acks; a rejection (broker nack or HTTP error) requeues so
      # queue-based retry/DLX policies still apply. Called by the destination
      # (synchronously for HTTP, from the confirm fiber for AMQP on-confirm).
      def report(delivery_tag : UInt64, outcome : Outcome)
        # Pause, terminate and abort stop the source before the destination, so
        # the confirms the destination's close voids arrive here as Retry with
        # nothing left to settle: the source's own close already requeued them.
        # They are not a verdict on the destination, so neither counted nor
        # backed off. When the destination connection drops on its own the
        # source is still open and they count.
        return unless @source.started?
        case outcome
        in Outcome::Confirmed
          @confirmed_total.add(1)
          clear_backoff
          @delivery_aborts.set(0)
          @source.ack(delivery_tag)
        in Outcome::Retry
          # A non-abort outcome breaks any consecutive-abort streak: the
          # destination is reachable, just not accepting this message yet.
          @retried_total.add(1)
          @delivery_aborts.set(0)
          extend_backoff
          @source.reject(delivery_tag, requeue: true)
        in Outcome::Reject
          # The endpoint responded (it just refused this message), so it is
          # healthy — clear the backoff and the abort streak.
          @rejected_total.add(1)
          clear_backoff
          @delivery_aborts.set(0)
          @source.reject(delivery_tag, requeue: false)
        in Outcome::Abort
          # Keep the message; the consuming loop errors-out the shovel once
          # consecutive Aborts cross ABORT_THRESHOLD.
          @aborted_total.add(1)
          @delivery_aborts.add(1)
          @source.reject(delivery_tag, requeue: true)
        end
      end

      # Monotonic nanoseconds until which deliveries wait; 0 when not backing off.
      @backoff_deadline = Atomic(Int64).new(0_i64)

      # Transient failures are backed off per failing *round*, not per message.
      # Confirms arrive one per in-flight publish (up to prefetch), so a
      # reject-publish overflow nacks a whole window at once: the first Retry
      # opens a backoff window (0.5s, 1s, 2s, … capped, see delivery_backoff)
      # and the rest of the burst falls inside it. Only a Retry after the
      # deadline counts as the next failing round.
      private def extend_backoff
        now = monotonic_ns
        return if now < @backoff_deadline.get
        failures = @delivery_failures.add(1) + 1
        @backoff_deadline.set(now + self.class.delivery_backoff(failures, @delivery_backoff).total_nanoseconds.to_i64)
      end

      private def clear_backoff
        @delivery_failures.set(0)
        @backoff_deadline.set(0_i64)
      end

      # Time left before the next delivery may be attempted; zero when the
      # destination is healthy.
      def pending_backoff : Time::Span
        remaining = @backoff_deadline.get - monotonic_ns
        remaining > 0 ? remaining.nanoseconds : Time::Span.zero
      end

      # Monotonic clock as an Int64 so the deadline can live in an Atomic. The
      # coarse clock is plenty for backoff windows of 0.5s and up, and
      # spares a clock read per delivered message.
      ORIGIN = RoughTime.instant

      private def monotonic_ns : Int64
        (RoughTime.instant - ORIGIN).total_nanoseconds.to_i64
      end

      # Wait out the current backoff window before the next delivery — once,
      # until the deadline, not a full backoff per message — so a failing
      # destination is probed with capped exponential backoff rather than in a
      # tight loop, and a recovered one is back at full speed immediately.
      private def backoff_if_failing
        wait = pending_backoff
        sleep wait unless wait.zero?
      end

      # Delay after `failures` consecutive transient failures: `base`, doubling, capped at MAX_DELIVERY_DELAY
      protected def self.delivery_backoff(failures : Int32, base : Time::Span = DEFAULT_DELIVERY_BACKOFF) : Time::Span
        return 0.seconds if failures <= 0
        secs = Math.min(MAX_DELIVERY_DELAY.to_f, base.total_seconds * 2.0 ** Math.min(failures - 1, 6))
        secs.seconds
      end

      # Aborts the shovel once a destination has been classified unusable
      # (Abort) too many times in a row: the run is stopped the way pause stops
      # it, and the shovel stays in Aborted — distinct from the transient Error
      # state of a reconnecting shovel — until an operator resumes it. Called
      # from the consuming loop, on this fiber; report must not stop anything
      # (see OutcomeListener). Returns true when it aborted.
      private def abort_if_unusable : Bool
        return false if @delivery_aborts.get < ABORT_THRESHOLD
        @error = "destination unusable after #{ABORT_THRESHOLD} attempts"
        Log.warn { "Aborted: #{@error}" }
        halt(State::Aborted)
        true
      end

      # Handles a connection/runtime error during a run. Returns true if the run
      # loop should break (stopped, or the shoveled queue was deleted), false to
      # reconnect with backoff. A reconnect starts clean: both ends are stopped,
      # so a multi-destination shovel draws a destination again on the next start.
      private def handle_run_error(ex, run_generation) : Bool
        return true if should_stop_loop?(run_generation)
        @state = State::Error
        return true if ex.message.to_s.starts_with?("404") # shoveled queue was deleted
        Log.warn { ex.message }
        @error = ex.message
        @source.stop
        @destination.stop
        exponential_reconnect_delay
        false
      end

      private def terminate_if_needed(run_generation)
        return if stopped_by_newer_generation?(run_generation) # paused, aborted, or a newer run owns it
        terminate if !paused?
      end

      def exponential_reconnect_delay
        @retries += 1
        sleep self.class.reconnect_backoff(@reconnect_delay, @retries)
      end

      # `delay`, then past RETRY_THRESHOLD attempts `delay` in seconds (at least
      # 2, so 0 and 1 second grow) to the power of the extra attempts, capped at
      # MAX_DELAY seconds but never below `delay`. Float math, as the power
      # keeps growing past the cap and would overflow an Int.
      protected def self.reconnect_backoff(delay : Time::Span, retries : Int) : Time::Span
        return delay if retries <= RETRY_THRESHOLD
        base = Math.max(2.0, delay.total_seconds)
        backoff = Math.min(MAX_DELAY.to_f, base ** (retries - RETRY_THRESHOLD))
        Math.max(delay, backoff.seconds)
      end

      def details_tuple
        {
          name:                 @name,
          vhost:                @vhost.name,
          state:                @state.to_s,
          error:                @error,
          message_count:        @message_count,
          confirmed:            @confirmed_total.get,
          retried:              @retried_total.get,
          rejected:             @rejected_total.get,
          aborted:              @aborted_total.get,
          consecutive_failures: @delivery_failures.get,
          consecutive_aborts:   @delivery_aborts.get,
          abort_threshold:      ABORT_THRESHOLD,
        }
      end

      # Start a new run for a paused or aborted shovel.
      def resume
        @pause_lock.synchronize do
          return unless paused? || aborted?
          delete_paused_file
          @state = State::Starting
        end
        Log.info { "Resuming shovel #{@name} vhost=#{@vhost.name}" }
        spawn(run, name: "Shovel name=#{@name} vhost=#{@vhost.name}")
      end

      def pause
        @pause_lock.synchronize do
          return if terminated?
          File.write(@paused_file_path, @name)
          @vhost.replicator.try &.replace_file(@paused_file_path)
          Log.info { "Pausing shovel #{@name} vhost=#{@vhost.name}" }
          stop_run(State::Paused)
          @stop_lock.lock # before a #resume can start a run
        end
        begin
          @source.stop
          @destination.stop
        ensure
          @stop_lock.unlock
        end
        Log.info &.emit("Paused", name: @name, vhost: @vhost.name)
      end

      def delete
        @pause_lock.synchronize do
          terminate
          delete_paused_file
        end
      end

      # Does not trigger reconnect, but a graceful close
      def terminate
        halt(State::Terminated)
        return if terminated?
        Log.info &.emit("Terminated", name: @name, vhost: @vhost.name)
      end

      # Stop the current run and leave the shovel in `state`. Bumping the stop
      # generation makes the run loop exit without deleting the parameter or
      # terminating, and stops it from reconnecting.
      private def halt(state : State)
        stop_run(state)
        stop_ends
      end

      private def stop_run(state : State)
        @state = state
        @stop_generation.add(1_u64, :release)
      end

      private def stop_ends
        @stop_lock.synchronize do
          @source.stop
          @destination.stop
        end
      end

      private def delete_paused_file
        return unless File.exists?(@paused_file_path)
        FileUtils.rm(@paused_file_path)
        @vhost.replicator.try &.delete_file(@paused_file_path)
      end

      def should_stop_loop?(run_generation)
        stopped_by_newer_generation?(run_generation) || terminated? || paused?
      end

      private def stopped_by_newer_generation?(run_generation) : Bool
        run_generation != @stop_generation.get(:acquire)
      end

      def paused?
        @state.paused?
      end

      def aborted?
        @state.aborted?
      end

      def terminated?
        @state.terminated?
      end

      def running?
        @state.running?
      end
    end
  end
end
