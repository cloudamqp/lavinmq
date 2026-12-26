require "log"
require "wait_group"
require "../amqp"
require "../client/channel/consumer"
require "../logger"
require "../bool_channel"

module LavinMQ
  module AMQP
    class Consumer < LavinMQ::Client::Channel::Consumer
      Log = LavinMQ::Log.for "amqp.consumer"
      getter tag : String
      getter priority : Int32
      getter? exclusive : Bool
      getter? no_ack : Bool
      getter channel, queue
      getter prefetch_count : UInt16
      getter? closed = false
      @flow : Bool
      @metadata : ::Log::Metadata
      @unacked = Atomic(UInt32).new(0_u32)
      getter has_capacity : BoolChannel
      @deliver_loop_running = Atomic(Bool).new(false)
      @started : Atomic(Bool)

      def initialize(@channel : AMQP::Channel, @queue : Queue, frame : AMQP::Frame::Basic::Consume, started : Bool = true)
        @tag = frame.consumer_tag
        @no_ack = frame.no_ack
        @exclusive = frame.exclusive
        @priority = consumer_priority(frame) # Must be before ConsumeOk, can close channel
        @prefetch_count = @channel.prefetch_count
        @flow = @channel.flow?
        @metadata = @channel.@metadata.extend({consumer: @tag})
        @log = Logger.new(Log, @metadata)
        @flow_change = BoolChannel.new(@flow)
        @has_capacity = BoolChannel.new(true)
        @started = Atomic(Bool).new(started)
      end

      def close
        return if @closed
        @closed = true
        @notify_closed.close
        @has_capacity.close
        @flow_change.close
      end

      def to_s(io : IO) : Nil
        io << @tag
      end

      def inspect(io : IO) : Nil
        io << "#<" << self.class << ": @tag="
        @tag.inspect(io)
        io << ", @queue="
        @queue.name.inspect(io)
        io << ", @no_ack=" << @no_ack << ", @exclusive=" << @exclusive << ", @priority=" << @priority
        io << ", @prefetch_count=" << @prefetch_count << ">"
      end

      MAX_BATCH_SIZE = 64

      def start : Nil
        @started.swap(true, :sequentially_consistent)
        ensure_deliver_loop if @queue.deliver_to?(self) && !@queue.empty?
      end

      def ensure_deliver_loop
        return if @closed
        return unless @started.get(:acquire)
        return if @deliver_loop_running.get(:acquire)
        return if @deliver_loop_running.swap(true, :acquire_release)
        fiber_name = "Consumer vhost=#{@queue.vhost.name} queue=#{@queue.name}"
        @queue.deliver_loop_wg.spawn(name: fiber_name) { deliver_loop }
      end

      @notify_closed = ::Channel(Nil).new
      # Also the turn for messages, a consumer is in one line at a time
      @capacity_turn = ::Channel(Nil).new(1)

      def flow(active : Bool)
        @flow = active
        @flow_change.set(active)
      end

      def prefetch_count=(prefetch_count : UInt16)
        @prefetch_count = prefetch_count
        @has_capacity.set(@prefetch_count > @unacked.get(:relaxed))
      end

      def unacked
        @unacked.get(:relaxed)
      end

      private def deliver_loop
        return if standby_consumer?
        queue = @queue
        delivered_bytes = 0_i32
        buf = uninitialized StaticArray(Envelope, MAX_BATCH_SIZE)
        loop do
          wait_for_capacity
          loop do
            raise ClosedError.new if @closed
            next if wait_for_global_capacity
            next if wait_for_priority_consumers
            next if wait_for_paused_queue
            next if wait_for_flow
            break
          end
          # The waits above can suspend the fiber while the channel closes
          raise ClosedError.new if @closed
          {% unless flag?(:release) %}
            @log.debug { "Getting a new message" }
          {% end %}
          batch_delivered = 0
          batch_redelivered = 0
          # Try the queue first and only wait when it had nothing: checking
          # emptiness before each take reads a line the publisher writes
          got = begin
            queue.consume_get(@no_ack, buf.to_slice[0, batch_size]) do |env|
              raise ClosedError.new if @closed
              deliver(env.message, env.segment_position, env.redelivered)
              delivered_bytes &+= env.segment_position.bytesize
              if env.redelivered
                batch_redelivered += 1
              else
                batch_delivered += 1
              end
            end
          ensure
            @channel.increment_deliver_count(true, @no_ack, batch_redelivered) if batch_redelivered > 0
            @channel.increment_deliver_count(false, @no_ack, batch_delivered) if batch_delivered > 0
          end
          unless got
            if wait_for_queue_ready == :timeout
              @log.debug { "deliver loop idle, exiting fiber" }
              @deliver_loop_running.set(false, :release)
              @queue.release_idle_memory
              pass_wake
              ensure_deliver_loop unless @queue.empty?
              return
            end
            next
          end
          if delivered_bytes > Config.instance.yield_each_delivered_bytes
            delivered_bytes = 0
            Fiber.yield
          end
        end
      rescue ex : ClosedError | Queue::ClosedError | AMQP::Channel::ClosedError | ::Channel::ClosedError | IO::Error
        @log.debug { "deliver loop exiting: #{ex.inspect}" }
        @deliver_loop_running.set(false, :release)
        pass_wake
      rescue ex
        @log.debug { "deliver loop exiting unexpectedly: #{ex.inspect}" }
        @deliver_loop_running.set(false, :release)
        pass_wake
        raise ex
      end

      # How many messages to take from the queue per store lock acquisition:
      # as many as the prefetch allows, but one at a time when competing with
      # other consumers without a prefetch limit, so they still get messages
      # in turn, and with a global prefetch, which is only enforced per take
      private def batch_size : Int32
        prefetch = @prefetch_count
        if prefetch.zero?
          return 1 if @queue.consumers_size > 1
          return 1 if @channel.global_prefetch_count > 0
          MAX_BATCH_SIZE
        else
          return 1 if @channel.global_prefetch_count > 0
          headroom = prefetch.to_i32 - @unacked.get(:relaxed).to_i32
          headroom.clamp(1, MAX_BATCH_SIZE)
        end
      end

      # A standby consumer of a single active consumer queue runs no deliver loop
      private def standby_consumer? : Bool
        return false if @queue.deliver_to?(self)
        @log.debug { "Not the single active consumer, exiting fiber" }
        @deliver_loop_running.set(false, :release)
        # The queue can hand over to this consumer between the check and the reset
        ensure_deliver_loop if @queue.deliver_to?(self)
        true
      end

      # Consumers wait for global capacity in line, so the one that delivered
      # last can't take every freed slot and starve the others
      private def wait_for_global_capacity
        ch = @channel
        return if ch.has_capacity?
        @log.debug { "Waiting for global prefetch capacity" }
        flush # before joining the line, a client that doesn't read blocks it
        ch.has_capacity.wait_until(true, @capacity_turn, @notify_closed)
        true
      end

      private def wait_for_priority_consumers
        # single active consumer queues can't have priority consumers
        if @queue.has_priority_consumers? && @queue.single_active_consumer.nil?
          higher_prio_consumers = @queue.consumers.select { |c| c.priority > @priority }
          return false unless higher_prio_consumers.any? &.accepts?
          @log.debug { "Waiting for higher priority consumers to not have capacity" }
          flush
          loop do
            # FIXME: doesnt take into account that new higher prio consumer might connect
            channels = higher_prio_consumers.map(&.has_capacity.when_false.as(::Channel(Nil)))
            # Also wake up when this consumer is closed, as an idle higher
            # priority consumer may never run out of capacity
            channels << @notify_closed
            ::Channel.receive_first(channels)
            break
          rescue ::Channel::ClosedError
            break if @closed # the deliver loop exits on its next closed check
            higher_prio_consumers = @queue.consumers.select { |c| c.priority > @priority }
            break if higher_prio_consumers.empty?
            next
          end
          true
        end
      end

      # Consumers wait for messages in line, so the one that delivered last
      # can't win every message while the others also have capacity
      private def wait_for_queue_ready
        return unless @queue.empty?
        @log.debug { "Waiting for queue not to be empty" }
        flush # before joining the line, a client that doesn't read blocks it
        idle_timeout = Config.instance.deliver_loop_idle_timeout
        return :ready if @queue.empty.wait_until(false, @capacity_turn, @notify_closed, idle_timeout)
        raise ClosedError.new if @closed
        @log.debug { "Deliver loop idle timeout" }
        :timeout
      end

      private def wait_for_paused_queue
        state = @queue.state
        if state.paused? || state.failed?
          @log.debug { "Waiting for queue not to be paused" }
          flush
          select
          when @queue.paused.when_false.receive
            @log.debug { "Queue is not paused" }
          when @notify_closed.receive
          end
          true
        end
      end

      private def wait_for_flow
        unless @flow
          @log.debug { "Waiting for flow" }
          flush
          @flow_change.when_true.receive
          @log.debug { "Channel flow=true" }
          true
        end
      end

      # blocks until the consumer can accept more messages
      private def wait_for_capacity : Nil
        if @prefetch_count > 0
          until @unacked.get(:relaxed) < @prefetch_count
            @log.debug { "Waiting for prefetch capacity" }
            flush
            @has_capacity.when_true.receive
          end
        end
      end

      def accepts? : Bool
        return false unless @flow
        return false if @prefetch_count > 0 && @unacked.get(:relaxed) >= @prefetch_count
        return false if @channel.global_prefetch_count > 0 && @channel.unacked.size >= @channel.global_prefetch_count
        true
      end

      def deliver(msg, sp, redelivered = false, recover = false)
        unless @no_ack || recover
          unacked = @unacked.add(1, :relaxed)
          @has_capacity.set(false) if (unacked + 1) == @prefetch_count
        end
        delivery_tag = begin
          @channel.next_delivery_tag(@queue, sp, @no_ack, self)
        rescue ex : AMQP::Channel::UnrecordedError
          # Queue#get puts back the messages it shifts, but a recovered one was
          # delivered before, so it's requeued like on close
          if recover
            reject(sp)
            @queue.requeue(sp)
          end
          raise ex
        end
        deliver = AMQP::Frame::Basic::Deliver.new(@channel.id, @tag,
          delivery_tag,
          redelivered,
          msg.exchange_name, msg.routing_key)
        @channel.deliver(deliver, msg, redelivered, flush: false)
      end

      def ack(sp)
        unacked = @unacked.sub(1, :relaxed)
        @has_capacity.set(true) if unacked == @prefetch_count
      end

      def reject(sp, requeue = false)
        unacked = @unacked.sub(1, :relaxed)
        @has_capacity.set(true) if unacked == @prefetch_count
      end

      def cancel
        @channel.cancel_consumer(self)
      end

      private def consumer_priority(frame) : Int32
        case prio = frame.arguments["x-priority"]
        when Int then prio.to_i32
        else          raise LavinMQ::Error::PreconditionFailed.new("x-priority must be an integer")
        end
      rescue KeyError
        0
      rescue OverflowError
        raise LavinMQ::Error::PreconditionFailed.new("x-priority out of bounds, must fit a 32-bit integer")
      end

      def details_tuple
        channel_details = @channel.details_tuple
        {
          queue: {
            name:  @queue.name,
            vhost: @queue.vhost.name,
          },
          consumer_tag:    @tag,
          exclusive:       @exclusive,
          ack_required:    !@no_ack,
          prefetch_count:  @prefetch_count,
          priority:        @priority,
          channel_details: {
            peer_host:       channel_details[:connection_details][:peer_host],
            peer_port:       channel_details[:connection_details][:peer_port],
            connection_name: channel_details[:connection_details][:name],
            user:            channel_details[:user],
            number:          channel_details[:number],
            name:            channel_details[:name],
          },
        }
      end

      def flush
        pass_wake
        @channel.flush
        Fiber.yield # We are waiting so might as well let other fibers run to improve fairness
      end

      private def pass_wake : Nil
        @queue.empty.signal_one(false) if @queue.state.running?
      end

      class ClosedError < Error; end
    end
  end
end
