require "./exchange"
require "sync/rw_lock"
require "../../mqtt/subscriber"
require "../../mqtt/topic_filter"

module LavinMQ
  module AMQP
    # Routes MQTT publishes to AMQP destinations. Queues and exchanges are
    # bound with MQTT topic filter syntax ("a/+/c", "a/b/#"), and a delivered
    # message's routing key is the MQTT topic verbatim.
    #
    # The exchange registers itself in the vhost's SubscriptionTree, once per
    # distinct binding key, and fans out to its own bindings on deliver.
    class MqttTopicExchange < Exchange
      include MQTT::Subscriber

      @bindings_lock = Sync::RWLock.new
      @bindings = Hash(String, Set({AMQP::Destination, BindingKey})).new do |h, k|
        h[k] = Set({AMQP::Destination, BindingKey}).new
      end

      def type : String
        "x-mqtt-topic"
      end

      def routes_amqp_messages? : Bool
        false
      end

      # internal is forced: AMQP publishes can't enter this exchange, only
      # MQTT publishes reach it, through the subscription tree.
      def initialize(vhost : VHost, name : String, durable = false,
                     auto_delete = false, internal = false,
                     arguments = AMQP::Table.new)
        super(vhost, name, durable, auto_delete, true, arguments)
      end

      # internal is forced true in the constructor, so ignore the flag here to
      # keep a redeclare with internal: false idempotent.
      def match?(type, durable, auto_delete, internal, arguments)
        super(type, durable, auto_delete, true, arguments)
      end

      def bindings_details : Array(BindingDetails)
        @bindings_lock.read do
          @bindings.flat_map do |_filter, destinations|
            destinations.map do |destination, binding_key|
              BindingDetails.new(name, vhost.name, binding_key, destination)
            end
          end
        end
      end

      def binding_count : Int32
        @bindings_lock.read { @bindings.each_value.sum(&.size) }
      end

      def bind(destination : AMQP::Destination, routing_key, arguments = nil) : Bool
        unless MQTT::TopicFilter.valid_filter?(routing_key)
          raise LavinMQ::Error::PreconditionFailed.new("'#{routing_key}' is not a valid MQTT topic filter")
        end
        binding_key = BindingKey.new(routing_key, arguments)
        first_for_filter = @bindings_lock.write do
          destinations = @bindings[routing_key]
          return false unless destinations.add?({destination, binding_key})
          destinations.size == 1
        end
        @vhost.mqtt_subscription_tree.subscribe(routing_key, self, 1u8) if first_for_filter
        data = BindingDetails.new(name, vhost.name, binding_key, destination)
        upstreams_bound(data)
        true
      end

      def unbind(destination : AMQP::Destination, routing_key, arguments = nil) : Bool
        binding_key = BindingKey.new(routing_key, arguments)
        last_for_filter = @bindings_lock.write do
          destinations = @bindings[routing_key]? || return false
          return false unless destinations.delete({destination, binding_key})
          @bindings.delete(routing_key) if destinations.empty?
        end
        @vhost.mqtt_subscription_tree.unsubscribe(routing_key, self) if last_for_filter

        data = BindingDetails.new(name, vhost.name, binding_key, destination)
        upstreams_unbound(data)

        delete if @auto_delete && @bindings_lock.read { @bindings.empty? }
        true
      end

      private def bridge_message(msg)
        properties = AMQP::Properties.new
        properties.delivery_mode = 2u8
        message = Message.new(msg.timestamp, name, msg.routing_key, properties, msg.bodysize, msg.body_io)
        message.needs_sync = msg.needs_sync?
        message
      end

      private def snapshot(filter, ctx)
        @bindings_lock.read do
          @bindings[filter]?.try &.each { |destination, _| ctx.destinations << destination }
        end
      end

      def check_publish(msg : Message, qos : UInt8, filter : String, ctx : MQTT::PublishContext) : Nil
        return unless ctx.qos2?
        start = ctx.destinations.size
        snapshot(filter, ctx)
        message = bridge_message(msg)
        (start...ctx.destinations.size).each do |i|
          case destination = ctx.destinations[i]
          when Queue
            check_queue(destination, message, ctx)
          when Exchange
            begin
              destination.find_queues(msg.routing_key, nil, ctx.queues, ctx.exchanges)
              ctx.queues.each { |queue| check_queue(queue, message, ctx) }
            ensure
              ctx.queues.clear
              ctx.exchanges.clear
            end
          end
        end
        ctx.destinations << nil
      end

      private def check_queue(queue, message, ctx) : Nil
        if queue.closed? || queue.state.failed?
          raise IO::Error.new("MQTT destination #{queue.name} unavailable")
        end
        return unless queue.settings.reject_on_overflow?
        count, bytes = ctx.count_copy(queue, message.bytesize)
        if queue.would_overflow?(message, count, bytes)
          raise IO::Error.new("MQTT publish rejected by #{queue.name}")
        end
      end

      # The tree calls this once per matching filter, so a publish matched by
      # several filters arrives several times with the same context. It is
      # counted in publish_in once, and in unroutable at most once. The
      # per-publish state lives in the context, on the publishing fiber, so a
      # publish parked in a queue's store lock is not disturbed by another
      # client's publish into this exchange.
      def deliver(msg : Message, filter : String, ctx : MQTT::PublishContext) : Bool
        snapshot(filter, ctx) unless ctx.qos2?
        if ctx.destinations.first?.nil?
          ctx.destinations.shift?
          return false
        end
        outcome = ctx.outcomes[self]?
        @publish_in_count.add(1, :relaxed) unless outcome
        outcome ||= MQTT::PublishContext::Outcome.new(handled: false, counted_unroutable: false)
        message = bridge_message(msg)
        count = 0u32
        rejected = false
        while destination = ctx.destinations.shift?
          case destination
          in AMQP::Queue
            case destination.publish(message)
            in .ok?                           then count += 1
            in .overflow?, .closed?, .failed? then rejected = true
            in .dropped?                      then nil
            end
          in AMQP::Exchange
            result = destination.route_msg(message, ctx.queues, ctx.exchanges)
            count += 1 if result.routed?
            rejected ||= result.rejected?
          end
          message.body_io.rewind
        end
        @publish_out_count.add(count, :relaxed)
        raise IO::Error.new("MQTT publish rejected by #{@name}") if rejected && ctx.qos2?
        ctx.outcomes[self] = count_unroutable(outcome, handled: count.positive? || rejected)
        count.positive?
      end

      # Like Exchange#route_msg: unroutable when no destination accepted the
      # publish and none rejected it (overflow or a closed queue). A later
      # filter of the same publish can still route it, so an earlier count is
      # taken back then.
      private def count_unroutable(outcome : MQTT::PublishContext::Outcome, handled : Bool) : MQTT::PublishContext::Outcome
        if handled
          @unroutable_count.sub(1, :relaxed) if outcome.counted_unroutable
          MQTT::PublishContext::Outcome.new(handled: true, counted_unroutable: false)
        elsif !outcome.handled && !outcome.counted_unroutable
          @unroutable_count.add(1, :relaxed)
          MQTT::PublishContext::Outcome.new(handled: false, counted_unroutable: true)
        else
          outcome
        end
      end

      protected def each_destination(routing_key : String, headers : AMQP::Table?, & : (LavinMQ::Queue | LavinMQ::Exchange) ->)
        # MQTT publishes enter through #deliver; nothing routes through here.
      end

      protected def delete
        return if @deleted
        @bindings_lock.read do
          @bindings.each_key do |filter|
            @vhost.mqtt_subscription_tree.unsubscribe(filter, self)
          end
        end
        super
      end

      private def apply_policy_argument(key : String, value : JSON::Any)
        # policies aren't supported, make this a noop
      end

      private def clear_policy_arguments
        # policies aren't supported, make this a noop
      end

      def handle_arguments
        # arguments aren't supported, make this a noop
      end
    end
  end
end
