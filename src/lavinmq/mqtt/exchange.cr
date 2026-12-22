require "../amqp/exchange"
require "./consts"
require "./subscription_tree"
require "./session"
require "./subscription_key"
require "./subscription_options"
require "./subscription_details"
require "./publish_context"

module LavinMQ
  module MQTT
    class Exchange < AMQP::Exchange
      @tree : Subscriptions

      def type : String
        "mqtt"
      end

      def initialize(vhost : VHost, name : String)
        @tree = vhost.mqtt_subscription_tree
        super(vhost, name, false, false, true)
      end

      delegate snapshot, to: @tree

      def deliver_to_matches(packet : Protocol::Publish, ctx : PublishContext) : UInt32
        @publish_in_count.add(1, :relaxed)
        @vhost.count_mqtt_published(packet.qos)

        timestamp = RoughTime.unix_ms
        bodysize = packet.payload.bytesize.to_u64
        body = ::IO::Memory.new(packet.payload, writable: false)

        msg = Message.new(timestamp, EXCHANGE, packet.topic, AMQP::Properties.new, bodysize, body)
        msg.needs_sync = packet.qos > 0
        count = 0u32
        ctx.matches.each do |subscriber, options, filter|
          msg.properties.delivery_mode = Math.min(packet.qos, options.qos)
          if subscriber.deliver(msg, filter, ctx)
            count += 1
            msg.body_io.rewind
          end
        end
        @unroutable_count.add(1, :relaxed) if count.zero?
        @publish_out_count.add(count, :relaxed)
        count
      end

      # The tree is shared with x-mqtt-topic exchanges, so only MQTT::Session
      # entries are this exchange's own bindings.
      def bindings_details : Array(SubscriptionDetails)
        result = Array(SubscriptionDetails).new
        @tree.each_entry do |subscriber, options, filter|
          next unless session = subscriber.as?(MQTT::Session)
          result << SubscriptionDetails.new(name, vhost.name, SubscriptionKey.new(filter, options), session)
        end
        result
      end

      def binding_count : Int32
        count = 0
        @tree.each_entry do |subscriber, _options, _filter|
          count += 1 if subscriber.is_a?(MQTT::Session)
        end
        count
      end

      # Also drops the x-mqtt-topic exchanges' entries in the shared tree
      def clear_bindings : Nil
        @tree.clear
      end

      def routes_amqp_messages? : Bool
        false
      end

      # Only here to make superclass happy
      protected def each_destination(routing_key : String, headers : AMQP::Table?, & : (LavinMQ::Queue | LavinMQ::Exchange) ->)
      end

      def bind(destination : MQTT::Session, routing_key : String, arguments = nil) : Bool
        options = SubscriptionOptions.from_arguments(arguments)
        return false unless destination.prepare_subscription(routing_key)
        bind_prepared(destination, routing_key, options)
        true
      end

      def bind_prepared(destination : MQTT::Session, routing_key : String, options : SubscriptionOptions) : Nil
        destination.subscription_bound(routing_key, options)
        @tree.subscribe(routing_key, destination, options)
      end

      def unbind(destination : MQTT::Session, routing_key, arguments = nil) : Bool
        @tree.unsubscribe(routing_key, destination)
        destination.subscription_unbound(routing_key)
        delete if @auto_delete && @tree.empty?
        true
      end

      # For a session delete: walks the session's own filters rather than the
      # tree, and changes the session's hash only after the walk
      def unbind_all(session : MQTT::Session) : Nil
        session.each_subscription { |filter, _options| @tree.unsubscribe(filter, session) }
        session.clear_subscriptions
        delete if @auto_delete && @tree.empty?
      end

      def bind(destination : LavinMQ::Queue | LavinMQ::Exchange, routing_key : String, arguments = nil) : Bool
        raise LavinMQ::Exchange::AccessRefused.new(self)
      end

      def unbind(destination : LavinMQ::Queue | LavinMQ::Exchange, routing_key, arguments = nil) : Bool
        raise LavinMQ::Exchange::AccessRefused.new(self)
      end

      private def apply_policy_argument(key : String, value : JSON::Any)
        # mqtt exchange doesn't support policies, make this a noop
      end

      private def clear_policy_arguments
        # mqtt exchange doesn't support policies, make this a noop
      end

      def handle_arguments
        # mqtt exchange doesn't support arguments, make this a noop
      end
    end
  end
end
