require "./exchange"

module LavinMQ
  module AMQP
    class DirectExchange < Exchange
      @bindings = Hash(String, Set({Destination, BindingKey})).new do |h, k|
        h[k] = Set({Destination, BindingKey}).new
      end

      def type : String
        "direct"
      end

      def bindings_details : Array(BindingDetails)
        @bindings.flat_map do |_key, ds|
          ds.map do |d, binding_key|
            BindingDetails.new(name, vhost.name, binding_key, d)
          end
        end
      end

      def binding_count : Int32
        @bindings.each_value.sum(&.size)
      end

      def clear_bindings : Nil
        @bindings.each_value &.clear
        @bindings.clear
      end

      def bind(destination : Destination, routing_key, arguments = nil) : Bool
        validate_delayed_binding!(destination)
        binding_key = BindingKey.new(routing_key, arguments)
        return false unless @bindings[routing_key].add?({destination, binding_key})
        data = BindingDetails.new(name, vhost.name, binding_key, destination)
        upstreams_bound(data)
        true
      end

      def unbind(destination : Destination, routing_key, arguments = nil) : Bool
        binding_key = BindingKey.new(routing_key, arguments)
        rk_bindings = @bindings[routing_key]? || return false
        return false unless rk_bindings.delete({destination, binding_key})
        @bindings.delete routing_key if rk_bindings.empty?

        data = BindingDetails.new(name, vhost.name, binding_key, destination)
        upstreams_unbound(data)

        delete if @auto_delete && @bindings.each_value.all?(&.empty?)
        true
      end

      protected def each_destination(routing_key : String, headers : AMQP::Table?, & : (LavinMQ::Queue | LavinMQ::Exchange) ->)
        # Use []? to not allocate (and keep forever) an empty set in the
        # bindings hash for every unbound routing key published to
        if bindings = @bindings[routing_key]?
          bindings.each do |destination, _arguments|
            yield destination
          end
        end
      end
    end
  end
end
