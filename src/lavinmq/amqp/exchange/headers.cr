require "./exchange"

module LavinMQ
  module AMQP
    class HeadersExchange < Exchange
      # Match spec parsed from the binding arguments at bind time, so that
      # routing doesn't have to re-parse the arguments table (which allocates
      # a String per key and a Field per value) on every published message.
      private class Binding
        private record Pair, key : String, value : AMQP::Field

        # Replaced, never mutated (see `with`)
        getter destinations : BindingSet
        @match_any : Bool
        # Only a binding without arguments matches a message without headers
        getter? args_empty : Bool
        @pairs : Array(Pair)

        def initialize(args : AMQP::Table, default_match_any : Bool)
          @destinations = BindingSet.empty
          @args_empty = args.empty?
          @match_any = case args["x-match"]?
                       when "any" then true
                       when "all" then false
                       else            default_match_any
                       end
          @pairs = Array(Pair).new
          args.each do |k, v|
            @pairs << Pair.new(k, v) unless k.starts_with?("x-")
          end
        end

        protected def initialize(other : Binding, @destinations : BindingSet)
          @args_empty = other.@args_empty
          @match_any = other.@match_any
          @pairs = other.@pairs
        end

        # The same match spec with another set of destinations
        def with(destinations : BindingSet) : Binding
          Binding.new(self, destinations)
        end

        def matches?(headers : AMQP::Table?) : Bool
          if headers.nil? || headers.empty?
            @args_empty
          elsif @match_any
            @pairs.any? { |p| headers.has_entry?(p.key, p.value) }
          else
            @pairs.all? { |p| headers.has_entry?(p.key, p.value) }
          end
        end
      end

      # The bindings as a flat array, which publishes scan as every binding
      # has to be matched: an array scans much faster than the trie. Built
      # from the version of @bindings it is tagged with.
      private class Routes
        getter version : UInt64
        getter entries : Array(Binding)

        def initialize(@version, @entries)
        end
      end

      # Arguments => match spec and bindings. Replaced, never mutated, so
      # publishers on other threads route without locks.
      @bindings = CowMap(AMQP::Table, Binding).new
      # Bumped after every change to @bindings
      @bindings_version = Atomic(UInt64).new(0u64)
      # Rebuilt by a fiber after changes, see TopicExchange@routes. Until
      # it's rebuilt publishes scan @bindings instead.
      @routes = Atomic(Routes).new(Routes.new(0u64, Array(Binding).new))
      # Set while a rebuild is scheduled, so a burst of changes spawns one
      @routes_rebuild_scheduled = Atomic(Bool).new(false)
      # Serializes binds and unbinds, which read, change and replace the
      # bindings of an arguments table
      @bindings_lock = Mutex.new
      @default_match_any : Bool

      def initialize(@vhost : VHost, @name : String, @durable = false,
                     @auto_delete = false, @internal = false,
                     @arguments = AMQP::Table.new)
        validate!(@arguments)
        super
        @default_match_any = @arguments["x-match"]? == "any"
      end

      def type : String
        "headers"
      end

      def bindings_details : Array(BindingDetails)
        details = Array(BindingDetails).new
        @bindings.each_value do |binding|
          binding.destinations.each do |e|
            details << BindingDetails.new(name, vhost.name, e.binding_key, e.destination)
          end
        end
        details
      end

      def binding_count : Int32
        count = 0
        @bindings.each_value { |binding| count += binding.destinations.size }
        count
      end

      def clear_bindings : Nil
        @bindings_lock.synchronize do
          @bindings.clear
          version = @bindings_version.add(1u64) + 1u64
          publish_routes(Routes.new(version, Array(Binding).new))
        end
      end

      def bind(destination : Destination, routing_key, arguments)
        validate_delayed_binding!(destination)
        validate!(arguments)
        arguments ||= AMQP::Table.new
        binding_key = BindingKey.new(routing_key, arguments)
        @bindings_lock.synchronize do
          binding = @bindings[arguments]? || Binding.new(arguments, @default_match_any)
          destinations = binding.destinations.add(destination, binding_key) || return false
          @bindings[arguments] = binding.with(destinations)
          @bindings_version.add(1u64)
        end
        schedule_routes_rebuild
        data = BindingDetails.new(name, vhost.name, binding_key, destination)
        upstreams_bound(data)
        true
      end

      def unbind(destination : Destination, routing_key, arguments)
        arguments ||= AMQP::Table.new
        binding_key = BindingKey.new(routing_key, arguments)
        @bindings_lock.synchronize do
          binding = @bindings[arguments]? || return false
          destinations = binding.destinations.delete(destination, binding_key)
          return false if destinations.same?(binding.destinations)
          if destinations.empty?
            @bindings.delete(arguments)
          else
            @bindings[arguments] = binding.with(destinations)
          end
          @bindings_version.add(1u64)
        end
        schedule_routes_rebuild

        data = BindingDetails.new(name, vhost.name, binding_key, destination)
        upstreams_unbound(data)

        delete if @auto_delete && @bindings.empty?
        true
      end

      private def validate!(arguments) : Nil
        if h = arguments
          if match = h["x-match"]?
            if match != "all" && match != "any"
              raise LavinMQ::Error::PreconditionFailed.new("x-match must be 'any' or 'all'")
            end
          end
        end
      end

      private def schedule_routes_rebuild : Nil
        return if @routes_rebuild_scheduled.swap(true)
        spawn(name: "headers exchange routes rebuild") { rebuild_routes }
      end

      # See TopicExchange#rebuild_routes
      private def rebuild_routes : Nil
        @routes_rebuild_scheduled.swap(false)
        version = @bindings_version.get
        snapshot = @bindings.snapshot
        entries = Array(Binding).new(snapshot.size)
        snapshot.each_value { |binding| entries << binding }
        # In memory order, see TopicExchange#rebuild_routes
        entries.sort_by!(&.object_id)
        publish_routes(Routes.new(version, entries))
      end

      private def publish_routes(routes : Routes) : Nil
        current = @routes.get(:acquire)
        while current.version < routes.version
          current, swapped = @routes.compare_and_set(current, routes, :release, :acquire)
          break if swapped
        end
      end

      protected def each_destination(routing_key : String, headers : AMQP::Table?, & : (LavinMQ::Queue | LavinMQ::Exchange) ->)
        # See TopicExchange#each_destination
        version = @bindings_version.get(:acquire)
        current = @routes.get(:acquire)
        if current.version < version
          @bindings.each_value do |binding|
            next unless binding.matches?(headers)
            binding.destinations.each_destination { |d| yield d }
          end
          return
        end
        routes = current.entries
        # Index and bounds in locals: measured faster than Array#each in these
        # loops, which are inlined into a large method
        ptr = routes.to_unsafe
        size = routes.size
        i = 0
        if headers.nil? || headers.empty?
          while i < size
            binding = ptr[i]
            i += 1
            next unless binding.args_empty?
            binding.destinations.each_destination { |d| yield d }
          end
        else
          while i < size
            binding = ptr[i]
            i += 1
            next unless binding.matches?(headers)
            binding.destinations.each_destination { |d| yield d }
          end
        end
      end
    end
  end
end
