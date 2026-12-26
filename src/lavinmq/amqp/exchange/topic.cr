require "./exchange"

module LavinMQ
  module AMQP
    struct RkIterator
      getter value : Bytes

      def initialize(raw : Bytes)
        if first_dot = raw.index '.'.ord
          @value = raw[0, first_dot]
          @raw = raw[(first_dot + 1)..]? || Bytes.empty
        else
          @value = raw
          @raw = Bytes.empty
        end
      end

      def next : RkIterator?
        self.class.new(@raw) unless @raw.empty?
      end
    end

    class TopicBindingKey
      # Abort: a later # has already tried every remaining word, so an
      # earlier # can't match by skipping more words. This keeps matching
      # O(words * segments) however many # there are.
      enum Result : UInt8
        NoMatch
        Match
        Abort
      end

      abstract class Segment
        abstract def match(rk) : Result
      end

      class HashSegment < Segment
        def initialize(@next : Segment?)
        end

        def match(rk) : Result
          n = @next || return Result::Match
          loop do
            result = n.match(rk)
            return result unless result.no_match?
            rk = rk.try(&.next) || return Result::Abort
          end
        end
      end

      class StarSegment < Segment
        def initialize(@next : Segment?)
        end

        def match(rk) : Result
          return Result::NoMatch unless rk
          if check = @next
            check.match(rk.next)
          else
            rk.next.nil? ? Result::Match : Result::NoMatch
          end
        end
      end

      class StringSegment < Segment
        def initialize(@s : Bytes, @next : Segment?)
        end

        def match(rk) : Result
          return Result::NoMatch unless rk
          return Result::NoMatch unless rk.value == @s
          if check = @next
            check.match(rk.next)
          else
            rk.next.nil? ? Result::Match : Result::NoMatch
          end
        end
      end

      @checker : Segment?

      def initialize(@key : Array(String))
        @checker = @key.reverse_each.reduce(nil) do |prev, v|
          case v
          when "#" then HashSegment.new(prev)
          when "*" then StarSegment.new(prev)
          else          StringSegment.new(v.to_slice, prev)
          end
        end
      end

      def matches?(rk) : Bool
        return false unless rk
        if checker = @checker
          checker.match(rk).match?
        else
          false
        end
      end

      def acts_as_fanout?
        @key.size == 1 && @key.first == "#"
      end

      def_equals_and_hash @key
    end

    class TopicExchange < Exchange
      # The bindings as a flat array, which publishes scan as every binding
      # key has to be matched: an array scans much faster than the trie.
      # Built from the version of @bindings it is tagged with.
      private class Routes
        getter version : UInt64
        getter entries : Array({TopicBindingKey, BindingSet})

        def initialize(@version, @entries)
        end
      end

      # Binding key => bindings. Both levels are replaced, never mutated, so
      # publishers on other threads route without locks.
      @bindings = CowMap(TopicBindingKey, BindingSet).new
      # Bumped after every change to @bindings
      @bindings_version = Atomic(UInt64).new(0u64)
      # Rebuilt by a fiber after changes, not by binds, so that loading n
      # bindings stays O(n), not O(n²), and not by publishes, so that they
      # don't allocate. Until it's rebuilt publishes scan @bindings instead.
      @routes = Atomic(Routes).new(Routes.new(0u64, Array({TopicBindingKey, BindingSet}).new))
      # Set while a rebuild is scheduled, so a burst of changes spawns one
      @routes_rebuild_scheduled = Atomic(Bool).new(false)
      # Serializes binds and unbinds, which read, change and replace a key's
      # bindings
      @bindings_lock = Mutex.new

      def type : String
        "topic"
      end

      def bindings_details : Array(BindingDetails)
        details = Array(BindingDetails).new
        @bindings.each do |(_, bindings)|
          bindings.each do |e|
            details << BindingDetails.new(name, vhost.name, e.binding_key, e.destination)
          end
        end
        details
      end

      def binding_count : Int32
        count = 0
        @bindings.each_value { |bindings| count += bindings.size }
        count
      end

      def clear_bindings : Nil
        @bindings_lock.synchronize do
          @bindings.clear
          version = @bindings_version.add(1u64) + 1u64
          publish_routes(Routes.new(version, Array({TopicBindingKey, BindingSet}).new))
        end
      end

      def bind(destination : AMQP::Destination, routing_key, arguments = nil)
        validate_delayed_binding!(destination)
        binding_key = BindingKey.new(routing_key, arguments)
        rk = TopicBindingKey.new(routing_key.split("."))
        @bindings_lock.synchronize do
          current = @bindings[rk]? || BindingSet.empty
          bindings = current.add(destination, binding_key) || return false
          @bindings[rk] = bindings
          @bindings_version.add(1u64)
        end
        schedule_routes_rebuild
        data = BindingDetails.new(name, vhost.name, binding_key, destination)
        upstreams_bound(data)
        true
      end

      def unbind(destination : AMQP::Destination, routing_key, arguments = nil)
        rk = TopicBindingKey.new(routing_key.split("."))
        binding_key = BindingKey.new(routing_key, arguments)
        @bindings_lock.synchronize do
          current = @bindings[rk]? || return false
          bindings = current.delete(destination, binding_key)
          return false if bindings.same?(current)
          if bindings.empty?
            @bindings.delete(rk)
          else
            @bindings[rk] = bindings
          end
          @bindings_version.add(1u64)
        end
        schedule_routes_rebuild

        data = BindingDetails.new(name, vhost.name, binding_key, destination)
        upstreams_unbound(data)

        delete if @auto_delete && @bindings.empty?
        true
      end

      private def schedule_routes_rebuild : Nil
        return if @routes_rebuild_scheduled.swap(true)
        spawn(name: "topic exchange routes rebuild") { rebuild_routes }
      end

      # The version is read before the bindings, so the routes hold at least
      # every change up to it. The flag is cleared first, and both with
      # sequentially consistent ordering, so a change this rebuild may miss
      # schedules another. Of concurrent rebuilds the newest routes win.
      private def rebuild_routes : Nil
        @routes_rebuild_scheduled.swap(false)
        version = @bindings_version.get
        snapshot = @bindings.snapshot
        entries = Array({TopicBindingKey, BindingSet}).new(snapshot.size)
        snapshot.each { |kv| entries << kv }
        # In memory order of the keys, the first thing the scan reads per
        # entry: scanning in the map's hash order jumps around the heap and
        # measured over 10% slower (the GC doesn't move objects)
        entries.sort_by! { |(key, _)| key.object_id }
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
        # A bind returns only after bumping the version, so a publish after
        # it sees routes with the binding or scans the bindings themselves
        version = @bindings_version.get(:acquire)
        current = @routes.get(:acquire)
        if current.version < version
          rk = RkIterator.new(routing_key.to_slice)
          @bindings.each do |(bks, destinations)|
            destinations.each_destination { |d| yield d } if bks.matches? rk
          end
          return
        end
        routes = current.entries
        return if routes.empty?

        # optimize the case where the only binding key is '#'
        if routes.size == 1
          bk, destinations = routes.first
          if bk.acts_as_fanout?
            destinations.each_destination { |d| yield d }
            return
          end
        end

        rk = RkIterator.new(routing_key.to_slice)
        # Index and bounds in locals: measured faster than Array#each in this
        # loop, which is inlined into a large method
        ptr = routes.to_unsafe
        size = routes.size
        i = 0
        while i < size
          bks, destinations = ptr[i]
          i += 1
          if bks.matches? rk
            destinations.each_destination { |d| yield d }
          end
        end
      end
    end
  end
end
