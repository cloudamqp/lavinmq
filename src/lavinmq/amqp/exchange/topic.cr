require "./exchange"

module LavinMQ
  module AMQP
    struct RkIterator
      getter value : Bytes

      def self.parse(routing_key : String) : RkIterator?
        new(routing_key.to_slice) unless routing_key.empty?
      end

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

      def initialize(binding_key : String)
        @key = binding_key.empty? ? [] of String : binding_key.split(".")
        @checker = @key.reverse_each.reduce(nil) do |prev, v|
          case v
          when "#" then HashSegment.new(prev)
          when "*" then StarSegment.new(prev)
          else          StringSegment.new(v.to_slice, prev)
          end
        end
      end

      def matches?(rk : RkIterator?) : Bool
        if checker = @checker
          checker.match(rk).match?
        else
          rk.nil?
        end
      end

      def acts_as_fanout?
        @key.size == 1 && @key.first == "#"
      end

      def_equals_and_hash @key
    end

    class TopicExchange < Exchange
      @bindings = Hash(TopicBindingKey, Set({AMQP::Destination, BindingKey})).new do |h, k|
        h[k] = Set({AMQP::Destination, BindingKey}).new
      end

      def type : String
        "topic"
      end

      def bindings_details : Array(BindingDetails)
        @bindings.flat_map do |_rk, ds|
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

      def bind(destination : AMQP::Destination, routing_key, arguments = nil)
        validate_delayed_binding!(destination)
        binding_key = BindingKey.new(routing_key, arguments)
        rk = TopicBindingKey.new(routing_key)
        return false unless @bindings[rk].add?({destination, binding_key})
        data = BindingDetails.new(name, vhost.name, binding_key, destination)
        upstreams_bound(data)
        true
      end

      def unbind(destination : AMQP::Destination, routing_key, arguments = nil)
        rk = TopicBindingKey.new(routing_key)
        bds = @bindings[rk]? || return false
        binding_key = BindingKey.new(routing_key, arguments)
        return false unless bds.delete({destination, binding_key})
        @bindings.delete(rk) if bds.empty?

        data = BindingDetails.new(name, vhost.name, binding_key, destination)
        upstreams_unbound(data)

        delete if @auto_delete && @bindings.each_value.all?(&.empty?)
        true
      end

      protected def each_destination(routing_key : String, headers : AMQP::Table?, & : (LavinMQ::Queue | LavinMQ::Exchange) ->)
        bindings = @bindings

        return if bindings.empty?

        # optimize the case where the only binding key is '#'
        if bindings.size == 1
          bk, destinations = bindings.first
          if bk.acts_as_fanout?
            destinations.each do |destination, _binding_key|
              yield destination
            end
            return
          end
        end

        rk = RkIterator.parse(routing_key)
        bindings.each do |bks, dests|
          if bks.matches? rk
            dests.each do |destination, _binding_key|
              yield destination
            end
          end
        end
      end
    end
  end
end
