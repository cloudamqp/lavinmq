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
      enum SegmentType : UInt8
        Word
        Star
        Hash
      end

      record Segment, type : SegmentType, word : Bytes

      @segments : Slice(Segment)

      def initialize(@key : Array(String))
        @segments = Slice(Segment).new(@key.size) do |i|
          case v = @key[i]
          when "#" then Segment.new(SegmentType::Hash, Bytes.empty)
          when "*" then Segment.new(SegmentType::Star, Bytes.empty)
          else          Segment.new(SegmentType::Word, v.to_slice)
          end
        end
      end

      def matches?(rk : RkIterator?) : Bool
        return false unless rk
        segments = @segments
        size = segments.size
        word = rk
        pos = 0
        # Fast path up to the first #, no backtracking state needed
        while pos < size
          segment = segments.unsafe_fetch(pos)
          case segment.type
          in .hash?
            break
          in .star?
            w = word || return false
            word = w.next
          in .word?
            w = word || return false
            return false unless w.value == segment.word
            word = w.next
          end
          pos += 1
        end
        return word.nil? if pos == size
        match_from_hash(pos, word)
      end

      # Only the most recent # is retried on a mismatch: an earlier # consuming
      # more words can't help, since the later one can absorb the same words.
      # This keeps matching O(words * segments) however many # there are.
      private def match_from_hash(pos : Int32, word : RkIterator?) : Bool
        segments = @segments
        size = segments.size
        hash_pos = -1
        hash_word : RkIterator? = nil
        loop do
          if pos < size
            segment = segments.unsafe_fetch(pos)
            case segment.type
            in .hash?
              return true if pos == size - 1
              hash_pos = pos
              hash_word = word
              pos += 1
              next
            in .star?
              if w = word
                word = w.next
                pos += 1
                next
              end
            in .word?
              if (w = word) && w.value == segment.word
                word = w.next
                pos += 1
                next
              end
            end
          elsif word.nil?
            return true
          end
          hw = hash_word
          return false unless hw
          hash_word = word = hw.next
          pos = hash_pos + 1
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

      def bind(destination : AMQP::Destination, routing_key, arguments = nil)
        validate_delayed_binding!(destination)
        binding_key = BindingKey.new(routing_key, arguments)
        rk = TopicBindingKey.new(routing_key.split("."))
        return false unless @bindings[rk].add?({destination, binding_key})
        data = BindingDetails.new(name, vhost.name, binding_key, destination)
        upstreams_bound(data)
        true
      end

      def unbind(destination : AMQP::Destination, routing_key, arguments = nil)
        rks = routing_key.split(".")
        rk = TopicBindingKey.new(rks)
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

        rk = RkIterator.new(routing_key.to_slice)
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
