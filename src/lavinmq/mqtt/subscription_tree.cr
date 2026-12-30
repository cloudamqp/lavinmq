require "sync/exclusive"
require "./session"
require "./bytes_token_iterator"
require "./subscription_options"

module LavinMQ
  module MQTT
    class Subscriptions
      @tree = Sync::Exclusive(SubscriptionTree(Subscriber)).new(SubscriptionTree(Subscriber).new, :unchecked)

      def subscribe(filter : String, subscriber : Subscriber, options : SubscriptionOptions)
        @tree.lock(&.subscribe(filter, subscriber, options))
      end

      def unsubscribe(filter : String, subscriber : Subscriber)
        @tree.lock(&.unsubscribe(filter, subscriber))
      end

      def empty?
        @tree.lock(&.empty?)
      end

      def clear : Nil
        @tree.lock(&.clear)
      end

      # Release the tree lock before delivery can block on a subscriber.
      def snapshot(topic : String, ctx : PublishContext) : Nil
        @tree.lock(&.each_entry(topic, &->ctx.add_match(Subscriber, SubscriptionOptions, String)))
      end

      def each_entry(&block : Subscriber, SubscriptionOptions, String -> _)
        @tree.lock(&.each_entry(&block))
      end
    end

    class SubscriptionTree(T)
      # MQTT wildcard markers, compared by content against the Bytes tokens.
      HASH = "#".to_slice
      PLUS = "+".to_slice

      @wildcard_rest = Hash(T, SubscriptionOptions).new
      @wildcard_rest_filter : String?
      @plus : SubscriptionTree(T)?
      @leafs = Hash(T, SubscriptionOptions).new
      @leaf_filter : String?
      @non_wildcards = Hash(String, Hash(T, SubscriptionOptions)).new do |h, k|
        h[k] = Hash(T, SubscriptionOptions).new.compare_by_identity
      end
      # Store owned keys so lookups can use slices of the published topic.
      @sublevels = Hash(Bytes, SubscriptionTree(T)).new

      def initialize
        @wildcard_rest.compare_by_identity
        @leafs.compare_by_identity
      end

      def subscribe(filter : String, session : T, options : SubscriptionOptions)
        if filter.index('#').nil? && filter.index('+').nil?
          @non_wildcards[filter][session] = options
          return
        end
        subscribe(BytesTokenIterator.new(filter.to_slice), session, options)
      end

      protected def subscribe(filter : BytesTokenIterator, session : T, options : SubscriptionOptions)
        unless current = filter.next
          @leaf_filter = filter.to_s
          @leafs[session] = options
          return
        end
        if current == HASH
          @wildcard_rest[session] = options
          @wildcard_rest_filter = filter.to_s
          return
        end
        if current == PLUS
          plus = (@plus ||= SubscriptionTree(T).new)
          plus.subscribe filter, session, options
          return
        end
        # dup the token to own it as a persistent hash key (subscribe is cold)
        sublevel = @sublevels[current]? || (@sublevels[current.dup] = SubscriptionTree(T).new)
        sublevel.subscribe filter, session, options
        return
      end

      def unsubscribe(filter : String, session : T)
        if subs = @non_wildcards[filter]?
          unless subs.delete(session).nil?
            # Drop the entry when the last subscriber is gone, otherwise the
            # hash grows with every unique filter ever subscribed to
            @non_wildcards.delete(filter) if subs.empty?
            return
          end
        end
        unsubscribe(BytesTokenIterator.new(filter.to_slice), session)
      end

      protected def unsubscribe(filter : BytesTokenIterator, session : T)
        unless current = filter.next
          @leafs.delete session
          return
        end
        if current == HASH
          @wildcard_rest.delete session
        end
        if (plus = @plus) && current == PLUS
          plus.unsubscribe filter, session
        end
        if sublevel = @sublevels[current]?
          sublevel.unsubscribe filter, session
          if sublevel.empty?
            @sublevels.delete current
          end
        end
      end

      # Returns wether any subscription matches the given filter
      def any?(filter : String) : Bool
        if subs = @non_wildcards[filter]?
          return !subs.empty?
        end
        any?(BytesTokenIterator.new(filter.to_slice))
      end

      protected def any?(filter : BytesTokenIterator)
        return !@leafs.empty? unless current = filter.next
        return true if !@wildcard_rest.empty?
        return true if @plus.try &.any?(filter)
        return true if @sublevels[current]?.try &.any?(filter)
        false
      end

      def empty?
        return false unless @non_wildcards.empty? || @non_wildcards.values.all? &.empty?
        return false unless @leafs.empty?
        return false unless @wildcard_rest.empty?
        if plus = @plus
          return false unless plus.empty?
        end
        return false unless @sublevels.empty?
        true
      end

      def clear : Nil
        @non_wildcards.each_value &.clear
        @non_wildcards.clear
        @leafs.clear
        @wildcard_rest.clear
        @plus.try &.clear
        @plus = nil
        @sublevels.each_value &.clear
        @sublevels.clear
      end

      # Total number of subscriptions (session/filter pairs) held in the tree.
      def size : Int32
        count = @leafs.size + @wildcard_rest.size
        @non_wildcards.each_value { |entries| count += entries.size }
        count += @plus.try(&.size) || 0
        @sublevels.each_value { |sublevel| count += sublevel.size }
        count
      end

      def each_entry(topic : String, &block : (T, SubscriptionOptions, String) -> _)
        if subs = @non_wildcards[topic]?
          subs.each { |s, o| yield s, o, topic }
        end
        # Nothing to walk when there are no wildcard subscriptions.
        return if @wildcard_rest.empty? && @plus.nil? && @sublevels.empty?
        iter = BytesTokenIterator.new(topic.to_slice)
        if topic.starts_with?('$')
          # Filters that start with a wildcard never match '$' topics (MQTT-4.7.2-1),
          # so skip the root wildcards and only follow the exact first level.
          return unless current = iter.next
          @sublevels[current]?.try &.each_entry(iter, &block)
        else
          each_entry(iter, &block)
        end
      end

      protected def each_entry(topic : BytesTokenIterator, &block : (T, SubscriptionOptions, String) -> _)
        unless current = topic.next
          if f = @leaf_filter
            @leafs.each { |s, o| yield s, o, f }
          end
          # "#" also matches its parent level, so "a/#" matches "a" (MQTT 3.1.1 §4.7.1.2)
          if f = @wildcard_rest_filter
            @wildcard_rest.each { |s, o| yield s, o, f }
          end
          return
        end
        if f = @wildcard_rest_filter
          @wildcard_rest.each { |s, o| yield s, o, f }
        end
        @plus.try &.each_entry topic, &block
        if sublevel = @sublevels[current]?
          sublevel.each_entry topic, &block
        end
      end

      def each_entry(&block : (T, SubscriptionOptions, String) -> _)
        @non_wildcards.each do |filter, entries|
          entries.each { |s, o| yield s, o, filter }
        end
        if f = @leaf_filter
          @leafs.each { |s, o| yield s, o, f }
        end
        if f = @wildcard_rest_filter
          @wildcard_rest.each { |s, o| yield s, o, f }
        end
        @plus.try &.each_entry &block
        @sublevels.each_value do |sublevel|
          sublevel.each_entry &block
        end
      end

      def inspect
        "#{self.class.name}(@wildcard_rest=#{@wildcard_rest.inspect}, @non_wildcards=#{@non_wildcards.inspect}, @plus=#{@plus.inspect}, @sublevels=#{@sublevels.inspect}, @leafs=#{@leafs.inspect})"
      end
    end
  end
end
