require "uri"
require "./constants"
require "./link"

module LavinMQ
  module Federation
    class Upstream
      @q_links = Hash(String, QueueLink).new
      @ex_links = Hash(String, ExchangeLink).new
      @queue : String?
      @exchange : String?
      @expires : Int64?
      @msg_ttl : Int64?
      getter name, log, vhost, type, consumer_tag
      property uri, prefetch, reconnect_delay, ack_mode, exchange,
        max_hops, expires, msg_ttl, queue

      def initialize(@vhost : VHost, @name : String, raw_uri : String,
                     @exchange = nil, @queue = nil,
                     @ack_mode = DEFAULT_ACK_MODE, @expires = DEFAULT_EXPIRES,
                     @max_hops = DEFAULT_MAX_HOPS, @msg_ttl = DEFAULT_MSG_TTL,
                     @prefetch = DEFAULT_PREFETCH, @reconnect_delay = DEFAULT_RECONNECT_DELAY,
                     consumer_tag = nil)
        @consumer_tag = "federation-link-#{@name}"
        @uri = URI.parse(raw_uri)
      end

      def to_s(io : IO) : Nil
        io << @name
      end

      # Leaves out the URI, which holds a password
      def inspect(io : IO) : Nil
        io << "#<" << self.class << ": @name="
        @name.inspect(io)
        io << ", @vhost="
        @vhost.name.inspect(io)
        io << ", @exchange="
        @exchange.inspect(io)
        io << ", @queue="
        @queue.inspect(io)
        io << ", @ack_mode=" << @ack_mode << ">"
      end

      # Copy the upstream's configuration but give the copy its own, empty link
      # tables. Used by upstream sets that override settings per entry; a plain
      # shallow dup would share @q_links/@ex_links with the original.
      def dup
        copy = super
        copy.clear_links
        copy
      end

      protected def clear_links
        @q_links = Hash(String, QueueLink).new
        @ex_links = Hash(String, ExchangeLink).new
      end

      # delete x-federation-upstream exchange on upstream
      # delete queue on upstream
      def stop_link(federated_exchange : AMQP::Exchange)
        unlink(federated_exchange).try &.delete
      end

      def stop_link(federated_q : AMQP::Queue)
        unlink(federated_q).try &.delete
      end

      # Removes the link from this upstream without stopping it. Links are
      # keyed by name, so only a link that belongs to this very resource is
      # removed, not one of a replacement declared under the same name
      def unlink(federated_exchange : AMQP::Exchange) : ExchangeLink?
        link = @ex_links[federated_exchange.name]? || return
        return unless link.federated_ex.same?(federated_exchange)
        @ex_links.delete(federated_exchange.name)
      end

      def unlink(federated_q : AMQP::Queue) : QueueLink?
        link = @q_links[federated_q.name]? || return
        return unless link.federated_q.same?(federated_q)
        @q_links.delete(federated_q.name)
      end

      # Removes all links from this upstream without stopping them
      def take_links : Array(Link)
        links.tap do
          @ex_links.clear
          @q_links.clear
        end
      end

      def exchange_bound(federated_exchange : AMQP::Exchange, binding : AMQP::BindingDetails)
        @ex_links[federated_exchange.name]?.try &.bound(binding)
      end

      def exchange_unbound(federated_exchange : AMQP::Exchange, binding : AMQP::BindingDetails)
        @ex_links[federated_exchange.name]?.try &.unbound(binding)
      end

      def links : Array(Link)
        @q_links.values + @ex_links.values
      end

      # declare queue on upstream
      # consume queue and publish to downstream exchange
      # declare upstream exchange (passive)
      # declare x-federation-upstream exchange on upstream
      # bind x-federation-upstream exchange to queue
      # get bindings for downstream exchange
      # add bindings from upstream exchange to x-federation-upstream exchange
      # keep downstream exchange bindings reflected on x-federation-upstream exchange
      def link(federated_exchange : AMQP::Exchange) : ExchangeLink
        if link = @ex_links[federated_exchange.name]?
          return link
        end
        upstream_exchange = upstream_exchange_name(federated_exchange)
        upstream_q = upstream_queue_name(federated_exchange)
        link = ExchangeLink.new(self, federated_exchange, upstream_q, upstream_exchange)
        @ex_links[federated_exchange.name] = link
        link.run
        link
      end

      # When federated_q has a consumer the connections are estabished.
      # If all consumers disconnect, the connections are closed.
      # When the policy or the upstream is removed the link is also removed.
      def link(federated_q : AMQP::Queue) : QueueLink
        if link = @q_links[federated_q.name]?
          return link
        end
        upstream_q = @queue
        if upstream_q.nil? || upstream_q.empty?
          upstream_q = federated_q.name
        end
        link = QueueLink.new(self, federated_q, upstream_q)
        @q_links[federated_q.name] = link
        link.run
        link
      end

      def upstream_exchange_name(federated_exchange : AMQP::Exchange) : String
        exchange = @exchange
        return federated_exchange.name if exchange.nil? || exchange.empty?
        exchange
      end

      # Names the resources an ExchangeLink creates on the upstream broker
      def upstream_queue_name(federated_exchange : AMQP::Exchange) : String
        "federation: #{upstream_exchange_name(federated_exchange)} -> #{System.hostname}:#{vhost.name}:#{federated_exchange.name}"
      end

      # Stop all links without touching upstream resources. Use on broker shutdown.
      def close
        links.each(&.stop)
        @ex_links.clear
        @q_links.clear
      end

      # Stop all links and remove the resources they created on the upstream broker.
      # Use when the upstream is being explicitly deleted.
      def delete
        links.each(&.delete)
        @ex_links.clear
        @q_links.clear
      end
    end
  end
end
