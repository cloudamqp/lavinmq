module LavinMQ::MQTT
  class Session
    include Persister::ConfirmTarget

    private record Send, env : Envelope, id : UInt16?, dup : Bool, drain : Bool = false

    @outbound : ::Channel(Nil)?
    @retry_deletes : Deque(UInt16)?
    @completion_pending = false
    @replaying = 0

    def requires_sync_baseline? : Bool
      true
    end

    # The delivery fiber is the only waiter, and has at most one outstanding
    # request. Closing the session also wakes it, without waiting for disk.
    def enqueue_confirm_ack(msgid : UInt64) : Nil
      @outbound.try &.try_send(nil)
    rescue ::Channel::ClosedError
    end

    private def refresh_capacity : Nil
      @has_capacity.swap(@replaying.zero? && @packet_ids.capacity?)
    end

    def replayed(client) : Nil
      @msg_store_lock.synchronize do
        return if closed? || !@client.same?(client)
        @replaying -= 1
        refresh_capacity if @replaying.zero?
      end
    end

    # Select the next delivery or the signal to wait on in the same critical
    # section as booking. This also pairs the delivery with its connection.
    private def next_delivery(store)
      @msg_store_lock.synchronize do
        client = @client
        if !client
          {nil, @has_client.when_true}
        elsif @paused.value
          {client, @paused.when_false}
        elsif !@has_capacity.value
          {client, @has_capacity.when_true}
        elsif store.empty?
          {client, store.empty.when_false}
        else
          {client, book(store)}
        end
      end
    end

    private def deliver_loop(store)
      delivered_bytes = 0u32
      batch = nil
      loop do
        break if closed?
        client, first = next_delivery(store)
        if first.is_a?(BoolChannel::StateChannel)
          client.try &.flush
          first.receive?
          next
        end
        next unless first && client
        if first.drain
          batch ||= Array(Send).new(128)
          delivered_bytes &+= transmit_batch(client, store, first, batch)
        else
          begin
            delivered_bytes &+= transmit(client, store, first)
          ensure
            first.env.release
          end
        end
        if delivered_bytes > Config.instance.yield_each_delivered_bytes
          delivered_bytes = 0u32
          client.flush
          Fiber.yield
        end
      rescue ex : MessageStore::Error
        pause_on_store_error(ex)
      rescue ex
        break if closed?
        @log.debug(exception: ex) { "Failed to deliver message" }
        if client
          client.close("Delivery failed")
          detach(client)
        end
      end
    end

    private def transmit_batch(client, store, first, batch) : UInt32
      batch << first
      ready = @msg_store_lock.synchronize do
        return 0u32 if closed? || !@client.same?(client)
        while batch.size < 128 && @has_capacity.value && store.first?.try(&.message.properties.delivery_mode) == 2
          item = book(store) || break
          batch << item
        end
        @completion_pending = false
        @outbound ||= ::Channel(Nil).new(1)
      end
      unless @vhost.persister.enqueue_ack(self, 0u64)
        raise MessageStore::Error.new(store.@wfile, IO::Error.new("Persister stopped"))
      end
      ready.receive?
      return 0u32 if closed? || !self.client.same?(client)
      bytes = 0u32
      batch.each { |item| bytes &+= transmit(client, store, item) }
      bytes
    ensure
      batch.each &.env.release
      batch.clear
    end

    # Book before yielding to the socket, so even a fast reply can find its
    # delivery. A lease keeps the segment mapped across the drain and send.
    private def book(store) : Send?
      env = store.shift? || return
      sp = env.segment_position
      qos = env.message.properties.delivery_mode || 0u8
      return Send.new(env.lease, nil, false) if qos.zero?
      resend = @packet_ids.resend(sp)
      unless id = resend || @packet_ids.next_id
        store.requeue(sp)
        @has_capacity.swap(false)
        return
      end
      if qos == 2 && durable? && !resend
        begin
          store.track_acks
          journal.sent(id, sp)
        rescue ex
          store.requeue(sp)
          raise MessageStore::Error.new(store.@wfile, ex)
        end
      end
      @packet_ids.book(id, sp, qos)
      @unacked_count.add(1, :relaxed)
      @unacked_bytesize.add(sp.bytesize, :relaxed)
      refresh_capacity
      Send.new(env.lease, id, !resend.nil?, durable? && (qos == 2 || @completion_pending))
    end

    private def transmit(client, store, item) : UInt32
      env = item.env
      msg = env.message
      sp = env.segment_position
      packet = Protocol::Publish.new(packet_id: item.id, payload: msg.body, dup: item.dup,
        qos: msg.properties.delivery_mode || 0u8, retain: msg.properties.headers.try(&.[RETAIN_HEADER]?) == true,
        topic: msg.routing_key)
      begin
        client.send(packet, flush: false)
      rescue ex
        @msg_store_lock.synchronize { store.requeue(sp) unless closed? } unless item.id
        raise ex
      end
      if item.dup
        @redeliver_count.add(1, :relaxed)
      elsif item.id
        @deliver_count.add(1, :relaxed)
      else
        @deliver_no_ack_count.add(1, :relaxed)
        @msg_store_lock.synchronize { store.delete(sp) unless closed? }
      end
      sp.bytesize
    end

    def ack(client, id) : Nil
      @msg_store_lock.synchronize do
        return if closed? || !@client.same?(client)
        entry = @packet_ids[id]
        if !entry.is_a?(PacketIds::Delivery) || entry.qos != 1 || entry.queued
          raise IO::Error.new("Unexpected PUBACK for id #{id}")
        end
        settle(id, entry)
      end
    end

    def pubrec(client, id) : Nil
      @msg_store_lock.synchronize do
        return if closed? || !@client.same?(client)
        entry = @packet_ids[id]
        if entry.is_a?(PacketIds::Delivery)
          return if entry.queued
          raise IO::Error.new("Unexpected PUBREC for id #{id}") unless entry.qos == 2
          if retries = @retry_deletes
            unless retries.empty?
              retries << id unless retries.includes?(id)
              return
            end
          end
          (@retry_deletes ||= Deque(UInt16).new) << id unless settle(id, entry)
        else
          @packet_ids.reserve_unknown(id) unless entry
          client.enqueue_reply(Client::Reply::PubRel, id)
        end
      end
    end

    private def settle(id, entry) : Bool
      sp = entry.position
      begin
        message_store.delete(sp)
      rescue ex : MessageStore::Error
        pause_on_store_error(ex)
        return false if entry.qos == 2
      end
      @ack_count.add(1, :relaxed)
      @unacked_count.sub(1, :relaxed)
      @unacked_bytesize.sub(sp.bytesize, :relaxed)
      if entry.qos == 2
        @packet_ids.release(id)
        @client.try &.enqueue_reply(Client::Reply::PubRel, id)
      else
        @packet_ids.free(id)
        refresh_capacity
      end
      true
    end

    private def retry_deletes
      @msg_store_lock.synchronize do
        retries = @retry_deletes || return
        while id = retries.shift?
          entry = @packet_ids[id]
          next unless entry.is_a?(PacketIds::Delivery)
          unless settle(id, entry)
            retries.unshift(id)
            break
          end
        end
      end
    end

    def pubcomp(client, id) : Nil
      @msg_store_lock.synchronize do
        return if closed? || !@client.same?(client)
        case entry = @packet_ids[id]
        when PacketIds::Delivery
          raise IO::Error.new("Premature PUBCOMP for id #{id}")
        when PacketIds::Release
          if durable? && entry.owed?
            journal.complete(id)
            @completion_pending = true
          end
          @packet_ids.free(id)
          refresh_capacity
        end
      end
    end

    # A policy or purge can settle a queued resend. The payload is gone,
    # but the subscriber still needs PUBREL before we can reuse its id.
    private def discard(store) : Bool
      env = store.shift? || return false
      sp = env.segment_position
      begin
        store.delete(sp)
      rescue ex
        store.requeue(sp) unless store.failed?
        raise ex
      end
      if id = @packet_ids.drop(sp)
        @client.try &.enqueue_reply(Client::Reply::PubRel, id)
      end
      refresh_capacity
      true
    end
  end
end
