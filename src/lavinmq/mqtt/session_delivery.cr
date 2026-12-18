module LavinMQ::MQTT
  class Session
    include Persister::ConfirmTarget

    # Keep only the MQTT fields while waiting for the drain. The lease
    # covers the payload until the socket has consumed it.
    private struct Send
      getter position : SegmentPosition, id : UInt16?
      getter? dup : Bool, drain : Bool
      @topic : String
      @payload : Bytes
      @qos : UInt8
      @retain : Bool
      @segment : MFile

      def initialize(env : Envelope, @id, @dup, @drain = false)
        @position = env.segment_position
        msg = env.message
        @topic = msg.routing_key
        @payload = msg.body
        @qos = msg.properties.delivery_mode || 0u8
        @retain = msg.properties.headers.try(&.[RETAIN_HEADER]?) == true
        @segment = env.lease_segment
      end

      def new_qos2?
        !@dup && @qos == 2
      end

      def packet
        Protocol::Publish.new(topic: @topic, payload: @payload, packet_id: @id, dup: @dup, qos: @qos, retain: @retain)
      end

      def release : Nil
        @segment.release_lease
      end
    end

    # Only the delivery fiber uses the array. Detach drops the cache under
    # the store lock, even when delivery is asleep on an empty queue.
    @delivery_batch : Array(Send)?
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
          first = book(store)
          {client, first && first.drain? ? book_batch(store, first) : first}
        end
      end
    end

    private def deliver_loop(store)
      delivered_bytes = 0u32
      loop do
        break if closed?
        client, first = next_delivery(store)
        if first.is_a?(BoolChannel::StateChannel)
          client.try &.flush
          first.receive?
          next
        end
        next unless first && client
        if first.is_a?(Array)
          delivered_bytes &+= transmit_batch(client, store, first)
        else
          begin
            delivered_bytes &+= transmit(client, store, first)
          ensure
            first.release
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

    # Reserve the whole batch under the session lock. A detach must not
    # turn an unrecorded booking into a resend. Only the single delivery
    # fiber may keep these leases across the drain and socket writes.
    private def book_batch(store, first)
      batch = @delivery_batch ||= Array(Send).new(4)
      batch << first
      begin
        while batch.size < QoS2Journal::BATCH_SIZE && @has_capacity.value && store.first?.try(&.message.properties.delivery_mode) == 2
          item = book(store) || break
          batch << item
        end
        if batch.any?(&.new_qos2?)
          store.track_acks
          journal.sent(batch)
        end
        @completion_pending = false
        @outbound ||= ::Channel(Nil).new(1)
        batch
      rescue ex
        rollback_batch(store, batch)
        raise ex if ex.is_a?(MessageStore::Error)
        raise store.delivery_error(ex)
      end
    end

    private def transmit_batch(client, store, batch) : UInt32
      ready = @outbound || raise "Missing MQTT batch waiter"
      unless @vhost.persister.enqueue_ack(self, 0u64)
        raise store.delivery_error(IO::Error.new("Persister stopped"))
      end
      ready.receive?
      # A pause can arrive while the batch is waiting for durability.
      # Keep the bookings and leases until resumed, then recheck ownership.
      while @paused.value && !closed?
        @paused.when_false.receive?
      end
      return 0u32 if closed? || !self.client.same?(client)
      bytes = 0u32
      batch.each { |item| bytes &+= transmit(client, store, item) }
      bytes
    ensure
      batch.each &.release
      batch.clear
    end

    # None of this batch reached the socket. Keep the recorded ids
    # reserved for retry, without charging them to the live window.
    private def rollback_batch(store, batch)
      batch.each do |item|
        id = item.id || next
        entry = @packet_ids[id]
        next unless entry.is_a?(PacketIds::Delivery) && entry.position == item.position
        store.requeue(entry.position)
        if item.dup?
          @packet_ids.restore(id, entry.position, entry.qos)
        else
          @packet_ids.free(id)
        end
        @unacked_count.sub(1, :relaxed)
        @unacked_bytesize.sub(entry.position.bytesize, :relaxed)
      end
      refresh_capacity
    ensure
      batch.each &.release
      batch.clear
    end

    # Book before yielding to the socket, so even a fast reply can find its
    # delivery. A lease keeps the segment mapped across the drain and send.
    private def book(store) : Send?
      env = store.shift? || return
      sp = env.segment_position
      qos = env.message.properties.delivery_mode || 0u8
      return Send.new(env, nil, false) if qos.zero?
      resend = @packet_ids.resend(sp)
      unless id = resend || @packet_ids.next_id
        store.requeue(sp)
        @has_capacity.swap(false)
        return
      end
      @packet_ids.book(id, sp, qos)
      @unacked_count.add(1, :relaxed)
      @unacked_bytesize.add(sp.bytesize, :relaxed)
      refresh_capacity
      Send.new(env, id, !resend.nil?, durable? && (qos == 2 || @completion_pending))
    end

    private def transmit(client, store, item) : UInt32
      sp = item.position
      begin
        client.send(item.packet, flush: false)
      rescue ex
        @msg_store_lock.synchronize { store.requeue(sp) unless closed? } unless item.id
        raise ex
      end
      if item.dup?
        @redeliver_count.add(1, :relaxed)
      elsif item.id
        @deliver_count.add(1, :relaxed)
      else
        @deliver_no_ack_count.add(1, :relaxed)
        @msg_store_lock.synchronize { store.delete(sp, sync_ack: false) unless closed? }
      end
      sp.bytesize
    end

    def ack(client, id) : Nil
      @msg_store_lock.synchronize do
        return if closed? || !@client.same?(client)
        entry = @packet_ids[id]
        if !entry.is_a?(PacketIds::Delivery) || entry.qos != 1 || entry.queued
          raise Protocol::Error::PacketDecode.new("Unexpected PUBACK for id #{id}")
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
          raise Protocol::Error::PacketDecode.new("Unexpected PUBREC for id #{id}") unless entry.qos == 2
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
        message_store.delete(sp, sync_ack: entry.qos == 2 && durable?)
      rescue ex : MessageStore::Error
        pause_on_store_error(ex)
        return false if entry.qos == 2
      end
      @ack_count.add(1, :relaxed)
      @vhost.event_tick(EventType::ClientAck)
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

    def pubcomp(client, ids) : Nil
      with_journal_write do
        return if closed? || !@client.same?(client)
        ids.each do |id|
          if @packet_ids[id].is_a?(PacketIds::Delivery)
            raise Protocol::Error::PacketDecode.new("Premature PUBCOMP for id #{id}")
          end
        end
        if log = @journal
          @completion_pending = true if log.complete(ids) { |id| @packet_ids[id] == PacketIds::Release::Owed }
        end
        ids.each { |id| @packet_ids.free(id) }
        refresh_capacity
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
