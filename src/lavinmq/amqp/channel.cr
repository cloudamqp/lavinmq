require "../stats"
require "./client"
require "./reply_text"
require "./consumer"
require "./stream/stream_consumer"
require "../error"
require "../logger"
require "./queue"
require "../exchange"
require "../amqp"
require "../sortable_json"
require "./channel_reply_code"
require "../bool_channel"
require "../persister"

module LavinMQ
  module AMQP
    class Channel < LavinMQ::Client::Channel
      include Stats
      include Persister::ConfirmTarget

      getter id, name, client
      property? running = true
      getter? flow = true
      @consumers = Hash(String, AMQP::Consumer).new
      # Queue registration and cancellation can take this lock under the queue's
      # consumers lock. Release it before calling back into a queue or doing IO.
      @consumers_lock = Mutex.new

      def consumers : Array(AMQP::Consumer)
        @consumers_lock.synchronize { @consumers.values }
      end

      def consumers_size : Int32
        @consumers_lock.synchronize { @consumers.size }
      end

      def consumer?(tag : String) : AMQP::Consumer?
        @consumers_lock.synchronize { @consumers[tag]? }
      end

      private def consumer_tag_in_use?(tag : String) : Bool
        @consumers_lock.synchronize { @consumers.has_key?(tag) || @direct_reply_consumer == tag }
      end

      def cancel_consumer(consumer : AMQP::Consumer) : Nil
        @consumers_lock.synchronize do
          return unless @consumers[consumer.tag]?.same?(consumer)
          @consumers.delete(consumer.tag)
        end
        begin
          send AMQP::Frame::Basic::Cancel.new(@id, consumer.tag, no_wait: true)
        ensure
          consumer.close
          consumer.queue.rm_consumer(consumer)
        end
      end

      getter prefetch_count : UInt16 = Config.instance.default_consumer_prefetch
      getter global_prefetch_count = 0_u16
      getter has_capacity = BoolChannel.new(true)
      getter unacked = Deque(Unack).new
      @basic_get_unacked_count = Atomic(UInt32).new(0)
      # Messages basic.recover has taken out of @unacked to deliver again
      @recover_pending = Atomic(Int32).new(0)
      @confirm = false
      @confirm_total = 0_u64
      @confirm_ack_mailbox : ::Channel(UInt64)?
      @next_publish_mandatory = false
      @next_publish_immediate = false
      @next_publish_exchange_name : String?
      @next_publish_routing_key : String?
      @next_msg_size = 0_u64
      @next_msg_props : AMQP::Properties?
      @delivery_tag = Atomic(UInt64).new(1_u64)
      @unack_lock = Mutex.new(:checked)
      @next_msg_body_file : File?
      @direct_reply_consumer : String?
      @tx = false
      @publish_body = PublishBody.new
      @body_buffer = Atomic(BodyBuffer?).new(nil)

      rate_stats({"ack", "get", "get_no_ack", "publish", "deliver", "deliver_no_ack", "deliver_get", "redeliver", "reject", "confirm", "return_unroutable"})

      Log = LavinMQ::Log.for "amqp.channel"

      def initialize(@client : Client, @id : UInt16)
        @metadata = ::Log::Metadata.new(nil, {client: @client.connection_info.remote_address.to_s, channel: @id.to_i})
        @name = "#{@client.channel_name_prefix}[#{@id}]"
        @log = Logger.new(Log, @metadata)
      end

      record Unack,
        tag : UInt64,
        queue : Queue,
        sp : SegmentPosition,
        consumer : AMQP::Consumer?,
        delivered_at : Time::Instant

      def details_tuple
        {
          number:                  @id,
          name:                    @name,
          vhost:                   @client.vhost.name,
          user:                    @client.user.name,
          consumer_count:          consumers_size,
          prefetch_count:          @prefetch_count,
          global_prefetch_count:   @global_prefetch_count,
          confirm:                 @confirm,
          transactional:           @tx,
          messages_unacknowledged: @unacked.size,
          connection_details:      @client.connection_details,
          state:                   state,
          message_stats:           current_stats_details,
        }
      end

      def to_json(json : JSON::Builder)
        details_tuple.merge({
          message_stats:    stats_details,
          consumer_details: consumers,
        }).to_json(json)
      end

      def flow(active : Bool)
        @flow = active
        consumers.each &.flow(active)
        send AMQP::Frame::Channel::FlowOk.new(@id, active)
      end

      def state
        !@running ? "closed" : @flow ? "running" : "flow"
      end

      def send(frame)
        unless @running
          @log.debug { "Channel is closed so is not sending #{frame.inspect}" }
          return false
        end
        @client.send frame, true
      end

      def confirm_select(frame)
        if @tx
          @client.send_precondition_failed(frame, "Channel already in transactional mode")
          return
        end
        unless @confirm
          @confirm_ack_mailbox = mailbox = ::Channel(UInt64).new(1)
          spawn confirm_writer(mailbox), name: "Channel##{@id} confirm writer"
          @confirm = true
        end
        unless frame.no_wait
          send AMQP::Frame::Confirm::SelectOk.new(frame.channel)
        end
      end

      def start_publish(frame)
        unless server_flow?
          @client.send_precondition_failed(frame, "Server low on disk space")
          return
        end
        raise LavinMQ::Error::UnexpectedFrame.new(frame) if @next_publish_exchange_name
        if ex = @client.vhost.exchange?(frame.exchange)
          if !ex.internal?
            @next_publish_exchange_name = frame.exchange
            @next_publish_routing_key = frame.routing_key
            @next_publish_mandatory = frame.mandatory
            @next_publish_immediate = frame.immediate
          else
            @client.send_access_refused(frame, "Exchange '#{frame.exchange}' in vhost '#{@client.vhost.name}' is internal")
          end
        else
          @client.send_not_found(frame, "No exchange '#{frame.exchange}' in vhost '#{@client.vhost.name}'")
        end
      end

      private def direct_reply_to?(str) : Bool
        {"amq.rabbitmq.reply-to", "amq.direct.reply-to"}.includes? str
      end

      def next_msg_headers(frame)
        raise LavinMQ::Error::UnexpectedFrame.new(frame) if @next_publish_exchange_name.nil?
        raise LavinMQ::Error::UnexpectedFrame.new(frame) if @next_msg_props
        raise LavinMQ::Error::UnexpectedFrame.new(frame) if frame.class_id != 60
        valid_expiration?(frame) || return
        if direct_reply_to?(frame.properties.reply_to)
          if drc = @consumers_lock.synchronize { @direct_reply_consumer }
            frame.properties.reply_to = "amq.direct.reply-to.#{drc}"
          else
            @client.send_precondition_failed(frame, "Direct reply consumer does not exist")
            return
          end
        end
        if frame.body_size > Config.instance.max_message_size
          error = "message size #{frame.body_size} larger than max size #{Config.instance.max_message_size}"
          @client.send_precondition_failed(frame, error)
          @log.warn { "Message size exceeded, #{frame.body_size}/#{Config.instance.max_message_size}" }
          return
        end
        @next_msg_size = frame.body_size
        @next_msg_props = frame.properties
        finish_publish(@publish_body.reset(Bytes.empty)) if frame.body_size.zero?
      end

      @next_msg_body_file_pos = 0

      def add_content(frame)
        if @next_publish_exchange_name.nil? || @next_msg_props.nil?
          frame.body.skip(frame.body_size)
          raise LavinMQ::Error::UnexpectedFrame.new(frame)
        end
        if @tx # in transaction mode, copy all bodies to the tmp file serially
          copied = IO.copy(frame.body, next_msg_body_file, frame.body_size)
          if copied != frame.body_size
            raise IO::Error.new("Could only copy #{copied} of #{frame.body_size} bytes")
          end
          if (@next_msg_body_file_pos += copied) == @next_msg_size
            # as the body_io won't be read until tx_commit there's no need to rewind
            # bodies can be appended sequentially to the tmp file
            finish_publish(next_msg_body_file)
            @next_msg_body_file_pos = 0
          end
        elsif frame.body_size == @next_msg_size
          publish_single_frame(frame)
        else
          copied = IO.copy(frame.body, next_msg_body_file, frame.body_size)
          if copied != frame.body_size
            raise IO::Error.new("Could only copy #{copied} of #{frame.body_size} bytes")
          end
          if next_msg_body_file.pos == @next_msg_size
            next_msg_body_file.rewind
            begin
              finish_publish(next_msg_body_file)
            ensure
              next_msg_body_file.rewind
            end
          end
        end
      end

      # The body is read from the socket straight into the channel's body buffer.
      # The read loop takes the buffer out of the slot for the publish and puts it
      # back after. `release_idle_buffers` frees it once a whole pass went by
      # without a publish, so an idle channel keeps no body buffer and an active
      # one never allocates.
      private def publish_single_frame(frame) : Nil
        size = frame.body_size.to_i32
        buffer = @body_buffer.swap(nil)
        if buffer.nil? || buffer.bytes.size < size
          buffer = BodyBuffer.new(Math.pw2ceil(Math.max(size, 4096)))
        end
        buffer.used = true
        begin
          body = buffer.bytes[0, size]
          frame.body.read_fully(body)
          finish_publish(@publish_body.reset(body))
        ensure
          @publish_body.reset(Bytes.empty) # so a released buffer can be collected
          @body_buffer.set(buffer)
        end
      end

      # Second chance: a buffer used since the previous pass is kept and marked
      # unused, one still unused is freed. A publish never waits for this: the
      # slot is empty for a moment, so a publish right then allocates its own
      # buffer, and the put back below then fails and drops this one.
      def release_idle_buffers : Nil
        buffer = @body_buffer.swap(nil) || return
        return unless buffer.used?
        buffer.used = false
        @body_buffer.compare_and_set(nil, buffer)
      end

      # The read loop sets `used` while it holds the buffer, before putting it
      # back in the slot, so the swap that takes it out again sees the write.
      private class BodyBuffer
        getter bytes : Bytes
        property? used = false

        def initialize(capacity : Int32)
          @bytes = Bytes.new(GC.malloc_atomic(capacity.to_u32).as(UInt8*), capacity)
        end
      end

      # An IO::Memory over a borrowed buffer, so the same instance serves every
      # publish without allocating. Message#to_io's IO::Memory fast path applies.
      class PublishBody < ::IO::Memory
        def initialize
          super(Bytes.empty, writable: false)
        end

        def reset(slice : Bytes) : self
          @buffer = slice.to_unsafe
          @bytesize = @capacity = slice.size
          @pos = 0
          self
        end
      end

      private def valid_expiration?(frame) : Bool
        if exp = frame.properties.expiration
          if i = exp.to_i?
            if i < 0
              @client.send_precondition_failed(frame, "Negative expiration not allowed")
              return false
            end
          else
            @client.send_precondition_failed(frame, "Expiration not a number")
            return false
          end
        end
        true
      end

      private def server_flow?
        @client.vhost.flow?
      end

      private def finish_publish(body_io)
        @publish_count.add(1, :relaxed)
        @client.vhost.event_tick(EventType::ClientPublish)
        props = @next_msg_props.not_nil!("No message headers received")
        props.timestamp = RoughTime.utc if props.timestamp_raw.nil? && Config.instance.set_timestamp?
        msg = Message.new(RoughTime.unix_ms,
          @next_publish_exchange_name.not_nil!("No publish started"),
          @next_publish_routing_key.not_nil!("No publish started"),
          props,
          @next_msg_size,
          body_io)
        direct_reply?(msg) || publish_and_return(msg)
      ensure
        @next_msg_size = 0_u64
        @next_msg_props = nil
        @next_publish_exchange_name = @next_publish_routing_key = nil
        @next_publish_mandatory = @next_publish_immediate = false
      end

      @visited = Set(Exchange).new
      @found_queues = Set(Queue).new

      record TxMessage, message : Message, mandatory : Bool, immediate : Bool
      @tx_publishes = Array(TxMessage).new

      private def publish_and_return(msg)
        validate_user_id(msg.properties.user_id)
        if @tx
          msg.synced_by_commit = true
          @tx_publishes.push TxMessage.new(msg, @next_publish_mandatory, @next_publish_immediate)
          return
        end

        msg.needs_sync = true if @confirm
        confirm do
          result = @client.vhost.publish msg, @next_publish_immediate, @visited, @found_queues
          basic_return(msg, @next_publish_mandatory, @next_publish_immediate) unless result.routed? || result.rejected?
          result
        rescue e : LavinMQ::Error::PreconditionFailed
          msg.body_io.skip(msg.bodysize)
          code = ChannelReplyCode::PRECONDITION_FAILED
          send AMQP::Frame::Channel::Close.new(@id, code.value, ReplyText.build(code, e.message), 60_u16, 40_u16)
          Exchange::PublishResult::None
        end
      end

      private def validate_user_id(user_id)
        current_user = @client.user
        if user_id && user_id != current_user.name && !current_user.can_impersonate?
          text = "Message's user_id property '#{user_id}' doesn't match actual user '#{current_user.name}'"
          @log.error { text }
          raise LavinMQ::Error::PreconditionFailed.new(text)
        end
      end

      # Yields to the block which must return an `Exchange::PublishResult`, then
      # sends a publisher confirm based on the outcome:
      # * if the block raises, send NACK and re-raise
      # * if any matched queue rejected on overflow, or was closed, send NACK
      # * otherwise send ACK
      # When publisher confirms are disabled the block is just yielded.
      private def confirm(&)
        if @confirm
          msgid = @confirm_total &+= 1
          begin
            result = yield
            if result.rejected?
              confirm_nack(msgid)
            else
              confirm_ack(msgid)
            end
          rescue ex
            confirm_nack(msgid)
            raise ex
          end
        else
          yield
        end
      end

      private def confirm_ack(msgid)
        @client.vhost.enqueue_ack(self, msgid)
      end

      def do_confirm_ack(msgid, multiple = false)
        @client.vhost.event_tick(EventType::ClientPublishConfirm)
        @confirm_count.add(1, :relaxed)
        send AMQP::Frame::Basic::Ack.new(@id, msgid, multiple)
      end

      def enqueue_confirm_ack(msgid : UInt64) : Nil
        Persister::ConfirmTarget.offer(@confirm_ack_mailbox, msgid)
      end

      private def confirm_writer(mailbox : ::Channel(UInt64))
        while msgid = mailbox.receive?
          do_confirm_ack(msgid, multiple: true)
        end
      end

      private def confirm_nack(msgid, multiple = false)
        @client.vhost.event_tick(EventType::ClientPublishConfirm)
        @confirm_count.add(1, :relaxed)
        send AMQP::Frame::Basic::Nack.new(@id, msgid, multiple, requeue: false)
      end

      private def direct_reply?(msg) : Bool
        return false unless msg.routing_key.starts_with? "amq.direct.reply-to."
        consumer_tag = msg.routing_key[20..]
        if ch = @client.vhost.direct_reply_consumer?(consumer_tag)
          confirm do
            deliver = AMQP::Frame::Basic::Deliver.new(ch.id, consumer_tag,
              1_u64, false,
              msg.exchange_name,
              msg.routing_key)
            ch.deliver(deliver, msg)
            # Direct reply delivery is always a routed publish with no overflow
            Exchange::PublishResult::Routed
          end
          true
        else
          false
        end
      end

      private def basic_return(msg : Message, mandatory : Bool, immediate : Bool)
        @return_unroutable_count.add(1, :relaxed)
        @client.vhost.event_tick(EventType::ClientReturnUnroutable)
        if immediate
          retrn = AMQP::Frame::Basic::Return.new(@id, 313_u16, "NO_CONSUMERS", msg.exchange_name, msg.routing_key)
          deliver(retrn, msg)
          msg.body_io.seek(-msg.bodysize.to_i64, IO::Seek::Current) # rewind
        elsif mandatory
          retrn = AMQP::Frame::Basic::Return.new(@id, 312_u16, "NO_ROUTE", msg.exchange_name, msg.routing_key)
          deliver(retrn, msg)
          msg.body_io.seek(-msg.bodysize.to_i64, IO::Seek::Current) # rewind
        end
      end

      def deliver(frame, msg, redelivered = false, flush = true) : Nil
        raise ClosedError.new("Channel is closed") unless @running
        @client.deliver(frame, msg, flush)
      end

      def increment_deliver_count(redelivered : Bool, no_ack : Bool = false)
        if redelivered
          @redeliver_count.add(1, :relaxed)
          @client.vhost.event_tick(EventType::ClientRedeliver)
        else
          if no_ack
            @deliver_no_ack_count.add(1, :relaxed)
            @client.vhost.event_tick(EventType::ClientDeliverNoAck)
          else
            @deliver_count.add(1, :relaxed)
            @client.vhost.event_tick(EventType::ClientDeliver)
          end
        end
      end

      def consume(frame)
        if frame.consumer_tag.empty?
          frame.consumer_tag = "amq.ctag-#{Random::Secure.urlsafe_base64(24)}"
        elsif consumer_tag_in_use?(frame.consumer_tag)
          @client.send_not_allowed(frame, "Consumer tag '#{frame.consumer_tag}' is already in use")
          return
        end
        if consumers_size >= Config.instance.max_consumers_per_channel > 0
          @client.send_resource_error(frame, "Max #{Config.instance.max_consumers_per_channel} consumers per channel reached")
          return
        end
        if direct_reply_to?(frame.queue)
          add_direct_reply_consumer(frame) || return
        elsif q = @client.vhost.queue?(frame.queue)
          if @client.queue_exclusive_to_other_client?(q)
            @client.send_resource_locked(frame, "Exclusive queue")
            return
          end
          if q.internal?
            @client.send_internal_queue_refused(frame, frame.queue)
            return
          end
          c = if q.is_a? Stream
                AMQP::StreamConsumer.new(self, q, frame)
              else
                AMQP::Consumer.new(self, q, frame)
              end
          return unless add_consumer(q, c, frame)
        else
          @client.send_not_found(frame, "Queue '#{frame.queue}' not declared")
          return
        end
        send AMQP::Frame::Basic::ConsumeOk.new(frame.channel, frame.consumer_tag) unless frame.no_wait
        Fiber.yield # Notify :add_consumer observers
      end

      private def add_direct_reply_consumer(frame) : Bool
        unless frame.no_ack
          @client.send_precondition_failed(frame, "Direct replys must be consumed in no-ack mode")
          return false
        end
        @consumers_lock.synchronize do
          return false unless @running
          @direct_reply_consumer = frame.consumer_tag
          @client.vhost.direct_reply_consumer_set(frame.consumer_tag, self)
        end
        true
      end

      # The exclusivity check is made atomically with the add, so that
      # concurrent consumes on other connections can't both pass it
      private def add_consumer(q, c, frame) : Bool
        accepted = q.add_consumer(c) do
          @consumers_lock.synchronize do
            return false unless @running
            @consumers[c.tag] = c
          end
        end
        unless accepted
          @client.send_access_refused(frame, "Queue '#{frame.queue}' in vhost '#{@client.vhost.name}' in exclusive use")
        end
        accepted
      rescue Queue::ClosedError
        @client.send_not_found(frame, "Queue '#{frame.queue}' not declared")
        false
      end

      def basic_get(frame)
        if q = @client.vhost.queue?(frame.queue)
          if @client.queue_exclusive_to_other_client?(q)
            @client.send_resource_locked(frame, "Exclusive queue")
          elsif q.internal?
            @client.send_internal_queue_refused(frame, frame.queue)
          elsif q.has_exclusive_consumer?
            @client.send_access_refused(frame, "Queue '#{frame.queue}' in vhost '#{@client.vhost.name}' in exclusive use")
          elsif q.is_a? Stream
            @client.send_not_implemented(frame, "Streams does not support basic_get")
          else
            case frame.no_ack
            when true
              @get_no_ack_count.add(1, :relaxed)
              @client.vhost.event_tick(EventType::ClientGetNoAck)
            when false
              @get_count.add(1, :relaxed)
              @client.vhost.event_tick(EventType::ClientGet)
            end
            ok = q.basic_get(frame.no_ack) do |env|
              delivery_tag = next_delivery_tag(q, env.segment_position, frame.no_ack, nil)
              unless frame.no_ack # track unacked messages
                q.basic_get_unacked_push(UnackedMessage.new(self, delivery_tag, RoughTime.instant))
              end
              get_ok = AMQP::Frame::Basic::GetOk.new(frame.channel, delivery_tag,
                env.redelivered, env.message.exchange_name,
                env.message.routing_key, q.message_count)
              deliver(get_ok, env.message, env.redelivered)
            end
            send AMQP::Frame::Basic::GetEmpty.new(frame.channel) unless ok
          end
        else
          @client.send_not_found(frame, "No queue '#{frame.queue}' in vhost '#{@client.vhost.name}'")
        end
      rescue ClosedError
        # Closed from another fiber during the get, e.g. from the management
        # API. The client gets a Channel::Close, the connection stays open.
      end

      private def delete_unacked(delivery_tag) : Unack?
        found = nil
        notify_has_capacity do
          # @unacked is always sorted so can do a binary search
          # optimization for acking first unacked
          if @unacked[0]?.try(&.tag) == delivery_tag
            # @log.debug { "Unacked found tag:#{delivery_tag} at front" }
            found = @unacked.shift
          elsif idx = @unacked.bsearch_index { |unack, _| unack.tag >= delivery_tag }
            return unless @unacked[idx].tag == delivery_tag
            # @log.debug { "Unacked bsearch found tag:#{delivery_tag} at index:#{idx}" }
            found = @unacked.delete_at(idx)
          end
          @basic_get_unacked_count.sub(1u32, :relaxed) if found.try &.consumer.nil?
        end
        found
      end

      private def delete_multiple_unacked(delivery_tag, & : Unack -> Nil)
        notify_has_capacity do
          if delivery_tag.zero?
            until @unacked.empty?
              u = @unacked.shift
              @basic_get_unacked_count.sub(1u32, :relaxed) if u.consumer.nil?
              yield u
            end
          else
            idx = @unacked.bsearch_index { |unack, _| unack.tag >= delivery_tag }
            return unless idx
            return unless @unacked[idx].tag == delivery_tag
            # @log.debug { "Unacked bsearch found tag:#{delivery_tag} at index:#{idx}" }
            (idx + 1).times do
              u = @unacked.shift
              @basic_get_unacked_count.sub(1u32, :relaxed) if u.consumer.nil?
              yield u
            end
          end
        end
      end

      record TxAck, delivery_tag : UInt64, multiple : Bool, negative : Bool, requeue : Bool
      @tx_acks = Array(TxAck).new
      # Only used by the fiber that reads the client's frames
      @rejects = Array({Unack, Bool}).new

      def basic_ack(frame)
        if @tx
          @unack_lock.synchronize do
            if frame.delivery_tag.zero? && frame.multiple # all msgs so far
              if last = @unacked.last?
                @tx_acks.push(TxAck.new last.tag, frame.multiple, false, false)
              end
              return
            elsif @unacked.bsearch { |unack| unack.tag >= frame.delivery_tag }.try &.tag == frame.delivery_tag
              check_double_ack!(frame.delivery_tag)
              @tx_acks.push(TxAck.new frame.delivery_tag, frame.multiple, false, false)
              return
            end
          end
          @client.send_precondition_failed(frame, unknown_tag(frame.delivery_tag))
          return
        end

        found = false
        if frame.multiple
          found = true if frame.delivery_tag.zero?
          delete_multiple_unacked(frame.delivery_tag) do |unack|
            found = true
            do_ack(unack)
          end
        elsif unack = delete_unacked(frame.delivery_tag)
          found = true
          do_ack(unack)
        end
        unless found
          @client.send_precondition_failed(frame, unknown_tag(frame.delivery_tag))
        end
      rescue DoubleAck
        @client.send_precondition_failed(frame, "Delivery tag already acked")
      end

      private def do_ack(unack)
        if c = unack.consumer
          c.ack(unack.sp)
        end
        unack.queue.ack(unack.sp)
        if unack.consumer.nil? # only basic.get deliveries are in the queue's basic.get unacked list
          unack.queue.basic_get_unacked_reject! { |u| u.channel == self && u.delivery_tag == unack.tag }
        end
        @client.vhost.event_tick(EventType::ClientAck)
        @ack_count.add(1, :relaxed)
      end

      def basic_reject(frame)
        if @tx
          @unack_lock.synchronize do
            if @unacked.bsearch { |unack| unack.tag >= frame.delivery_tag }.try &.tag == frame.delivery_tag
              check_double_ack!(frame.delivery_tag)
              @tx_acks.push(TxAck.new frame.delivery_tag, false, true, frame.requeue)
              return
            end
          end
          @client.send_precondition_failed(frame, unknown_tag(frame.delivery_tag))
          return
        end

        @log.debug { "Rejecting #{frame.inspect}" }
        if unack = delete_unacked(frame.delivery_tag)
          do_reject(frame.requeue, unack)
        else
          @client.send_precondition_failed(frame, unknown_tag(frame.delivery_tag))
        end
      rescue DoubleAck
        @client.send_precondition_failed(frame, "Delivery tag already acked")
      end

      def basic_nack(frame)
        if @tx
          @unack_lock.synchronize do
            if frame.delivery_tag.zero? && frame.multiple # all msgs so far
              if last = @unacked.last?
                @tx_acks.push(TxAck.new last.tag, true, true, frame.requeue)
              end
              return
            elsif @unacked.bsearch { |unack| unack.tag >= frame.delivery_tag }.try &.tag == frame.delivery_tag
              check_double_ack!(frame.delivery_tag)
              @tx_acks.push(TxAck.new frame.delivery_tag, frame.multiple, true, frame.requeue)
              return
            end
          end
          @client.send_precondition_failed(frame, unknown_tag(frame.delivery_tag))
          return
        end

        found = false
        if frame.multiple
          delete_multiple_unacked(frame.delivery_tag) do |unack|
            found = true
            @rejects << {unack, frame.requeue}
          end
          reject_all
        elsif unack = delete_unacked(frame.delivery_tag)
          found = true
          do_reject(frame.requeue, unack)
        end
        unless found
          @client.send_precondition_failed(frame, unknown_tag(frame.delivery_tag))
        end
      rescue DoubleAck
        @client.send_precondition_failed(frame, "Delivery tag already acked")
      end

      private class DoubleAck < Error; end

      private def check_double_ack!(delivery_tag)
        if @tx_acks.any? { |tx_ack| tx_ack.delivery_tag == delivery_tag }
          raise DoubleAck.new
        end
      end

      private def unknown_tag(delivery_tag)
        # Lower case u important for bunny on_error callback
        "unknown delivery tag #{delivery_tag}"
      end

      # Rejects outside @unack_lock, which the channel's deliver loops wait
      # for: a reject can close a queue, which waits for its deliver loops. If
      # a reject raises, the rest are put back as unacked, so that the
      # channel's close requeues them.
      private def reject_all : Nil
        @rejects.each_with_index do |(unack, requeue), i|
          do_reject(requeue, unack)
        rescue ex
          restore_unacked(i + 1)
          raise ex
        end
      ensure
        @rejects.clear
      end

      private def restore_unacked(from : Int32) : Nil
        notify_has_capacity do
          @rejects.each(start: from, count: @rejects.size - from) do |(unack, _)|
            unless @running # closed meanwhile, so requeue as #close does
              unack.queue.requeue(unack.sp)
              if unack.consumer.nil?
                unack.queue.basic_get_unacked_reject! { |u| u.channel == self && u.delivery_tag == unack.tag }
              end
              next
            end
            idx = @unacked.bsearch_index { |u, _| u.tag >= unack.tag } || @unacked.size
            @unacked.insert(idx, unack)
            @basic_get_unacked_count.add(1u32, :relaxed) if unack.consumer.nil?
          end
        end
      end

      private def do_reject(requeue, unack)
        if c = unack.consumer
          c.reject(unack.sp, requeue)
        end
        unack.queue.reject(unack.sp, requeue)
        if unack.consumer.nil? # only basic.get deliveries are in the queue's basic.get unacked list
          unack.queue.basic_get_unacked_reject! { |u| u.channel == self && u.delivery_tag == unack.tag }
        end
        @reject_count.add(1, :relaxed)
        @client.vhost.event_tick(EventType::ClientReject)
      end

      def basic_qos(frame) : Nil
        @client.send_not_implemented(frame) if frame.prefetch_size != 0
        if frame.global
          notify_has_capacity do
            @global_prefetch_count = frame.prefetch_count
          end
        else
          self.prefetch_count = frame.prefetch_count
        end
        send AMQP::Frame::Basic::QosOk.new(frame.channel)
      end

      def prefetch_count=(value)
        consumers.each(&.prefetch_count = value)
        @prefetch_count = value
      end

      def basic_recover(frame) : Nil
        redeliver = Array({Unack, AMQP::Consumer}).new
        notify_has_capacity do
          if frame.requeue
            @unacked.reject! do |unack|
              next false if delivery_tag_is_in_tx?(unack.tag)
              if consumer = unack.consumer
                consumer.reject(unack.sp, requeue: true)
              end
              release_basic_get(unack)
              unack.queue.requeue(unack.sp)
              true
            end
          else # redeliver to the original recipient
            @unacked.reject! do |unack|
              next if delivery_tag_is_in_tx?(unack.tag)
              if (consumer = unack.consumer) && !consumer.closed?
                # Delivered again below with a new delivery tag, which
                # takes @unack_lock, so it can't happen in here
                redeliver << {unack, consumer}
              else
                release_basic_get(unack)
                unack.queue.requeue(unack.sp)
              end
              true
            end
            # Still counts against the global prefetch until delivered again
            @recover_pending.add(redeliver.size, :relaxed)
          end
        end
        handed_over = 0
        begin
          redeliver.each do |(unack, consumer)|
            if consumer.closed?
              handed_over += 1
              unack.queue.requeue(unack.sp)
            else
              read = unack.queue.read(unack.sp) do |env|
                # deliver records it in @unacked again, or requeues it if the channel closed
                handed_over += 1
                consumer.deliver(env.message, env.segment_position, true, recover: true)
              end
              unless read # it can't be read, which paused the queue
                handed_over += 1
                consumer.reject(unack.sp, requeue: true)
                unack.queue.requeue(unack.sp)
              end
            end
          end
        ensure
          # Requeue what is no longer in @unacked if a delivery raised
          (handed_over...redeliver.size).each do |i|
            unack, consumer = redeliver[i]
            consumer.reject(unack.sp, requeue: true)
            unack.queue.requeue(unack.sp)
          end
          notify_has_capacity { @recover_pending.sub(redeliver.size, :relaxed) }
        end
        send AMQP::Frame::Basic::RecoverOk.new(frame.channel)
      end

      private def release_basic_get(unack : Unack) : Nil
        return unless unack.consumer.nil?
        @basic_get_unacked_count.sub(1u32, :relaxed)
        unack.queue.basic_get_unacked_reject! { |u| u.channel == self && u.delivery_tag == unack.tag }
      end

      private def delivery_tag_is_in_tx?(delivery_tag) : Bool
        if @tx
          @tx_acks.any? do |tx_ack|
            (tx_ack.delivery_tag > delivery_tag && tx_ack.multiple) || tx_ack.delivery_tag == delivery_tag
          end
        else
          false
        end
      end

      def close : Bool
        to_close = @consumers_lock.synchronize do
          return false unless @running
          @running = false
          if drc = @direct_reply_consumer
            @client.vhost.direct_reply_consumer_delete(drc)
            @direct_reply_consumer = nil
          end
          @consumers.values.tap { @consumers.clear }
        end
        @confirm_ack_mailbox.try &.close
        # Every consumer must be closed even if a removal raises, e.g. deleting
        # an auto-delete queue once replication is fenced: no longer in
        # @consumers, a consumer left open keeps its queue from closing
        error = nil
        to_close.each_with_index(1) do |consumer, i|
          consumer.close
          begin
            consumer.queue.rm_consumer(consumer)
          rescue ex
            error ||= ex
          end
          Fiber.yield if (i % 128) == 0
        end
        @unack_lock.synchronize do
          @unacked.each do |unack|
            @log.debug { "Requeing unacked msg #{unack.sp}" }
            unack.queue.requeue(unack.sp)
            if unack.consumer.nil?
              unack.queue.basic_get_unacked_reject! { |u| u.channel == self && u.delivery_tag == unack.tag }
            end
          end
          @unacked.clear
        end
        @has_capacity.close
        @next_msg_body_file.try &.close
        @log.debug { "Closed" }
        raise error if error
        true
      end

      # Closes the channel from the server side, e.g. from the management API.
      # The client is told why with a Channel::Close frame. Consumers, unacked
      # messages and buffers are released right away, so a client that never
      # replies with Channel::CloseOk can't keep any of them alive.
      def close(reason : String) : Nil
        code = ChannelReplyCode::PRECONDITION_FAILED
        send AMQP::Frame::Channel::Close.new(@id, code.value, ReplyText.build(code, reason), 0_u16, 0_u16)
        @client.close_channel(self)
      end

      # Raises UnrecordedError if the channel is closed, so that no unacked
      # message is recorded after #close has requeued them. An Unack recorded
      # under the lock while the channel is still running is always requeued
      # by close.
      protected def next_delivery_tag(queue : Queue, sp, no_ack, consumer) : UInt64
        tag = @delivery_tag.add(1, :relaxed)
        unless no_ack
          @unack_lock.synchronize do
            raise UnrecordedError.new("Channel is closed") unless @running
            @unacked.push Unack.new(tag, queue, sp, consumer, RoughTime.instant)
          end
          add = consumer ? 0u32 : 1u32
          basic_get_unacked_count = @basic_get_unacked_count.add(add, :relaxed) + add
          @has_capacity.set(false) if 0 < @global_prefetch_count <= (@unacked.size - basic_get_unacked_count)
        end
        tag
      end

      # Iterate over all unacked messages and see if any has been unacked longer than the queue's consumer timeout
      def check_consumer_timeout
        @unack_lock.synchronize do
          queues = Set(Queue).new # only check first delivered message per queue
          @unacked.each do |unack|
            if queues.add? unack.queue
              if timeout = unack.queue.consumer_timeout
                unacked_ms = RoughTime.instant - unack.delivered_at
                if unacked_ms > timeout.milliseconds
                  code = ChannelReplyCode::PRECONDITION_FAILED
                  send AMQP::Frame::Channel::Close.new(@id, code.value, ReplyText.build(code, "consumer timeout"), 60_u16, 20_u16)
                  break
                end
              end
            end
          end
        end
      end

      def has_capacity? : Bool
        return true if @global_prefetch_count.zero?
        consumer_unacked = @unacked.size + @recover_pending.get(:relaxed) - @basic_get_unacked_count.get(:relaxed)
        consumer_unacked < @global_prefetch_count
      end

      # Notify has capcity if no capcity before the block but after
      private def notify_has_capacity(&)
        @unack_lock.synchronize do
          had_capacity = has_capacity?
          begin
            yield
          ensure
            capacity = has_capacity?
            @has_capacity.set(capacity) unless capacity == had_capacity
          end
        end
      end

      def cancel_consumer(frame)
        @log.debug { "Cancelling consumer '#{frame.consumer_tag}'" }
        consumer = @consumers_lock.synchronize do
          if @direct_reply_consumer == frame.consumer_tag
            @client.vhost.direct_reply_consumer_delete(frame.consumer_tag)
            @direct_reply_consumer = nil
          end
          @consumers.delete(frame.consumer_tag)
        end
        if consumer
          consumer.close
          consumer.queue.rm_consumer(consumer)
        end
        unless frame.no_wait
          send AMQP::Frame::Basic::CancelOk.new(frame.channel, frame.consumer_tag)
        end
      end

      private def next_msg_body_file
        @next_msg_body_file ||=
          begin
            File.tempfile("channel.", nil, dir: @client.vhost.data_dir).tap do |f|
              f.sync = true
              f.read_buffering = false
              f.delete
            end
          end
      end

      def tx_select(frame)
        if @confirm
          @client.send_precondition_failed(frame, "Channel already in confirm mode")
          return
        end
        @tx = true
        send AMQP::Frame::Tx::SelectOk.new(frame.channel)
      end

      def tx_commit(frame)
        return @client.send_precondition_failed(frame, "Not in transaction mode") unless @tx
        process_tx_acks
        process_tx_publishes
        @client.vhost.sync
        send AMQP::Frame::Tx::CommitOk.new(frame.channel)
      end

      private def process_tx_publishes
        next_msg_body_file.rewind
        @tx_publishes.each do |tx_msg|
          tx_msg.message.timestamp = RoughTime.unix_ms
          result = @client.vhost.publish(tx_msg.message, tx_msg.immediate, @visited, @found_queues)
          basic_return(tx_msg.message, tx_msg.mandatory, tx_msg.immediate) unless result.routed? || result.rejected?
          # skip to next msg body in the next_msg_body_file
          tx_msg.message.body_io.seek(tx_msg.message.bodysize, IO::Seek::Current)
        end
        @tx_publishes.clear
      ensure
        next_msg_body_file.rewind
      end

      private def process_tx_acks
        notify_has_capacity do
          @tx_acks.each do |tx_ack|
            if idx = @unacked.bsearch_index { |u, _| u.tag >= tx_ack.delivery_tag }
              raise "BUG: Delivery tag not found" unless @unacked[idx].tag == tx_ack.delivery_tag
              @log.debug { "Unacked bsearch found tag:#{tx_ack.delivery_tag} at index:#{idx}" }
              if tx_ack.multiple
                (idx + 1).times do
                  unack = @unacked.shift
                  @basic_get_unacked_count.sub(1u32, :relaxed) if unack.consumer.nil?
                  if tx_ack.negative
                    @rejects << {unack, tx_ack.requeue}
                  else
                    do_ack(unack)
                  end
                end
              else
                unack = @unacked.delete_at(idx)
                @basic_get_unacked_count.sub(1u32, :relaxed) if unack.consumer.nil?
                if tx_ack.negative
                  @rejects << {unack, tx_ack.requeue}
                else
                  do_ack(unack)
                end
              end
            end
          end
          @tx_acks.clear
        end
      rescue ex
        restore_unacked(0)
        @rejects.clear
        raise ex
      else
        reject_all
      end

      def tx_rollback(frame)
        return @client.send_precondition_failed(frame, "Not in transaction mode") unless @tx
        @tx_publishes.clear
        @tx_acks.clear
        next_msg_body_file.rewind
        send AMQP::Frame::Tx::RollbackOk.new(frame.channel)
      end

      def flush
        @client.flush
      end

      class ClosedError < Error; end

      # The channel closed before it recorded a delivery as unacked, so the
      # message never reached the client and close won't requeue it
      class UnrecordedError < ClosedError; end
    end
  end
end
