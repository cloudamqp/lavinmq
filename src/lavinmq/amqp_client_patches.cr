require "amqp-client"

class AMQP::Client::Channel
  @confirm_waiters = Array(::Channel(Bool)).new
  @pending_consumers = Hash(String, Deque(::Channel(DeliverMessage))).new
  @pending_consumers_lock = Mutex.new

  # amqp-client registers a consumer only once its ConsumeOk has arrived,
  # and the read loop yields after handing ConsumeOk over so that the
  # registration happens before the next frame is read. With several threads
  # the registering fiber can run on another thread while the read loop goes
  # on, and a delivery that arrives first finds no consumer and is dropped,
  # left unacked on the server. Queue the deliveries channel before sending
  # basic.consume and move it into @consumers when ConsumeOk arrives, so it
  # is registered before any delivery and after any stale CancelOk for the
  # same consumer tag.
  def incoming(frame)
    if frame.is_a?(Frame::Basic::ConsumeOk)
      deliveries = @pending_consumers_lock.synchronize do
        if queue = @pending_consumers[frame.consumer_tag]?
          d = queue.shift?
          @pending_consumers.delete(frame.consumer_tag) if queue.empty?
          d
        end
      end
      @consumers[frame.consumer_tag] = deliveries if deliveries
    end
    previous_def
  end

  def basic_consume(queue, tag = "", no_ack = true, exclusive = false,
                    block = false, args arguments = Arguments.new, work_pool = 1,
                    &blk : DeliverMessage -> Nil)
    tag = "amq.ctag-#{Random::Secure.urlsafe_base64(24)}" if tag.empty?
    raise ArgumentError.new("Max allowed work_pool is 1024") if work_pool > 1024
    raise ArgumentError.new("At least one worker required") if work_pool < 1

    deliveries = ::Channel(DeliverMessage).new(@prefetch_count.to_i32)
    @pending_consumers_lock.synchronize do
      (@pending_consumers[tag] ||= Deque(::Channel(DeliverMessage)).new).push(deliveries)
    end
    begin
      write Frame::Basic::Consume.new(@id, 0_u16, queue, tag, false, no_ack, exclusive, false, arguments)
      expect Frame::Basic::ConsumeOk
    rescue ex
      @pending_consumers_lock.synchronize do
        if pending = @pending_consumers[tag]?
          pending.delete(deliveries)
          @pending_consumers.delete(tag) if pending.empty?
        end
      end
      raise ex
    end
    done = ::Channel(Exception?).new
    work_pool.times do |i|
      spawn consume(tag, deliveries, done, i, !block, blk),
        name: "AMQPconsumer##{tag} ##{i}"
    end
    if block
      work_pool.times do
        if ex = done.receive
          done.close
          raise ex
        end
      end
      raise_if_closed
    else
      done.close
    end
    tag
  end

  # amqp-client numbered a publish for its confirm only after writing it and
  # releasing the connection lock. With several threads the read loop can
  # handle the broker's ack or nack for it before then, find nothing to
  # confirm, and drop it, so the publish callback never runs. Concurrent
  # publishers on the channel could also number their publishes out of wire
  # order. Number the publish under the connection lock, before writing it.
  #
  # Two overloads, as redefining a method with a `Proc(Bool, Nil)?` parameter
  # doesn't replace it. Passing `blk:` by name still calls the original.
  def basic_publish(body : IO | Bytes, bytesize : Int, exchange : String, routing_key = "",
                    mandatory = false, immediate = false, props properties = Properties.new,
                    blk : Nil = nil) : UInt64
    publish_numbered(body, bytesize, exchange, routing_key, mandatory, immediate, properties, nil)
  end

  def basic_publish(body : IO | Bytes, bytesize : Int, exchange : String, routing_key,
                    mandatory, immediate, properties, blk : Proc(Bool, Nil)) : UInt64
    publish_numbered(body, bytesize, exchange, routing_key, mandatory, immediate, properties, blk)
  end

  private def publish_numbered(body, bytesize, exchange, routing_key, mandatory, immediate, properties, blk) : UInt64
    raise_if_closed

    msgid = 0_u64
    @connection.with_lock(flush: !@tx) do |c|
      if blk && !@confirm_mode
        c.unsafe_write Frame::Confirm::Select.new(@id, true)
        @confirm_mode = true
      end
      if @confirm_mode
        @confirm_lock.synchronize do
          msgid = @confirm_id &+= 1_u64
          @unconfirmed_publishes.push({msgid, blk})
        end
      end
      begin
        c.unsafe_write Frame::Basic::Publish.new(@id, 0_u16, exchange, routing_key, mandatory, immediate)
        c.unsafe_write Frame::Header.new(@id, 60_u16, 0_u16, bytesize.to_u64, properties)
        pos = 0_u32
        body_max = @connection.frame_max - 8
        until pos == bytesize
          length = Math.min(body_max, bytesize.to_u32 - pos)
          case body
          when Bytes
            c.unsafe_write Frame::BytesBody.new(@id, length, body[pos.to_i32, length.to_i32])
          when IO
            c.unsafe_write Frame::Body.new(@id, length, body)
          end
          pos += length
        end
      rescue ex
        if msgid > 0
          @confirm_lock.synchronize do
            if @unconfirmed_publishes.last?.try(&.[0]) == msgid
              @unconfirmed_publishes.pop
            elsif idx = @unconfirmed_publishes.bsearch_index { |(confirm_id, _)| confirm_id >= msgid }
              @unconfirmed_publishes.delete_at(idx) if @unconfirmed_publishes[idx][0] == msgid
            end
          end
        end
        raise ex
      end
    end
    msgid
  end

  # amqp-client's version enqueued the publishing fiber from the confirm
  # callback and then slept. Now that a confirm can be handled as soon as the
  # publish is written, the callback can run on another thread before that
  # fiber sleeps, and enqueue a fiber that's still running. Wait on a channel.
  def basic_publish_confirm(msg, exchange, routing_key = "", mandatory = false, immediate = false, props properties = Properties.new) : Bool
    confirmed = ::Channel(Bool).new(1)
    basic_publish(msg, exchange, routing_key, mandatory, immediate, properties) do |ok|
      confirmed.send ok
    end
    ok = confirmed.receive
    raise_if_closed
    ok
  end

  def basic_publish_confirm(io : IO, bytesize : Int, exchange : String, routing_key = "", mandatory = false, immediate = false, props properties = Properties.new) : Bool
    confirmed = ::Channel(Bool).new(1)
    basic_publish(io, bytesize, exchange, routing_key, mandatory, immediate, properties) do |ok|
      confirmed.send ok
    end
    ok = confirmed.receive
    raise_if_closed
    ok
  end

  # Check emptiness and register the waiter under @confirm_lock so a confirm
  # handled on another thread cannot empty @unconfirmed_publishes between them
  # and leave the caller waiting forever.
  def wait_for_confirms : Bool
    ensure_confirm_mode

    waiter = @confirm_lock.synchronize do
      return true if @unconfirmed_publishes.empty?
      w = ::Channel(Bool).new(1)
      @confirm_waiters << w
      w
    end
    ok = waiter.receive?
    unless ok
      raise_if_closed
      raise Error.new("BUG: got nack without closing frame")
    end
    ok
  end

  # Run confirm callbacks and wake waiters after releasing the confirm lock,
  # which a publish now takes while holding the connection lock: a callback
  # that publishes or acks on the same connection must not hold it.
  def cleanup
    @closed = true
    @unconfirmed_empty.close
    callbacks = [] of Proc(Bool, Nil)
    waiters = [] of ::Channel(Bool)
    @confirm_lock.synchronize do
      @unconfirmed_publishes.reject! do |_, cb|
        cb.try { |c| callbacks << c }
        true
      end
      waiters.concat(@confirm_waiters)
      @confirm_waiters.clear
    end
    callbacks.each &.call(false)
    waiters.each &.close
    @reply_frames.close
    @basic_get.close
    @consumers.each_value &.close
    @consumers.clear
    @pending_consumers_lock.synchronize do
      @pending_consumers.each_value(&.each(&.close))
      @pending_consumers.clear
    end
  end

  private def process_confirm(acked : Bool, delivery_tag : UInt64, multiple : Bool)
    callbacks = [] of Proc(Bool, Nil)
    waiters = [] of ::Channel(Bool)
    @confirm_lock.synchronize do
      if @unconfirmed_publishes.first?.try(&.[0]) == delivery_tag
        _, blk = @unconfirmed_publishes.shift
        blk.try { |cb| callbacks << cb }
      elsif multiple
        @unconfirmed_publishes.reject! do |confirm_id, cb|
          break if confirm_id > delivery_tag
          cb.try { |c| callbacks << c }
          true
        end
      elsif idx = @unconfirmed_publishes.bsearch_index { |(confirm_id, _)| confirm_id >= delivery_tag }
        _, blk = @unconfirmed_publishes.delete_at(idx)
        blk.try { |cb| callbacks << cb }
      end
      if @unconfirmed_publishes.empty? && !@confirm_waiters.empty?
        waiters.concat(@confirm_waiters)
        @confirm_waiters.clear
      end
    end
    callbacks.each &.call(acked)
    waiters.each &.try_send?(acked)
  end
end

class AMQP::Client::Connection
  # amqp-client's version went through @channels without @channels_lock, while
  # the read loop could be clearing it on another thread, which segfaulted.
  def close(reason = "", no_wait = false)
    return if @closed
    Log.debug { "Closing connection" }
    write Frame::Connection::Close.new(200_u16, reason, 0_u16, 0_u16)
    return if no_wait
    while frame = @reply_frames.receive?
      if frame.as?(Frame::Connection::CloseOk)
        Log.debug { "Server confirmed close" }
        return
      end
    end
    Log.debug { "Server didn't confirm close" }
  rescue IO::Error
    Log.info { "Socket already closed, can't send close frame" }
  ensure
    @closed = true
    @reply_frames.close
    @io.close rescue nil
    channels = @channels_lock.synchronize do
      @channels.values.tap { @channels.clear }
    end
    channels.each &.cleanup
  end
end
