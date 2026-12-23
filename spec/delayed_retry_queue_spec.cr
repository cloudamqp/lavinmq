require "./spec_helper"
require "log/spec"

class LavinMQ::AMQP::Queue
  def spec_retry_delay_for(delivery_count : Int32) : Int64
    retry_delay_for(delivery_count)
  end

  def spec_first_message : LavinMQ::BytesMessage
    @msg_store_lock.synchronize do
      env = @msg_store.first? || raise "queue is empty"
      env.message
    end
  end

  def spec_set_first_delivery_count(count : Int32) : Nil
    @msg_store_lock.synchronize do
      env = @msg_store.first? || raise "queue is empty"
      @deliveries[env.segment_position] = count
    end
  end
end

# Parks dead-lettering inside #publish_internal until released. In the AMQP
# namespace because AMQP::Exchange#bind refuses destinations outside it.
class LavinMQ::AMQP::BlockingDeadLetterQueue < LavinMQ::AMQP::Queue
  getter entered = ::Channel(Nil).new(1)
  getter release = ::Channel(Nil).new

  protected def publish_internal(msg : LavinMQ::Message, dlx_tasks : Argument::DeadLettering::Tasks? = nil) : PublishResult
    @entered.send(nil)
    @release.receive
    super
  end
end

{% if flag?(:linux) %}
  class AdviceOnIndexStore < LavinMQ::AMQP::DelayedQueue::DelayedMessageStore
    class_getter advice_on_index = Array({String, Array(String)}).new

    private def with_advice(mfile : MFile, advice : MFile::Advice, &)
      super(mfile, advice) do
        @@advice_on_index << {mfile.path, vm_flags(mfile.path)}
        yield
      end
    end
  end
{% end %}

class LavinMQ::AMQP::DelayedQueue::DelayedMessageStore
  class_property? fail_next_push = false
  class_property? fail_next_purge = false

  def purge_all(&on_requeued : LavinMQ::SegmentPosition ->)
    if self.class.fail_next_purge?
      self.class.fail_next_purge = false
      raise LavinMQ::MessageStore::Error.new(@wfile)
    end
    previous_def(&on_requeued)
  end

  def push(msg) : SegmentPosition
    if self.class.fail_next_push?
      self.class.fail_next_push = false
      raise IO::Error.new("No space left on device")
    end
    previous_def
  end
end

class LavinMQ::MessageStore
  class_property? fail_next_delete = false

  def delete(sp) : Nil
    if LavinMQ::MessageStore.fail_next_delete?
      LavinMQ::MessageStore.fail_next_delete = false
      raise Error.new(@wfile)
    end
    previous_def
  end
end

class LavinMQ::AMQP::DelayedRetryQueue
  class_property? fail_next_expire = false

  def expire_messages
    if LavinMQ::AMQP::DelayedRetryQueue.fail_next_expire?
      LavinMQ::AMQP::DelayedRetryQueue.fail_next_expire = false
      raise LavinMQ::MessageStore::Error.new(@msg_store.@wfile)
    end
    super
  end
end

class LavinMQ::AMQP::RejectFailingQueue < LavinMQ::AMQP::Queue
  def reject(sp : SegmentPosition, requeue : Bool)
    raise IO::Error.new("Injected reject failure")
  end
end

describe "Retry Queue" do
  describe "Scaffold" do
    it "should create internal retry queue when x-delayed-retry-min is set" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = AMQP::Client::Arguments.new({
            "x-delivery-limit"    => 3,
            "x-delayed-retry-min" => 1000,
          })
          ch.queue("retry-test", args: args)
          retry_q = s.vhosts["/"].queue?("amq.retry-retry-test").should_not be_nil
          retry_q.internal?.should be_true
        end
      end
    end

    it "should not create retry queue when x-delayed-retry-min is not set" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = AMQP::Client::Arguments.new({"x-delivery-limit" => 3})
          ch.queue("no-retry-test", args: args)
          s.vhosts["/"].queue?("amq.retry-no-retry-test").should be_nil
        end
      end
    end

    it "should reject an invalid x-delayed-retry-min" do
      with_amqp_server do |s|
        {-1, "bad"}.each do |value|
          with_channel(s) do |ch|
            expect_raises(AMQP::Client::Channel::ClosedException) do
              args = AMQP::Client::Arguments.new({
                "x-delivery-limit"    => 3,
                "x-delayed-retry-min" => value,
              })
              ch.queue("bad-retry", args: args)
            end
          end
        end
      end
    end

    it "should keep retrying without x-delivery-limit" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = AMQP::Client::Arguments.new({"x-delayed-retry-min" => 1})
          q = ch.queue("retry-no-limit", args: args)
          ch.default_exchange.publish_confirm("no limit", q.name)

          25.times do
            msg = wait_for(timeout: 5.seconds) { q.get(no_ack: false) }
            msg.reject(requeue: true)
          end

          msg = wait_for(timeout: 5.seconds) { q.get(no_ack: false) }
          msg.properties.headers.try(&.["x-delivery-count"]?).should eq 25
        end
      end
    end

    it "should give a constant delay without looping over a large delivery count" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = AMQP::Client::Arguments.new({
            "x-delayed-retry-min"        => 200,
            "x-delayed-retry-multiplier" => 1,
          })
          ch.queue("retry-constant-large-count", args: args)
          q = s.vhosts["/"].queue("retry-constant-large-count").as(LavinMQ::AMQP::Queue)
          elapsed = Time.measure do
            q.spec_retry_delay_for(Int32::MAX).should eq 200
          end
          elapsed.should be < 1.second # looping over the count takes seconds
        end
      end
    end

    it "should not overflow the delivery count without x-delivery-limit" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = AMQP::Client::Arguments.new({"x-delayed-retry-min" => 1})
          q = ch.queue("retry-count-overflow", args: args)
          ch.default_exchange.publish_confirm("many retries", q.name)
          queue = s.vhosts["/"].queue("retry-count-overflow").as(LavinMQ::AMQP::Queue)
          queue.spec_set_first_delivery_count(Int32::MAX)

          msg = q.get(no_ack: false).should_not be_nil
          msg.properties.headers.try(&.["x-delivery-count"]?).should eq Int32::MAX
        end
      end
    end

    it "should ignore a client-supplied x-delivery-count when retry is not enabled" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = AMQP::Client::Arguments.new({"x-delivery-limit" => 2})
          q = ch.queue("no-retry-forged-count", args: args)
          headers = AMQP::Client::Arguments.new({"x-delivery-count" => 1000})
          q.publish_confirm "forged", props: AMQP::Client::Properties.new(headers: headers)

          msg = wait_for { q.get(no_ack: false) }
          msg.reject(requeue: true)

          msg2 = wait_for { q.get(no_ack: true) }
          msg2.body_io.to_s.should eq "forged"
        end
      end
    end

    it "should count time spent in the retry queue against x-message-ttl" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          dlq = ch.queue("retry-ttl-dlq")
          args = AMQP::Client::Arguments.new({
            "x-delivery-limit"          => 10,
            "x-delayed-retry-min"       => 500,
            "x-message-ttl"             => 300,
            "x-dead-letter-exchange"    => "",
            "x-dead-letter-routing-key" => "retry-ttl-dlq",
          })
          q = ch.queue("retry-ttl", args: args)
          q.publish_confirm "expire me"

          msg = wait_for { q.get(no_ack: false) }
          msg.reject(requeue: true)

          dlq_msg = wait_for(timeout: 5.seconds) { dlq.get(no_ack: true) }
          dlq_msg.body_io.to_s.should eq "expire me"
        end
      end
    end

    it "should dead-letter a delayed message when its TTL runs out before the backoff ends" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          dlq = ch.queue("retry-ttl-early-dlq")
          args = AMQP::Client::Arguments.new({
            "x-delivery-limit"          => 10,
            "x-delayed-retry-min"       => 10_000,
            "x-message-ttl"             => 300,
            "x-dead-letter-exchange"    => "",
            "x-dead-letter-routing-key" => "retry-ttl-early-dlq",
          })
          q = ch.queue("retry-ttl-early", args: args)
          q.publish_confirm "expire me"

          msg = wait_for { q.get(no_ack: false) }
          msg.reject(requeue: true)

          start = Time.instant
          dlq_msg = wait_for(timeout: 5.seconds) { dlq.get(no_ack: true) }
          (Time.instant - start).should be < 2.seconds
          dlq_msg.body_io.to_s.should eq "expire me"
          headers = dlq_msg.properties.headers.should_not be_nil
          headers["x-first-death-reason"].should eq "expired"
          headers["x-first-death-queue"].should eq "retry-ttl-early"
          headers.has_key?("x-delay").should be_false
          s.vhosts["/"].queue("amq.retry-retry-ttl-early").message_count.should eq 0
        end
      end
    end

    it "should accept rejects while a delayed message is being dead-lettered" do
      with_amqp_server do |s|
        vhost = s.vhosts["/"]
        vhost.declare_exchange("retry-dlx", "direct", false, false)
        blocking = LavinMQ::AMQP::BlockingDeadLetterQueue.create(vhost, "retry-dlx-blocking")
        vhost.exchange("retry-dlx").bind(blocking, "blocked", nil)
        with_channel(s) do |ch|
          args = AMQP::Client::Arguments.new({
            "x-delivery-limit"          => 10,
            "x-delayed-retry-min"       => 10_000,
            "x-dead-letter-exchange"    => "retry-dlx",
            "x-dead-letter-routing-key" => "blocked",
          })
          q = ch.queue("retry-dlx-concurrent", args: args)
          q.publish_confirm "expire me", props: AMQP::Client::Properties.new(expiration: "300")
          q.publish_confirm "reject me"
          retry_q = vhost.queue("amq.retry-retry-dlx-concurrent")

          wait_for { q.get(no_ack: false) }.reject(requeue: true)
          msg = wait_for { q.get(no_ack: false) }
          select
          when blocking.entered.receive
          when timeout(5.seconds)
            fail "message was never dead-lettered"
          end

          begin
            msg.reject(requeue: true)
            wait_for { retry_q.message_count == 1 }
          ensure
            select
            when blocking.release.send(nil)
            when timeout(1.second)
            end
          end
          wait_for { blocking.message_count == 1 }
        end
      end
    end

    it "should dead-letter an expired delayed message instead of delaying it again when the primary queue is full" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          dlq = ch.queue("retry-overflow-expired-dlq")
          args = AMQP::Client::Arguments.new({
            "x-delivery-limit"          => 10,
            "x-delayed-retry-min"       => 100,
            "x-max-length"              => 1,
            "x-overflow"                => "reject-publish",
            "x-dead-letter-exchange"    => "",
            "x-dead-letter-routing-key" => "retry-overflow-expired-dlq",
          })
          q = ch.queue("retry-overflow-expired", args: args)
          q.publish_confirm "retry me", props: AMQP::Client::Properties.new(expiration: "400")

          msg = wait_for { q.get(no_ack: false) }
          q.publish_confirm "block"
          msg.reject(requeue: true)

          dlq_msg = wait_for(timeout: 5.seconds) { dlq.get(no_ack: true) }
          dlq_msg.body_io.to_s.should eq "retry me"
          headers = dlq_msg.properties.headers.should_not be_nil
          headers["x-first-death-reason"].should eq "expired"
          s.vhosts["/"].queue("amq.retry-retry-overflow-expired").message_count.should eq 0
          wait_for { q.get(no_ack: true) }.body_io.to_s.should eq "block"
        end
      end
    end

    it "should delay a retried message again when the primary queue is full" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = AMQP::Client::Arguments.new({
            "x-delivery-limit"    => 3,
            "x-delayed-retry-min" => 100,
            "x-max-length"        => 1,
            "x-overflow"          => "reject-publish",
          })
          q = ch.queue("retry-overflow-redelay", args: args)
          q.publish_confirm "retry me"

          msg = wait_for { q.get(no_ack: false) }
          q.publish_confirm "block"
          msg.reject(requeue: true)

          # Delayed by the reject, then again when its release found the primary queue full
          retry_q = s.vhosts["/"].queue("amq.retry-retry-overflow-redelay")
          wait_for { retry_q.publish_count >= 2 }
          should_eventually(eq 1) { retry_q.message_count }

          wait_for { q.get(no_ack: true) }.body_io.to_s.should eq "block"
          msg2 = wait_for(timeout: 5.seconds) { q.get(no_ack: true) }
          msg2.body_io.to_s.should eq "retry me"
        end
      end
    end

    it "should close the retry queue with the primary queue" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = AMQP::Client::Arguments.new({
            "x-delivery-limit"    => 3,
            "x-delayed-retry-min" => 60_000,
          })
          q = ch.queue("retry-closed-primary", args: args)
          q.publish_confirm "survive"

          msg = wait_for { q.get(no_ack: false) }
          msg.reject(requeue: true)
          wait_for { s.vhosts["/"].queue("amq.retry-retry-closed-primary").message_count == 1 }
          s.vhosts["/"].queue("retry-closed-primary").close

          retry_q = s.vhosts["/"].queue("amq.retry-retry-closed-primary")
          retry_q.closed?.should be_true
          retry_q.message_count.should eq 1
        end
      end
    end

    it "should requeue instantly if the retry queue store fails" do
      with_amqp_server do |s|
        vhost = s.vhosts["/"]
        with_channel(s) do |ch|
          args = AMQP::Client::Arguments.new({
            "x-delivery-limit"    => 3,
            "x-delayed-retry-min" => 60_000,
          })
          q = ch.queue("retry-store-error", args: args)
          retry_q = vhost.queue("amq.retry-retry-store-error")
          LavinMQ::AMQP::DelayedQueue::DelayedMessageStore.fail_next_push = true

          q.publish_confirm "x"
          msg = wait_for { q.get(no_ack: false) }
          msg.reject(requeue: true)

          msg2 = wait_for { q.get(no_ack: false) }
          msg2.body_io.to_s.should eq "x"
          retry_q.closed?.should be_false
          vhost.queue("retry-store-error").closed?.should be_false
          vhost.queue("amq.retry-retry-store-error").should be retry_q

          # The retry queue keeps working once it can store messages
          msg2.reject(requeue: true)
          wait_for { retry_q.message_count == 1 }
        end
      ensure
        LavinMQ::AMQP::DelayedQueue::DelayedMessageStore.fail_next_push = false
      end
    end

    it "doesn't requeue a message that is in the retry queue when deleting it from its queue fails" do
      with_amqp_server do |s|
        vhost = s.vhosts["/"]
        with_channel(s) do |ch|
          q = ch.queue("retry-delete-error", args: AMQP::Client::Arguments.new({"x-delayed-retry-min" => 60_000}))
          retry_q = vhost.queue("amq.retry-retry-delete-error")
          primary = vhost.queue("retry-delete-error")
          q.publish_confirm "x"
          msg = wait_for { q.get(no_ack: false) }
          LavinMQ::MessageStore.fail_next_delete = true
          msg.reject(requeue: true)
          wait_for { retry_q.message_count == 1 }
          wait_for { primary.state.paused? }
          primary.message_count.should eq 0 # not delivered from both queues
          primary.unacked_count.should eq 0
          ch.closed?.should be_false
        end
      ensure
        LavinMQ::MessageStore.fail_next_delete = false
      end
    end

    it "doesn't requeue a message that was rejected without requeue when deleting it fails" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("reject-delete-error")
          queue = s.vhosts["/"].queue("reject-delete-error")
          q.publish_confirm "x"
          msg = wait_for { q.get(no_ack: false) }
          LavinMQ::MessageStore.fail_next_delete = true
          msg.reject(requeue: false)
          wait_for { queue.state.paused? }
          queue.message_count.should eq 0
          queue.unacked_count.should eq 0
          ch.closed?.should be_false
        end
      ensure
        LavinMQ::MessageStore.fail_next_delete = false
      end
    end

    it "pauses the queue when an ack can't be written, until it's resumed" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("ack-delete-error")
          queue = s.vhosts["/"].queue("ack-delete-error")
          2.times { |i| q.publish_confirm "m#{i}" }
          msg = wait_for { q.get(no_ack: false) }
          LavinMQ::MessageStore.fail_next_delete = true
          msg.ack
          wait_for { queue.state.paused? }
          queue.unacked_count.should eq 0
          queue.message_count.should eq 1
          ch.closed?.should be_false
          q.get(no_ack: true).should be_nil
          queue.resume!
          queue.state.running?.should be_true
          q.get(no_ack: true).try(&.body_io.to_s).should eq "m1"
        end
      ensure
        LavinMQ::MessageStore.fail_next_delete = false
      end
    end

    it "keeps the retry queue paused by an operator when its queue is resumed" do
      with_amqp_server do |s|
        vhost = s.vhosts["/"]
        with_channel(s) do |ch|
          ch.queue("retry-manual-pause", durable: true, args: AMQP::Client::Arguments.new({"x-delayed-retry-min" => 60_000}))
        end
        retry_q = vhost.queue("amq.retry-retry-manual-pause")
        primary = vhost.queue("retry-manual-pause")
        retry_q.pause!
        primary.pause!
        primary.resume!
        primary.state.running?.should be_true
        retry_q.state.paused?.should be_true
        File.exists?(File.join(retry_q.@data_dir, "paused")).should be_true
        retry_q.resume!
        retry_q.state.running?.should be_true
      end
    end

    it "should keep the retry queue open if its purge fails" do
      with_amqp_server do |s|
        vhost = s.vhosts["/"]
        with_channel(s) do |ch|
          q = ch.queue("retry-purge-error", args: AMQP::Client::Arguments.new({"x-delayed-retry-min" => 60_000}))
          retry_q = vhost.queue("amq.retry-retry-purge-error")
          q.publish_confirm "a"
          wait_for { q.get(no_ack: false) }.reject(requeue: true)
          wait_for { retry_q.message_count == 1 }
          LavinMQ::AMQP::DelayedQueue::DelayedMessageStore.fail_next_purge = true
          expect_raises(LavinMQ::MessageStore::Error) { retry_q.purge }
          retry_q.closed?.should be_false
          retry_q.purge.should eq 1
        end
      ensure
        LavinMQ::AMQP::DelayedQueue::DelayedMessageStore.fail_next_purge = false
      end
    end

    it "should pause on a store error in the release loop, and release again once it is resumed" do
      with_amqp_server do |s|
        vhost = s.vhosts["/"]
        with_channel(s) do |ch|
          q = ch.queue("retry-expire-error", args: AMQP::Client::Arguments.new({"x-delayed-retry-min" => 200}))
          retry_q = vhost.queue("amq.retry-retry-expire-error")
          LavinMQ::AMQP::DelayedRetryQueue.fail_next_expire = true
          q.publish_confirm "a"
          wait_for { q.get(no_ack: false) }.reject(requeue: true)
          wait_for { retry_q.state.paused? }
          sleep 300.milliseconds
          retry_q.closed?.should be_false
          retry_q.message_count.should eq 1 # not released while paused

          # Rejects are still delayed into it
          q.publish_confirm "b"
          wait_for { q.get(no_ack: false) }.reject(requeue: true)
          wait_for { retry_q.message_count == 2 }
          sleep 300.milliseconds
          retry_q.message_count.should eq 2

          primary = vhost.queue("retry-expire-error")
          primary.state.running?.should be_true
          retry_q.resume!
          wait_for { primary.message_count == 2 }
          retry_q.state.running?.should be_true
        end
      ensure
        LavinMQ::AMQP::DelayedRetryQueue.fail_next_expire = false
      end
    end

    # A segment of 4 schema bytes and one record whose property flags are
    # invalid, so it can't be decoded
    corrupt_segment = -> do
      io = IO::Memory.new
      io.write_bytes LavinMQ::Schema::VERSION
      io.write_bytes 1_i64 # timestamp
      io.write_byte 0_u8   # exchange name
      io.write_byte 0_u8   # routing key
      io.write_bytes 1_u16 # property flags, an invalid bit
      io.write_bytes 0_u64 # body size
      io.to_slice
    end

    {% if flag?(:linux) %}
      it "reads a segment with readahead when it builds its index and leaves it unmapped" do
        with_datadir do |dir|
          store = LavinMQ::AMQP::DelayedQueue::DelayedMessageStore.new(dir, nil)
          headers = AMQ::Protocol::Table.new({"x-delay" => 1000})
          props = AMQ::Protocol::Properties.new(headers: headers)
          body = "x" * (LavinMQ::Config.instance.segment_size // 4)
          5.times { store.push(LavinMQ::Message.new("ex", "rk", body, props)) }
          path = store.@segments.first_value.path
          store.close
          AdviceOnIndexStore.advice_on_index.clear
          store = AdviceOnIndexStore.new(dir, nil)
          store.size.should eq 5
          store.mapped?.should be_false
          advice = AdviceOnIndexStore.advice_on_index.select { |p, _| p == path }.map(&.last)
          advice.size.should eq 1
          advice.first.should contain "sr"
          store.@segments.each_value(&.unmapped?.should(be_true))
          store.close
        end
      end
    {% end %}

    it "keeps a delayed message whose segment can't be mapped" do
      with_datadir do |dir|
        store = LavinMQ::AMQP::DelayedQueue::DelayedMessageStore.new(dir, nil)
        headers = AMQ::Protocol::Table.new({"x-delay" => 1})
        props = AMQ::Protocol::Properties.new(headers: headers)
        store.push(LavinMQ::Message.new("ex", "rk", "delayed", props))
        store.unmap_unused(force: true)
        with_failing_mmap do
          2.times { expect_raises(LavinMQ::MessageStore::Error) { store.shift_delayed? } }
        end
        store.failed?.should be_false
        env = store.shift_delayed?.should_not be_nil
        String.new(env.message.body).should eq "delayed"
        store.shift_delayed?.should be_nil
        store.close
      end
    end

    it "requeues instantly when mapping the retry queue segment fails during delay" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = AMQP::Client::Arguments.new({
            "x-delivery-limit"    => 3,
            "x-delayed-retry-min" => 60_000,
          })
          q = ch.queue("retry-mmap-error", args: args)
          retry_q = s.vhosts["/"].queue("amq.retry-retry-mmap-error")
          retry_q.@msg_store.unmap_unused(force: true)
          q.publish_confirm "x"
          msg = wait_for { q.get(no_ack: false) }
          with_failing_mmap do
            msg.reject(requeue: true)
            redelivered = wait_for { q.get(no_ack: false) }
            redelivered.body_io.to_s.should eq "x"
          end
          retry_q.message_count.should eq 0
        end
      end
    end

    it "loads as failed with a record that can't be decoded, and isn't read or written" do
      with_datadir do |dir|
        File.write(File.join(dir, "msgs.0000000001"), corrupt_segment.call)
        2.times do
          store = LavinMQ::AMQP::DelayedQueue::DelayedMessageStore.new(dir, nil)
          store.closed.should be_false
          store.failed?.should be_true
          2.times do
            expect_raises(LavinMQ::MessageStore::Error) { store.first_delayed? }
            expect_raises(LavinMQ::MessageStore::Error) { store.shift_delayed? }
          end
          expect_raises(LavinMQ::MessageStore::UnreadableError) do
            store.push(LavinMQ::Message.new("ex", "rk", "body"))
          end
          store.close
        end
      end
    end

    it "loads as failed with stored headers of a field type it doesn't know" do
      with_datadir do |dir|
        store = LavinMQ::AMQP::DelayedQueue::DelayedMessageStore.new(dir, nil)
        headers = AMQ::Protocol::Table.new({"x-delay" => 1000, "k" => "v"})
        store.push(LavinMQ::Message.new("ex", "rk", "body", AMQ::Protocol::Properties.new(headers: headers)))
        path = store.@segments.first_value.path
        store.close
        bytes = File.read(path).to_slice
        type_pos = bytes.to_a.each_cons(3).index!(&.==([1u8, 'k'.ord.to_u8, 'S'.ord.to_u8])) + 2
        write_at(path, type_pos, '!'.ord.to_u8)

        # The index is built from the headers, and doesn't raise on them
        store = LavinMQ::AMQP::DelayedQueue::DelayedMessageStore.new(dir, nil)
        store.closed.should be_false
        store.failed?.should be_true
        store.close
      end
    end

    it "loads as failed with a record that can't be decoded in a segment with a meta file" do
      with_datadir do |dir|
        # With a meta file the load trusts its count and doesn't read the records
        File.write(File.join(dir, "msgs.0000000001"), corrupt_segment.call)
        File.open(File.join(dir, "meta.0000000001"), "w", &.write_bytes(1_u32))
        File.write(File.join(dir, "msgs.0000000002"), "\x04\x00\x00\x00")
        store = LavinMQ::AMQP::DelayedQueue::DelayedMessageStore.new(dir, nil)
        store.closed.should be_false
        store.failed?.should be_true
        expect_raises(LavinMQ::MessageStore::Error) { store.shift_delayed? }
        store.close
      end
    end

    it "starts with a retry queue whose segment is corrupt, and fails that queue until its queue is deleted" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("corrupt-retry", args: AMQP::Client::Arguments.new({"x-delayed-retry-min" => 60_000}))
          q.publish_confirm "x"
          msg = wait_for { q.get(no_ack: false) }
          msg.reject(requeue: true)
          wait_for { s.vhosts["/"].queue("amq.retry-corrupt-retry").message_count == 1 }
        end
        retry_dir = s.vhosts["/"].queue("amq.retry-corrupt-retry").@data_dir
        write_at(File.join(retry_dir, "msgs.0000000001"), 0, 9_u32) # an unsupported schema version
        restart_server(s)
        retry_q = s.vhosts["/"].queue("amq.retry-corrupt-retry")
        retry_q.closed?.should be_false
        wait_for { retry_q.state.failed? }
        primary = s.vhosts["/"].queue("corrupt-retry")
        primary.state.running?.should be_true
        with_channel(s) do |ch|
          q = ch.queue("corrupt-retry", args: AMQP::Client::Arguments.new({"x-delayed-retry-min" => 60_000}))
          q.publish_confirm "y"
          # The retry queue takes nothing, so a rejected message is requeued instantly
          wait_for { q.get(no_ack: false) }.reject(requeue: true)
          wait_for { primary.message_count == 1 }
          retry_q.message_count.should eq 0 # its messages weren't counted at load
          # A purge of its queue doesn't purge it, the queue's messages are purged
          primary.purge.should eq 1
          retry_q.state.failed?.should be_true

          # Deleting its queue deletes it, and a new one is created with the queue
          ch.queue_delete("corrupt-retry")
          s.vhosts["/"].queue?("amq.retry-corrupt-retry").should be_nil
          Dir.exists?(retry_dir).should be_false
          ch.queue("corrupt-retry", args: AMQP::Client::Arguments.new({"x-delayed-retry-min" => 60_000}))
          s.vhosts["/"].queue("amq.retry-corrupt-retry").state.running?.should be_true
        end
      end
    end

    it "releases nothing to a failed queue, instead of delaying its messages again every backoff" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("retry-to-failed", durable: true, args: AMQP::Client::Arguments.new({"x-delayed-retry-min" => 50}))
          queue = s.vhosts["/"].queue("retry-to-failed")
          retry_q = s.vhosts["/"].queue("amq.retry-retry-to-failed")
          q.publish_confirm "delayed"
          q.publish_confirm "corrupt"
          wait_for { q.get(no_ack: false) }.reject(requeue: true)
          wait_for { retry_q.message_count == 1 }
          segment = queue.@msg_store.@segments.first_value
          # The property flags of the second message, with a bit that isn't defined
          write_at(segment.path, segment.pos.to_i64 + sizeof(Int64) + 1 + 1 + "retry-to-failed".bytesize, 0x0003u16)
          q.get(no_ack: true).should be_nil
          queue.state.failed?.should be_true

          published = retry_q.@publish_count.get
          sleep 300.milliseconds # several backoffs
          retry_q.@publish_count.get.should eq published
          retry_q.message_count.should eq 1

          # Deleting the queue deletes the retry queue, and ends its release loop
          ch.queue_delete("retry-to-failed")
          s.vhosts["/"].queue?("amq.retry-retry-to-failed").should be_nil
          wait_for { !retry_q.message_expire_fiber_active? }
        end
      end
    end

    it "refuses a purge of a queue with data it can't read, and leaves its retry queue alone" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("retry-unreadable", durable: true, args: AMQP::Client::Arguments.new({"x-delayed-retry-min" => 60_000}))
          queue = s.vhosts["/"].queue("retry-unreadable")
          retry_q = s.vhosts["/"].queue("amq.retry-retry-unreadable")
          2.times do |i|
            q.publish_confirm "delayed#{i}"
            wait_for { q.get(no_ack: false) }.reject(requeue: true)
          end
          wait_for { retry_q.message_count == 2 }
          3.times { |i| q.publish_confirm "ready#{i}" }
          segment = queue.@msg_store.@segments.first_value
          # The property flags of the next message, with a bit that isn't defined
          write_at(segment.path, segment.pos.to_i64 + sizeof(Int64) + 1 + 1 + "retry-unreadable".bytesize, 0x0003u16)
          q.get(no_ack: true).should be_nil
          queue.state.failed?.should be_true

          expect_raises(LavinMQ::Error::PreconditionFailed, /can't be read/) { queue.purge }
          expect_raises(LavinMQ::Error::PreconditionFailed, /can't be read/) { queue.purge(1) }
          queue.state.failed?.should be_true
          retry_q.message_count.should eq 2
        end
      end
    end

    it "should purge delayed messages with the queue" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = AMQP::Client::Arguments.new({
            "x-delivery-limit"    => 3,
            "x-delayed-retry-min" => 60_000,
          })
          q = ch.queue("retry-purge", args: args)
          q.publish_confirm "delayed"
          msg = wait_for { q.get(no_ack: false) }
          msg.reject(requeue: true)
          wait_for { s.vhosts["/"].queue("amq.retry-retry-purge").message_count == 1 }

          Log.capture("lmq.*", :warn) do |logs|
            purged = ch.queue_purge("retry-purge")
            purged[:message_count].should eq 1
            logs.empty
          end
          s.vhosts["/"].queue("amq.retry-retry-purge").message_count.should eq 0
        end
      end
    end

    it "should refuse a multiplier above Int32 max" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = AMQP::Client::Arguments.new({
            "x-delayed-retry-min"        => 1000,
            "x-delayed-retry-multiplier" => 3_000_000_000_i64,
          })
          expect_raises(AMQP::Client::Channel::ClosedException, /PRECONDITION_FAILED/) do
            ch.queue("retry-multiplier-overflow", args: args)
          end
        end
      end
    end

    it "should reject a queue name that leaves no room for the retry queue prefix" do
      with_amqp_server do |s|
        name = "q" * 246
        with_channel(s) do |ch|
          expect_raises(AMQP::Client::Channel::ClosedException, /too long/) do
            ch.queue(name, args: AMQP::Client::Arguments.new({"x-delayed-retry-min" => 1000}))
          end
        end
        s.vhosts["/"].queue?(name).should be_nil
        Dir.exists?(File.join(s.vhosts["/"].data_dir, Digest::SHA1.hexdigest(name))).should be_false
      end
    end

    it "should reject combining retry with message deduplication" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          expect_raises(AMQP::Client::Channel::ClosedException, /x-message-deduplication/) do
            args = AMQP::Client::Arguments.new({
              "x-delivery-limit"        => 3,
              "x-delayed-retry-min"     => 1000,
              "x-message-deduplication" => true,
            })
            ch.queue("retry-dedup", args: args)
          end
        end
      end
    end

    it "should clamp the retry delay instead of overflowing" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = AMQP::Client::Arguments.new({
            "x-delivery-limit"           => 100,
            "x-delayed-retry-min"        => 1,
            "x-delayed-retry-multiplier" => 4,
            "x-delayed-retry-max"        => 1,
          })
          q = ch.queue("retry-overflow", args: args)
          q.publish_confirm "overflow test"

          70.times do
            msg = wait_for(timeout: 5.seconds) { q.get(no_ack: false) }
            msg.reject(requeue: true)
          end

          ch.closed?.should be_false
          wait_for(timeout: 5.seconds) { q.get(no_ack: false) }.should_not be_nil
        end
      end
    end

    it "should give a retry-enabled dead letter queue its own retry budget" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          dlq_args = AMQP::Client::Arguments.new({
            "x-delivery-limit"    => 3,
            "x-delayed-retry-min" => 60_000,
          })
          dlq = ch.queue("retry-chain-dlq", args: dlq_args)
          args = AMQP::Client::Arguments.new({
            "x-delivery-limit"          => 1,
            "x-delayed-retry-min"       => 1,
            "x-dead-letter-exchange"    => "",
            "x-dead-letter-routing-key" => "retry-chain-dlq",
          })
          q = ch.queue("retry-chain", args: args)
          q.publish_confirm "chain"

          2.times do
            msg = wait_for(timeout: 5.seconds) { q.get(no_ack: false) }
            msg.reject(requeue: true)
          end

          msg = wait_for(timeout: 5.seconds) { dlq.get(no_ack: false) }
          msg.properties.headers.try(&.["x-delivery-count"]?).should be_nil
          msg.reject(requeue: true)

          wait_for { s.vhosts["/"].queue("amq.retry-retry-chain-dlq").message_count == 1 }
        end
      end
    end

    it "should respect an explicit x-delivery-limit of 0" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = AMQP::Client::Arguments.new({
            "x-delivery-limit"    => 0,
            "x-delayed-retry-min" => 1,
          })
          q = ch.queue("retry-limit-zero", args: args)
          ch.default_exchange.publish_confirm("limit zero", q.name)

          msg = wait_for { q.get(no_ack: false) }
          msg.reject(requeue: true)

          sleep 50.milliseconds
          s.vhosts["/"].queue("retry-limit-zero").message_count.should eq 0
        end
      end
    end
  end

  describe "Lifecycle and locking" do
    it "deletes a queue under the definitions lock while a nack multiple rejects into a closed retry queue" do
      with_amqp_server do |s|
        vhost = s.vhosts["/"]
        with_channel(s) do |ch|
          ch.prefetch(5)
          q = ch.queue("prim", args: AMQP::Client::Arguments.new({"x-delayed-retry-min" => 60_000}))
          20.times { q.publish_confirm "x" }
          vhost.queue("amq.retry-prim").close
          tags = Channel(UInt64).new(100)
          q.subscribe(no_ack: false) { |m| tags.send m.delivery_tag }
          5.times { tags.receive }
          deleted = Channel(Nil).new
          spawn do
            vhost.synchronize_definitions do
              ch.basic_nack(5u64, requeue: true, multiple: true)
              sleep 100.milliseconds
              vhost.delete_queue("prim")
            end
            deleted.close
          end
          select
          when deleted.receive?
          when timeout(5.seconds)
            fail "the queue delete deadlocked with the nack"
          end
          vhost.queue?("amq.retry-prim").should be_nil
        end
      end
    end

    it "deletes a queue under the definitions lock while a nack multiple rejects into a failing non-durable retry queue" do
      with_amqp_server do |s|
        vhost = s.vhosts["/"]
        with_channel(s) do |ch|
          ch.prefetch(5)
          q = ch.queue("prim", durable: false, args: AMQP::Client::Arguments.new({"x-delayed-retry-min" => 60_000}))
          20.times { q.publish_confirm "x" }
          tags = Channel(UInt64).new(100)
          q.subscribe(no_ack: false) { |m| tags.send m.delivery_tag }
          5.times { tags.receive }
          other = ch.queue("other", durable: false)
          other.subscribe(no_ack: false) { |_| }
          LavinMQ::AMQP::DelayedQueue::DelayedMessageStore.fail_next_push = true
          deleted = Channel(Nil).new
          spawn do
            vhost.synchronize_definitions do
              ch.basic_nack(5u64, requeue: true, multiple: true)
              sleep 100.milliseconds
              with_channel(s) { |ch2| ch2.basic_publish_confirm("y", "", "other") }
              sleep 100.milliseconds
              vhost.delete_queue("other")
            end
            deleted.close
          end
          select
          when deleted.receive?
          when timeout(5.seconds)
            fail "the queue delete deadlocked with the nack"
          end
          retry_q = vhost.queue("amq.retry-prim")
          retry_q.closed?.should be_false
          wait_for { retry_q.message_count == 4 } # the first was requeued instantly
        end
      ensure
        LavinMQ::AMQP::DelayedQueue::DelayedMessageStore.fail_next_push = false
      end
    end

    it "requeues the rest of a nack multiple when a reject raises" do
      with_amqp_server do |s|
        vhost = s.vhosts["/"]
        vhost.register_queue(LavinMQ::AMQP::RejectFailingQueue.create(vhost, "a"))
        with_channel(s) do |ch|
          b = ch.queue("b")
          ch.basic_publish_confirm "a", "", "a"
          2.times { b.publish_confirm "b" }
          wait_for { b.get(no_ack: false) }
          wait_for { ch.basic_get("a", no_ack: false) }
          last = wait_for { b.get(no_ack: false) }
          ch.basic_nack(last.delivery_tag, requeue: true, multiple: true)
          wait_for { ch.closed? }
        end
        wait_for { vhost.queue("b").message_count == 2 }
      end
    end
  end

  describe "Basic retry" do
    it "should not retry on reject with requeue=false" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          dlq = ch.queue("retry-no-requeue-dlq")
          args = AMQP::Client::Arguments.new({
            "x-delivery-limit"          => 3,
            "x-delayed-retry-min"       => 1,
            "x-dead-letter-exchange"    => "",
            "x-dead-letter-routing-key" => "retry-no-requeue-dlq",
          })
          q = ch.queue("retry-no-requeue", args: args)
          ch.default_exchange.publish_confirm("reject test", q.name)

          msg = wait_for { q.get(no_ack: false) }
          msg.reject(requeue: false)

          dlq_msg = wait_for { dlq.get(no_ack: true) }
          dlq_msg.body_io.to_s.should eq "reject test"
        end
      end
    end

    it "should preserve message body and properties through retry" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = AMQP::Client::Arguments.new({
            "x-delivery-limit"    => 3,
            "x-delayed-retry-min" => 1,
          })
          q = ch.queue("retry-props", args: args)
          props = AMQP::Client::Properties.new(
            content_type: "application/json",
            correlation_id: "abc-123",
            headers: AMQ::Protocol::Table.new({"x-custom" => "value"})
          )
          ch.default_exchange.publish_confirm("body", q.name, props: props)

          msg = wait_for { q.get(no_ack: false) }
          msg.reject(requeue: true)

          msg2 = wait_for { q.get(no_ack: true) }
          msg2.body_io.to_s.should eq "body"
          msg2.properties.content_type.should eq "application/json"
          msg2.properties.correlation_id.should eq "abc-123"
          headers = msg2.properties.headers.should_not be_nil
          headers["x-custom"].should eq "value"
        end
      end
    end

    it "should flag a retried message as redelivered" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = AMQP::Client::Arguments.new({
            "x-delivery-limit"    => 3,
            "x-delayed-retry-min" => 1,
          })
          q = ch.queue("retry-redelivered", args: args)
          q.publish_confirm "retry me"

          msg = wait_for { q.get(no_ack: false) }
          msg.redelivered.should be_false
          msg.reject(requeue: true)

          msg2 = wait_for { q.get(no_ack: false) }
          msg2.redelivered.should be_true
          msg2.reject(requeue: true)

          msg3 = wait_for { q.get(no_ack: true) }
          msg3.redelivered.should be_true
        end
      end
    end

    it "should also trigger retry on nack(requeue=true)" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = AMQP::Client::Arguments.new({
            "x-delivery-limit"    => 3,
            "x-delayed-retry-min" => 200,
          })
          q = ch.queue("retry-nack-trigger", args: args)
          ch.default_exchange.publish_confirm("nack body", q.name)

          msg = wait_for { q.get(no_ack: false) }
          msg.nack(requeue: true)
          start = Time.instant
          msg2 = wait_for(timeout: 5.seconds) { q.get(no_ack: true) }
          delay = Time.instant - start
          msg2.body_io.to_s.should eq "nack body"
          # Measured by the client, so only bounded loosely above
          delay.should be >= 180.milliseconds
          delay.should be < 1.2.seconds
        end
      end
    end

    it "should not delay broker-initiated requeue on channel close" do
      with_amqp_server do |s|
        args = AMQP::Client::Arguments.new({
          "x-delivery-limit"    => 3,
          "x-delayed-retry-min" => 60000,
        })
        with_channel(s) do |ch|
          q = ch.queue("retry-close-bypass", args: args)
          ch.default_exchange.publish_confirm("close body", q.name)
          msg = wait_for { q.get(no_ack: false) }
          msg.body_io.to_s.should eq "close body"
        end
        # channel/connection closed without ack — unacked msg should requeue instantly, not into retry queue
        with_channel(s) do |ch|
          q = ch.queue("retry-close-bypass", args: args)
          start = Time.instant
          msg = wait_for { q.get(no_ack: true) }
          delay = Time.instant - start
          msg.body_io.to_s.should eq "close body"
          delay.should be < 10.seconds # far below the 60s retry delay
          s.vhosts["/"].queue("amq.retry-retry-close-bypass").message_count.should eq 0
        end
      end
    end
  end

  describe "Exponential backoff" do
    {
      "linear without a multiplier"   => {nil, nil, [10_000, 20_000, 30_000]},
      "constant with multiplier 1"    => {1, nil, [10_000, 10_000, 10_000]},
      "exponential with multiplier 2" => {2, nil, [10_000, 20_000, 40_000]},
      "capped at x-delayed-retry-max" => {2, 25_000, [10_000, 20_000, 25_000, 25_000]},
    }.each do |backoff, (multiplier, max, delays)|
      it "should delay a rejected message by its delivery count, #{backoff}" do
        with_amqp_server do |s|
          with_channel(s) do |ch|
            args = AMQP::Client::Arguments.new({"x-delayed-retry-min" => 10_000})
            args["x-delayed-retry-multiplier"] = multiplier if multiplier
            args["x-delayed-retry-max"] = max if max
            # A message's age is added to its x-delay, so it must not age
            RoughTime.paused do
              delays.each_with_index(1) do |delay, delivery_count|
                q = ch.queue("retry-delay-#{delivery_count}", args: args)
                q.publish_confirm "msg"
                queue = s.vhosts["/"].queue(q.name).as(LavinMQ::AMQP::Queue)
                queue.spec_set_first_delivery_count(delivery_count - 1)
                msg = q.get(no_ack: false).should_not be_nil
                msg.reject(requeue: true)

                retry_queue = s.vhosts["/"].queue("amq.retry-#{q.name}").as(LavinMQ::AMQP::Queue)
                should_eventually(eq(1)) { retry_queue.message_count }
                headers = retry_queue.spec_first_message.properties.headers.should_not be_nil
                headers["x-delivery-count"].should eq delivery_count
                headers["x-delay"].should eq delay
                q.delete
              end
            end
          end
        end
      end
    end

    it "should default to linear backoff when multiplier is omitted" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = AMQP::Client::Arguments.new({
            "x-delivery-limit"    => 5,
            "x-delayed-retry-min" => 200,
          })
          q = ch.queue("retry-linear", args: args)
          ch.default_exchange.publish_confirm("msg", q.name)

          delays = [] of Time::Span
          3.times do
            start = Time.instant
            msg = wait_for(timeout: 5.seconds) { q.get(no_ack: false) }
            delays << Time.instant - start
            msg.reject(requeue: true)
          end

          # Linear: delay = min × delivery_count
          # Measured by the client, so only bounded loosely above
          delays[1].should be >= 180.milliseconds
          delays[1].should be < 1.2.seconds
          delays[2].should be >= 380.milliseconds
          delays[2].should be < 1.4.seconds
        end
      end
    end

    it "should give constant delay when multiplier = 1" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = AMQP::Client::Arguments.new({
            "x-delivery-limit"           => 5,
            "x-delayed-retry-min"        => 200,
            "x-delayed-retry-multiplier" => 1,
          })
          q = ch.queue("retry-constant", args: args)
          ch.default_exchange.publish_confirm("msg", q.name)

          delays = [] of Time::Span
          3.times do
            start = Time.instant
            msg = wait_for(timeout: 5.seconds) { q.get(no_ack: false) }
            delays << Time.instant - start
            msg.reject(requeue: true)
          end

          # All retries should wait ~200ms (constant), not grow
          # Measured by the client, so only bounded loosely above
          delays[1].should be >= 180.milliseconds
          delays[1].should be < 1.2.seconds
          delays[2].should be >= 180.milliseconds
          delays[2].should be < 1.2.seconds
        end
      end
    end

    it "should apply exponential delay when multiplier > 1" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = AMQP::Client::Arguments.new({
            "x-delivery-limit"           => 5,
            "x-delayed-retry-min"        => 200,
            "x-delayed-retry-multiplier" => 2,
          })
          q = ch.queue("retry-backoff", args: args)
          ch.default_exchange.publish_confirm("msg", q.name)

          delays = [] of Time::Span
          3.times do
            start = Time.instant
            msg = wait_for(timeout: 10.seconds) { q.get(no_ack: false) }
            delays << Time.instant - start
            msg.reject(requeue: true)
          end

          # Measured by the client, so only bounded loosely above
          delays[1].should be >= 180.milliseconds
          delays[1].should be < 1.2.seconds
          delays[2].should be >= 380.milliseconds
          delays[2].should be < 1.4.seconds
        end
      end
    end

    it "should cap delay at x-delayed-retry-max" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = AMQP::Client::Arguments.new({
            "x-delivery-limit"           => 5,
            "x-delayed-retry-min"        => 100,
            "x-delayed-retry-multiplier" => 2,
            "x-delayed-retry-max"        => 250,
          })
          q = ch.queue("retry-cap", args: args)
          ch.default_exchange.publish_confirm("msg", q.name)

          msg = wait_for { q.get(no_ack: false) }
          msg.reject(requeue: true)
          start = Time.instant
          msg = wait_for(timeout: 5.seconds) { q.get(no_ack: false) }
          delay1 = Time.instant - start
          # Measured by the client, so only bounded loosely above
          delay1.should be >= 80.milliseconds
          delay1.should be < 1.1.seconds

          msg.reject(requeue: true)
          start = Time.instant
          msg = wait_for(timeout: 5.seconds) { q.get(no_ack: false) }
          delay2 = Time.instant - start
          delay2.should be >= 180.milliseconds
          delay2.should be < 1.2.seconds

          msg.reject(requeue: true)
          start = Time.instant
          msg = wait_for(timeout: 5.seconds) { q.get(no_ack: false) }
          delay3 = Time.instant - start
          delay3.should be >= 230.milliseconds
          delay3.should be < 1.25.seconds

          msg.ack
        end
      end
    end
  end

  describe "Delivery limit exhausted" do
    it "should dead-letter after delivery limit" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          dlq = ch.queue("retry-dlq")
          args = AMQP::Client::Arguments.new({
            "x-delivery-limit"          => 2,
            "x-delayed-retry-min"       => 1,
            "x-dead-letter-exchange"    => "",
            "x-dead-letter-routing-key" => "retry-dlq",
          })
          q = ch.queue("retry-exhaust-dlx", args: args)
          ch.default_exchange.publish_confirm("dlx test", q.name)

          3.times do
            msg = wait_for { q.get(no_ack: false) }
            msg.reject(requeue: true)
          end

          dlq_msg = wait_for { dlq.get(no_ack: true) }
          dlq_msg.body_io.to_s.should eq "dlx test"
          headers = dlq_msg.properties.headers.should_not be_nil
          headers["x-death"].should_not be_nil
        end
      end
    end

    it "should discard after delivery limit when no DLX" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = AMQP::Client::Arguments.new({
            "x-delivery-limit"    => 2,
            "x-delayed-retry-min" => 1,
          })
          q = ch.queue("retry-exhaust-discard", args: args)
          ch.default_exchange.publish_confirm("discard test", q.name)

          3.times do
            msg = wait_for { q.get(no_ack: false) }
            msg.reject(requeue: true)
          end

          sleep 50.milliseconds
          q.get(no_ack: true).should be_nil
          s.vhosts["/"].queue("retry-exhaust-discard").message_count.should eq 0
        end
      end
    end

    it "should keep retrying at capped delay until x-delivery-limit ends it" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          dlq = ch.queue("retry-cap-dlq")
          args = AMQP::Client::Arguments.new({
            "x-delivery-limit"           => 4,
            "x-delayed-retry-min"        => 1,
            "x-delayed-retry-multiplier" => 2,
            "x-delayed-retry-max"        => 3,
            "x-dead-letter-exchange"     => "",
            "x-dead-letter-routing-key"  => "retry-cap-dlq",
          })
          q = ch.queue("retry-cap-pure", args: args)
          ch.default_exchange.publish_confirm("cap test", q.name)

          # Cap is a pure clamp; retries keep going at the capped delay until
          # x-delivery-limit terminates. With limit=4 the message is dead-lettered
          # on the 5th delivery attempt.
          5.times do
            msg = wait_for(timeout: 5.seconds) { q.get(no_ack: false) }
            msg.reject(requeue: true)
          end

          dlq_msg = wait_for { dlq.get(no_ack: true) }
          dlq_msg.body_io.to_s.should eq "cap test"
        end
      end
    end
  end

  describe "Cleanup" do
    it "should not error when primary queue is deleted while messages are in retry queue" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = AMQP::Client::Arguments.new({
            "x-delivery-limit"    => 3,
            "x-delayed-retry-min" => 60000,
          })
          q = ch.queue("retry-delete-pending", args: args)
          ch.default_exchange.publish_confirm("pending msg", q.name)

          msg = wait_for { q.get(no_ack: false) }
          msg.reject(requeue: true)

          sleep 10.milliseconds
          s.vhosts["/"].queue("amq.retry-retry-delete-pending").message_count.should eq 1

          q.delete
          s.vhosts["/"].queue?("amq.retry-retry-delete-pending").should be_nil
          s.vhosts["/"].queue?("retry-delete-pending").should be_nil
        end
      end
    end

    it "should release the primary queue's segment after routing a message to the retry queue" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = AMQP::Client::Arguments.new({
            "x-delivery-limit"    => 3,
            "x-delayed-retry-min" => 60_000,
          })
          q = ch.queue("retry-lease", args: args)
          q.publish_confirm "delayed"
          vhost = s.vhosts["/"]
          segment = vhost.queue(q.name).@msg_store.@segments.first_value

          msg = wait_for { q.get(no_ack: false) }
          msg.reject(requeue: true)
          wait_for { vhost.queue("amq.retry-retry-lease").message_count == 1 }

          vhost.delete_queue(q.name)
          segment.closed?.should be_true
        end
      end
    end
  end

  describe "Durability" do
    it "should not persist the retry queue in the definitions file" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = AMQP::Client::Arguments.new({
            "x-delivery-limit"    => 3,
            "x-delayed-retry-min" => 1000,
          })
          ch.queue("retry-defs", durable: true, args: args)
          ch.queue("retry-defs-tmp", durable: true).delete
        end

        restart_server(s)

        defs = File.read(File.join(s.vhosts["/"].data_dir, "definitions.amqp"))
        defs.includes?("amq.retry-retry-defs").should be_false
        s.vhosts["/"].queue("amq.retry-retry-defs").should be_a(LavinMQ::AMQP::DelayedRetryQueue)
      end
    end

    it "should survive broker restart" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = AMQP::Client::Arguments.new({
            "x-delivery-limit"    => 3,
            "x-delayed-retry-min" => 100,
          })
          q = ch.queue("retry-durable", durable: true, args: args)
          ch.default_exchange.publish_confirm("persist", q.name)
          msg = wait_for { q.get(no_ack: false) }
          msg.reject(requeue: true)
          sleep 10.milliseconds
          s.vhosts["/"].queue("amq.retry-retry-durable").message_count.should eq 1
        end

        restart_server(s)

        s.vhosts["/"].queue?("amq.retry-retry-durable").should_not be_nil
        with_channel(s) do |ch|
          q = ch.queue("retry-durable", durable: true, args: AMQP::Client::Arguments.new({
            "x-delivery-limit"    => 3,
            "x-delayed-retry-min" => 100,
          }))
          msg = wait_for { q.get(no_ack: true) }
          msg.body_io.to_s.should eq "persist"
        end
      end
    end
  end

  describe "Policy" do
    it "should tune retries with the lower of argument and policy values" do
      with_amqp_server do |s|
        vhost = s.vhosts["/"]
        with_channel(s) do |ch|
          ch.queue("retry-policy-tune", args: AMQP::Client::Arguments.new({
            "x-delayed-retry-min" => 500,
            "x-delayed-retry-max" => 10_000,
          }))
          queue = vhost.queue("retry-policy-tune")
          vhost.add_policy("retry", "^retry-policy-tune$", "queues", {
            "delayed-retry-min"        => JSON::Any.new(100_i64),
            "delayed-retry-max"        => JSON::Any.new(60_000_i64),
            "delayed-retry-multiplier" => JSON::Any.new(2_i64),
          }, 0_i8)
          wait_for { queue.policy }
          queue.settings.delayed_retry_min.should eq 100
          queue.settings.delayed_retry_max.should eq 10_000
          queue.settings.delayed_retry_multiplier.should eq 2
          queue.effective_policy_args.should contain "delayed-retry-min"
          queue.effective_policy_args.should_not contain "delayed-retry-max"
          queue.effective_policy_args.should contain "delayed-retry-multiplier"

          vhost.delete_policy("retry")
          wait_for { queue.policy.nil? }
          queue.settings.delayed_retry_min.should eq 500
          queue.settings.delayed_retry_max.should eq 10_000
          queue.settings.delayed_retry_multiplier.should be_nil
        end
      end
    end

    it "should apply a changed delay to the next retry" do
      with_amqp_server do |s|
        vhost = s.vhosts["/"]
        with_channel(s) do |ch|
          q = ch.queue("retry-policy-next", args: AMQP::Client::Arguments.new({"x-delayed-retry-min" => 600_000}))
          queue = vhost.queue("retry-policy-next")
          vhost.add_policy("retry", "^retry-policy-next$", "queues",
            {"delayed-retry-min" => JSON::Any.new(100_i64)}, 0_i8)
          wait_for { queue.policy }
          q.publish_confirm "retry me"
          wait_for { q.get(no_ack: false) }.reject(requeue: true)
          msg = wait_for(timeout: 5.seconds) { q.get(no_ack: true) }
          msg.body_io.to_s.should eq "retry me"
          msg.properties.headers.try(&.["x-delivery-count"]?).should eq 1
        end
      end
    end

    it "should not enable retries on a queue declared without them" do
      with_amqp_server do |s|
        vhost = s.vhosts["/"]
        with_channel(s) do |ch|
          q = ch.queue("retry-policy-plain")
          queue = vhost.queue("retry-policy-plain")
          vhost.add_policy("retry", "^retry-policy-plain$", "queues", {
            "delayed-retry-min" => JSON::Any.new(100_i64),
            "delayed-retry-max" => JSON::Any.new(1_000_i64),
            "delivery-limit"    => JSON::Any.new(3_i64),
          }, 0_i8)
          wait_for { queue.policy }
          queue.settings.delayed_retry_min.should be_nil
          queue.settings.delayed_retry_max.should be_nil
          queue.settings.delivery_limit.should eq 3
          queue.effective_policy_args.should eq ["delivery-limit"]
          vhost.queue?("amq.retry-retry-policy-plain").should be_nil

          q.publish_confirm "no retry"
          wait_for { q.get(no_ack: false) }.reject(requeue: true)
          wait_for { queue.message_count == 1 } # requeued instantly
          vhost.queue?("amq.retry-retry-policy-plain").should be_nil
        end
      end
    end
  end
end
