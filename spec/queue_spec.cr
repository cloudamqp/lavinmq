require "./spec_helper"
require "log/spec"
require "./../src/lavinmq/amqp/queue"
require "./../src/lavinmq/policy"

alias Policy = LavinMQ::Policy

# A queue whose post-push expire-fiber bookkeeping raises ClosedError, as if a
# delete closed the store right after the message was pushed.
class StoreClosedAfterPushQueue < LavinMQ::AMQP::Queue
  private def ensure_expire_fiber
    raise LavinMQ::MessageStore::ClosedError.new
  end
end

# Adds a consumer when the queue's TTL fires, just before expire_queue checks
# for consumers, like a consume racing the expiry on another thread
class ConsumerAtExpiryQueue < LavinMQ::AMQP::Queue
  property late_consumer : LavinMQ::AMQP::Consumer? = nil

  private def expire_queue : Bool
    if consumer = @late_consumer
      @late_consumer = nil
      add_consumer(consumer)
    end
    super
  end
end

def with_queue(&)
  with_amqp_server do |s|
    vhost = s.vhosts["/"]
    vhost.declare_queue("q", durable: true, auto_delete: false)
    q = vhost.queue("q")
    yield q
  ensure
    q.try &.delete
  end
end

# Runs the block on `n` fibers in the (parallel) context and waits for them
def in_parallel(ctx, n, &blk : Int32 -> Nil)
  wg = WaitGroup.new(n)
  n.times do |i|
    ctx.spawn do
      blk.call(i)
    ensure
      wg.done
    end
  end
  wg.wait
end

# Where the property flags are of a message at *pos*, published to the default
# exchange. Flags with bits that aren't defined can't be decoded.
private def unreadable_flags_pos(pos : Int, routing_key : String) : Int64
  pos.to_i64 + sizeof(Int64) + 1 + 1 + routing_key.bytesize
end

describe LavinMQ::AMQP::Queue do
  it "should not expire message before server is fully started" do
    # https://github.com/cloudamqp/lavinmq/issues/1697
    with_amqp_server do |s|
      with_channel(s) do |ch|
        # Must go via a queue with binding keys
        dlq = ch.queue("dlq")
        dlq.bind(ch.topic_exchange.name, dlq.name)
        q = ch.queue("ttl", args: AMQP::Client::Arguments.new(
          {"x-message-ttl" => 1000, "x-dead-letter-exchange" => "amq.topic", "x-dead-letter-routing-key" => dlq.name}
        ))
        # declare a queue after ttl that will cause yields in its message store during load
        other_queue = ch.queue("other")
        x = ch.default_exchange
        x.publish_confirm("foo", other_queue.name)
        x.publish_confirm("ttl", q.name)
      end
      s.stop
      RoughTime.paused do |t|
        # Move time so message will be expired on startup
        t.travel 2.seconds
        restart_server(s)
        with_channel(s) do |ch|
          ch.queue("dlq").get.should_not be_nil, failure_message: "Message not dead lettered?!"
        end
      end
    end
  end

  it "batches expire loop wakeups without waking before the deadline" do
    RoughTime.paused do
      now = RoughTime.unix_ms
      LavinMQ::AMQP::Queue.time_to_expiration_wakeup(now).should eq Time::Span.zero
      LavinMQ::AMQP::Queue.time_to_expiration_wakeup(now - 5).should eq Time::Span.zero
      g = LavinMQ::AMQP::Queue::EXPIRE_WAKEUP_GRANULARITY_MS
      base = (now // g + 1) * g # a granularity boundary in the future
      (1..g).each do |offset|
        expire_at = base + offset
        wait = LavinMQ::AMQP::Queue.time_to_expiration_wakeup(expire_at)
        (now + wait.total_milliseconds.to_i64).should eq base + g
      end
    end
  end

  it "should expire itself after last consumer disconnects" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        q = ch.queue("qexpires", args: AMQP::Client::Arguments.new({"x-expires" => 300}))
        queue = s.vhosts["/"].queue("qexpires")
        tag = q.subscribe { }
        sleep 310.milliseconds
        queue.closed?.should be_false
        ch.basic_cancel(tag)
        # basic_cancel doesn't wait for the server, and the queue expires
        # counting from when its last consumer is gone
        wait_for { queue.consumer_count.zero? }
        start = Time.instant
        should_eventually(be_true) { queue.closed? }
        elapsed = (Time.instant - start).total_milliseconds
        elapsed.should be >= 250
        elapsed.should be < 750
      end
    end
  end

  it "Should dead letter expired messages" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        q = ch.queue("ttl", args: AMQP::Client::Arguments.new(
          {"x-message-ttl" => 1, "x-dead-letter-exchange" => "", "x-dead-letter-routing-key" => "dlq"}
        ))
        dlq = ch.queue("dlq")
        x = ch.default_exchange
        x.publish_confirm("ttl", q.name)
        msg = wait_for { dlq.get }
        msg.body_io.to_s.should eq "ttl"
        q.get.should be_nil
      end
    end
  end

  it "Should expire message after consuming non-expiring message" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        # Create a queue with dead letter exchange so we can verify expiration happened
        q = ch.queue("exp_test", args: AMQP::Client::Arguments.new(
          {"x-dead-letter-exchange" => "", "x-dead-letter-routing-key" => "dlq"}
        ))
        dlq = ch.queue("dlq")
        q.publish_confirm("no expiration")
        q.publish_confirm("with expiration", props: AMQP::Client::Properties.new(expiration: "100"))

        msg1 = q.get(no_ack: true).should_not be_nil
        msg1.body_io.to_s.should eq "no expiration"

        # Queue should have 1 message that should expire
        msg = wait_for { dlq.get(no_ack: true) }.should_not be_nil
        msg.body_io.to_s.should eq "with expiration"

        # The Queue should be empty
        q.get(no_ack: true).should be_nil
      end
    end
  end

  it "Should expire short-TTL message after consuming long-TTL message", tags: "slow" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        # Create a queue with dead letter exchange so we can verify expiration happened
        q = ch.queue("exp_test2", args: AMQP::Client::Arguments.new(
          {"x-dead-letter-exchange" => "", "x-dead-letter-routing-key" => "dlq2"}
        ))
        dlq = ch.queue("dlq2")
        # Publish message with long TTL (60 seconds)
        q.publish_confirm("long ttl", props: AMQP::Client::Properties.new(expiration: "60000"))
        # Publish message with short TTL (100ms)
        q.publish_confirm("short ttl", props: AMQP::Client::Properties.new(expiration: "100"))

        # Consume the long-TTL message immediately
        msg1 = q.get(no_ack: true).should_not be_nil
        msg1.body_io.to_s.should eq "long ttl"

        # The short-TTL message should expire after ~100ms, not 60 seconds
        msg = wait_for { dlq.get(no_ack: true) }
        msg.should_not be_nil
        msg.body_io.to_s.should eq "short ttl"

        # The Queue should be empty
        q.get(no_ack: true).should be_nil
      end
    end
  end

  it "Should not dead letter messages to itself due to queue length" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        q1 = ch.queue("", args: AMQP::Client::Arguments.new(
          {"x-max-length" => 1, "x-dead-letter-exchange" => ""}
        ))
        q1.publish_confirm ""
        q1.publish_confirm ""
        q1.get.should_not be_nil
        q1.get.should be_nil
      end
    end
  end

  it "Should dead letter messages to itself only if rejected" do
    queue_name = Random::Secure.hex
    with_amqp_server do |s|
      with_channel(s) do |ch|
        q1 = ch.queue(queue_name, args: AMQP::Client::Arguments.new(
          {"x-dead-letter-exchange" => ""}
        ))
        ch.default_exchange.publish_confirm("", queue_name)
        msg = q1.get(no_ack: false).should_not be_nil
        msg.reject(requeue: false)
        q1.get(no_ack: false).should_not be_nil
      end
    end
  end

  describe "Paused" do
    x_name = "paused"
    q_name = "paused"
    it "should pause the queue by setting it in flow (get)" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          x = ch.exchange(x_name, "direct")
          q = ch.queue(q_name)
          q.bind(x.name, q.name)
          x.publish_confirm "test message", q.name
          q.get(no_ack: true).try(&.body_io.to_s).should eq("test message")

          iq = s.vhosts["/"].queue(q.name)
          iq.pause!

          x.publish_confirm "test message 2", q.name
          q.get(no_ack: true).should be_nil
        end
      end
    end

    it "should be able to declare queue as paused" do
      with_amqp_server do |s|
        s.vhosts.create("/")
        v = s.vhosts["/"]
        v.declare_queue("q", true, false)
        data_dir = s.vhosts["/"].queue("q").as(LavinMQ::AMQP::Queue).@msg_store.@msg_dir
        s.vhosts["/"].queue("q").pause!
        File.exists?(File.join(data_dir, "paused")).should be_true
        restart_server(s)
        s.vhosts["/"].queue("q").state.paused?.should be_true
        s.vhosts["/"].queue("q").resume!
        File.exists?(File.join(data_dir, "paused")).should be_false
      end
    end

    it "should handle '.paused' files and rename to 'paused'" do
      with_amqp_server do |s|
        s.vhosts.create("/")
        v = s.vhosts["/"]
        v.declare_queue("q", true, false)
        data_dir = s.vhosts["/"].queue("q").as(LavinMQ::AMQP::Queue).@msg_store.@msg_dir
        File.touch(File.join(data_dir, ".paused"))
        restart_server(s)
        File.exists?(File.join(data_dir, "paused")).should be_true
        s.vhosts["/"].queue("q").state.paused?.should be_true
      end
    end

    it "should pause the queue by setting it in flow (consume)", tags: "slow" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          x = ch.exchange(x_name, "direct")
          q = ch.queue(q_name)
          q.bind(x.name, q.name)

          x.publish_confirm "test message", q.name
          q.get(no_ack: true).try(&.body_io.to_s).should eq("test message")

          iq = s.vhosts["/"].queue(q.name)
          iq.pause!

          x.publish_confirm "test message 2", q.name
          channel = Channel(String).new

          # Subscribe on the queue
          # A running queue would deliver right away, so fail if a message arrives before unpausing
          # Make sure the queue continues
          q.subscribe(no_ack: false) do |msg|
            channel.send msg.body_io.to_s
            ch.basic_ack(msg.delivery_tag)
          end
          should_eventually(eq 1) { iq.consumers.size }
          select
          when msg = channel.receive
            fail "Consumer should not get a message '#{msg}'"
          when timeout 200.milliseconds
            iq.resume!
          end
          channel.receive.should eq "test message 2"
        end
      end
    end

    it "should be able to get messages from paused queue with force flag" do
      with_http_server do |http, s|
        with_channel(s) do |ch|
          x = ch.exchange(x_name, "direct")
          q = ch.queue(q_name)
          q.bind(x.name, q.name)
          x.publish_confirm "test message", q.name
          q.get(no_ack: true).try(&.body_io.to_s).should eq("test message")

          iq = s.vhosts["/"].queue(q.name)
          iq.pause!

          x.publish_confirm "test message 2", q.name
          x.publish_confirm "test message 3", q.name

          # cannot get from client, queue is paused
          q.get(no_ack: true).should be_nil

          body = %({ "count": 1, "ack_mode": "get", "encoding": "auto" })
          response = http.post("/api/queues/%2f/#{q_name}/get", body: body)
          response.status_code.should eq 200
          body = JSON.parse(response.body)
          body.size.should eq 1
          # can get from UI/API even though queue is paused
          body[0]["payload"].should eq "test message 2"

          # resume queue and consume next msg
          iq.resume!
          q.get(no_ack: true).try(&.body_io.to_s).should eq("test message 3")
        end
      end
    end
  end

  describe "Close" do
    q_name = "close"
    it "should cancel consumer" do
      with_amqp_server do |s|
        tag = "consumer-to-be-canceled"
        with_channel(s) do |ch|
          q = ch.queue(q_name)
          queue = s.vhosts["/"].queue(q_name).as(LavinMQ::AMQP::DurableQueue)
          q.publish_confirm "m1"

          # Should get canceled
          q.subscribe(tag: tag, no_ack: false, &.ack)
          queue.close
        end

        with_channel(s) do |ch|
          ch.has_subscriber?(tag).should be_false
        end

        # Queue is closed, delete to prevent spec failure because of closed queue
        s.vhosts["/"].queue(q_name).try &.delete
      end
    end
  end

  describe "Close and delete concurrency" do
    # Runs the block on *n* fibers of *ctx*, released at the same time
    race = ->(ctx : Fiber::ExecutionContext::Parallel, n : Int32, blk : Int32 -> Nil) do
      go = Atomic(Bool).new(false)
      wg = WaitGroup.new(n)
      n.times do |i|
        ctx.spawn do
          until go.get(:acquire)
          end
          blk.call(i)
        ensure
          wg.done
        end
      end
      sleep 1.millisecond
      go.set(true, :release)
      wg.wait
    end

    it "tears the queue down only once when closed and deleted concurrently", tags: "slow" do
      with_amqp_server do |s|
        vhost = s.vhosts["/"]
        ctx = Fiber::ExecutionContext::Parallel.new("close-delete-race", 4)
        closes = Atomic(Int32).new(0)
        deletes = Atomic(Int32).new(0)
        errors = Atomic(Int32).new(0)
        300.times do |i|
          name = "close-delete-race-#{i}"
          vhost.declare_queue(name, true, false)
          q = vhost.queue(name)
          closes.set(0)
          deletes.set(0)
          race.call(ctx, 4, ->(j : Int32) do
            begin
              if j.even?
                closes.add(1) if q.close
              else
                deletes.add(1) if q.delete
              end
            rescue
              errors.add(1)
            end
            nil
          end)
          closes.get.should be <= 1
          deletes.get.should eq 1
          errors.get.should eq 0
          vhost.queue?(name).should be_nil
          # A close that lost the race to delete must not overwrite Deleted
          q.state.deleted?.should be_true
        end
      end
    end

    it "doesn't add a consumer to a queue that is closed concurrently", tags: "slow" do
      with_amqp_server do |s|
        with_channel(s) do |_ch|
          conn = s.connections.first.as(LavinMQ::AMQP::Client)
          server_ch = conn.channels.first.as(LavinMQ::AMQP::Channel)
          vhost = s.vhosts["/"]
          ctx = Fiber::ExecutionContext::Parallel.new("add-consumer-close-race", 4)
          300.times do |i|
            name = "add-consumer-close-race-#{i}"
            vhost.declare_queue(name, true, false)
            q = vhost.queue(name)
            q.publish(LavinMQ::Message.new("", name, "body"))
            consumers = Array.new(3) do |j|
              frame = AMQ::Protocol::Frame::Basic::Consume.new(server_ch.id, 0_u16, name, "c#{j}",
                false, false, false, false, AMQ::Protocol::Table.new)
              LavinMQ::AMQP::Consumer.new(server_ch, q, frame)
            end
            race.call(ctx, 4, ->(j : Int32) do
              if j == 0
                q.close
              else
                begin
                  c = consumers[j - 1]
                  q.add_consumer(c) do
                    server_ch.@consumers_lock.synchronize { server_ch.@consumers[c.tag] = c }
                  end
                rescue LavinMQ::AMQP::Queue::ClosedError
                  # the close won the race
                end
              end
              nil
            end)
            q.closed?.should be_true
            q.consumers.should be_empty
            q.delete
          end
        end
      end
    end
  end

  describe "Message data that can't be read" do
    q_name = "unreadable"

    it "fails the queue without cancelling its consumer, and stays failed when resumed" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue(q_name, durable: true)
          queue = s.vhosts["/"].queue(q_name).as(LavinMQ::AMQP::DurableQueue)
          q.publish_confirm "first"
          q.publish_confirm "second"
          segment = queue.@msg_store.@segments.first_value
          write_at(segment.path, unreadable_flags_pos(4, q_name), 0x0003u16)

          bodies = Channel(String).new(4)
          q.subscribe(no_ack: true) { |msg| bodies.send msg.body_io.to_s }
          should_eventually(be_true) { queue.state.failed? }
          queue.closed?.should be_false
          File.exists?(File.join(queue.@data_dir, "paused")).should be_false

          # Publishes are nacked, they'd be lost with the rest when it's deleted
          q.publish_confirm("third").should be_false
          queue.message_count.should eq 2

          # Reading it again can't help, only a delete does
          expect_raises(LavinMQ::Error::PreconditionFailed, /can't be resumed/) { queue.resume! }
          queue.state.failed?.should be_true
          select
          when bodies.receive then fail "delivered a message from a store that can't be read"
          when timeout 50.milliseconds
          end
          queue.consumers.size.should eq 1
        end
      end
    end

    it "redelivers nothing from a failed queue on a recover, and requeues what was unacked" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          ch.prefetch 1
          q = ch.queue(q_name, durable: true)
          queue = s.vhosts["/"].queue(q_name).as(LavinMQ::AMQP::DurableQueue)
          q.publish_confirm "m1"
          q.publish_confirm "m2"
          deliveries = Channel(String).new(4)
          q.subscribe(no_ack: false) { |m| deliveries.send m.body_io.to_s }
          deliveries.receive.should eq "m1"
          segment = queue.@msg_store.@segments.first_value
          record_size = (segment.size - 4) // 2
          write_at(segment.path, unreadable_flags_pos(4 + record_size, q_name), 0x0003u16)
          queue.basic_get(no_ack: true) { }
          queue.state.failed?.should be_true

          ch.basic_recover(requeue: false)
          select
          when body = deliveries.receive then fail "redelivered #{body} from a failed queue"
          when timeout 100.milliseconds
          end
          should_eventually(eq 0) { queue.unacked_count }
          ch.closed?.should be_false
        end
      end
    end

    it "refuses a purge, and leaves the queue as it is, but takes acks of what was delivered" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue(q_name, durable: true)
          queue = s.vhosts["/"].queue(q_name).as(LavinMQ::AMQP::DurableQueue)
          4.times { |i| q.publish_confirm "msg#{i}" }
          unacked = Array.new(3) { q.get(no_ack: false).should_not be_nil }
          segment = queue.@msg_store.@segments.first_value
          write_at(segment.path, unreadable_flags_pos(segment.pos, q_name), 0x0003u16)
          q.get(no_ack: true).should be_nil
          queue.state.failed?.should be_true

          expect_raises(LavinMQ::Error::PreconditionFailed, /can't be read/) { queue.purge }
          expect_raises(LavinMQ::Error::PreconditionFailed, /can't be read/) { queue.purge(1) }
          with_channel(s) do |ch2|
            expect_raises(AMQP::Client::Channel::ClosedException, /PRECONDITION_FAILED/) do
              ch2.queue_purge(q_name)
            end
          end
          queue.message_count.should eq 1
          queue.state.failed?.should be_true

          unacked[0].ack
          should_eventually(eq 2) { queue.unacked_count }
          ch.closed?.should be_false
        end
      end
    end

    it "refuses the purge that reaches it, with or without a count, and fails the queue" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          [nil, 1].each_with_index do |count, i|
            name = "#{q_name}-#{i}"
            q = ch.queue(name, durable: true)
            queue = s.vhosts["/"].queue(name).as(LavinMQ::AMQP::DurableQueue)
            3.times { |n| q.publish_confirm "msg#{n}" }
            segment = queue.@msg_store.@segments.first_value
            write_at(segment.path, unreadable_flags_pos(4, name), 0x0003u16)

            expect_raises(LavinMQ::Error::PreconditionFailed, /can't be read/) do
              count ? queue.purge(count) : queue.purge
            end
            queue.@msg_store.failed?.should be_true
            queue.state.failed?.should be_true
            q.publish_confirm("new").should be_false
          end
        end
      end
    end

    it "removes a pause by an operator when resumed, and stays failed" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue(q_name, durable: true)
          queue = s.vhosts["/"].queue(q_name).as(LavinMQ::AMQP::DurableQueue)
          q.publish_confirm "first"
          segment = queue.@msg_store.@segments.first_value
          write_at(segment.path, unreadable_flags_pos(4, q_name), 0x0003u16)
          q.get(no_ack: true).should be_nil
          queue.state.failed?.should be_true
          queue.pause!
          paused_file = File.join(queue.@data_dir, "paused")
          File.exists?(paused_file).should be_true

          # Refused, but the operator's pause is removed
          expect_raises(LavinMQ::Error::PreconditionFailed, /can't be resumed/) { queue.resume! }
          File.exists?(paused_file).should be_false
          queue.state.failed?.should be_true
        end
      end
    end

    it "recounts a queue whose message count exceeds its readable messages instead of failing the vhost load" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("phantom-msgs", durable: true)
          body = "x" * (LavinMQ::Config.instance.segment_size // 4)
          4.times { q.publish_confirm body }
        end
        store = s.vhosts["/"].queue("phantom-msgs").as(LavinMQ::AMQP::Queue).@msg_store
        store.@segments.keys.should eq [1u32, 2u32]
        msg_dir = store.@msg_dir
        seg1_size = store.@segments[1].size
        msg_bytesize = (seg1_size - 4) // 3
        s.stop

        # Ack every message on disk, but let segment 1's metadata claim 10
        # more messages than it holds, so the store counts 10 that it can't read
        File.open(File.join(msg_dir, "acks.0000000001"), "a") do |f|
          3.times { |i| f.write_bytes((4 + i * msg_bytesize).to_u32) }
        end
        File.open(File.join(msg_dir, "acks.0000000002"), "a", &.write_bytes(4u32))
        File.open(File.join(msg_dir, "meta.0000000001"), "r+", &.write_bytes(13u32))

        restart_server(s)
        queue = s.vhosts["/"].queue("phantom-msgs").as(LavinMQ::AMQP::Queue)
        queue.state.running?.should be_true
        queue.message_count.should eq 0
        # Segment 1's msgs are all acked once it's recounted, so it's deleted,
        # unlinked after the persister's sync
        wait_for { !File.exists?(File.join(msg_dir, "msgs.0000000001")) }
        File.exists?(File.join(msg_dir, "meta.0000000001")).should be_false
        with_channel(s) do |ch|
          q = ch.queue("phantom-msgs", durable: true)
          q.publish_confirm "after"
          q.get(no_ack: true).try(&.body_io.to_s).should eq "after"
        end
      end
    end

    it "fails a queue whose segment can't be loaded, refusing publishes and purges" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue(q_name, durable: true)
          q.publish_confirm "first"
          q.publish_confirm "second"
        end
        queue = s.vhosts["/"].queue(q_name).as(LavinMQ::AMQP::DurableQueue)
        path = queue.@msg_store.@segments.first_value.path
        write_at(path, unreadable_flags_pos(4, q_name), 0x0003u16)
        restart_server(s)

        queue = s.vhosts["/"].queue(q_name).as(LavinMQ::AMQP::DurableQueue)
        queue.closed?.should be_false
        queue.state.failed?.should be_true
        File.exists?(path).should be_true
        with_channel(s) do |ch|
          q = ch.queue(q_name, durable: true)
          q.get(no_ack: true).should be_nil
          q.publish_confirm("third").should be_false
          # Other queues aren't affected
          ch.queue("other").publish_confirm("x").should be_true
          expect_raises(LavinMQ::Error::PreconditionFailed, /can't be resumed/) { queue.resume! }
          queue.state.failed?.should be_true
          expect_raises(LavinMQ::Error::PreconditionFailed, /can't be read/) { queue.purge }
        end
        # A restart loads the same data
        restart_server(s)
        queue = s.vhosts["/"].queue(q_name).as(LavinMQ::AMQP::DurableQueue)
        queue.state.failed?.should be_true
        File.exists?(path).should be_true
      end
    end

    it "can delete a queue whose segment can't be loaded" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue(q_name, durable: true)
          q.publish_confirm "first"
        end
        queue = s.vhosts["/"].queue(q_name).as(LavinMQ::AMQP::DurableQueue)
        data_dir = queue.@data_dir
        write_at(queue.@msg_store.@segments.first_value.path, unreadable_flags_pos(4, q_name), 0x0003u16)
        restart_server(s)
        s.vhosts["/"].queue(q_name).state.failed?.should be_true
        with_channel(s) do |ch|
          ch.queue_delete(q_name)
          s.vhosts["/"].queue?(q_name).should be_nil
          wait_for { !Dir.exists?(data_dir) }
          # Declared again, it starts empty and running
          q = ch.queue(q_name, durable: true)
          q.publish_confirm "new"
          q.get(no_ack: true).try(&.body_io.to_s).should eq "new"
        end
      end
    end

    it "fails a queue with a segment of an unsupported schema version at load" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue(q_name, durable: true)
          q.publish_confirm "first"
        end
        queue = s.vhosts["/"].queue(q_name).as(LavinMQ::AMQP::DurableQueue)
        write_at(queue.@msg_store.@segments.first_value.path, 0, LavinMQ::Schema::VERSION + 1)
        restart_server(s)
        queue = s.vhosts["/"].queue(q_name).as(LavinMQ::AMQP::DurableQueue)
        queue.state.failed?.should be_true
        expect_raises(LavinMQ::Error::PreconditionFailed, /can't be read/) { queue.purge }
      end
    end
  end

  describe "Ack files that can't be opened" do
    it "pauses the queue on an ack, without closing the channel" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("ack-open", durable: true)
          queue = s.vhosts["/"].queue("ack-open").as(LavinMQ::AMQP::DurableQueue)
          2.times { |i| q.publish_confirm "m#{i}" }
          msg = q.get(no_ack: false).should_not be_nil
          # The ack file can't be opened, as when the broker is out of file descriptors
          acks = File.join(queue.@data_dir, "acks.0000000001")
          Dir.mkdir(acks)
          msg.ack
          should_eventually(be_true) { queue.state.paused? }
          queue.paused_reason.should eq "store_error"
          ch.closed?.should be_false
          Dir.delete(acks)
          queue.resume!
          q.get(no_ack: true).try(&.body_io.to_s).should eq "m1"
        end
      end
    end

    it "logs one error, not one per ack, also while paused by an operator" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("ack-open-log", durable: true)
          queue = s.vhosts["/"].queue("ack-open-log").as(LavinMQ::AMQP::DurableQueue)
          3.times { |i| q.publish_confirm "m#{i}" }
          msgs = Array.new(3) { q.get(no_ack: false).should_not be_nil }
          queue.pause!
          Dir.mkdir(File.join(queue.@data_dir, "acks.0000000001"))
          Log.capture("lmq.queue", :error) do |logs|
            msgs.each &.ack
            should_eventually(be_true) { queue.state.paused? }
            should_eventually(eq 0) { queue.unacked_count }
            logs.next(:error, /Paused due to a temporary message store error/).empty
          end
        end
      end
    end

    it "pauses the queue on a purge of all its messages, which isn't reported as done" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("ack-open-purge", durable: true)
          queue = s.vhosts["/"].queue("ack-open-purge").as(LavinMQ::AMQP::DurableQueue)
          2.times { |i| q.publish_confirm "m#{i}" }
          Dir.mkdir(File.join(queue.@data_dir, "acks.0000000001"))
          expect_raises(LavinMQ::MessageStore::Error) { queue.purge }
          queue.state.paused?.should be_true
          queue.paused_reason.should eq "store_error"
        end
      end
    end
  end

  describe "Purge" do
    x_name = "purge"
    q_name = "purge"
    it "should purge the queue" do
      with_http_server do |http, s|
        with_channel(s) do |ch|
          x = ch.exchange(x_name, "direct")
          q = ch.queue(q_name, durable: true)
          q.bind(x.name, q.name)
          x.publish_confirm "test message 1", q.name
          x.publish_confirm "test message 2", q.name
          x.publish_confirm "test message 3", q.name
          x.publish_confirm "test message 4", q.name

          internal_queue = s.vhosts["/"].queue(q.name)
          internal_queue.message_count.should eq 4

          response = http.delete("/api/queues/%2f/#{q_name}/contents")
          response.status_code.should eq 204

          internal_queue.message_count.should eq 0
        end
      end
    end

    it "should purge only X messages from queue" do
      with_http_server do |http, s|
        with_channel(s) do |ch|
          x = ch.exchange(x_name, "direct")
          q = ch.queue(q_name, durable: true)
          q.bind(x.name, q.name)
          10.times do |i|
            x.publish_confirm "test message #{i}", q.name
          end

          vhost = s.vhosts["/"]
          internal_queue = vhost.queue(q.name)
          internal_queue.message_count.should eq 10

          response = http.delete("/api/queues/%2f/#{q_name}/contents?count=5")
          response.status_code.should eq 204

          internal_queue.message_count.should eq 5
        end
      end
    end

    # The purge checks for a closed queue before it waits for the store lock,
    # and a close can take the lock first and close the store
    it "purges nothing from a store that closed while the purge waited for the lock" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          ch.queue("purge-closing", durable: true).publish_confirm "x"
        end
        q = s.vhosts["/"].queue("purge-closing")
        lock = q.@msg_store_lock
        lock.lock
        purged = Channel(UInt32 | Exception).new
        spawn do
          purged.send q.purge
        rescue ex
          purged.send ex
        end
        Fiber.yield
        q.@msg_store.close
        lock.unlock
        purged.receive.should eq 0
      end
    end
  end

  it "should keep track of unacked basic_get messages" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        q = ch.queue
        q.publish_confirm "a"

        msg = q.get(no_ack: false).should_not be_nil
        sq = s.vhosts["/"].queue(q.name)
        sq.unacked_count.should eq 1
        msg.ack
        sleep 10.milliseconds
        sq.unacked_count.should eq 0
      end
    end
  end

  it "should untrack basic_get messages on reject but not on consumer acks" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        q = ch.queue
        3.times { q.publish_confirm "a" }
        sq = s.vhosts["/"].queue(q.name)

        get1 = q.get(no_ack: false).should_not be_nil
        get2 = q.get(no_ack: false).should_not be_nil
        sq.basic_get_unacked_size.should eq 2

        consumed = ::Channel(AMQP::Client::DeliverMessage).new(3)
        q.subscribe(no_ack: false) { |m| consumed.send m }
        consumed.receive.ack
        wait_for { sq.unacked_count == 2 }
        sq.basic_get_unacked_size.should eq 2

        get1.reject
        wait_for { sq.basic_get_unacked_size == 1 }
        get2.nack(requeue: true)
        wait_for { sq.basic_get_unacked_size == 0 }
      end
    end
  end

  # Regression: the basic.get unacked list was pushed to by one client's
  # basic.get, filtered by another channel's ack/close and read by stats and
  # the HTTP API without any lock, so concurrent access corrupted the Deque
  it "should keep track of unacked basic_get messages accessed in parallel", tags: "slow" do
    with_amqp_server do |s|
      with_channel(s) do |_ch|
        ch = s.connections.first.as(LavinMQ::AMQP::Client).channels.first
        s.vhosts["/"].declare_queue("bgu", durable: false, auto_delete: false)
        q = s.vhosts["/"].queue("bgu").as(LavinMQ::AMQP::Queue)
        ctx = Fiber::ExecutionContext::Parallel.new("basic-get-unacked", 4)
        per_fiber = 2_000
        20.times do
          in_parallel(ctx, 4) do |i|
            per_fiber.times do |j|
              q.basic_get_unacked_push(LavinMQ::UnackedMessage.new(ch, (i * per_fiber + j).to_u64, RoughTime.instant))
              q.basic_get_unacked_size
            end
          end
          q.basic_get_unacked_size.should eq 4 * per_fiber
          q.unacked_messages.map(&.delivery_tag).sort!.should eq (0_u64...4_u64 * per_fiber).to_a
          in_parallel(ctx, 4) do |i|
            q.unacked_messages
            q.basic_get_unacked_reject! { |u| u.delivery_tag // per_fiber == i }
          end
          q.basic_get_unacked_size.should eq 0
        end
      end
    end
  end

  it "should keep track of unacked delivered messages" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        q = ch.queue
        q.publish_confirm "a"

        done = Channel(AMQP::Client::DeliverMessage).new
        q.subscribe(no_ack: false) do |msg|
          done.send msg
        end
        msg = done.receive
        sq = s.vhosts["/"].queue(q.name)
        sq.unacked_count.should eq 1
        msg.ack
        sleep 10.milliseconds
        sq.unacked_count.should eq 0
      end
    end
  end

  it "should delete transient queues on Server stop" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        ch.queue "transient", durable: false
      end
      data_dir = s.vhosts["/"].queue("transient").as(LavinMQ::AMQP::Queue).@msg_store.@msg_dir
      s.stop
      Dir.exists?(data_dir).should be_false
    end
  end

  it "should delete transient queues segments on creation" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        ch.queue "transient", durable: false
      end
      data_dir = s.vhosts["/"].queue("transient").as(LavinMQ::AMQP::Queue).@msg_store.@msg_dir
      Dir.exists?(data_dir).should be_true
      File.exists?("#{data_dir}/msgs.0000000001").should be_false
    end
  end

  it "should delete left over transient queue data on Server start" do
    with_amqp_server do |s|
      data_dir = ""
      with_channel(s) do |ch|
        q = ch.queue "transient", durable: false
        q.publish_confirm "foobar"
        data_dir = s.vhosts["/"].queue("transient").as(LavinMQ::AMQP::Queue).@msg_store.@msg_dir
        FileUtils.cp_r data_dir, "#{s.vhosts["/"].data_dir}.copy"
      end
      s.stop
      Dir.mkdir_p data_dir
      FileUtils.cp_r "#{s.vhosts["/"].data_dir}.copy", data_dir
      restart_server(s)
      with_channel(s) do |ch|
        q = ch.queue_declare "transient", durable: false
        q[:message_count].should eq 0
        q = ch.queue_declare "transient", passive: true
        q[:message_count].should eq 0
      end
    end
  end

  it "should delete queue with auto_delete when the last consumer disconnects" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        q = ch.queue("q", auto_delete: true)
        data_dir = s.vhosts["/"].queue("q").as(LavinMQ::AMQP::Queue).@msg_store.@msg_dir
        sub = q.subscribe(no_ack: true) { |_| }
        Dir.exists?(data_dir).should be_true
        q.unsubscribe(sub)
        sleep 0.1.seconds
        Dir.exists?(data_dir).should be_false
      end
    end
  end

  describe "message store read concurrently with a purge" do
    # The expire loop logs the head message, read through a zero-copy view
    # into its segment. That must happen while @msg_store_lock is held, else a
    # purge on another thread can unmap the segment in the meantime (segfault).
    it "doesn't read the head message after releasing the lock", tags: "slow" do
      # A binding, not Log#level=, as a level set on the Log overrides every
      # later binding, e.g. Log.capture in other specs
      null_backend = ::Log::IOBackend.new(File.open(File::NULL, "w"), dispatcher: :sync)
      ::Log.builder.bind(LavinMQ::AMQP::Queue::Log.source, :debug, null_backend)
      with_amqp_server do |s|
        vhost = s.vhosts["/"]
        vhost.declare_queue("ttl-purge", false, false,
          LavinMQ::AMQP::Table.new({"x-message-ttl" => 3_600_000}))
        q = vhost.queue("ttl-purge")
        # Messages larger than a segment get a segment of their own, so purging
        # the head message deletes (and unmaps) its segment. Each purge also
        # makes the expire loop look at (and log) the next head message.
        body = "x" * (LavinMQ::Config.instance.segment_size + 1)
        ctx = Fiber::ExecutionContext::Parallel.new("ttl-purge", 1)
        done = Atomic(Bool).new(false)
        wg = WaitGroup.new(1)
        ctx.spawn do
          until done.get(:acquire)
            q.purge(1)
            # spin for a while, so the next purge lands at varying points of
            # the expire loop looking at the new head message
            until_t = Time.instant + rand(1..100).microseconds
            while Time.instant < until_t
            end
          end
        ensure
          wg.done
        end
        20.times do
          50.times { q.publish(LavinMQ::Message.new("", q.name, body)) }
          until q.empty?
            sleep 1.millisecond
          end
        end
        done.set(true, :release)
        wg.wait
      end
    ensure
      ::Log.builder.unbind(LavinMQ::AMQP::Queue::Log.source, :debug, null_backend) if null_backend
    end

    it "purges exactly the messages it reports while messages are published", tags: "slow" do
      with_amqp_server do |s|
        vhost = s.vhosts["/"]
        vhost.declare_queue("purge-publish", true, false)
        q = vhost.queue("purge-publish")
        ctx = Fiber::ExecutionContext::Parallel.new("purge-publish", 4)
        done = Atomic(Bool).new(false)
        published = Atomic(Int32).new(0)
        purged = Atomic(Int64).new(0)
        # Runs for both a publish count and a minimum time, so a fast runner
        # doesn't cut the race short; the deadline only caps a slow runner
        publish_target = 200_000
        start = Time.instant
        min_until = start + 500.milliseconds
        deadline = start + 2.seconds
        wg = WaitGroup.new(4)
        3.times do
          ctx.spawn do
            msg = LavinMQ::Message.new("", q.name, "body")
            until done.get(:acquire)
              q.publish(msg)
              published.add(1)
            end
          ensure
            wg.done
          end
        end
        ctx.spawn do
          until done.get(:acquire)
            purged.add(q.purge.to_i64)
          end
        ensure
          wg.done
        end
        loop do
          now = Time.instant
          break if now >= deadline
          break if now >= min_until && published.get >= publish_target
          sleep 1.millisecond
        end
        done.set(true, :release)
        wg.wait
        (purged.get + q.message_count).should eq published.get
      end
    end
  end

  describe "segment deleted while a message from it is being delivered" do
    # Three of these fill the first segment, the fourth opens a new one
    body = "x" * (LavinMQ::Config.instance.segment_size // 4)

    segment_file = ->(q : LavinMQ::AMQP::Queue, sp : LavinMQ::SegmentPosition) do
      store = q.@msg_store
      if store.is_a?(LavinMQ::AMQP::PriorityQueue::PriorityMessageStore)
        store.@stores[sp.priority].@segments[sp.segment]
      else
        store.@segments[sp.segment]
      end
    end

    # The yield is where a delivery can be suspended in a socket write, so the
    # spec deletes the segment from inside it
    ack_last_message_mid_delivery = ->(q : LavinMQ::AMQP::Queue) do
      4.times { q.publish(LavinMQ::Message.new("", q.name, body)) }
      2.times { q.basic_get(false) { |env| q.ack(env.segment_position) } }
      mfile = nil
      q.basic_get(false) do |env|
        mfile = segment_file.call(q, env.segment_position)
        # What a client's basic.ack(delivery_tag: 0, multiple: true) does
        # while the delivery of that message is still being written
        q.ack(env.segment_position)
        wait_for { mfile.try(&.deleted?) } # the persister unlinks it
        mfile.try(&.closed?).should be_false
        String.new(env.message.body).should eq body
      end.should be_true
      wait_for { mfile.try(&.closed?) } # after the unlink, by the persister
    end

    it "keeps the segment mapped when the message is acked during the delivery" do
      with_queue do |q|
        ack_last_message_mid_delivery.call(q)
      end
    end

    it "keeps the segment mapped in a priority queue" do
      with_amqp_server do |s|
        vhost = s.vhosts["/"]
        vhost.declare_queue("pq", durable: true, auto_delete: false,
          arguments: LavinMQ::AMQP::Table.new({"x-max-priority" => 2}))
        ack_last_message_mid_delivery.call(vhost.queue("pq").as(LavinMQ::AMQP::Queue))
      end
    end

    it "keeps the segment mapped when the queue is closed during a basic.get" do
      with_queue do |q|
        q.publish(LavinMQ::Message.new("", q.name, body))
        mfile = nil
        q.basic_get(false) do |env|
          segment = segment_file.call(q, env.segment_position)
          mfile = segment
          size = segment.size
          # Unlike consumers, a basic.get isn't waited for by Queue#close
          q.close
          segment.closed?.should be_false
          String.new(env.message.body).should eq body
          # Only the unmap is deferred, the file is truncated right away
          File.size(segment.path).should eq size
        end.should be_true
        mfile.try(&.closed?).should be_true
      end
    end

    it "keeps the segment mapped when the queue is closed during a recover redelivery" do
      with_queue do |q|
        q.publish(LavinMQ::Message.new("", q.name, body))
        sp = nil
        q.basic_get(false) { |env| sp = env.segment_position }.should be_true
        mfile = nil
        # What basic.recover(requeue: false) does to redeliver an unacked message
        q.read(sp.should_not be_nil) do |env|
          segment = segment_file.call(q, env.segment_position)
          mfile = segment
          q.close
          segment.closed?.should be_false
          env.redelivered.should be_true
          String.new(env.message.body).should eq body
        end
        mfile.try(&.closed?).should be_true
      end
    end

    it "doesn't truncate a segment reopened before the deferred close" do
      with_queue do |q|
        q.publish(LavinMQ::Message.new("", q.name, body))
        path = ""
        reopened = nil
        q.basic_get(false) do |env|
          path = segment_file.call(q, env.segment_position).path
          q.close
          # E.g. a vhost restart while the delivery is still being written
          store = LavinMQ::MessageStore.new(File.dirname(path), nil)
          reopened = store
          store.@wfile.path.should eq path
          store.push(LavinMQ::Message.new("", q.name, body))
        end.should be_true
        store = reopened.not_nil!("basic_get did not yield")
        File.size(path).should be >= store.@wfile.size
        store.close
      end
    end

    it "keeps the segment mapped when the queue is purged during a no-ack delivery" do
      with_queue do |q|
        4.times { q.publish(LavinMQ::Message.new("", q.name, body)) }
        2.times { q.basic_get(false) { |env| q.ack(env.segment_position) } }
        mfile = nil
        q.basic_get(true) do |env|
          mfile = segment_file.call(q, env.segment_position)
          # Another consumer moves the read position on to the next segment,
          # then purge deletes every segment but the read and write ones
          q.basic_get(true) { }
          q.purge
          wait_for { mfile.try(&.deleted?) } # the persister unlinks it
          mfile.try(&.closed?).should be_false
          String.new(env.message.body).should eq body
        end.should be_true
        wait_for { mfile.try(&.closed?) } # after the unlink, by the persister
      end
    end
  end

  describe "Flow" do
    it "should stop queues from being declared when disk is full" do
      LavinMQ::Config.instance.free_disk_min = Int64::MAX
      with_amqp_server do |s|
        with_channel(s) do |ch|
          s.flow(false)
          expect_raises(AMQP::Client::Channel::ClosedException, "PRECONDITION_FAILED") do
            ch.queue("test_queue_flow", durable: true)
          end
          ch.@connection.channel
          s.vhosts["/"].queue?("test_queue_flow").should be_nil
        end
      end
    ensure
      LavinMQ::Config.instance.free_disk_min = 0
    end
  end

  describe "MessageStore" do
    # Delete unused segments bug
    # https://github.com/cloudamqp/lavinmq/pull/565
    it "should remove unused segments after being consumed" do
      data_dir = File.join(LavinMQ::Config.instance.data_dir, "msgstore")
      Dir.mkdir_p data_dir
      begin
        store = LavinMQ::MessageStore.new(data_dir, nil)
        body = IO::Memory.new(Random::Secure.random_bytes(LavinMQ::Config.instance.segment_size), writable: false)
        msg = LavinMQ::Message.new(1i64, "amq.topic", "rk", AMQ::Protocol::Properties.new, body.size.to_u64, body)
        sps = Array(LavinMQ::SegmentPosition).new(10) { store.push msg }
        sps.each { |sp| store.delete sp }
        Fiber.yield
        store.@segments.size.should be <= 2
      ensure
        FileUtils.rm_rf data_dir
      end
    end

    it "should not create ack files when cleaning up segments" do
      # This spec verifies a bugfix where one ack file per segment was created
      data_dir = File.join(LavinMQ::Config.instance.data_dir, "msgstore2")
      Dir.mkdir_p data_dir
      begin
        body = IO::Memory.new(Random::Secure.random_bytes(LavinMQ::Config.instance.segment_size), writable: false)
        msg = LavinMQ::Message.new(1i64, "amq.topic", "rk", AMQ::Protocol::Properties.new, body.size.to_u64, body)

        store = LavinMQ::MessageStore.new(data_dir, nil)
        2.times { store.push msg }
        store.close

        # recreate store to let it read the segments and cleanup
        LavinMQ::MessageStore.new(data_dir, nil)
        Dir.glob(File.join(data_dir, "acks.*")).should eq [] of String
      ensure
        FileUtils.rm_rf data_dir
      end
    end

    it "should yield fiber while purging" do
      tmpdir = File.tempname "lavin", ".spec"
      Dir.mkdir_p tmpdir
      store = LavinMQ::MessageStore.new(tmpdir, nil)

      (LavinMQ::MessageStore::PURGE_YIELD_INTERVAL * 2 + 1).times do
        store.push(LavinMQ::Message.new(1i64, "a", "b", AMQ::Protocol::Properties.new, 0u64, IO::Memory.new(0)))
      end

      yields = Atomic(Int32).new(0)
      done = Channel(Nil).new
      yields_while_purging = Channel(Int32).new
      # Counts how often the purge lets another fiber run, which only means
      # something when both fibers share one thread
      ctx = Fiber::ExecutionContext::Concurrent.new("purge yields")
      counting = Channel(Nil).new
      ctx.spawn(name: "yield counter") do
        counting.send nil
        loop do
          select
          when timeout(0.seconds)
            yields.add(1, :relaxed)
          when done.receive
            break
          end
        end
      end

      counting.receive
      ctx.spawn(name: "purger") do
        # Only count the yields during the purge
        before = yields.get(:relaxed)
        store.purge
        count = yields.get(:relaxed) - before
        done.send nil
        yields_while_purging.send count
      end

      yields_while_purging.receive.should eq 2
    ensure
      FileUtils.rm_rf tmpdir if tmpdir
    end

    it "should not raise NotFoundError if segment is gone when deleting" do
      tmpdir = File.tempname "lavin", ".spec"
      Dir.mkdir_p tmpdir
      store = LavinMQ::MessageStore.new(tmpdir, nil)
      data = Random::Secure.hex(512)
      io = IO::Memory.new(data.to_slice)

      # Publish enough data to have more than one segment
      until store.@segments.size > 1
        io.rewind
        store.push(LavinMQ::Message.new(1i64, "a", "b", AMQ::Protocol::Properties.new, data.bytesize.to_u64, io))
      end

      Dir.glob(File.join(tmpdir, "msgs.*")).each do |f|
        File.delete(f)
      end

      store.purge
    ensure
      FileUtils.rm_rf tmpdir if tmpdir
    end

    pending "should not ack 'empty' msg if mfile.size is too big" do
      with_amqp_server do |s|
        s.vhosts["/"].declare_queue("expire_test_queue", true, false, AMQP::Client::Arguments.new({
          "x-message-ttl" => 600,
        }))
        queue = s.vhosts["/"].queue("expire_test_queue").as(LavinMQ::AMQP::DurableQueue)

        10_000.times do
          queue.publish(LavinMQ::Message.new("ex", "rk", "body" * 250, AMQ::Protocol::Properties.new))
        end

        # Change size of each segment to be bigger than actual size
        queue.@msg_store.@segments.each_value do |mfile|
          mfile.truncate(mfile.size + 100)
          mfile.write Bytes.new(100)
        end

        # Wait for messages to expire
        wait_for(2.seconds) { queue.message_count == 0 }
        Fiber.yield

        queue.message_count.should eq 0
        queue.@msg_store.@segments.each_key do |seg|
          acks = queue.@msg_store.@acks[seg]
          (acks.size // sizeof(UInt32)).should eq queue.@msg_store.@segment_msg_count[seg]
        end
      end
    end

    it "doesn't store a publish when the store is closed concurrently" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          ch.queue("closed_store_publish", durable: false)
          queue = s.vhosts["/"].queue("closed_store_publish").as(LavinMQ::AMQP::Queue)
          # Simulate a delete racing publish_internal: the store is closed after
          # the @closed check but before push, so push raises ClosedError. The
          # publish must report Closed, not raise (which surfaced as an HTTP 500).
          queue.@msg_store.close
          msg = LavinMQ::Message.new("", "closed_store_publish", "body", LavinMQ::AMQP::Properties.new)
          queue.publish(msg).closed?.should be_true
        end
      end
    end

    it "reports a publish as Ok when the store is closed after the message is stored" do
      with_amqp_server do |s|
        vhost = s.vhosts["/"]
        queue = StoreClosedAfterPushQueue.create(vhost, "pushed_then_closed")
        # The expiration makes publish run the post-push expire-fiber check, which
        # here raises ClosedError *after* push already stored the message, so the
        # publish must report Ok (not Dropped) and the message is kept.
        props = LavinMQ::AMQP::Properties.new(expiration: "10000")
        queue.publish(LavinMQ::Message.new("", queue.name, "body", props)).ok?.should be_true
        queue.message_count.should eq 1
      end
    end

    it "reports no message instead of erroring when its queue is deleted during a get" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          ch.queue("get_during_delete", durable: false)
          queue = s.vhosts["/"].queue("get_during_delete").as(LavinMQ::AMQP::Queue)
          # The queue is deleted out from under an in-flight basic_get, so
          # Queue#get raises ClosedError. It must surface as Basic.GetEmpty
          # (false), not escape into the connection's read loop as an error.
          s.vhosts["/"].delete_queue("get_during_delete")
          delivered = false
          queue.basic_get(true) { delivered = true }.should be_false
          delivered.should be_false
        end
      end
    end
  end

  describe "deduplication" do
    it "should not accept message if it's a duplicate" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          queue_name = "dedup-queue"
          q1 = ch.queue(queue_name, args: AMQP::Client::Arguments.new({
            "x-message-deduplication" => true,
          }))
          props = LavinMQ::AMQP::Properties.new(headers: LavinMQ::AMQP::Table.new({
            "x-deduplication-header" => "msg1",
          }))
          ch.default_exchange.publish_confirm("body", queue_name, props: props)
          ch.default_exchange.publish_confirm("body", queue_name, props: props)
          msg = q1.get(no_ack: false).should_not be_nil
          msg.body_io.to_s.should eq "body"
          q1.get(no_ack: false).should be_nil
        end
      end
    end
  end

  describe "unacked_bytesize" do
    it "should count bytes for all unacked messages" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue
          sq = s.vhosts["/"].queue(q.name).should be_a LavinMQ::AMQP::Queue

          q.publish_confirm "a"
          q.publish_confirm "b"

          msg_store = sq.@msg_store
          bytesize = msg_store.bytesize

          msg = q.get(no_ack: false).should_not be_nil
          q.get(no_ack: false).should_not be_nil
          sq.unacked_count.should eq 2
          sq.unacked_bytesize.should eq bytesize
          msg.ack
          sleep 10.milliseconds
          sq.unacked_count.should eq 1
          sq.unacked_bytesize.should eq(bytesize/2)
        end
      end
    end
  end

  describe "delivery limit" do
    # Regression: the delivery counts were read and written outside
    # @msg_store_lock, so deliveries, acks and rejects on different threads
    # mutated the Hash concurrently and corrupted it
    it "keeps delivery counts consistent with parallel gets, rejects and acks", tags: "slow" do
      with_amqp_server do |s|
        vhost = s.vhosts["/"]
        vhost.declare_queue("dl", durable: true, auto_delete: false,
          arguments: LavinMQ::AMQP::Table.new({"x-delivery-limit" => 1_000}))
        q = vhost.queue("dl").as(LavinMQ::AMQP::Queue)
        ctx = Fiber::ExecutionContext::Parallel.new("delivery-limit", 4)
        # Several rounds, as one round only corrupts the Hash some of the time
        20.times do
          count = 5_000
          count.times { q.publish(LavinMQ::Message.new("", q.name, "body")) }
          sps = Array(Array(LavinMQ::SegmentPosition)).new(4) { Array(LavinMQ::SegmentPosition).new }
          # Every get adds a delivery count, racing the other threads' inserts
          in_parallel(ctx, 4) do |i|
            while q.basic_get(false) { |env| sps[i] << env.segment_position }
            end
          end
          q.@deliveries.size.should eq count
          # Requeue all and get them again, so their counts are read and updated
          in_parallel(ctx, 4) { |i| sps[i].each { |sp| q.reject(sp, requeue: true) } }
          sps.each &.clear
          in_parallel(ctx, 4) do |i|
            while q.basic_get(false) { |env| sps[i] << env.segment_position }
            end
          end
          sps.sum(&.size).should eq count
          q.@deliveries.size.should eq count
          q.@deliveries.each_value &.should(eq 2)
          # Acks remove the counts
          in_parallel(ctx, 4) { |i| sps[i].each { |sp| q.ack(sp) } }
          q.message_count.should eq 0
          q.@deliveries.size.should eq 0
        end
      end
    end

    {% for prio in [false, true] %}
      it "drops the delivery counts of purged messages{{ prio ? " (priority queue)".id : "".id }}" do
        with_amqp_server do |s|
          vhost = s.vhosts["/"]
          args = LavinMQ::AMQP::Table.new({"x-delivery-limit" => 10})
          {% if prio %} args["x-max-priority"] = 5 {% end %}
          vhost.declare_queue("dl-purge", durable: true, auto_delete: false, arguments: args)
          q = vhost.queue("dl-purge").as(LavinMQ::AMQP::Queue)
          10.times { q.publish(LavinMQ::Message.new("", q.name, "body")) }
          sps = Array(LavinMQ::SegmentPosition).new
          while q.basic_get(false) { |env| sps << env.segment_position }
          end
          sps.each { |sp| q.reject(sp, requeue: true) }
          q.@deliveries.size.should eq 10
          # Two unacked, eight ready: purging five takes the partial path
          unacked = Array(LavinMQ::SegmentPosition).new
          2.times { q.basic_get(false) { |env| unacked << env.segment_position } }
          q.purge(5).should eq 5
          q.@deliveries.size.should eq 5
          # Nothing unacked: purging the rest takes the purge-all path
          unacked.each { |sp| q.ack(sp) }
          q.purge.should eq 3
          q.@deliveries.size.should eq 0
        end
      end
    {% end %}

    it "keeps the delivery count of a message in flight when the queue is purged" do
      with_amqp_server do |s|
        vhost = s.vhosts["/"]
        vhost.declare_queue("dl-inflight", durable: true, auto_delete: false,
          arguments: LavinMQ::AMQP::Table.new({"x-delivery-limit" => 10}))
        q = vhost.queue("dl-inflight").as(LavinMQ::AMQP::Queue)
        2.times { q.publish(LavinMQ::Message.new("", q.name, "body")) }
        sps = Array(LavinMQ::SegmentPosition).new
        2.times { q.basic_get(false) { |env| sps << env.segment_position } }
        sps.each { |sp| q.reject(sp, requeue: true) }
        in_flight = Array(LavinMQ::SegmentPosition).new
        q.basic_get(false) { |env| in_flight << env.segment_position }
        # A reject decrements the unacked count before it requeues the message,
        # so a purge can run while the message is counted as neither
        q.@unacked_count.sub(1)
        q.purge.should eq 1
        q.@deliveries.size.should eq 1
        q.@deliveries[in_flight.first].should eq 2
      end
    end

    it "drops delivery counts acked after the delivery limit policy is removed" do
      with_amqp_server do |s|
        vhost = s.vhosts["/"]
        vhost.add_policy("dl", "^dl-unpolicy$", "queues", {"delivery-limit" => JSON::Any.new(10)}, 0_i8)
        vhost.declare_queue("dl-unpolicy", durable: true, auto_delete: false)
        q = vhost.queue("dl-unpolicy").as(LavinMQ::AMQP::Queue)
        q.settings.counts_deliveries?.should be_true
        5.times { q.publish(LavinMQ::Message.new("", q.name, "body")) }
        sps = Array(LavinMQ::SegmentPosition).new
        while q.basic_get(false) { |env| sps << env.segment_position }
        end
        q.@deliveries.size.should eq 5
        vhost.delete_policy("dl")
        wait_for { !q.settings.counts_deliveries? }
        sps.each { |sp| q.ack(sp) }
        q.@deliveries.size.should eq 0
      end
    end
  end

  describe "reject-publish overflow" do
    # Regression: the length limit was only checked before taking
    # @msg_store_lock. A publisher that then waited for the lock while another
    # publisher filled the queue pushed its message past the limit, and
    # drop_overflow dropped (or dead-lettered) the confirmed head instead of
    # rejecting the new publish
    it "rejects a publish that waited for the store lock while the queue filled up" do
      with_amqp_server do |s|
        vhost = s.vhosts["/"]
        vhost.declare_queue("rp", durable: true, auto_delete: false,
          arguments: LavinMQ::AMQP::Table.new({"x-max-length" => 1, "x-overflow" => "reject-publish"}))
        q = vhost.queue("rp").as(LavinMQ::AMQP::Queue)
        lock = q.@msg_store_lock
        lock.lock
        result = LavinMQ::AMQP::Queue::PublishResult::Closed
        started = Atomic(Bool).new(false)
        done = WaitGroup.new(1)
        spawn(name: "second publisher") do
          started.set(true)
          # Passes the limit check on the empty queue, then waits for the lock
          result = q.publish(LavinMQ::Message.new("", q.name, "second"))
        ensure
          done.done
        end
        should_eventually(be_true) { started.get }
        sleep 20.milliseconds
        # The lock is reentrant, so this publish fills the queue while the
        # other one is waiting for it
        q.publish(LavinMQ::Message.new("", q.name, "first")).should eq LavinMQ::AMQP::Queue::PublishResult::Ok
        lock.unlock
        done.wait
        result.should eq LavinMQ::AMQP::Queue::PublishResult::Overflow
        q.message_count.should eq 1
        q.basic_get(true) { |env| String.new(env.message.body).should eq "first" }.should be_true
      end
    end
  end

  describe "effective arguments" do
    arguments = {
      {"x-dead-letter-exchange": "dlx", "x-dead-letter-routing-key": "dlrk"},
      {"x-expires": 100},
      {"x-max-length": 200},
      {"x-max-length-bytes": 300},
      {"x-message-ttl": 400},
      {"x-overflow": "drop-head"},
      {"x-overflow": "reject-publish"},
      {"x-delivery-limit": 500},
      {"x-consumer-timeout": 600},
      {"x-single-active-consumer": true},
      {"x-message-deduplication": true, "x-cache-size": 700},
      {"x-message-deduplication": true, "x-cache-ttl": 800},
      {"x-message-deduplication": true, "x-deduplication-header": "foo"},
    }
    arguments.each do |args|
      it "should contain #{args.keys.join(", ")} when args is #{args}" do
        with_amqp_server do |s|
          q = s.vhosts["/"].try do |vhost|
            vhost.declare_queue("q", durable: true, auto_delete: false, arguments: AMQP::Client::Arguments.new(args))
            vhost.queue("q")
          end

          effective_arguments = q.details_tuple[:effective_arguments]
          args.keys.map(&.to_s).each do |key|
            effective_arguments.should contain key
          end
        end
      end
    end

    invalid_arguments = {
      {"x-overflow": "drop-arm"},
      {"x-overflow": "reject-ack"},
    }
    invalid_arguments.each do |args|
      it "should not contain #{args.keys.join(", ")} when args is #{args}" do
        with_amqp_server do |s|
          q = s.vhosts["/"].try do |vhost|
            vhost.declare_queue("q", durable: true, auto_delete: false, arguments: AMQP::Client::Arguments.new(args))
            vhost.queue("q")
          end

          effective_arguments = q.details_tuple[:effective_arguments]
          args.keys.map(&.to_s).each do |key|
            effective_arguments.should_not contain key
          end
        end
      end
    end

    overriden_arguments = {
      {
        args:     {"x-message-ttl": 100},
        policy:   {"message-ttl": 50},
        expected: Tuple.new,
      },
      {
        args:     {"x-message-ttl": 10},
        policy:   {"message-ttl": 50},
        expected: {"x-message-ttl"},
      },
      {
        args:     {"x-message-ttl": 100, "x-max-length": 10},
        policy:   {"message-ttl": 50, "x-max-length": 100},
        expected: {"x-max-length"},
      },
    }
    overriden_arguments.each do |value|
      args = value[:args]
      policy_args = value[:policy]
      expected = value[:expected]
      it "should be #{expected.join(", ")} with args #{args} and policy #{policy_args}" do
        with_amqp_server do |s|
          q = s.vhosts["/"].try do |vhost|
            vhost.declare_queue("q", durable: true, auto_delete: false, arguments: AMQP::Client::Arguments.new(args))
            vhost.queue("q")
          end
          definition = JSON.parse(policy_args.to_json).as_h
          policy = LavinMQ::Policy.new("p1", "/", %r{"."}, LavinMQ::Policy::Target::All, definition, 1i8)
          q.apply_policy(policy, nil)
          effective_arguments = q.details_tuple[:effective_arguments]
          expected.each do |key|
            effective_arguments.should contain key
          end
        end
      end
    end
  end

  describe "PolicyTarget" do
    definition = {
      "max-length" => JSON::Any.new(100),
    }
    policy = Policy.new("p1", "/", %r{.*}, Policy::Target::Queues, definition, 0i8)
    definition2 = {
      "message-ttl" => JSON::Any.new(1337),
    }
    policy2 = Policy.new("p2", "/", %r{.*}, Policy::Target::Queues, definition2, 0i8)
    describe "#apply_policy" do
      it "should apply policy" do
        with_queue do |q|
          q.apply_policy(policy, nil)
          q.details_tuple[:effective_policy_definition].keys.should contain "max-length"
          q.details_tuple[:effective_policy_definition]["max-length"].should eq 100
        end
      end

      it "should replace policy" do
        with_queue do |q|
          q.apply_policy(policy, nil)
          q.details_tuple[:effective_policy_definition].keys.should contain "max-length"
          q.apply_policy(policy2, nil)
          q.details_tuple[:effective_policy_definition].keys.should_not contain "max-length"
          q.details_tuple[:effective_policy_definition].keys.should contain "message-ttl"
          q.details_tuple[:effective_policy_definition]["message-ttl"].should eq 1337
        end
      end
    end

    describe "#clear_policy" do
      policy = Policy.new("p1", "/", %r{.*}, Policy::Target::Queues, definition, 0i8)
      it "should clear policy" do
        with_queue do |q|
          q.apply_policy(policy, nil)
          q.details_tuple[:effective_policy_definition].keys.should contain "max-length"
          q.clear_policy
          q.details_tuple[:effective_policy_definition].keys.should_not contain "max-length"
        end
      end
    end
  end

  describe "Exclusive queue cleanup" do
    it "drops the queue from Client#exclusive_queues when auto-deleted server-side" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("", exclusive: true, auto_delete: true)
          tag = q.subscribe(no_ack: true) { }

          conn = s.vhosts["/"].connections.first.as(LavinMQ::AMQP::Client)
          conn.@exclusive_queues.lock(&.size).should eq 1

          ch.basic_cancel(tag) # last consumer leaves -> auto-delete fires

          should_eventually(eq 0) { conn.@exclusive_queues.lock(&.size) }
        end
      end
    end

    it "still cleans up exclusive queues on connection close when many are open" do
      # Regression for the iteration-mutation hazard: cleanup iterates
      # @exclusive_queues while Queue#close calls back into Client#exclusive_queue_deleted.
      with_amqp_server do |s|
        ch = nil
        with_channel(s) do |c|
          ch = c
          5.times { c.queue("", exclusive: true, auto_delete: true) }
          conn = s.vhosts["/"].connections.first.as(LavinMQ::AMQP::Client)
          conn.@exclusive_queues.lock(&.size).should eq 5
        end
        # Connection closed by `with_channel`. All 5 queues should be gone,
        # not just every other one.
        should_eventually(eq 0) { s.vhosts["/"].queues_size }
      end
    end

    it "drops the queue from Client#exclusive_queues when expired via x-expires" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          ch.queue("", exclusive: true,
            args: AMQP::Client::Arguments.new({"x-expires" => 100}))

          conn = s.vhosts["/"].connections.first.as(LavinMQ::AMQP::Client)
          conn.@exclusive_queues.lock(&.size).should eq 1

          should_eventually(eq 0) { conn.@exclusive_queues.lock(&.size) }
        end
      end
    end
  end

  describe "TTL that ends past the largest unix ms timestamp" do
    # The deadline (timestamp + TTL) doesn't fit in an Int64, so the
    # message never expires. A consumer keeps the expire fiber idle, so
    # this checks the expiry decision on delivery.
    it "delivers the message to a consumer" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("ttl_overflow", args: AMQP::Client::Arguments.new({"x-message-ttl" => Int64::MAX}))
          received = ::Channel(String).new(1)
          q.subscribe(no_ack: true) { |msg| received.send msg.body_io.to_s }
          q.publish_confirm "m"
          select
          when body = received.receive
            body.should eq "m"
          when timeout 5.seconds
            fail "message not delivered"
          end
        end
      end
    end

    it "delivers a message whose timestamp is corrupt" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("ttl_corrupt_timestamp", args: AMQP::Client::Arguments.new({"x-message-ttl" => 1000}))
          received = ::Channel(String).new(1)
          q.subscribe(no_ack: true) { |msg| received.send msg.body_io.to_s }
          msg = LavinMQ::Message.new(Int64::MIN, "", "ttl_corrupt_timestamp", AMQ::Protocol::Properties.new, 1u64, IO::Memory.new("m"))
          s.vhosts["/"].queue("ttl_corrupt_timestamp").publish(msg)
          select
          when body = received.receive
            body.should eq "m"
          when timeout 5.seconds
            fail "message not delivered"
          end
        end
      end
    end

    # Without a consumer the expire fiber computes the deadline. Before the
    # fix it raised, died and was started again from its ensure, in a loop.
    # A restart is a new Fiber, so the fiber found right after the publish
    # must be the one still running later.
    {Int64::MAX, 10_000_000_000_000_i64}.each do |ttl|
      it "keeps the message and its expire fiber without a consumer (x-message-ttl #{ttl})" do
        with_amqp_server do |s|
          with_channel(s) do |ch|
            q = ch.queue("ttl_overflow_idle", args: AMQP::Client::Arguments.new({"x-message-ttl" => ttl}))
            q.publish_confirm "m"
            expire_fiber = -> do
              found = nil
              Fiber.list { |f| found = f if f.name == "Queue#message_expire_loop //ttl_overflow_idle" }
              found
            end
            fiber = wait_for { expire_fiber.call }
            sleep 100.milliseconds # the expire fiber computes the deadline
            expire_fiber.call.should be fiber
            s.vhosts["/"].queue("ttl_overflow_idle").message_count.should eq 1
          end
        end
      end
    end

    it "computes the wake-up for a deadline 10^13 ms away" do
      ttl = 10_000_000_000_000_i64
      wakeup = LavinMQ::AMQP::Queue.time_to_expiration_wakeup(RoughTime.unix_ms + ttl)
      wakeup.should be > (ttl - 1_000).milliseconds
    end
  end

  {% if flag?(:linux) %}
    describe "Idle segment pages" do
      body = "x" * 1024

      it "unmaps the write segment when a consumer's deliver loop idles out on the empty queue" do
        config = LavinMQ::Config.new
        config.deliver_loop_idle_timeout = 500.milliseconds
        with_amqp_server(config: config) do |s|
          with_channel(s) do |ch|
            q = ch.queue("idle-pages")
            path = s.vhosts["/"].queue("idle-pages").@msg_store.@wfile.path
            msgs = Channel(Nil).new(100)
            q.subscribe(no_ack: true) { msgs.send nil }
            100.times { q.publish body }
            100.times { msgs.receive }
            mapped_rss_kb(path).should be > 0
            should_eventually(eq 0) { mapped_rss_kb(path) }
            q.publish body
            msgs.receive
          end
        end
      end

      it "unmaps the write segment when the last consumer leaves" do
        with_amqp_server do |s|
          with_channel(s) do |ch|
            q = ch.queue("idle-pages-left")
            queue = s.vhosts["/"].queue("idle-pages-left")
            path = queue.@msg_store.@wfile.path
            100.times { |i| q.publish_confirm "#{i} #{body}" }
            ch.prefetch(count: 1)
            acked = Atomic(Int32).new(0)
            tag = q.subscribe(no_ack: false) do |msg|
              next if acked.get >= 50 # leaves the 51st unacked, so no more are delivered
              msg.ack
              acked.add(1)
            end
            wait_for { acked.get == 50 }
            mapped_rss_kb(path).should be > 0
            q.unsubscribe(tag)
            should_eventually(eq 0) { mapped_rss_kb(path) }
            # The backlog is still readable, from the page cache
            (51...100).each do |i|
              msg = q.get(no_ack: true).should_not be_nil
              msg.body_io.to_s.should eq "#{i} #{body}"
            end
          end
        end
      end

      it "unmaps every sub store's write segment of a priority queue" do
        with_amqp_server do |s|
          with_channel(s) do |ch|
            q = ch.queue("idle-pages-prio", args: AMQP::Client::Arguments.new({"x-max-priority" => 2}))
            store = s.vhosts["/"].queue("idle-pages-prio").@msg_store.as(LavinMQ::AMQP::PriorityQueue::PriorityMessageStore)
            paths = store.@stores.map { |sub| sub.@wfile.path }
            3.times do |prio|
              10.times { q.publish_confirm body, props: AMQP::Client::Properties.new(priority: prio.to_u8) }
            end
            tag = q.subscribe(no_ack: true) { }
            should_eventually(eq 0) { s.vhosts["/"].queue("idle-pages-prio").message_count }
            paths.each { |path| mapped_rss_kb(path).should be > 0 }
            q.unsubscribe(tag)
            should_eventually(eq 0) { paths.sum { |path| mapped_rss_kb(path) } }
          end
        end
      end
    end
  {% end %}

  describe "Idle fiber management" do
    it "should not start message_expire_loop for empty queue" do
      with_amqp_server do |s|
        vhost = s.vhosts["/"]
        vhost.declare_queue("empty_q", durable: false, auto_delete: false)
        queue = vhost.queue("empty_q")
        queue.message_expire_fiber_active?.should be_false
      end
    end

    it "should not start message_expire_loop for queue with no TTL messages" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("no_ttl_test")
          queue = s.vhosts["/"].queue("no_ttl_test")

          # Publish message without TTL
          q.publish_confirm("test message")

          # Fiber should not start
          queue.message_expire_fiber_active?.should be_false
        end
      end
    end

    it "should start fiber when TTL message published and expire it" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("ttl_test", args: AMQP::Client::Arguments.new({"x-message-ttl" => 10}))
          queue = s.vhosts["/"].queue("ttl_test")

          # Should not have fiber initially (empty queue)
          queue.message_expire_fiber_active?.should be_false

          # Publish message with TTL
          q.publish_confirm("test message")

          # Fiber should start
          queue.message_expire_fiber_active?.should be_true

          # Message should be expired
          should_eventually(be_true) { queue.empty? }
        end
      end
    end

    it "should start fiber when message with per-message TTL is published" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("per_msg_ttl_test")
          queue = s.vhosts["/"].queue("per_msg_ttl_test")

          # Should not have fiber initially
          queue.message_expire_fiber_active?.should be_false

          # Publish message with per-message TTL
          props = AMQP::Client::Properties.new(expiration: "10")
          ch.default_exchange.publish_confirm("test message", q.name, props: props)

          # Fiber should start
          queue.message_expire_fiber_active?.should be_true

          # Message should be expired
          should_eventually(be_true) { queue.empty? }
        end
      end
    end

    it "should not start expire fiber while consumers are active" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("ttl_with_consumer", args: AMQP::Client::Arguments.new({"x-message-ttl" => 60_000}))
          queue = s.vhosts["/"].queue("ttl_with_consumer")
          q.subscribe(no_ack: true) { }
          should_eventually(eq 1) { queue.consumers.size }
          q.publish_confirm("msg")
          # rm_consumer will start the fiber once consumers disconnect; until then it stays idle
          queue.message_expire_fiber_active?.should be_false
        end
      end
    end

    it "should start fiber when a partial purge exposes a TTL message behind a no-TTL head" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("purge_expose_ttl", args: AMQP::Client::Arguments.new(
            {"x-dead-letter-exchange" => "", "x-dead-letter-routing-key" => "purge_expose_dlq"}
          ))
          dlq = ch.queue("purge_expose_dlq")
          queue = s.vhosts["/"].queue("purge_expose_ttl")

          # Head message has no TTL, so the expire fiber never starts
          q.publish_confirm("no ttl")
          q.publish_confirm("short ttl", props: AMQP::Client::Properties.new(expiration: "100"))
          queue.message_expire_fiber_active?.should be_false

          # Partial purge removes the no-TTL head, exposing the short-TTL message.
          # The fiber must restart so the now-head message gets expired.
          queue.purge(1).should eq 1
          queue.message_expire_fiber_active?.should be_true

          msg = wait_for { dlq.get(no_ack: true) }
          msg.should_not be_nil
          msg.body_io.to_s.should eq "short ttl"
          q.get(no_ack: true).should be_nil
        end
      end
    end
  end

  describe "batch consume_get" do
    it "requeues the remaining deliveries of an acked batch when a recorded delivery raises" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("batch_requeue_ack")
          5.times { |i| q.publish_confirm "m#{i}" }
          queue = s.vhosts["/"].queue("batch_requeue_ack").as(LavinMQ::AMQP::Queue)
          buf = Pointer(LavinMQ::Envelope).malloc(8).to_slice(8)
          delivered = [] of String
          expect_raises(Exception, "boom") do
            queue.consume_get(false, buf) do |env|
              # Whole batch is already accounted as unacked before yielding
              queue.unacked_count.should eq 5
              delivered << String.new(env.message.body)
              raise "boom" if delivered.size == 2
            end
          end
          delivered.should eq ["m0", "m1"]
          # The one that raised is in the channel's unacked list by then
          queue.unacked_count.should eq 2
          queue.message_count.should eq 3
          remaining = [] of String
          3.times { queue.basic_get(true) { |env| remaining << String.new(env.message.body) } }
          remaining.should eq ["m2", "m3", "m4"]
        end
      end
    end

    it "requeues the failed and remaining deliveries and releases unacked on ClosedError" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("batch_cancel_ack", args: AMQP::Client::Arguments.new({"x-delivery-limit" => 3}))
          5.times { |i| q.publish_confirm "m#{i}" }
          queue = s.vhosts["/"].queue("batch_cancel_ack").as(LavinMQ::AMQP::Queue)
          buf = Pointer(LavinMQ::Envelope).malloc(8).to_slice(8)
          delivered = [] of String
          canceled_sp : LavinMQ::SegmentPosition? = nil
          expect_raises(LavinMQ::AMQP::Consumer::ClosedError) do
            queue.consume_get(false, buf) do |env|
              if delivered.size == 2
                canceled_sp = env.segment_position
                raise LavinMQ::AMQP::Consumer::ClosedError.new("cancelled")
              end
              delivered << String.new(env.message.body)
            end
          end
          delivered.should eq ["m0", "m1"]
          queue.unacked_count.should eq 2
          queue.message_count.should eq 3
          queue.@deliveries.fetch(canceled_sp.should_not(be_nil), 0).should eq 0
          remaining = [] of String
          3.times { queue.basic_get(true) { |env| remaining << String.new(env.message.body) } }
          remaining.should eq ["m2", "m3", "m4"]
        end
      end
    end

    it "requeues the failed and the remaining deliveries of a no-ack batch" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("batch_requeue_no_ack")
          5.times { |i| q.publish_confirm "m#{i}" }
          queue = s.vhosts["/"].queue("batch_requeue_no_ack").as(LavinMQ::AMQP::Queue)
          buf = Pointer(LavinMQ::Envelope).malloc(8).to_slice(8)
          delivered = [] of String
          expect_raises(Exception, "boom") do
            queue.consume_get(true, buf) do |env|
              delivered << String.new(env.message.body)
              raise "boom" if delivered.size == 2
            end
          end
          delivered.should eq ["m0", "m1"]
          queue.unacked_count.should eq 0
          queue.message_count.should eq 4
          remaining = [] of {String, Bool}
          4.times { queue.basic_get(true) { |env| remaining << {String.new(env.message.body), env.redelivered} } }
          remaining.should eq [{"m1", true}, {"m2", true}, {"m3", true}, {"m4", true}]
        end
      end
    end

    it "marks no-ack batch deliveries with x-delivery-count on delayed-retry queues as redelivered" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = AMQP::Client::Arguments.new({"x-delayed-retry-min" => 100})
          q = ch.queue("batch_no_ack_retry", args: args)
          q.publish_confirm "retried"
          wait_for { q.get(no_ack: false) }.reject(requeue: true)
          queue = s.vhosts["/"].queue("batch_no_ack_retry").as(LavinMQ::AMQP::Queue)
          wait_for(timeout: 5.seconds) { queue.message_count == 1 }
          buf = Pointer(LavinMQ::Envelope).malloc(4).to_slice(4)
          flags = [] of Bool
          queue.consume_get(true, buf) { |env| flags << env.redelivered }.should be_true
          flags.should eq [true]
        end
      end
    end

    it "delivers a batch and takes the rest of the queue in the next one" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("batch_consume")
          5.times { |i| q.publish_confirm "m#{i}" }
          queue = s.vhosts["/"].queue("batch_consume").as(LavinMQ::AMQP::Queue)
          buf = Pointer(LavinMQ::Envelope).malloc(3).to_slice(3)
          delivered = [] of String
          queue.consume_get(true, buf) { |env| delivered << String.new(env.message.body) }.should be_true
          delivered.should eq ["m0", "m1", "m2"]
          queue.consume_get(true, buf) { |env| delivered << String.new(env.message.body) }.should be_true
          delivered.should eq ["m0", "m1", "m2", "m3", "m4"]
          queue.consume_get(true, buf) { |env| delivered << String.new(env.message.body) }.should be_false
          queue.message_count.should eq 0
          queue.deliver_get_count.should eq 5
        end
      end
    end

    it "rolls back remaining messages and releases unacked when prepare_envelope raises mid-batch" do
      with_amqp_server do |s|
        queue = PrepareFailQueue.create(s.vhosts["/"], "batch_prepare_fail")
        begin
          5.times { |i| queue.publish(LavinMQ::Message.new("", "batch_prepare_fail", "m#{i}")) }
          queue.fail_on_prepare = 3
          buf = Pointer(LavinMQ::Envelope).malloc(8).to_slice(8)
          delivered = [] of String
          delivered_bytes = 0_u64
          expect_raises(Exception, "prepare boom") do
            queue.consume_get(false, buf) do |env|
              delivered << String.new(env.message.body)
              delivered_bytes += env.segment_position.bytesize
            end
          end
          delivered.should eq ["m0", "m1"]
          queue.unacked_count.should eq 2
          queue.unacked_bytesize.should eq delivered_bytes
          queue.deliver_get_count.should eq 2
          queue.message_count.should eq 3
          remaining = [] of String
          3.times { queue.basic_get(true) { |env| remaining << String.new(env.message.body) } }
          remaining.should eq ["m2", "m3", "m4"]
        ensure
          queue.close
        end
      end
    end
  end

  describe "Consumers concurrency" do
    it "admits at most one exclusive consumer when added concurrently", tags: "slow" do
      with_amqp_server do |s|
        with_channel(s) do |_ch|
          conn = s.connections.first.as(LavinMQ::AMQP::Client)
          server_ch = conn.channels.first.as(LavinMQ::AMQP::Channel)
          vhost = s.vhosts["/"]
          ctx = Fiber::ExecutionContext::Parallel.new("exclusive-consumers", 4)
          100.times do |i|
            name = "exclusive-race-#{i}"
            vhost.declare_queue(name, false, false)
            q = vhost.queue(name)
            consumers = Array.new(4) do |j|
              frame = AMQ::Protocol::Frame::Basic::Consume.new(server_ch.id, 0_u16, name, "c#{j}",
                false, false, true, false, AMQ::Protocol::Table.new)
              LavinMQ::AMQP::Consumer.new(server_ch, q, frame)
            end
            added = Atomic(Int32).new(0)
            wg = WaitGroup.new(consumers.size)
            consumers.each do |c|
              ctx.spawn do
                added.add(1) if q.add_consumer(c)
              ensure
                wg.done
              end
            end
            wg.wait
            added.get.should eq 1
            q.consumers.size.should eq 1
            vhost.delete_queue(name)
          end
        end
      end
    end

    it "doesn't expire a queue a consumer was added to as its TTL fired" do
      with_amqp_server do |s|
        with_channel(s) do |_ch|
          conn = s.connections.first.as(LavinMQ::AMQP::Client)
          server_ch = conn.channels.first.as(LavinMQ::AMQP::Channel)
          vhost = s.vhosts["/"]
          q = ConsumerAtExpiryQueue.create(vhost, "expiry-consumer-race",
            arguments: LavinMQ::AMQP::Table.new({"x-expires" => 50}))
          frame = AMQ::Protocol::Frame::Basic::Consume.new(server_ch.id, 0_u16, q.name, "c",
            false, false, false, false, AMQ::Protocol::Table.new)
          consumer = LavinMQ::AMQP::Consumer.new(server_ch, q, frame)
          q.late_consumer = consumer
          vhost.register_queue(q)
          should_eventually(be_nil) { q.late_consumer }
          sleep 100.milliseconds
          q.closed?.should be_false
          q.consumers.should eq [consumer]
        ensure
          q.try &.delete
        end
      end
    end

    it "doesn't auto-delete a queue a consumer was concurrently added to", tags: "slow" do
      with_amqp_server do |s|
        with_channel(s) do |_ch|
          conn = s.connections.first.as(LavinMQ::AMQP::Client)
          server_ch = conn.channels.first.as(LavinMQ::AMQP::Channel)
          vhost = s.vhosts["/"]
          ctx = Fiber::ExecutionContext::Parallel.new("auto-delete-consumers", 4)
          refused = 0
          200.times do |i|
            name = "auto-delete-race-#{i}"
            vhost.declare_queue(name, false, true)
            q = vhost.queue(name)
            first, second = Array.new(2) do |j|
              frame = AMQ::Protocol::Frame::Basic::Consume.new(server_ch.id, 0_u16, name, "c#{j}",
                false, false, false, false, AMQ::Protocol::Table.new)
              LavinMQ::AMQP::Consumer.new(server_ch, q, frame)
            end
            q.add_consumer(first)
            ready = Atomic(Int32).new(0)
            added = Atomic(Bool).new(false)
            remove = -> do
              ready.add(1)
              while ready.get < 2
                Fiber.yield
              end
              # Stagger the sides, so that each wins some of the rounds on any
              # number of threads
              (i % 4).times { Fiber.yield }
              q.rm_consumer(first)
              nil
            end
            add = -> do
              ready.add(1)
              while ready.get < 2
                Fiber.yield
              end
              begin
                q.add_consumer(second)
                added.set(true)
              rescue LavinMQ::AMQP::Queue::ClosedError
                # the last consumer left first, the queue is being auto-deleted
              end
              nil
            end
            wg = WaitGroup.new(2)
            (i.even? ? {remove, add} : {add, remove}).each do |side|
              ctx.spawn do
                side.call
              ensure
                wg.done
              end
            end
            wg.wait
            if added.get
              # The consumer was accepted, so the queue must still be serving it
              q.closed?.should be_false
              vhost.queue?(name).should be q
              q.consumers.should eq [second]
              q.delete
            else
              refused += 1
              should_eventually(be_nil) { vhost.queue?(name) }
            end
          end
          refused.should be < 200
        end
      end
    end
  end
end

describe LavinMQ::AMQP::DurableQueue do
  it "writes the .queue name file when declared, not on every start" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        ch.queue("dotqueue_once", durable: true)
      end
      path = File.join(s.vhosts["/"].queue("dotqueue_once").as(LavinMQ::AMQP::Queue).@data_dir, ".queue")
      File.read(path).should eq "dotqueue_once"
      before = File.info(path)
      s.stop
      sleep 10.milliseconds # so a rewrite would move the mtime
      restart_server(s)
      File.info(path).modification_time.should eq before.modification_time
      File.read(path).should eq "dotqueue_once"
    end
  end

  it "rewrites a .queue name file that a crash left empty" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        ch.queue("dotqueue_empty", durable: true)
      end
      path = File.join(s.vhosts["/"].queue("dotqueue_empty").as(LavinMQ::AMQP::Queue).@data_dir, ".queue")
      s.stop
      File.write(path, "")
      restart_server(s)
      File.read(path).should eq "dotqueue_empty"
    end
  end
end

private class PrepareFailQueue < LavinMQ::AMQP::Queue
  property fail_on_prepare : Int32 = 0
  @prepare_calls = 0

  def self.create(vhost : LavinMQ::VHost, name : String) : self
    new(vhost, name)
  end

  private def prepare_envelope(env : LavinMQ::Envelope, settings : Settings, no_ack : Bool) : LavinMQ::Envelope
    @prepare_calls += 1
    raise "prepare boom" if @prepare_calls == @fail_on_prepare
    super
  end
end
