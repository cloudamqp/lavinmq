require "./spec_helper"

# The paused clock doesn't move the expire timer, so wake the loop like a newly delayed message does
private def nudge_expire_loop(s : LavinMQ::Server, delay_q_name : String) : Nil
  s.vhosts["/"].queue(delay_q_name).as(LavinMQ::AMQP::Queue).@message_ttl_change.try_send?(nil)
end

describe "Delayed Message Exchange" do
  x_name = "delayed-topic"
  delay_q_name = "amq.delayed-#{x_name}"
  x_args = AMQP::Client::Arguments.new({"x-delayed-exchange" => true})

  it "should reject an exchange name that leaves no room for the delayed queue prefix" do
    with_amqp_server do |s|
      name = "x" * 244
      with_channel(s) do |ch|
        expect_raises(AMQP::Client::Channel::ClosedException, /too long/) do
          ch.exchange(name, "topic", args: x_args)
        end
      end
      s.vhosts["/"].exchange?(name).should be_nil
    end
  end

  describe "internal queue" do
    it "should use old name if dir exists" do
      with_amqp_server do |s|
        vhost = s.vhosts["/"]
        legacy_q_name = "amq.delayed.#{x_name}"
        legacy_q_dir = Digest::SHA1.hexdigest(legacy_q_name)
        data_dir = Path[vhost.data_dir]
        Dir.mkdir data_dir / legacy_q_dir

        with_channel(s) do |ch|
          ch.exchange(x_name, "topic", args: x_args)
          q = s.vhosts["/"].queue?(legacy_q_name)
          q.should_not be_nil
        end
      end
    end

    it "should be created with x-dead-letter-exchange" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          ch.exchange(x_name, "topic", args: x_args)
          q = s.vhosts["/"].queue?(delay_q_name).should_not be_nil
          dlx_exchange = q.arguments["x-dead-letter-exchange"]?.try &.as?(String)
          dlx_exchange.should eq x_name
        end
      end
    end

    it "should deny publish via amqp (default exchange)" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          # Declare exchange
          ch.exchange(x_name, "topic", args: x_args)
          ch.exchange("", delay_q_name, args: x_args)
          ch.basic_publish_confirm "test", exchange: "", routing_key: delay_q_name
          s.vhosts["/"].queue(delay_q_name).message_count.should eq 0
        end
      end
    end

    it "should rebuild index on restart", tags: "slow" do
      with_amqp_server do |s|
        # On the real clock, so only a timer armed by the restart delivers the message
        hdrs = AMQP::Client::Arguments.new({"x-delay" => 300})
        with_channel(s) do |ch|
          ex = ch.exchange(x_name, "topic", args: x_args)
          ch.queue("restart_q", durable: true).bind(ex.name, "#")
          ex.publish_confirm "test message", "rk", props: AMQP::Client::Properties.new(headers: hdrs)
          s.vhosts["/"].queue(delay_q_name).message_count.should eq 1
        end
        restart_server(s)
        wait_for { s.vhosts["/"].queue("restart_q").message_count == 1 }
        s.vhosts["/"].queue(delay_q_name).message_count.should eq 0
      end
    end

    it "should route messages that are overdue at startup" do
      with_amqp_server do |s|
        RoughTime.paused do |t|
          with_channel(s) do |ch|
            x = ch.exchange(x_name, "topic", args: x_args)
            q = ch.queue("overdue_q", durable: true)
            q.bind(x.name, "#")
            hdrs = AMQP::Client::Arguments.new({"x-delay" => 200})
            100.times do
              x.publish_confirm "test message", "rk", props: AMQP::Client::Properties.new(headers: hdrs)
            end
            s.vhosts["/"].queue(delay_q_name).message_count.should eq 100
          end
          s.stop
          t.travel(300.milliseconds)
          restart_server(s)
          wait_for { s.vhosts["/"].queue("overdue_q").message_count == 100 }
          s.vhosts["/"].queue(delay_q_name).message_count.should eq 0
        end
      end
    end

    it "keeps a released message when the vhost closes its destination" do
      with_amqp_server do |s|
        RoughTime.paused do |t|
          with_channel(s) do |ch|
            x = ch.exchange(x_name, "topic", args: x_args)
            ch.queue("dst").bind(x.name, "#")
            hdrs = AMQP::Client::Arguments.new({"x-delay" => 60_000})
            x.publish_confirm "test message", "rk", props: AMQP::Client::Properties.new(headers: hdrs)
          end
          vhost = s.vhosts["/"]
          vhost.queue("dst").close
          t.travel(61.seconds)
          vhost.@closed.@value.set(true) # closed? as in VHost#close, without waking its waiters
          begin
            vhost.queue(delay_q_name).as(LavinMQ::AMQP::DelayedExchangeQueue).expire_messages
          ensure
            vhost.@closed.@value.set(false)
          end
          restart_server(s)
          wait_for(2.seconds) { s.vhosts["/"].queue("dst").message_count == 1 }
        end
      end
    end

    # A queue closed on an error stays bound, so keeping messages for it would fill the disk
    it "drops a released message when its destination closes while the vhost runs" do
      with_amqp_server do |s|
        RoughTime.paused do |t|
          with_channel(s) do |ch|
            x = ch.exchange(x_name, "topic", args: x_args)
            ch.queue("dst").bind(x.name, "#")
            hdrs = AMQP::Client::Arguments.new({"x-delay" => 60_000})
            x.publish_confirm "test message", "rk", props: AMQP::Client::Properties.new(headers: hdrs)
          end
          vhost = s.vhosts["/"]
          vhost.queue("dst").close
          t.travel(61.seconds)
          vhost.queue(delay_q_name).as(LavinMQ::AMQP::DelayedExchangeQueue).expire_messages
          restart_server(s)
          s.vhosts["/"].queue(delay_q_name).message_count.should eq 0
          s.vhosts["/"].queue("dst").message_count.should eq 0
        end
      end
    end

    it "should rebuild index on restart with truncated segment and acked messages" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          x = ch.exchange(x_name, "topic", args: x_args)
          q = ch.queue("delayed_q")
          q.bind(x.name, "#")
          hdrs = AMQP::Client::Arguments.new({"x-delay" => 1})
          x.publish_confirm "test message", "rk", props: AMQP::Client::Properties.new(headers: hdrs)
          wait_for { s.vhosts["/"].queue("delayed_q").message_count == 1 }
        end
        # All messages in delayed queue are now expired and acked
        s.vhosts["/"].queue(delay_q_name).message_count.should eq 0
        data_dir = File.join(s.vhosts["/"].data_dir, Digest::SHA1.hexdigest(delay_q_name))

        s.stop

        # Truncate segment file mid-message, simulating a crash where
        # mmap data wasn't fully flushed to disk
        seg_file = File.join(data_dir, "msgs.0000000001")
        File.open(seg_file, "r+") { |f| f.truncate(f.size // 2) }

        restart_server(s)
        s.vhosts["/"].queue(delay_q_name).message_count.should eq 0
      end
    end

    it "indexes the messages of v4 and v5 segments" do
      with_datadir do |dir|
        message = ->(body : String, delay : Int32) do
          headers = AMQ::Protocol::Table.new({"x-delay" => delay})
          LavinMQ::Message.new(RoughTime.unix_ms, "ex", "rk", AMQ::Protocol::Properties.new(headers: headers),
            body.bytesize.to_u64, IO::Memory.new(body))
        end
        write_v4_segments(dir, [[message.call("third", 3), message.call("first", 1)], [message.call("fourth", 4)]])
        store = LavinMQ::AMQP::DelayedQueue::DelayedMessageStore.new(dir, nil)
        store.push(message.call("second", 2))
        store.close
        store = LavinMQ::AMQP::DelayedQueue::DelayedMessageStore.new(dir, nil)
        store.size.should eq 4
        bodies = Array.new(4) { String.new(store.shift_delayed?.should_not(be_nil).message.body) }
        bodies.should eq %w[first second third fourth]
        store.bytesize.should eq 0
        store.close
      end
    end

    it "should rebuild index on restart preserving valid messages despite trailing corrupt data" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          x = ch.exchange(x_name, "topic", args: x_args)
          # No consumer bound, so message stays in the delayed queue
          hdrs = AMQP::Client::Arguments.new({"x-delay" => 300_000})
          x.publish_confirm "test message", "rk", props: AMQP::Client::Properties.new(headers: hdrs)
          s.vhosts["/"].queue(delay_q_name).message_count.should eq 1
        end
        data_dir = File.join(s.vhosts["/"].data_dir, Digest::SHA1.hexdigest(delay_q_name))

        s.stop

        # Append a partial message (just a non-zero timestamp, no body),
        # simulating a crash mid-write
        seg_file = File.join(data_dir, "msgs.0000000001")
        File.open(seg_file, "a") { |f| f.write_bytes(1i64, IO::ByteFormat::SystemEndian) }

        restart_server(s)
        s.vhosts["/"].queue(delay_q_name).message_count.should eq 1
      end
    end
  end

  q_name = "delayed_q"
  it "should delay 1 message" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        x = ch.exchange(x_name, "topic", args: x_args)
        q = ch.queue(q_name)
        q.bind(x.name, "#")
        hdrs = AMQP::Client::Arguments.new({"x-delay" => 1})
        x.publish "test message", "rk", props: AMQP::Client::Properties.new(headers: hdrs)
        queue = s.vhosts["/"].queue(q_name)
        queue.message_count.should eq 0
        wait_for { queue.message_count == 1 }
        queue.message_count.should eq 1
      end
    end
  end

  q_name = "delayed_q"
  it "should delay 2 messages" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        x = ch.exchange(x_name, "topic", args: x_args)
        q = ch.queue(q_name)
        q.bind(x.name, "#")
        hdrs = AMQP::Client::Arguments.new({"x-delay" => 1})
        x.publish "test message 1", "rk", props: AMQP::Client::Properties.new(headers: hdrs)
        x.publish "test message 2", "rk", props: AMQP::Client::Properties.new(headers: hdrs)
        queue = s.vhosts["/"].queue(q_name)
        queue.message_count.should eq 0
        wait_for { queue.message_count == 2 }
        queue.message_count.should eq 2
        q.get(no_ack: true).try(&.body_io.to_s).should eq("test message 1")
        q.get(no_ack: true).try(&.body_io.to_s).should eq("test message 2")
      end
    end
  end

  it "should deliver in correct order" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        x = ch.exchange(x_name, "topic", args: x_args)
        q = ch.queue(q_name)
        q.bind(x.name, "#")
        RoughTime.paused do |t|
          hdrs = AMQP::Client::Arguments.new({"x-delay" => 300})
          x.publish "delay-long", "rk", props: AMQP::Client::Properties.new(headers: hdrs)
          hdrs = AMQP::Client::Arguments.new({"x-delay" => 1})
          x.publish_confirm "delay-short", "rk", props: AMQP::Client::Properties.new(headers: hdrs)
          queue = s.vhosts["/"].queue(q_name)
          queue.message_count.should eq 0
          t.travel 100.milliseconds
          wait_for { nudge_expire_loop(s, delay_q_name); queue.message_count >= 1 }
          q.get(no_ack: true).try(&.body_io.to_s).should eq("delay-short")
          t.travel 300.milliseconds
          wait_for { nudge_expire_loop(s, delay_q_name); queue.message_count == 1 }
          q.get(no_ack: true).try(&.body_io.to_s).should eq("delay-long")
        end
      end
    end
  end

  it "should re-arm the expire timer for the next message on the real clock" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        x = ch.exchange(x_name, "topic", args: x_args)
        q = ch.queue(q_name)
        q.bind(x.name, "#")
        {150, 50}.each do |delay|
          hdrs = AMQP::Client::Arguments.new({"x-delay" => delay})
          x.publish_confirm delay.to_s, "rk", props: AMQP::Client::Properties.new(headers: hdrs)
        end
        queue = s.vhosts["/"].queue(q_name)
        wait_for { queue.message_count == 2 }
        q.get(no_ack: true).try(&.body_io.to_s).should eq("50")
        q.get(no_ack: true).try(&.body_io.to_s).should eq("150")
      end
    end
  end

  it "should deliver based on when message is to expire", tags: "slow" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        x = ch.exchange(x_name, "topic", args: x_args)
        q = ch.queue(q_name)
        q.bind(x.name, "#")
        queue = s.vhosts["/"].queue(q_name)
        # With the clock paused, what's due at each step doesn't depend on runner speed
        RoughTime.paused do |t|
          # Publish three message with delay 3000ms, 2000ms, 1000ms
          3.downto(1) do |i|
            delay = i * 1000
            hdrs = AMQP::Client::Arguments.new({"x-delay" => delay})
            x.publish_confirm delay.to_s, "rk", props: AMQP::Client::Properties.new(headers: hdrs)
            Fiber.yield
          end
          # at 1.5 seconds only the message with delay 1000ms is due
          t.travel 1.5.seconds
          wait_for { nudge_expire_loop(s, delay_q_name); queue.message_count >= 1 }
          queue.message_count.should eq 1
          # publish another message, due at 2.2s, between the 2000ms and 3000ms messages
          hdrs = AMQP::Client::Arguments.new({"x-delay" => 700})
          x.publish_confirm "700", "rk", props: AMQP::Client::Properties.new(headers: hdrs)
          t.travel 0.6.seconds # 2.1s
          wait_for { nudge_expire_loop(s, delay_q_name); queue.message_count >= 2 }
          queue.message_count.should eq 2
          t.travel 0.2.seconds # 2.3s
          wait_for { nudge_expire_loop(s, delay_q_name); queue.message_count >= 3 }
          queue.message_count.should eq 3
          t.travel 0.8.seconds # 3.1s
          wait_for { nudge_expire_loop(s, delay_q_name); queue.message_count >= 4 }
          queue.message_count.should eq 4
        end
        expected = %w[1000 2000 700 3000]
        expected.each do |expected_delay|
          queue.basic_get(no_ack: true) do |env|
            String.new(env.message.body).should eq expected_delay
          end
        end
      end
    end
  end

  it "should support x-delayed-message as exchange type" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        xdm_args = AMQP::Client::Arguments.new({"x-delayed-type" => "topic"})
        x = ch.exchange(x_name, "x-delayed-message", args: xdm_args)
        q = ch.queue(q_name)
        q.bind(x.name, "rk")
        hdrs = AMQP::Client::Arguments.new({"x-delay" => 5})
        x.publish "test message", "rk", props: AMQP::Client::Properties.new(headers: hdrs)
        queue = s.vhosts["/"].queue(q_name)
        queue.message_count.should eq 0
        wait_for { queue.message_count == 1 }
        queue.message_count.should eq 1
      end
    end
  end

  it "should not set dead letter headers" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        x = ch.exchange(x_name, "topic", args: x_args)
        q = ch.queue(q_name)
        q.bind(x.name, "#")

        hdrs = AMQP::Client::Arguments.new({
          "x-delay"                   => 100,
          "x-dead-letter-exchange"    => "amq.fanout",
          "x-dead-letter-routing-key" => "dead-lettered",
        })
        x.publish "delay", "rk", props: AMQP::Client::Properties.new(headers: hdrs)

        msgs = Channel(AMQP::Client::DeliverMessage).new
        q.subscribe { |msg| msgs.send msg }
        msg = msgs.receive
        headers = msg.properties.headers.should_not be_nil
        header_keys = headers.to_h.keys
        header_keys.should_not contain "x-first-death-reason"
        header_keys.should_not contain "x-first-death-queue"
        header_keys.should_not contain "x-first-death-exchange"
        header_keys.should_not contain "x-death"
      end
    end
  end

  it "should always use x-dead-letter-exchange when expiring the message" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        x = ch.exchange(x_name, "topic", args: x_args)
        q = ch.queue(q_name)
        q.bind(x.name, "#")
        ex = s.vhosts["/"].exchange(x_name).as(LavinMQ::AMQP::Exchange)

        delayed_q = ex.@delayed_queue.should_not be_nil

        msgs = Channel(AMQP::Client::DeliverMessage).new
        q.subscribe { |msg| msgs.send msg }

        props = AMQP::Client::Properties.new(
          headers: AMQP::Client::Arguments.new({
            "x-delay" => 100,
          }),
        )

        # "Publish" direct to the delayed queue which leaves exchange empty
        delayed_q.delay(LavinMQ::Message.new("", delayed_q.name, "foo", props))

        # Wait for the message to be expired. Just receiving it actually verifies that
        # exchange has been set to x-dead-letter-exchange
        select
        when msg = msgs.receive
          msg.exchange.should eq x_name
        when timeout 3.second
          msgs.close
          ch.close
          raise "x-dead-letter-exchange not sent, message is looping?"
        end
      end
    end
  end

  it "fails without hanging the publisher when the expire loop hits data it can't read" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        x = ch.exchange(x_name, "topic", args: x_args)
        # Long delay so the message stays parked in the internal delayed queue
        hdrs = AMQP::Client::Arguments.new({"x-delay" => 600_000})
        x.publish_confirm "test message", "rk", props: AMQP::Client::Properties.new(headers: hdrs)
      end
      queue = s.vhosts["/"].queue(delay_q_name).as(LavinMQ::AMQP::DelayedExchangeQueue)
      queue.message_count.should eq 1

      store = queue.@msg_store.as(LavinMQ::AMQP::DelayedQueue::DelayedMessageStore)
      seg_id = store.@segments.first_key
      requeued = store.@requeued.as(LavinMQ::AMQP::DelayedQueue::DelayedMessageStore::DelayedRequeuedStore)

      # Insert an index entry pointing past the segment data with an already-elapsed
      # expire_at, so the expire loop reads it first and BytesMessage.from_bytes raises
      # a MessageStore::Error (simulating a corrupt/truncated delayed segment).
      bad_sp = LavinMQ::SegmentPosition.new(seg_id, 100_000_000u32, 0u32)
      requeued.insert(bad_sp, 0i64)

      # Wake the expire loop so it processes the (now-expired) bogus entry
      queue.@message_ttl_change.send(nil)

      # The read error pauses the queue: the release fiber waits for a resume
      wait_for { queue.state.failed? }
      queue.state.should eq LavinMQ::QueueState::Failed
      queue.closed?.should be_false
      queue.message_expire_fiber_active?.should be_true

      # Delayed publishes are refused, so nacked, without blocking the publisher
      msg = LavinMQ::Message.new("", queue.name, "after-error")
      done = Channel(Bool).new
      spawn { done.send(queue.delay(msg)) }
      select
      when result = done.receive
        result.should be_false
      when timeout 2.seconds
        fail "delay() blocked the publisher of a paused queue"
      end
      queue.message_count.should eq 1

      # Refused, the entry still can't be read
      expect_raises(LavinMQ::Error::PreconditionFailed, /can't be resumed/) { queue.resume! }
      queue.state.failed?.should be_true
    end
  end

  it "releases nothing while its queue is paused" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        x = ch.exchange(x_name, "topic", args: x_args)
        ch.queue("delayed-paused-target").bind(x.name, "#")
        target = s.vhosts["/"].queue("delayed-paused-target")
        queue = s.vhosts["/"].queue(delay_q_name)
        queue.pause!
        hdrs = AMQP::Client::Arguments.new({"x-delay" => 50})
        x.publish_confirm "m", "rk", props: AMQP::Client::Properties.new(headers: hdrs)
        sleep 300.milliseconds
        target.message_count.should eq 0
        queue.resume!
        should_eventually(eq 1) { target.message_count }
      end
    end
  end

  it "releases nothing that was already due to be released when its queue is paused" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        x = ch.exchange(x_name, "topic", args: x_args)
        ch.queue("delayed-armed-target").bind(x.name, "#")
        target = s.vhosts["/"].queue("delayed-armed-target")
        queue = s.vhosts["/"].queue(delay_q_name)
        hdrs = AMQP::Client::Arguments.new({"x-delay" => 300})
        x.publish_confirm "m", "rk", props: AMQP::Client::Properties.new(headers: hdrs)
        sleep 50.milliseconds # the release loop waits for the delay
        queue.pause!
        sleep 500.milliseconds
        target.message_count.should eq 0
        queue.resume!
        should_eventually(eq 1) { target.message_count }
      end
    end
  end

  it "nacks a delayed publish when the internal queue is closed" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        x = ch.exchange(x_name, "topic", args: x_args)
        ex = s.vhosts["/"].exchange(x_name).as(LavinMQ::AMQP::Exchange)
        ex.@delayed_queue.should_not(be_nil).close
        hdrs = AMQP::Client::Arguments.new({"x-delay" => 1000})
        x.publish_confirm("test message", "rk", props: AMQP::Client::Properties.new(headers: hdrs)).should be_false
        ex.publish_out_count.should eq 0
      end
    end
  end

  it "should prevent binding delayed exchange to its own internal queue" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        ch.exchange(x_name, "topic", args: x_args)
        # The internal delayed queue should exist
        internal_queue = s.vhosts["/"].queue?(delay_q_name)
        internal_queue.should_not be_nil

        # Attempting to bind to an internal queue should raise an error
        expect_raises(AMQP::Client::Channel::ClosedException, /ACCESS_REFUSED/) do
          ch.queue_bind(delay_q_name, x_name, "#")
        end
      end
    end
  end

  # Verify that a message isn't routed to the internal queue
  it "should not route messages to its own internal queue even if bound" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        x = ch.exchange(x_name, "topic", args: x_args)
        # Queue that should receive messages
        q = ch.queue(q_name)
        q.bind(x.name, "#")

        # Publish a message without delay (should route normally)
        x.publish "test message", "test.routing.key"

        # Message should reach the bound queue, not create a loop
        queue = s.vhosts["/"].queue(q_name)
        wait_for { queue.message_count == 1 }
        queue.message_count.should eq 1

        # Internal delayed queue should remain empty
        internal_queue = s.vhosts["/"].queue(delay_q_name)
        internal_queue.message_count.should eq 0
      end
    end
  end
end
