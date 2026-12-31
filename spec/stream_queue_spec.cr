require "./spec_helper"
require "./../src/lavinmq/amqp/queue"

module StreamSpecHelpers
  def self.publish(s, queue_name, nr_of_messages)
    args = {"x-queue-type": "stream"}
    with_channel(s) do |ch|
      q = ch.queue(queue_name, args: AMQP::Client::Arguments.new(args))
      nr_of_messages.times { |i| q.publish "m#{i}" }
    end
  end

  def self.consume_one(s, queue_name, c_tag, c_args = AMQP::Client::Arguments.new)
    args = {"x-queue-type": "stream"}
    with_channel(s) do |ch|
      ch.prefetch 1
      q = ch.queue(queue_name, args: AMQP::Client::Arguments.new(args))
      msgs = Channel(AMQP::Client::DeliverMessage).new
      q.subscribe(no_ack: false, tag: c_tag, args: c_args) do |msg|
        msgs.send msg
        msg.ack
      end
      msgs.receive
    end
  end

  # Resident kB of the mapping of `path` in this process, from /proc/self/smaps
  def self.mapped_rss_kb(path : String) : Int32
    in_mapping = false
    File.each_line("/proc/self/smaps") do |line|
      if line.ends_with?(path)
        in_mapping = true
      elsif in_mapping && line.starts_with?("Rss:")
        return line.split[1].to_i
      end
    end
    fail("No mapping found for #{path}")
  end

  T0 = Time.unix(1_700_000_000)

  # Pushes `count` messages to `store`, the i:th (0-based) published at T0 + i seconds
  def self.push(store, count, bodysize = 10, headers = nil) : Array(LavinMQ::SegmentPosition)
    Array.new(count) do |i|
      ts = (T0 + i.seconds).to_unix_ms
      props = AMQ::Protocol::Properties.new(headers: headers)
      store.push LavinMQ::Message.new(ts, "e", "k", props, bodysize.to_u64, IO::Memory.new("a" * bodysize))
    end
  end

  def self.offset_from_headers(headers)
    if headers
      headers["x-stream-offset"].as(Int64)
    else
      fail("No headers found")
    end
  end
end

describe LavinMQ::AMQP::Stream do
  stream_queue_args = LavinMQ::AMQP::Table.new({"x-queue-type": "stream"})

  describe "Arguments" do
    it "should refuse the retry arguments" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          expect_raises(AMQP::Client::Channel::ClosedException, /x-delayed-retry-min/) do
            ch.queue("stream-retry-args", args: AMQP::Client::Arguments.new({
              "x-queue-type"        => "stream",
              "x-delayed-retry-min" => 1000,
            }))
          end
        end
      end
    end
  end

  describe "Purge" do
    it "purges nothing from a store that closed while the purge waited for the lock" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("purge-closing-stream", args: AMQP::Client::Arguments.new({"x-queue-type" => "stream"}))
          q.publish_confirm "x"
        end
        q = s.vhosts["/"].queue("purge-closing-stream")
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

  describe "Requeue" do
    it "should not requeue messages into the store on channel close" do
      with_amqp_server do |s|
        StreamSpecHelpers.publish(s, "stream-close-requeue", 2)
        with_channel(s) do |ch|
          ch.prefetch 1
          q = ch.queue("stream-close-requeue", args: AMQP::Client::Arguments.new({"x-queue-type": "stream"}))
          msgs = Channel(AMQP::Client::DeliverMessage).new
          q.subscribe(no_ack: false) do |msg|
            msgs.send msg
          end
          msgs.receive
        end
        sleep 50.milliseconds
        sq = s.vhosts["/"].queue("stream-close-requeue")
        sq.message_count.should eq 2
      end
    end
  end

  describe "Consume" do
    it "should get message with offset 2" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("pub_and_consume", args: stream_queue_args)
          10.times { |i| q.publish "m#{i}" }
          ch.prefetch 1
          msgs = Channel(AMQP::Client::DeliverMessage).new
          q.subscribe(no_ack: false, args: AMQP::Client::Arguments.new({"x-stream-offset": 2})) do |msg|
            msgs.send msg
          end
          msg = msgs.receive
          msg.properties.headers.should eq LavinMQ::AMQP::Table.new({"x-stream-offset": 2})
          msg.body_io.to_s.should eq "m1"
        end
      end
    end

    it "should get same nr of messages as published" do
      with_amqp_server do |s|
        with_channel(s) do |ch2|
          q = ch2.queue("pub_and_consume_2", args: stream_queue_args)
          10.times { |i| q.publish "m#{i}" }
          ch2.prefetch 1
          msgs = Channel(AMQP::Client::DeliverMessage).new
          q.subscribe(no_ack: false, args: AMQP::Client::Arguments.new({"x-stream-offset": 0})) do |msg|
            msgs.send(msg)
            msg.ack
          end
          10.times do
            msgs.receive
          end
        end
      end
    end

    it "should be able to consume multiple times" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("pub_and_consume_3", args: stream_queue_args)
          10.times { |i| q.publish "m#{i}" }
          msgs = Channel(AMQP::Client::DeliverMessage).new(20)
          ch.prefetch 1
          2.times do
            q.subscribe(no_ack: false, args: AMQP::Client::Arguments.new({"x-stream-offset": 0})) do |msg|
              msgs.send(msg)
              msg.ack
            end
          end
          20.times do
            msgs.receive
          end
        end
      end
    end

    it "consumer gets new messages as they arrive" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          ch.prefetch 1
          args = {"x-queue-type": "stream"}
          q = ch.queue("stream-consume", args: AMQP::Client::Arguments.new(args))
          q.publish "1"
          msgs = Channel(AMQP::Client::DeliverMessage).new
          q.subscribe(no_ack: false) do |msg|
            msg.ack
            msgs.send(msg)
          end
          msgs.receive.body_io.to_s.should eq "1"
          q.publish "2"
          msgs.receive.body_io.to_s.should eq "2"
        end
      end
    end

    it "multiple consumers get new messages immediately as they arrive" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          ch.prefetch 1
          args = {"x-queue-type": "stream"}
          q = ch.queue("stream-consume-multiple", args: AMQP::Client::Arguments.new(args))

          # Publish an initial message
          q.publish "initial"

          # Set up two consumers
          consumer1_msgs = Channel(AMQP::Client::DeliverMessage).new
          consumer2_msgs = Channel(AMQP::Client::DeliverMessage).new

          # Consumer 1 starts from the beginning
          q.subscribe(no_ack: false, tag: "consumer1", args: AMQP::Client::Arguments.new({"x-stream-offset": 0})) do |msg|
            msg.ack
            consumer1_msgs.send(msg)
          end

          # Consumer 2 starts from the beginning as well
          q.subscribe(no_ack: false, tag: "consumer2", args: AMQP::Client::Arguments.new({"x-stream-offset": 0})) do |msg|
            msg.ack
            consumer2_msgs.send(msg)
          end

          # Both consumers should receive the initial message
          consumer1_msgs.receive.body_io.to_s.should eq "initial"
          consumer2_msgs.receive.body_io.to_s.should eq "initial"

          # Publish a new message
          q.publish "new_message"

          # Both consumers should immediately receive the new message
          # Use select with timeout to detect if messages aren't delivered immediately
          received_count = 0
          timeout = 2.seconds

          select
          when msg1 = consumer1_msgs.receive
            msg1.body_io.to_s.should eq "new_message"
            received_count += 1
          when timeout(timeout)
            fail("Consumer 1 didn't receive new message within #{timeout}")
          end

          select
          when msg2 = consumer2_msgs.receive
            msg2.body_io.to_s.should eq "new_message"
            received_count += 1
          when timeout(timeout)
            fail("Consumer 2 didn't receive new message within #{timeout}")
          end

          received_count.should eq 2
        end
      end
    end

    it "reproduces bug: second consumer doesn't get immediate delivery" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          ch.prefetch 1
          args = {"x-queue-type": "stream"}
          q = ch.queue("stream-bug-test", args: AMQP::Client::Arguments.new(args))

          # Set up two consumers that both start from "next" (end of stream)
          consumer1_msgs = Channel(AMQP::Client::DeliverMessage).new
          consumer2_msgs = Channel(AMQP::Client::DeliverMessage).new

          # Both consumers start from the next offset (waiting for new messages)
          q.subscribe(no_ack: false, tag: "consumer1", args: AMQP::Client::Arguments.new({"x-stream-offset": "next"})) do |msg|
            msg.ack
            consumer1_msgs.send(msg)
          end

          q.subscribe(no_ack: false, tag: "consumer2", args: AMQP::Client::Arguments.new({"x-stream-offset": "next"})) do |msg|
            msg.ack
            consumer2_msgs.send(msg)
          end

          # Small delay to ensure consumers are ready
          sleep 0.1.seconds

          # Publish a new message - both consumers should receive it immediately
          q.publish "test_message"

          # Test with a short timeout - both should receive within 1 second
          timeout = 1.seconds

          # Check consumer 1
          select
          when msg1 = consumer1_msgs.receive
            msg1.body_io.to_s.should eq "test_message"
          when timeout(timeout)
            fail("Consumer 1 failed to receive new message")
          end

          # Check consumer 2
          select
          when msg2 = consumer2_msgs.receive
            msg2.body_io.to_s.should eq "test_message"
          when timeout(timeout)
            fail("Consumer 2 failed to receive new message")
          end
        end
      end
    end
  end

  it "consume from timestamp offset across segment boundary", tags: "slow" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        q = ch.queue("stream-ts-across-segments", args: stream_queue_args)
        # Half-segment payload so each publish lands in its own segment.
        data = Bytes.new(LavinMQ::Config.instance.segment_size // 2)
        RoughTime.paused do |t|
          q.publish_confirm data
          # Move the clock > 1s so the two messages land in distinct whole seconds
          t.travel 1.02.seconds
          q.publish_confirm data
        end
        # Derive target from msg1's stored timestamp; Time.utc here could race the
        # coarse clock and land inside segment 2's bucket, hanging the consumer.
        store = s.vhosts["/"].queue("stream-ts-across-segments").as(LavinMQ::AMQP::Stream).stream_msg_store
        msg1_ts = store.@segment_last_ts.values.first
        target_time = Time.unix(msg1_ts // 1000 + 1)
        ch.prefetch 1
        msgs = Channel(AMQP::Client::DeliverMessage).new
        q.subscribe(no_ack: false, args: AMQP::Client::Arguments.new({"x-stream-offset": target_time})) do |msg|
          msgs.send msg
          msg.ack
        end
        msg = msgs.receive
        StreamSpecHelpers.offset_from_headers(msg.properties.headers).should eq 2
      end
    end
  end

  it "wakes a consumer at the end of the stream after publishes whose segment couldn't be created" do
    with_amqp_server do |s|
      body = "a" * (LavinMQ::Config.instance.segment_size // 2)
      with_channel(s) do |ch|
        ch.prefetch 1
        q = ch.queue("no-segment", args: stream_queue_args)
        q.publish_confirm(body).should be_true
        stream = s.vhosts["/"].queue("no-segment").as(LavinMQ::AMQP::Stream)
        offsets = Channel(Int64).new(4)
        q.subscribe(no_ack: false, args: AMQP::Client::Arguments.new({"x-stream-offset" => "first"})) do |msg|
          offsets.send StreamSpecHelpers.offset_from_headers(msg.properties.headers)
          msg.ack
        end
        offsets.receive.should eq 1
        # Waiting for a new message
        wait_for { stream.unacked_count.zero? }
        # MFile can't open a directory, as when out of file descriptors
        next_segment = File.join(stream.@data_dir, "msgs.0000000002")
        Dir.mkdir(next_segment)
        3.times do
          expect_raises(File::Error) { stream.publish(LavinMQ::Message.new("", "no-segment", body)) }
        end
        Dir.delete(next_segment)
        q.publish_confirm(body).should be_true
        select
        when offset = offsets.receive then offset.should eq 2
        when timeout(5.seconds) then fail "the consumer wasn't woken"
        end
      end
    end
  end

  describe "deliver loop scheduling" do
    it "yields to other fibers after yield_each_delivered_bytes during a replay" do
      config = LavinMQ::Config.instance
      original = config.yield_each_delivered_bytes
      config.yield_each_delivered_bytes = 4096
      msg_count = 150
      body = Bytes.new(512)
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("stream-yield-bytes", args: stream_queue_args)
          msg_count.times { q.publish_confirm body }
          stream = s.vhosts["/"].queue("stream-yield-bytes").as(LavinMQ::AMQP::Stream)

          # Sample the consumer's offset every time this fiber gets scheduled.
          # It can only observe an offset in the middle of the replay if the
          # deliver loop yields before it has pushed every message.
          observed = Array(Int64).new
          done = false
          spawn(name: "offset sampler") do
            until done
              if consumer = stream.consumers.first?.as?(LavinMQ::AMQP::StreamConsumer)
                observed << consumer.cursor.offset
              end
              Fiber.yield
            end
          end

          ch.prefetch 1000
          all_received = Channel(Nil).new
          first_offset = 0_i64
          last_offset = 0_i64
          received = 0
          q.subscribe(no_ack: false, args: AMQP::Client::Arguments.new({"x-stream-offset": "first"})) do |msg|
            offset = StreamSpecHelpers.offset_from_headers(msg.properties.headers)
            first_offset = offset if received.zero?
            last_offset = offset
            msg.ack
            received += 1
            all_received.send(nil) if received == msg_count
          end
          all_received.receive
          done = true

          observed.any? { |o| first_offset < o < last_offset }.should be_true
        end
      end
    ensure
      LavinMQ::Config.instance.yield_each_delivered_bytes = original.not_nil!("original config value not saved")
    end

    it "yields to other fibers while scanning past filtered-out messages" do
      # The deliver loop yields every 32_768 iterations, so scan far enough
      # for it to yield more than once regardless of scheduling order.
      skipped = 70_000
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("stream-yield-filtered", args: stream_queue_args)
          skipped.times { q.publish "skip" }
          headers = AMQP::Client::Arguments.new({"x-stream-filter-value": "wanted"})
          q.publish_confirm "deliver", props: AMQP::Client::Properties.new(headers: headers)
          stream = s.vhosts["/"].queue("stream-yield-filtered").as(LavinMQ::AMQP::Stream)

          # Nothing is delivered while the deliver loop scans past the
          # filtered-out messages, so only a voluntary yield lets this fiber
          # observe an offset in the middle of the scan.
          observed = Array(Int64).new
          done = false
          spawn(name: "offset sampler") do
            until done
              if consumer = stream.consumers.first?.as?(LavinMQ::AMQP::StreamConsumer)
                observed << consumer.cursor.offset
              end
              Fiber.yield
            end
          end

          ch.prefetch 1
          msgs = Channel(AMQP::Client::DeliverMessage).new
          args = AMQP::Client::Arguments.new({"x-stream-offset": "first", "x-stream-filter": "wanted"})
          q.subscribe(no_ack: false, args: args) do |msg|
            msgs.send msg
            msg.ack
          end
          msg = msgs.receive
          done = true

          StreamSpecHelpers.offset_from_headers(msg.properties.headers).should eq skipped + 1
          observed.any? { |o| 1 < o <= skipped }.should be_true
        end
      end
    end
  end

  describe "x-stream-offset negative integer" do
    it "delivers the last N messages" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("neg-offset-last-n", args: stream_queue_args)
          200.times { |i| q.publish "m#{i}" }
          ch.prefetch 100
          msgs = Channel(AMQP::Client::DeliverMessage).new(100)
          q.subscribe(no_ack: false, args: AMQP::Client::Arguments.new({"x-stream-offset": -100})) do |msg|
            msgs.send(msg)
            msg.ack
          end
          received = Array(AMQP::Client::DeliverMessage).new
          100.times { received << msgs.receive }
          StreamSpecHelpers.offset_from_headers(received.first.properties.headers).should eq 101
          StreamSpecHelpers.offset_from_headers(received.last.properties.headers).should eq 200
        end
      end
    end

    it "continues with new messages after delivering the last N messages" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("neg-offset-continues", args: stream_queue_args)
          5.times { |i| q.publish "m#{i}" }
          ch.prefetch 10
          msgs = Channel(AMQP::Client::DeliverMessage).new(4)
          q.subscribe(no_ack: false, args: AMQP::Client::Arguments.new({"x-stream-offset": -3})) do |msg|
            msgs.send(msg)
            msg.ack
          end

          received = Array(AMQP::Client::DeliverMessage).new
          3.times { received << msgs.receive }
          received.map { |msg| StreamSpecHelpers.offset_from_headers(msg.properties.headers) }.should eq [3_i64, 4_i64, 5_i64]
          received.map(&.body_io.to_s).should eq ["m2", "m3", "m4"]

          q.publish "m5"
          select
          when msg = msgs.receive
            StreamSpecHelpers.offset_from_headers(msg.properties.headers).should eq 6
            msg.body_io.to_s.should eq "m5"
          when timeout(1.second)
            fail("Consumer did not continue with the next stream message")
          end
        end
      end
    end

    it "clamps to oldest available when stream has fewer messages than requested" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("neg-offset-underflow", args: stream_queue_args)
          30.times { |i| q.publish "m#{i}" }
          ch.prefetch 30
          msgs = Channel(AMQP::Client::DeliverMessage).new(30)
          q.subscribe(no_ack: false, args: AMQP::Client::Arguments.new({"x-stream-offset": -100})) do |msg|
            msgs.send(msg)
            msg.ack
          end
          received = Array(AMQP::Client::DeliverMessage).new
          30.times { received << msgs.receive }
          StreamSpecHelpers.offset_from_headers(received.first.properties.headers).should eq 1
          StreamSpecHelpers.offset_from_headers(received.last.properties.headers).should eq 30
        end
      end
    end

    it "waits for new messages from the next offset when the stream is empty" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("neg-offset-empty", args: stream_queue_args)
          ch.prefetch 1
          msgs = Channel(AMQP::Client::DeliverMessage).new
          q.subscribe(no_ack: false, args: AMQP::Client::Arguments.new({"x-stream-offset": -100})) do |msg|
            msgs.send(msg)
            msg.ack
          end
          q.publish "m"
          msg = msgs.receive
          StreamSpecHelpers.offset_from_headers(msg.properties.headers).should eq 1
          msg.body_io.to_s.should eq "m"
        end
      end
    end

    it "x-stream-offset=-1 delivers only the latest message" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("neg-offset-one", args: stream_queue_args)
          5.times { |i| q.publish "m#{i}" }
          ch.prefetch 1
          msgs = Channel(AMQP::Client::DeliverMessage).new
          q.subscribe(no_ack: false, args: AMQP::Client::Arguments.new({"x-stream-offset": -1})) do |msg|
            msgs.send(msg)
            msg.ack
          end
          msg = msgs.receive
          StreamSpecHelpers.offset_from_headers(msg.properties.headers).should eq 5
          msg.body_io.to_s.should eq "m4"
        end
      end
    end

    it "delivers remaining messages when older segments have been dropped" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = {"x-queue-type": "stream", "x-max-length": 1}
          q = ch.queue("neg-offset-after-drop", args: AMQP::Client::Arguments.new(args))
          data = Bytes.new(LavinMQ::Config.instance.segment_size)
          3.times { q.publish_confirm data }
          # The second segment is kept: dropping it would go below max-length
          q.message_count.should eq 2
          ch.prefetch 1
          msgs = Channel(AMQP::Client::DeliverMessage).new
          q.subscribe(no_ack: false, args: AMQP::Client::Arguments.new({"x-stream-offset": -100})) do |msg|
            msgs.send(msg)
            msg.ack
          end
          msg = msgs.receive
          StreamSpecHelpers.offset_from_headers(msg.properties.headers).should eq 2
        end
      end
    end

    it "anchors to the end of the restored stream after a restart" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("neg-offset-restart", args: stream_queue_args)
          200.times { |i| q.publish_confirm "m#{i}" }
        end

        # The last offset is rebuilt from the segments on boot; a negative
        # offset resolved against a stale or zeroed one would replay the whole
        # stream instead of its tail.
        restart_server(s)

        with_channel(s) do |ch|
          q = ch.queue("neg-offset-restart", args: stream_queue_args)
          ch.prefetch 100
          msgs = Channel(AMQP::Client::DeliverMessage).new(100)
          q.subscribe(no_ack: false, args: AMQP::Client::Arguments.new({"x-stream-offset": -100})) do |msg|
            msgs.send(msg)
            msg.ack
          end
          received = Array(AMQP::Client::DeliverMessage).new
          100.times { received << msgs.receive }
          StreamSpecHelpers.offset_from_headers(received.first.properties.headers).should eq 101
          StreamSpecHelpers.offset_from_headers(received.last.properties.headers).should eq 200
        end
      end
    end

    it "clamps Int64::MIN to the oldest available message" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("neg-offset-min", args: stream_queue_args)
          q.publish_confirm "m"
          ch.prefetch 1
          msgs = Channel(AMQP::Client::DeliverMessage).new
          q.subscribe(no_ack: false, args: AMQP::Client::Arguments.new({"x-stream-offset": Int64::MIN})) do |msg|
            msgs.send(msg)
            msg.ack
          end
          msg = msgs.receive
          StreamSpecHelpers.offset_from_headers(msg.properties.headers).should eq 1
          msg.body_io.to_s.should eq "m"
        end
      end
    end
  end

  describe "Expiration" do
    it "segments should be removed if max-length set" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = {"x-queue-type": "stream", "x-max-length": 1}
          q = ch.queue("stream-max-length", args: AMQP::Client::Arguments.new(args))
          data = Bytes.new(LavinMQ::Config.instance.segment_size)
          3.times { q.publish_confirm data }
          # Never drops below the limit, so the newest full segment is kept
          q.message_count.should eq 2
        end
      end
    end

    it "segments should be removed if max-length-bytes set" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = {"x-queue-type": "stream", "x-max-length-bytes": 1}
          q = ch.queue("stream-max-length-bytes", args: AMQP::Client::Arguments.new(args))
          data = Bytes.new(LavinMQ::Config.instance.segment_size)
          3.times { q.publish_confirm data }
          # Never drops below the limit, so the newest full segment is kept
          q.message_count.should eq 2
        end
      end
    end

    it "segments should be removed if max-age set", tags: "slow" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = {"x-queue-type": "stream", "x-max-age": "1s"}
          q = ch.queue("stream-max-age", args: AMQP::Client::Arguments.new(args))
          data = Bytes.new(LavinMQ::Config.instance.segment_size)
          RoughTime.paused do |t|
            2.times { q.publish_confirm data }
            t.travel 1.02.seconds
            q.publish_confirm data
            q.message_count.should eq 1
          end
        end
      end
    end

    it "removes segments on publish if max-age policy is set", tags: "slow" do
      with_amqp_server do |s|
        s.vhosts["/"].add_policy("max", "stream-max-age-policy", "queues", {"max-age" => JSON::Any.new("1s")}, 0i8)
        with_channel(s) do |ch|
          args = {"x-queue-type": "stream", "x-max-age": "1M"}
          q = ch.queue("stream-max-age-policy", args: AMQP::Client::Arguments.new(args))
          data = Bytes.new(LavinMQ::Config.instance.segment_size)
          RoughTime.paused do |t|
            2.times { q.publish_confirm data }
            t.travel 1.02.seconds
            q.publish_confirm data
            q.message_count.should eq 1
          end
        end
      end
    end

    it "removes segments when max-age policy is applied", tags: "slow" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = {"x-queue-type": "stream", "x-max-age": "1M"}
          q = ch.queue("stream-max-age-policy", args: AMQP::Client::Arguments.new(args))
          data = Bytes.new(LavinMQ::Config.instance.segment_size)
          RoughTime.paused do |t|
            2.times { q.publish_confirm data }
            q.message_count.should eq 2
            t.travel 1.02.seconds
            s.vhosts["/"].add_policy("max", "stream-max-age-policy", "queues", {"max-age" => JSON::Any.new("1s")}, 0i8)
            # The policy is applied by a spawned fiber, and must see the paused clock
            should_eventually(eq 1) { q.message_count }
          end
        end
      end
    end

    it "applies a relaxed max-age when a policy is edited to a larger value" do
      with_amqp_server do |s|
        s.vhosts["/"].add_policy("max", "stream-max-age-relax", "queues", {"max-age" => JSON::Any.new("1s")}, 0i8)
        with_channel(s) do |ch|
          args = {"x-queue-type": "stream"}
          ch.queue("stream-max-age-relax", args: AMQP::Client::Arguments.new(args))
          stream = s.vhosts["/"].queue("stream-max-age-relax").as(LavinMQ::AMQP::Stream)
          wait_for { stream.stream_msg_store.max_age == 1.second }
          s.vhosts["/"].add_policy("max", "stream-max-age-relax", "queues", {"max-age" => JSON::Any.new("1h")}, 0i8)
          wait_for { stream.stream_msg_store.max_age == 1.hour }
        end
      end
    end

    it "clears max-age when a policy is deleted" do
      with_amqp_server do |s|
        s.vhosts["/"].add_policy("max", "stream-max-age-delete", "queues", {"max-age" => JSON::Any.new("1s")}, 0i8)
        with_channel(s) do |ch|
          args = {"x-queue-type": "stream"}
          ch.queue("stream-max-age-delete", args: AMQP::Client::Arguments.new(args))
          stream = s.vhosts["/"].queue("stream-max-age-delete").as(LavinMQ::AMQP::Stream)
          wait_for { stream.stream_msg_store.max_age == 1.second }
          s.vhosts["/"].delete_policy("max")
          wait_for { stream.stream_msg_store.max_age.nil? }
        end
      end
    end

    it "removes segments when max-length-bytes policy is applied" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = {"x-queue-type": "stream"}
          q = ch.queue("stream-max-length-bytes-policy", args: AMQP::Client::Arguments.new(args))
          data = Bytes.new(LavinMQ::Config.instance.segment_size)
          2.times { q.publish_confirm data }
          q.message_count.should eq 2
          # Apply policy - should immediately trigger cleanup
          s.vhosts["/"].add_policy("mlb", "stream-max-length-bytes-policy", "queues",
            {"max-length-bytes" => JSON::Any.new(1_i64)}, 0i8)
          q.message_count.should eq 1
        end
      end
    end

    it "removes segments when max-length policy is applied" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = {"x-queue-type": "stream"}
          q = ch.queue("stream-max-length-policy", args: AMQP::Client::Arguments.new(args))
          data = Bytes.new(LavinMQ::Config.instance.segment_size)
          2.times { q.publish_confirm data }
          q.message_count.should eq 2
          # Apply policy - should immediately trigger cleanup
          s.vhosts["/"].add_policy("ml", "stream-max-length-policy", "queues",
            {"max-length" => JSON::Any.new(1_i64)}, 0i8)
          q.message_count.should eq 1
        end
      end
    end

    # Regression: a `delivery-limit` policy matching a stream queue used to
    # fall through to AMQP::Queue#apply_policy_argument, which spawned a
    # drop_redelivered fiber. That fiber called the inherited
    # MessageStore#first? and dereferenced the legacy `@rfile` — which
    # streams don't maintain through `drop_segments_while` — pointing at
    # a closed mfile from a long-dropped segment. The spawn died with
    # IO::Error("Closed mfile"). Stream now rejects the policy key
    # alongside the declare-time validation.
    it "ignores delivery-limit policy on streams" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = {"x-queue-type": "stream"}
          q = ch.queue("stream-delivery-limit-policy", args: AMQP::Client::Arguments.new(args))
          # Roll a few segments, then drop them via max-length-bytes so the
          # inherited @rfile is left dangling at a closed mfile — the same
          # state observed in the production crash.
          data = Bytes.new(LavinMQ::Config.instance.segment_size)
          3.times { q.publish_confirm data }
          s.vhosts["/"].add_policy("mlb", "stream-delivery-limit-policy", "queues",
            {"max-length-bytes" => JSON::Any.new(1_i64)}, 0i8)
          q.message_count.should eq 1
          # Now apply delivery-limit. Pre-fix this spawned drop_redelivered
          # and crashed; post-fix it's skipped entirely.
          s.vhosts["/"].add_policy("dl", "stream-delivery-limit-policy", "queues",
            {"delivery-limit" => JSON::Any.new(5_i64)}, 1i8)
          stream = s.vhosts["/"].queue("stream-delivery-limit-policy").as(LavinMQ::AMQP::Stream)
          stream.effective_policy_args.should_not contain "delivery-limit"
          # Give the (non-existent post-fix) spawn fiber a chance to run and
          # verify the queue is still functional.
          Fiber.yield
          q.publish_confirm "ok"
          q.message_count.should eq 2
        end
      end
    end

    it "does not start the expire fiber when the last consumer leaves" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = {"x-queue-type": "stream"}
          q = ch.queue("stream-expire-after-drop", args: AMQP::Client::Arguments.new(args))
          data = Bytes.new(LavinMQ::Config.instance.segment_size)
          4.times { q.publish_confirm data }

          stream = s.vhosts["/"].queue("stream-expire-after-drop").as(LavinMQ::AMQP::Stream)
          # Pin the inherited @rfile onto a populated segment, then drop that
          # segment via max-length-bytes so @rfile dangles at a closed mfile —
          # the same state observed in the production crash.
          stream.@msg_store.first?
          s.vhosts["/"].add_policy("mlb", "stream-expire-after-drop", "queues",
            {"max-length-bytes" => JSON::Any.new(1_i64)}, 0i8)

          ch.prefetch 1
          q.subscribe(no_ack: false, args: AMQP::Client::Arguments.new({"x-stream-offset": "next"})) { }
          should_eventually(eq 1) { stream.consumers.size }

          # Pre-fix this ran ensure_expire_fiber -> should_start_expire_fiber? ->
          # MessageStore#first?, dereferencing the dropped+closed read segment
          # and crashing the connection's read_loop fiber. Post-fix the check is
          # skipped for streams, so removing the last consumer must not raise.
          stream.rm_consumer(stream.consumers.first)
          stream.message_expire_fiber_active?.should be_false
        end
      end
    end

    it "meta files should be removed when segment is removed" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = {"x-queue-type": "stream", "x-max-length": 1}
          q = ch.queue("stream-max-length", args: AMQP::Client::Arguments.new(args))
          data = Bytes.new(LavinMQ::Config.instance.segment_size)
          3.times { q.publish_confirm data }
          dir = s.vhosts["/"].queue("stream-max-length").as(LavinMQ::AMQP::Stream).@data_dir
          File.exists?(File.join(dir, "msgs.0000000001")).should be_false
          File.exists?(File.join(dir, "meta.0000000001")).should be_false
          q.message_count.should eq 2
        end
      end
    end

    describe "segment dropped while a message from it is being delivered" do
      # Parks the real deliver_loop on prefetch and drives consume_get from the
      # spec instead; the yield is where the deliver_loop can be suspended in a
      # socket write while retention drops the segment
      it "keeps the segment mapped until the delivery is done" do
        with_amqp_server do |s|
          qname = Random::Secure.hex
          segment_size = LavinMQ::Config.instance.segment_size
          body = "x" * (segment_size // 4)
          with_channel(s) do |ch|
            cq = ch.queue(qname, args: AMQP::Client::Arguments.new({
              "x-queue-type": "stream", "x-max-length-bytes": segment_size.to_i64 * 2,
            }))
            12.times { cq.publish_confirm body }
            ch.prefetch 1
            msgs = Channel(AMQP::Client::DeliverMessage).new(1)
            cq.subscribe(no_ack: false, args: AMQP::Client::Arguments.new({"x-stream-offset": "first"})) do |msg|
              msgs.send msg
            end
            msgs.receive
            q = s.vhosts["/"].queue(qname).as(LavinMQ::AMQP::Stream)
            consumer = wait_for { q.consumers.first?.as?(LavinMQ::AMQP::StreamConsumer) }
            store = q.stream_msg_store
            mfile = nil
            q.consume_get(consumer.cursor) do |env|
              seg = env.segment_position.segment
              mfile = store.@segments[seg]
              20.times do
                break unless store.@segments.has_key?(seg)
                q.publish(LavinMQ::Message.new("", qname, body))
              end
              store.@segments.has_key?(seg).should be_false
              mfile.try(&.closed?).should be_false
              String.new(env.message.body).should eq body
            end.should be_true
            mfile.try(&.closed?).should be_true
          end
        end
      end

      it "keeps the segment mapped when a policy drops it" do
        with_amqp_server do |s|
          qname = Random::Secure.hex
          body = "x" * (LavinMQ::Config.instance.segment_size // 4)
          with_channel(s) do |ch|
            cq = ch.queue(qname, args: AMQP::Client::Arguments.new({"x-queue-type": "stream"}))
            12.times { cq.publish_confirm body }
            ch.prefetch 1
            msgs = Channel(AMQP::Client::DeliverMessage).new(1)
            cq.subscribe(no_ack: false, args: AMQP::Client::Arguments.new({"x-stream-offset": "first"})) do |msg|
              msgs.send msg
            end
            msgs.receive
            q = s.vhosts["/"].queue(qname).as(LavinMQ::AMQP::Stream)
            consumer = wait_for { q.consumers.first?.as?(LavinMQ::AMQP::StreamConsumer) }
            store = q.stream_msg_store
            mfile = nil
            q.consume_get(consumer.cursor) do |env|
              seg = env.segment_position.segment
              mfile = store.@segments[seg]
              policy = s.vhosts["/"].add_policy("mlb", qname, "queues",
                {"max-length-bytes" => JSON::Any.new(1_i64)}, 0i8, apply: false)
              q.apply_policy(policy, nil)
              store.@segments.has_key?(seg).should be_false
              mfile.try(&.closed?).should be_false
              String.new(env.message.body).should eq body
            end.should be_true
            mfile.try(&.closed?).should be_true
          end
        end
      end
    end

    it "should not lose messages on restart when max-age is set" do
      queue_name = Random::Secure.hex
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = {"x-queue-type": "stream", "x-max-age": "1h"}
          q = ch.queue(queue_name, args: AMQP::Client::Arguments.new(args))
          data = Bytes.new(LavinMQ::Config.instance.segment_size)
          3.times { q.publish_confirm data }
          q.message_count.should eq 3
        end
        restart_server(s)
        s.vhosts["/"].queue(queue_name).as(LavinMQ::AMQP::Stream).message_count.should eq 3
      end
    end
  end

  it "doesn't support basic_get" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        q = ch.queue("stream_basic_get", args: stream_queue_args)
        q.publish_confirm "foobar"
        expect_raises(AMQP::Client::Channel::ClosedException, /NOT_IMPLEMENTED.*basic_get/) do
          ch.basic_get(q.name, no_ack: false)
        end
      end
    end
  end

  it "doesn't store a publish when the store is closed concurrently" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        ch.queue("stream-closed-store-publish", args: stream_queue_args)
        stream = s.vhosts["/"].queue("stream-closed-store-publish").as(LavinMQ::AMQP::Stream)
        # Simulate a delete racing publish_internal: the store is closed after
        # the @state.closed? check but before push, so push raises ClosedError.
        # The publish must report Closed, not raise (mirrors the queue spec).
        stream.@msg_store.close
        msg = LavinMQ::Message.new("", "stream-closed-store-publish", "body", LavinMQ::AMQP::Properties.new)
        stream.publish(msg).closed?.should be_true
      end
    end
  end

  it "can requeue msgs per consumer" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        q = ch.queue("stream-requeue", args: stream_queue_args)
        q.publish_confirm "foobar"
        msgs = Channel(AMQP::Client::DeliverMessage).new
        ch.prefetch 1
        q.subscribe(no_ack: false) do |msg|
          msgs.send msg
        end
        msg1 = msgs.receive
        msg1.body_io.to_s.should eq "foobar"
        msg1.reject(requeue: true)
        msg2 = msgs.receive
        msg2.body_io.to_s.should eq "foobar"
      end
    end
  end

  it "redelivers requeued messages with their offset, in any order" do
    queue_name = Random::Secure.hex
    data = "x" * 1000
    with_amqp_server do |s|
      with_channel(s) do |ch|
        q = ch.queue(queue_name, args: stream_queue_args)
        stream = s.vhosts["/"].queue(queue_name).as(LavinMQ::AMQP::Stream)
        store = stream.stream_msg_store
        1500.times { stream.publish(LavinMQ::Message.new("", queue_name, data)) }
        store.@segments.size.should be > 2
        offsets = Hash(LavinMQ::SegmentPosition, Int64).new
        stream.@msg_store_lock.synchronize do
          cursor = store.cursor(LavinMQ::AMQP::StreamOffset::First.new)
          while env = store.shift?(cursor)
            offsets[env.segment_position] = offsets.size.to_i64 + 1
          end
          cursor.close
        end
        offsets.size.should eq 1500

        ch.flow(false) # the spec drives the redeliveries
        ch.prefetch 1
        q.subscribe(no_ack: false) { }
        wait_for { stream.consumers_size == 1 }
        consumer = stream.consumers.first.as(LavinMQ::AMQP::StreamConsumer)
        # The cursor pins its segment from its first read
        stream.@msg_store_lock.synchronize { store.shift?(consumer.cursor) }.should_not be_nil
        {offsets.keys, offsets.keys.shuffle!}.each do |sps|
          sps.each { |sp| stream.requeue(consumer.cursor, sp) }
          sps.each do |sp|
            env = stream.@msg_store_lock.synchronize { store.shift?(consumer.cursor) }.should_not be_nil
            env.segment_position.should eq sp
            headers = env.message.properties.headers.should_not be_nil
            headers["x-stream-offset"].should eq offsets[sp]
          end
        end
        # Only the segments that are read or written keep their index
        store.@offset_index.keys.to_set.should eq Set{consumer.cursor.segment, store.@segments.last_key}
      end
    end
  end

  it "can start consume from last segment even if queue is empty" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        q = ch.queue("empty-stream", args: stream_queue_args)
        ch.prefetch 1
        q.subscribe(no_ack: false, args: AMQP::Client::Arguments.new({"x-stream-offset": "last"})) do |msg|
          msg.ack
        end
      end
    end
  end

  it "can be purged" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        q = ch.queue("purge-stream", args: stream_queue_args)
        data = Bytes.new(LavinMQ::Config.instance.segment_size)
        3.times { q.publish_confirm data }
        q.purge[:message_count].should eq 2 # never deletes the last segment
      end
    end
  end

  describe "Automatic consumer offset tracking" do
    it "resumes from last offset on reconnect" do
      queue_name = Random::Secure.hex
      consumer_tag = Random::Secure.hex
      offset = 3

      with_amqp_server do |s|
        StreamSpecHelpers.publish(s, queue_name, offset + 1)
        offset.times { StreamSpecHelpers.consume_one(s, queue_name, consumer_tag) }
        sleep 0.1.seconds

        # consume again, should start from last offset automatically
        msg = StreamSpecHelpers.consume_one(s, queue_name, consumer_tag)
        StreamSpecHelpers.offset_from_headers(msg.properties.headers).should eq offset + 1
      end
    end

    it "reads offsets from file on init" do
      queue_name = Random::Secure.hex
      offsets = [84_i64, 24_i64, 1_i64, 100_i64, 42_i64]
      tag_prefix = "ctag-"

      with_amqp_server do |s|
        vhost = s.vhosts["/"]
        StreamSpecHelpers.publish(s, queue_name, 1)

        data_dir = File.join(vhost.data_dir, Digest::SHA1.hexdigest queue_name)
        msg_store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        offsets.each_with_index do |offset, i|
          msg_store.store_consumer_offset(tag_prefix + i.to_s, offset)
        end
        msg_store.close
        wait_for { msg_store.@closed }

        msg_store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        offsets.each_with_index do |offset, i|
          msg_store.last_offset_by_consumer_tag(tag_prefix + i.to_s).should eq offset
        end
        msg_store.close
      end
    end

    it "raises ClosedError for a cursor from a stored offset on a closed store" do
      with_datadir do |data_dir|
        msg_store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        msg_store.push(LavinMQ::Message.new("", "q", "m"))
        msg_store.store_consumer_offset("tag", 1)
        msg_store.close
        expect_raises(LavinMQ::MessageStore::ClosedError) do
          msg_store.cursor(LavinMQ::AMQP::StreamOffset::First.new, stored_offset_tag: "tag")
        end
      end
    end

    it "appends consumer tag file" do
      queue_name = Random::Secure.hex
      offsets = [84_i64, 24_i64, 1_i64, 100_i64, 42_i64]
      consumer_tag = "ctag-1"
      with_amqp_server do |s|
        StreamSpecHelpers.publish(s, queue_name, 1)

        data_dir = File.join(s.vhosts["/"].data_dir, Digest::SHA1.hexdigest queue_name)
        msg_store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        offsets.each do |offset|
          msg_store.store_consumer_offset(consumer_tag, offset)
        end
        bytesize = consumer_tag.bytesize + 1 + 8
        msg_store.@consumer_offsets.size.should eq bytesize*5
        msg_store.last_offset_by_consumer_tag(consumer_tag).should eq offsets.last
        msg_store.close
      end
    end

    it "compacts consumer tag file on restart" do
      queue_name = Random::Secure.hex
      offsets = [84_i64, 24_i64, 1_i64, 100_i64, 42_i64]
      consumer_tag = "ctag-1"
      with_amqp_server do |s|
        StreamSpecHelpers.publish(s, queue_name, 1)

        data_dir = File.join(s.vhosts["/"].data_dir, Digest::SHA1.hexdigest queue_name)
        msg_store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        offsets.each do |offset|
          msg_store.store_consumer_offset(consumer_tag, offset)
        end
        msg_store.close

        msg_store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        msg_store.last_offset_by_consumer_tag(consumer_tag).should eq offsets.last
        bytesize = consumer_tag.bytesize + 1 + 8
        msg_store.@consumer_offsets.size.should eq bytesize
        msg_store.close
      end
    end

    it "unmaps the segments it opened when loading raises" do
      with_datadir do |data_dir|
        File.write(File.join(data_dir, "msgs.0000000001"), "\x04\x00\x00\x00")
        # MFile can't open a directory, so loading fails after segment 1 is mapped
        Dir.mkdir(File.join(data_dir, "msgs.0000000002"))
        count_before = MFile.mmap_count
        expect_raises(File::Error) { LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil) }
        MFile.mmap_count.should eq count_before
      end
    end

    it "doesn't count an offset for a push whose segment can't be created" do
      with_datadir do |data_dir|
        store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        bodysize = LavinMQ::Config.instance.segment_size // 2
        StreamSpecHelpers.push(store, 2, bodysize)
        # MFile can't open a directory, as when out of file descriptors
        next_segment = File.join(data_dir, "msgs.0000000003")
        Dir.mkdir(next_segment)
        expect_raises(Exception) { StreamSpecHelpers.push(store, 1, bodysize) }
        Dir.delete(next_segment)
        StreamSpecHelpers.push(store, 1, bodysize)
        store.last_offset.should eq 3
        store.@segment_first_offset[3].should eq 3
      ensure
        store.try &.close
      end
    end

    it "loads as failed when a segment has an unsupported schema version" do
      with_datadir do |data_dir|
        File.write(File.join(data_dir, "msgs.0000000001"), "\x09\x00\x00\x00")
        store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        store.failed?.should be_true
        store.closed.should be_false
        store.close
      end
    end

    it "closes only the channel of a consumer whose seek reaches data it can't read" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue("seek-consume", args: AMQP::Client::Arguments.new({"x-queue-type" => "stream"}))
          3.times { |i| q.publish_confirm "m#{i}" }
        end
        stream = s.vhosts["/"].queue("seek-consume").as(LavinMQ::AMQP::Stream)
        mfile = stream.stream_msg_store.@segments.first_value
        # The body size of the first message, past the end of the segment
        write_at(mfile.path, 4 + 8 + 1 + 1 + "seek-consume".bytesize + AMQ::Protocol::Properties.new.bytesize, 10_000_000_u64)
        conn = AMQP::Client.new(port: amqp_port(s)).connect
        begin
          ch = conn.channel
          ch.prefetch 1
          # No offset given: the default start seeks from the first message
          expect_raises(AMQP::Client::Channel::ClosedException, /PRECONDITION_FAILED/) do
            ch.queue("seek-consume", passive: true).subscribe(no_ack: false) { }
          end
          stream.state.failed?.should be_true
          conn.closed?.should be_false
          conn.channel.queue("other").publish_confirm("x").should be_true
        ensure
          conn.close
        end
      end
    end

    it "schedules no retention for a stream that failed to load" do
      with_datadir do |data_dir|
        store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        body = "x" * (LavinMQ::Config.instance.segment_size // 2)
        3.times { store.push(LavinMQ::Message.new("ex", "rk", body)) }
        store.close
        write_at(File.join(data_dir, "msgs.0000000002"), 0, LavinMQ::Schema::VERSION + 1)
        store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        store.failed?.should be_true
        store.max_age = 1.millisecond
        # Else the max-age loop would wake for a segment it never drops
        store.next_expiry.should be_nil
        store.close
      end
    end

    it "loads as failed when a record in a segment can't be decoded" do
      with_datadir do |data_dir|
        io = IO::Memory.new
        io.write_bytes LavinMQ::Schema::VERSION
        io.write_bytes 1_i64       # timestamp
        io.write_byte 0_u8         # exchange name
        io.write_byte 0_u8         # routing key
        io.write_bytes 0_u16       # property flags
        io.write_bytes UInt64::MAX # body size, overflows when skipped
        File.write(File.join(data_dir, "msgs.0000000001"), io.to_slice)
        store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        store.failed?.should be_true
        store.closed.should be_false
        store.close
      end
    end

    it "keeps a stream paused over a restart of the broker" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          ch.queue("paused-stream", args: AMQP::Client::Arguments.new({"x-queue-type" => "stream"}))
        end
        s.vhosts["/"].queue("paused-stream").pause!
        restart_server(s)
        stream = s.vhosts["/"].queue("paused-stream")
        stream.state.paused?.should be_true
        stream.resume!
        stream.state.running?.should be_true
      end
    end

    it "starts with a stream whose segment is corrupt failed, refusing publishes and purges until it's deleted" do
      with_amqp_server do |s|
        args = AMQP::Client::Arguments.new({"x-queue-type" => "stream"})
        with_channel(s) do |ch|
          q = ch.queue("corrupt-stream", args: args)
          2.times { q.publish_confirm "x" }
        end
        data_dir = s.vhosts["/"].queue("corrupt-stream").@data_dir
        File.open(File.join(data_dir, "msgs.0000000001"), "r+", &.write_bytes(9_u32)) # an unsupported schema version
        restart_server(s)
        stream = s.vhosts["/"].queue("corrupt-stream").as(LavinMQ::AMQP::Stream)
        stream.closed?.should be_false
        stream.state.failed?.should be_true
        with_channel(s) do |ch|
          ch.queue("other").publish_confirm("x").should be_true
          ch.prefetch 1
          q = ch.queue("corrupt-stream", args: args)
          msgs = Channel(AMQP::Client::DeliverMessage).new(4)
          q.subscribe(no_ack: false, args: AMQP::Client::Arguments.new({"x-stream-offset" => "first"})) do |msg|
            msgs.send msg
            msg.ack
          end
          # Nacked: it would be lost with the rest when the stream is deleted
          q.publish_confirm("while failed").should be_false
          expect_raises(LavinMQ::Error::PreconditionFailed, /can't be resumed/) { stream.resume! }
          stream.state.failed?.should be_true
          select
          when msgs.receive then fail "delivered a message from a stream that can't be read"
          when timeout 100.milliseconds
          end
          expect_raises(LavinMQ::Error::PreconditionFailed, /can't be read/) { stream.purge }
        end
        with_channel(s) do |ch|
          ch.queue_delete("corrupt-stream")
          Dir.exists?(data_dir).should be_false
          q = ch.queue("corrupt-stream", args: args)
          q.publish_confirm("new").should be_true
          s.vhosts["/"].queue("corrupt-stream").state.running?.should be_true
        end
      end
    end

    it "fails a stream when a consumer reaches a message that can't be read, refusing publishes" do
      with_amqp_server do |s|
        args = AMQP::Client::Arguments.new({"x-queue-type" => "stream"})
        with_channel(s) do |ch|
          ch.prefetch 1
          q = ch.queue("corrupt-read", args: args)
          3.times { |i| q.publish_confirm "m#{i}" }
          stream = s.vhosts["/"].queue("corrupt-read").as(LavinMQ::AMQP::Stream)
          segment = stream.@msg_store.@segments.first_value
          # The body size of the first message, published to the default exchange
          write_at(segment.path, 4 + 8 + 1 + 1 + "corrupt-read".bytesize + AMQ::Protocol::Properties.new.bytesize, UInt64::MAX)
          msgs = Channel(AMQP::Client::DeliverMessage).new(4)
          q.subscribe(no_ack: false, args: AMQP::Client::Arguments.new({"x-stream-offset" => "first"})) do |msg|
            msgs.send msg
            msg.ack
          end
          should_eventually(be_true) { stream.state.failed? }
          stream.closed?.should be_false
          ch.closed?.should be_false
          q.publish_confirm("new").should be_false
          expect_raises(LavinMQ::Error::PreconditionFailed, /can't be read/) { stream.purge }
          stream.message_count.should eq 3
        end
      end
    end

    it "compacts consumer tag file when full" do
      queue_name = Random::Secure.hex
      offsets = [84_i64, 24_i64, 1_i64, 100_i64, 42_i64]
      consumer_tag = Random::Secure.hex(32)
      with_amqp_server do |s|
        StreamSpecHelpers.publish(s, queue_name, 1)
        data_dir = File.join(s.vhosts["/"].data_dir, Digest::SHA1.hexdigest queue_name)
        msg_store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        bytesize = consumer_tag.bytesize + 1 + 8

        offsets = (LavinMQ::Config.instance.segment_size / bytesize).to_i32 + 1
        offsets.times do |i|
          msg_store.store_consumer_offset(consumer_tag, i)
        end
        msg_store.last_offset_by_consumer_tag(consumer_tag).should eq offsets - 1
        msg_store.@consumer_offsets.size.should eq bytesize*2
        msg_store.close
      end
    end

    it "compacts consumer tag file again when it fills a second time with an unchanged retention floor" do
      queue_name = Random::Secure.hex
      consumer_tag = Random::Secure.hex(32)
      with_amqp_server do |s|
        StreamSpecHelpers.publish(s, queue_name, 1)
        data_dir = File.join(s.vhosts["/"].data_dir, Digest::SHA1.hexdigest queue_name)
        msg_store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        bytesize = consumer_tag.bytesize + 1 + 8

        first_fill = (LavinMQ::Config.instance.segment_size / bytesize).to_i32 + 1
        first_fill.times { |i| msg_store.store_consumer_offset(consumer_tag, i.to_i64) }
        capacity_after_first_compaction = msg_store.@consumer_offsets.@mfile.capacity

        # No retention policy is set, so the retention floor never advances.
        # Filling the file a second time must still compact it - it must not
        # short-circuit (as it would if `cleanup`'s unchanged-floor guard
        # applied here) and raise IO::EOFError from the write that follows.
        second_fill = (capacity_after_first_compaction / bytesize).to_i32 + 1
        last_offset = first_fill.to_i64
        second_fill.times do
          msg_store.store_consumer_offset(consumer_tag, last_offset)
          last_offset += 1
        end

        msg_store.last_offset_by_consumer_tag(consumer_tag).should eq last_offset - 1
        msg_store.close
      end
    end

    it "does not track offset if x-stream-offset is set" do
      queue_name = Random::Secure.hex
      consumer_tag = Random::Secure.hex
      c_args = AMQP::Client::Arguments.new({"x-stream-offset": 0})

      with_amqp_server do |s|
        StreamSpecHelpers.publish(s, queue_name, 2)
        msg = StreamSpecHelpers.consume_one(s, queue_name, consumer_tag, c_args)
        StreamSpecHelpers.offset_from_headers(msg.properties.headers).should eq 1
        sleep 0.1.seconds

        # should consume the same message again since tracking was not saved from last consume
        msg_2 = StreamSpecHelpers.consume_one(s, queue_name, consumer_tag)
        StreamSpecHelpers.offset_from_headers(msg_2.properties.headers).should eq 1
      end
    end

    it "should not use saved offset if x-stream-offset is set" do
      queue_name = Random::Secure.hex
      consumer_tag = Random::Secure.hex
      c_args = AMQP::Client::Arguments.new({"x-stream-offset": 0})

      with_amqp_server do |s|
        StreamSpecHelpers.publish(s, queue_name, 2)

        # get message without x-stream-offset, tracks offset
        msg = StreamSpecHelpers.consume_one(s, queue_name, consumer_tag)
        StreamSpecHelpers.offset_from_headers(msg.properties.headers).should eq 1
        sleep 0.1.seconds

        # consume with x-stream-offset set, should consume the same message again
        msg_2 = StreamSpecHelpers.consume_one(s, queue_name, consumer_tag, c_args)
        StreamSpecHelpers.offset_from_headers(msg_2.properties.headers).should eq 1
      end
    end

    it "should use saved offset if x-stream-offset & x-stream-automatic-offset-tracking is set" do
      queue_name = Random::Secure.hex
      consumer_tag = Random::Secure.hex
      c_args = AMQP::Client::Arguments.new({"x-stream-offset": 0, "x-stream-automatic-offset-tracking": "true"})

      with_amqp_server do |s|
        StreamSpecHelpers.publish(s, queue_name, 2)

        # tracks offset
        msg = StreamSpecHelpers.consume_one(s, queue_name, consumer_tag, c_args)
        StreamSpecHelpers.offset_from_headers(msg.properties.headers).should eq 1
        sleep 0.1.seconds

        # should continue from tracked offset
        msg = StreamSpecHelpers.consume_one(s, queue_name, consumer_tag, c_args)
        StreamSpecHelpers.offset_from_headers(msg.properties.headers).should eq 2
      end
    end

    it "should not use saved offset if x-stream-automatic-offset-tracking is false" do
      queue_name = Random::Secure.hex
      consumer_tag = Random::Secure.hex
      c_args = AMQP::Client::Arguments.new({"x-stream-offset": 0, "x-stream-automatic-offset-tracking": "false"})

      with_amqp_server do |s|
        StreamSpecHelpers.publish(s, queue_name, 2)

        # does not track offset
        msg = StreamSpecHelpers.consume_one(s, queue_name, consumer_tag, c_args)
        StreamSpecHelpers.offset_from_headers(msg.properties.headers).should eq 1
        sleep 0.1.seconds

        # should consume the same message again, no tracked offset
        msg = StreamSpecHelpers.consume_one(s, queue_name, consumer_tag, c_args)
        StreamSpecHelpers.offset_from_headers(msg.properties.headers).should eq 1
      end
    end

    it "drop_overflow does not raise after the store has been deleted" do
      queue_name = Random::Secure.hex
      with_amqp_server do |s|
        StreamSpecHelpers.publish(s, queue_name, 1)

        data_dir = File.join(s.vhosts["/"].data_dir, Digest::SHA1.hexdigest queue_name)
        msg_store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        msg_store.store_consumer_offset("ctag", 1_i64)
        msg_store.delete
        msg_store.drop_overflow
      end
    end

    it "store_consumer_offset raises ClosedError after the store is closed" do
      queue_name = Random::Secure.hex
      with_amqp_server do |s|
        StreamSpecHelpers.publish(s, queue_name, 1)

        data_dir = File.join(s.vhosts["/"].data_dir, Digest::SHA1.hexdigest queue_name)
        msg_store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        msg_store.close
        # A late ack must surface ClosedError (like find_offset/shift?/push),
        # not a raw "Closed mfile" IO::Error that escapes the read_loop.
        expect_raises(LavinMQ::MessageStore::ClosedError) do
          msg_store.store_consumer_offset("ctag", 1_i64)
        end
      end
    end

    it "acking after the queue is deleted does not tear down the connection" do
      queue_name = Random::Secure.hex
      consumer_tag = Random::Secure.hex
      c_args = AMQP::Client::Arguments.new({"x-stream-automatic-offset-tracking": "true"})
      with_amqp_server do |s|
        StreamSpecHelpers.publish(s, queue_name, 1)
        with_channel(s) do |ch|
          ch.prefetch 1
          q = ch.queue(queue_name, args: stream_queue_args)
          msgs = Channel(AMQP::Client::DeliverMessage).new(1)
          # Hold the message unacked so we control when the ack is sent.
          q.subscribe(no_ack: false, tag: consumer_tag, args: c_args) do |msg|
            msgs.send msg
          end
          msg = msgs.receive

          # Delete the queue out from under the in-flight ack: the message store
          # is closed while the channel's Unack still references this consumer.
          s.vhosts["/"].queue(queue_name).delete

          # The late ack stores the offset on a closed store, which raises
          # MessageStore::ClosedError. StreamConsumer#ack must swallow it so the
          # exception doesn't escape basic_ack and tear down the read_loop.
          msg.ack

          # Connection/read_loop survives: a follow-up RPC on the same channel
          # still round-trips. Without the rescue this raises (connection gone).
          ch.queue(Random::Secure.hex, args: stream_queue_args).should_not be_nil
        end
      end
    end

    it "negative x-stream-offset does not override tracked offset on reconnect" do
      queue_name = Random::Secure.hex
      consumer_tag = Random::Secure.hex
      c_args = AMQP::Client::Arguments.new({"x-stream-offset": -5, "x-stream-automatic-offset-tracking": "true"})

      with_amqp_server do |s|
        StreamSpecHelpers.publish(s, queue_name, 10)
        msg = StreamSpecHelpers.consume_one(s, queue_name, consumer_tag, c_args)
        StreamSpecHelpers.offset_from_headers(msg.properties.headers).should eq 6
        sleep 0.1.seconds

        StreamSpecHelpers.publish(s, queue_name, 5)

        # tracked offset (7) wins over the -5 that would otherwise re-anchor to 11
        msg2 = StreamSpecHelpers.consume_one(s, queue_name, consumer_tag, c_args)
        StreamSpecHelpers.offset_from_headers(msg2.properties.headers).should eq 7
      end
    end

    it "cleanup_consumer_offsets removes outdated offset" do
      queue_name = Random::Secure.hex
      offsets = [84_i64, -10_i64]
      tag_prefix = "ctag-"

      with_amqp_server do |s|
        StreamSpecHelpers.publish(s, queue_name, 1)

        data_dir = File.join(s.vhosts["/"].data_dir, Digest::SHA1.hexdigest queue_name)
        msg_store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        offsets.each_with_index do |offset, i|
          msg_store.store_consumer_offset(tag_prefix + i.to_s, offset)
        end
        sleep 0.1.seconds
        msg_store.cleanup_consumer_offsets
        msg_store.close
        sleep 0.1.seconds

        msg_store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        msg_store.last_offset_by_consumer_tag(tag_prefix + 1.to_s).should be_nil
        msg_store.last_offset_by_consumer_tag(tag_prefix + 0.to_s).should eq offsets[0]
        msg_store.close
      end
    end

    it "cleanup_consumer_offsets does not overflow with many consumer offsets" do
      queue_name = Random::Secure.hex
      with_amqp_server do |s|
        StreamSpecHelpers.publish(s, queue_name, 1)
        data_dir = File.join(s.vhosts["/"].data_dir, Digest::SHA1.hexdigest queue_name)
        msg_store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)

        # Enough fixed-width entries that the summed size exceeds
        # Int32::MAX // 1000 (~2.1 MB), which overflowed the old `capacity * 1000`.
        tag_prefix = "c" * 240
        entry_size = (tag_prefix.bytesize + 5) + 1 + 8
        count = Int32::MAX // 1000 // entry_size + 2
        count.times do |i|
          msg_store.store_consumer_offset("#{tag_prefix}#{i.to_s.rjust(5, '0')}", i.to_i64)
        end

        msg_store.cleanup_consumer_offsets # raised OverflowError before the fix
        msg_store.close
      end
    end

    it "skips rewriting the consumer offsets file when the retention floor is unchanged" do
      queue_name = Random::Secure.hex
      with_amqp_server do |s|
        StreamSpecHelpers.publish(s, queue_name, 1)
        data_dir = File.join(s.vhosts["/"].data_dir, Digest::SHA1.hexdigest queue_name)
        msg_store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        msg_store.store_consumer_offset("ctag-1", 1_i64)

        msg_store.cleanup_consumer_offsets
        mfile_before = msg_store.@consumer_offsets.@mfile

        # Nothing dropped the stream's oldest segment in between, so the
        # retention floor is the same and this call should be a no-op.
        msg_store.cleanup_consumer_offsets
        msg_store.@consumer_offsets.@mfile.should be mfile_before

        msg_store.close
      end
    end

    it "ConsumerOffsets.trim_to_size drops the oldest offsets when over the cap" do
      # {consumer_tag, offset, file_position}; higher position == more recent.
      # Each entry is 6 + 1 + 8 = 15 bytes.
      tracked_offsets = [
        {"oldest", 1_i64, 0_i64},
        {"middle", 2_i64, 100_i64},
        {"newest", 3_i64, 200_i64},
      ]
      # 30-byte cap fits one entry (`>=` stays strictly below), keeps newest only.
      kept = LavinMQ::AMQP::ConsumerOffsets.trim_to_size(tracked_offsets, max_size: 30_i64)
      kept.map(&.first).should eq ["newest"]

      # Larger cap keeps more, oldest-first, still dropping the oldest.
      kept = LavinMQ::AMQP::ConsumerOffsets.trim_to_size(tracked_offsets, max_size: 45_i64)
      kept.map(&.first).should eq ["middle", "newest"]
    end

    it "runs cleanup when removing segment" do
      consumer_tag = "ctag-1"
      queue_name = Random::Secure.hex
      args = {"x-queue-type": "stream", "x-max-length": 1}
      msg_body = Bytes.new(LavinMQ::Config.instance.segment_size)

      with_amqp_server do |s|
        data_dir = File.join(s.vhosts["/"].data_dir, Digest::SHA1.hexdigest queue_name)

        with_channel(s) do |ch|
          q = ch.queue(queue_name, args: AMQP::Client::Arguments.new(args))
          q.publish_confirm msg_body
        end

        with_channel(s) do |ch|
          ch.prefetch 1
          q = ch.queue(queue_name, args: AMQP::Client::Arguments.new(args))
          msgs = Channel(AMQP::Client::DeliverMessage).new
          q.subscribe(no_ack: false, tag: consumer_tag) do |msg|
            msgs.send msg
            msg.ack
          end
          msgs.receive
        end

        msg_store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        msg_store.last_offset_by_consumer_tag(consumer_tag).should eq 2

        with_channel(s) do |ch|
          q = ch.queue(queue_name, args: AMQP::Client::Arguments.new(args))
          # Retention keeps max-length messages, so offset 2 only falls out
          # of the stream once three more segments have been written
          3.times { q.publish_confirm msg_body }
        end

        msg_store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        msg_store.last_offset_by_consumer_tag(consumer_tag).should be_nil
      end
    end

    it "does not track offset if c-tag is auto-generated" do
      queue_name = Random::Secure.hex

      with_amqp_server do |s|
        StreamSpecHelpers.publish(s, queue_name, 1)
        args = {"x-queue-type": "stream"}
        c_tag = ""
        with_channel(s) do |ch|
          ch.prefetch 1
          q = ch.queue(queue_name, args: AMQP::Client::Arguments.new(args))
          msgs = Channel(AMQP::Client::DeliverMessage).new
          c_tag = q.subscribe(no_ack: false) do |msg|
            msgs.send msg
            msg.ack
          end
          msgs.receive
        end

        sleep 0.1.seconds
        data_dir = File.join(s.vhosts["/"].data_dir, Digest::SHA1.hexdigest queue_name)
        msg_store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        msg_store.last_offset_by_consumer_tag(c_tag).should be_nil
      end
    end

    it "expands consumer offset file when needed" do
      queue_name = Random::Secure.hex
      consumer_tag_prefix = Random::Secure.hex(32)
      with_amqp_server do |s|
        StreamSpecHelpers.publish(s, queue_name, 1)
        data_dir = File.join(s.vhosts["/"].data_dir, Digest::SHA1.hexdigest queue_name)
        msg_store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        one_offset_bytesize = "#{consumer_tag_prefix}1000".bytesize + 1 + 8
        offsets = (LavinMQ::Config.instance.segment_size / one_offset_bytesize).to_i32 + 1
        bytesize = 0
        offsets.times do |i|
          consumer_tag = "#{consumer_tag_prefix}#{i + 1000}"
          msg_store.store_consumer_offset(consumer_tag, i + 1000)
          bytesize += consumer_tag.bytesize + 1 + 8
        end
        msg_store.@consumer_offsets.size.should eq bytesize
        msg_store.@consumer_offsets.size.should be > LavinMQ::Config.instance.segment_size
        offsets.times do |i|
          msg_store.last_offset_by_consumer_tag("#{consumer_tag_prefix}#{i + 1000}").should eq i + 1000
        end
      end
    end

    it "resumes at the first unacked offset with prefetch > 1" do
      queue_name = Random::Secure.hex
      consumer_tag = Random::Secure.hex
      c_args = AMQP::Client::Arguments.new({"x-stream-offset": 0, "x-stream-automatic-offset-tracking": "true"})

      with_amqp_server do |s|
        StreamSpecHelpers.publish(s, queue_name, 4)
        stream = s.vhosts["/"].queue(queue_name).as(LavinMQ::AMQP::Stream)

        with_channel(s) do |ch|
          ch.prefetch 3
          q = ch.queue(queue_name, args: stream_queue_args)
          msgs = Channel(AMQP::Client::DeliverMessage).new(4)
          q.subscribe(no_ack: false, tag: consumer_tag, args: c_args) do |msg|
            msgs.send msg
          end

          msg1 = msgs.receive
          msg2 = msgs.receive
          msg3 = msgs.receive
          StreamSpecHelpers.offset_from_headers(msg1.properties.headers).should eq 1
          StreamSpecHelpers.offset_from_headers(msg2.properties.headers).should eq 2
          StreamSpecHelpers.offset_from_headers(msg3.properties.headers).should eq 3

          # Ack only the first message; offsets 2 and 3 remain unacked in flight.
          msg1.ack
          wait_for do
            stream.@msg_store_lock.synchronize do
              stream.stream_msg_store.last_offset_by_consumer_tag(consumer_tag) == 2_i64
            end
          end
        end

        resumed = StreamSpecHelpers.consume_one(s, queue_name, consumer_tag, c_args)
        StreamSpecHelpers.offset_from_headers(resumed.properties.headers).should eq 2
      end
    end

    it "does not advance tracked offset past unacked messages on out-of-order acks" do
      queue_name = Random::Secure.hex
      consumer_tag = Random::Secure.hex
      c_args = AMQP::Client::Arguments.new({"x-stream-offset": 0, "x-stream-automatic-offset-tracking": "true"})

      with_amqp_server do |s|
        StreamSpecHelpers.publish(s, queue_name, 3)
        stream = s.vhosts["/"].queue(queue_name).as(LavinMQ::AMQP::Stream)
        stored_offset = -> do
          stream.@msg_store_lock.synchronize do
            stream.stream_msg_store.last_offset_by_consumer_tag(consumer_tag)
          end
        end

        with_channel(s) do |ch|
          ch.prefetch 3
          q = ch.queue(queue_name, args: stream_queue_args)
          msgs = Channel(AMQP::Client::DeliverMessage).new(3)
          q.subscribe(no_ack: false, tag: consumer_tag, args: c_args) do |msg|
            msgs.send msg
          end

          msg1 = msgs.receive
          msg2 = msgs.receive
          msg3 = msgs.receive
          StreamSpecHelpers.offset_from_headers(msg1.properties.headers).should eq 1
          StreamSpecHelpers.offset_from_headers(msg2.properties.headers).should eq 2
          StreamSpecHelpers.offset_from_headers(msg3.properties.headers).should eq 3

          msg2.ack
          wait_for { stored_offset.call == 1_i64 }

          msg3.ack
          # Round-trip a channel RPC so msg3.ack is guaranteed processed on the server.
          ch.queue(Random::Secure.hex, args: stream_queue_args)
          stored_offset.call.should eq 1_i64

          msg1.ack
          wait_for { stored_offset.call == 4_i64 }
        end
      end
    end

    it "keeps a requeued message pending when a later message is acked" do
      queue_name = Random::Secure.hex
      consumer_tag = Random::Secure.hex
      consumer_tag2 = Random::Secure.hex
      c_args = AMQP::Client::Arguments.new({"x-stream-offset": 0, "x-stream-automatic-offset-tracking": "true"})

      with_amqp_server do |s|
        StreamSpecHelpers.publish(s, queue_name, 2)
        stream = s.vhosts["/"].queue(queue_name).as(LavinMQ::AMQP::Stream)
        stored_offset = ->(tag : String) do
          stream.@msg_store_lock.synchronize do
            stream.stream_msg_store.last_offset_by_consumer_tag(tag)
          end
        end

        # Disconnect before acking the redelivered message -> resumes at offset 1.
        with_channel(s) do |ch|
          ch.prefetch 2
          q = ch.queue(queue_name, args: stream_queue_args)
          msgs = Channel(AMQP::Client::DeliverMessage).new(3)
          q.subscribe(no_ack: false, tag: consumer_tag, args: c_args) do |msg|
            msgs.send msg
          end

          msg1 = msgs.receive
          msg2 = msgs.receive
          StreamSpecHelpers.offset_from_headers(msg1.properties.headers).should eq 1
          StreamSpecHelpers.offset_from_headers(msg2.properties.headers).should eq 2

          msg1.reject(requeue: true)
          msg2.ack

          redelivered = msgs.receive
          redelivered.redelivered.should be_true
          StreamSpecHelpers.offset_from_headers(redelivered.properties.headers).should eq 1
          wait_for { stored_offset.call(consumer_tag) == 1_i64 }
        end

        resumed = StreamSpecHelpers.consume_one(s, queue_name, consumer_tag, c_args)
        StreamSpecHelpers.offset_from_headers(resumed.properties.headers).should eq 1

        # Acking the redelivered message after msg2 was acked advances watermark to 3.
        with_channel(s) do |ch|
          ch.prefetch 2
          q = ch.queue(queue_name, args: stream_queue_args)
          msgs = Channel(AMQP::Client::DeliverMessage).new(3)
          q.subscribe(no_ack: false, tag: consumer_tag2, args: c_args) do |msg|
            msgs.send msg
          end

          msg1 = msgs.receive
          msg2 = msgs.receive
          msg1.reject(requeue: true)
          msg2.ack

          redelivered = msgs.receive
          redelivered.redelivered.should be_true
          StreamSpecHelpers.offset_from_headers(redelivered.properties.headers).should eq 1
          wait_for { stored_offset.call(consumer_tag2) == 1_i64 }

          redelivered.ack
          wait_for { stored_offset.call(consumer_tag2) == 3_i64 }
        end
      end
    end

    it "resumes at the next unacked matching message for filtered consumers with prefetch > 1" do
      queue_name = Random::Secure.hex
      consumer_tag = Random::Secure.hex
      c_args = AMQP::Client::Arguments.new({
        "x-stream-offset":                    0,
        "x-stream-automatic-offset-tracking": "true",
        "x-stream-filter":                    "foo",
      })
      foo_props = AMQP::Client::Properties.new(headers: AMQP::Client::Arguments.new({"x-stream-filter-value" => "foo"}))
      bar_props = AMQP::Client::Properties.new(headers: AMQP::Client::Arguments.new({"x-stream-filter-value" => "bar"}))

      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue(queue_name, args: stream_queue_args)
          q.publish_confirm("b1", props: bar_props) # offset 1
          q.publish_confirm("f2", props: foo_props) # offset 2
          q.publish_confirm("b3", props: bar_props) # offset 3
          q.publish_confirm("f4", props: foo_props) # offset 4
          q.publish_confirm("b5", props: bar_props) # offset 5
          q.publish_confirm("f6", props: foo_props) # offset 6 (sentinel)
        end
        stream = s.vhosts["/"].queue(queue_name).as(LavinMQ::AMQP::Stream)

        with_channel(s) do |ch|
          ch.prefetch 2
          q = ch.queue(queue_name, args: stream_queue_args)
          msgs = Channel(AMQP::Client::DeliverMessage).new(3)
          q.subscribe(no_ack: false, tag: consumer_tag, args: c_args) do |msg|
            msgs.send msg
          end

          msg1 = msgs.receive
          msg2 = msgs.receive
          StreamSpecHelpers.offset_from_headers(msg1.properties.headers).should eq 2
          StreamSpecHelpers.offset_from_headers(msg2.properties.headers).should eq 4

          msg1.ack
          wait_for do
            stream.@msg_store_lock.synchronize do
              stream.stream_msg_store.last_offset_by_consumer_tag(consumer_tag) == 4_i64
            end
          end
        end

        with_channel(s) do |ch|
          ch.prefetch 1
          q = ch.queue(queue_name, args: stream_queue_args)
          msgs = Channel(AMQP::Client::DeliverMessage).new(2)
          q.subscribe(no_ack: false, tag: consumer_tag, args: c_args) do |msg|
            msgs.send msg
            msg.ack
          end

          StreamSpecHelpers.offset_from_headers(msgs.receive.properties.headers).should eq 4
          StreamSpecHelpers.offset_from_headers(msgs.receive.properties.headers).should eq 6
        end
      end
    end

    it "advances tracked offset when a message is acked after basic.cancel" do
      queue_name = Random::Secure.hex
      consumer_tag = Random::Secure.hex
      c_args = AMQP::Client::Arguments.new({"x-stream-offset": 0, "x-stream-automatic-offset-tracking": "true"})

      with_amqp_server do |s|
        StreamSpecHelpers.publish(s, queue_name, 2)
        stream = s.vhosts["/"].queue(queue_name).as(LavinMQ::AMQP::Stream)

        with_channel(s) do |ch|
          ch.prefetch 1
          q = ch.queue(queue_name, args: stream_queue_args)
          msgs = Channel(AMQP::Client::DeliverMessage).new(2)
          q.subscribe(no_ack: false, tag: consumer_tag, args: c_args) do |msg|
            msgs.send msg
          end

          msg1 = msgs.receive
          StreamSpecHelpers.offset_from_headers(msg1.properties.headers).should eq 1

          ch.basic_cancel(consumer_tag, no_wait: false)
          wait_for { stream.consumers.empty? && stream.stream_msg_store.@segment_readers.empty? }

          msg1.ack
          wait_for do
            stream.@msg_store_lock.synchronize do
              stream.stream_msg_store.last_offset_by_consumer_tag(consumer_tag) == 2_i64
            end
          end
        end

        resumed = StreamSpecHelpers.consume_one(s, queue_name, consumer_tag, c_args)
        StreamSpecHelpers.offset_from_headers(resumed.properties.headers).should eq 2
      end
    end

    it "does not skip unacked messages when a late ack arrives after basic.cancel with prefetch > 1" do
      queue_name = Random::Secure.hex
      consumer_tag = Random::Secure.hex
      c_args = AMQP::Client::Arguments.new({"x-stream-offset": 0, "x-stream-automatic-offset-tracking": "true"})

      with_amqp_server do |s|
        StreamSpecHelpers.publish(s, queue_name, 4)
        stream = s.vhosts["/"].queue(queue_name).as(LavinMQ::AMQP::Stream)

        with_channel(s) do |ch|
          ch.prefetch 3
          q = ch.queue(queue_name, args: stream_queue_args)
          msgs = Channel(AMQP::Client::DeliverMessage).new(4)
          q.subscribe(no_ack: false, tag: consumer_tag, args: c_args) do |msg|
            msgs.send msg
          end

          msg1 = msgs.receive
          msg2 = msgs.receive
          msg3 = msgs.receive
          StreamSpecHelpers.offset_from_headers(msg1.properties.headers).should eq 1
          StreamSpecHelpers.offset_from_headers(msg2.properties.headers).should eq 2
          StreamSpecHelpers.offset_from_headers(msg3.properties.headers).should eq 3

          ch.basic_cancel(consumer_tag, no_wait: false)
          wait_for { stream.consumers.empty? && stream.stream_msg_store.@segment_readers.empty? }

          # Ack only the first message; offsets 2 and 3 remain unacked in flight.
          msg1.ack
          wait_for do
            stream.@msg_store_lock.synchronize do
              stream.stream_msg_store.last_offset_by_consumer_tag(consumer_tag) == 2_i64
            end
          end
        end

        resumed = StreamSpecHelpers.consume_one(s, queue_name, consumer_tag, c_args)
        StreamSpecHelpers.offset_from_headers(resumed.properties.headers).should eq 2
      end
    end

    it "ConsumerOffsets#restore_positions ignores zero-filled sparse tail after crash" do
      with_datadir do |dir|
        path = File.join(dir, "consumer_offsets")
        min_size = LavinMQ::AMQP::ConsumerOffsets::MIN_FILE_SIZE

        offsets = LavinMQ::AMQP::ConsumerOffsets.new(dir, min_size, nil)
        offsets.store("c1", 2_i64) { 0_i64 }
        offsets.close

        # Simulate a crash that left zero-filled trailing space after the valid entry.
        File.open(path, "r+", &.truncate(min_size))

        offsets = LavinMQ::AMQP::ConsumerOffsets.new(dir, min_size, nil)
        offsets.last_offset_by_tag("c1").should eq 2_i64
        offsets.store("c1", 5_i64) { 0_i64 }
        offsets.close

        offsets = LavinMQ::AMQP::ConsumerOffsets.new(dir, min_size, nil)
        offsets.last_offset_by_tag("c1").should eq 5_i64
        offsets.size.should eq(2 * LavinMQ::AMQP::ConsumerOffsets.entry_size("c1"))
        offsets.close
      end
    end

    it "ConsumerOffsets#restore_positions discards torn EOF offset bytes" do
      with_datadir do |dir|
        path = File.join(dir, "consumer_offsets")
        min_size = LavinMQ::AMQP::ConsumerOffsets::MIN_FILE_SIZE
        entry_size = LavinMQ::AMQP::ConsumerOffsets.entry_size("c1")

        offsets = LavinMQ::AMQP::ConsumerOffsets.new(dir, min_size, nil)
        offsets.store("c1", 2_i64) { 0_i64 }
        offsets.close

        # Append a torn second record: full ShortString("c1") + only 3 of 8 offset bytes.
        File.open(path, "ab") do |f|
          f.write_bytes AMQ::Protocol::ShortString.new("c1")
          f.write Bytes[1, 2, 3]
        end

        offsets = LavinMQ::AMQP::ConsumerOffsets.new(dir, min_size, nil)
        offsets.last_offset_by_tag("c1").should eq 2_i64
        offsets.size.should eq entry_size
        offsets.store("c1", 9_i64) { 0_i64 }
        offsets.close

        offsets = LavinMQ::AMQP::ConsumerOffsets.new(dir, min_size, nil)
        offsets.last_offset_by_tag("c1").should eq 9_i64
        offsets.size.should eq(2 * entry_size)
        offsets.close
      end
    end

    it "ConsumerOffsets#restore_positions discards torn EOF tag bytes" do
      with_datadir do |dir|
        path = File.join(dir, "consumer_offsets")
        min_size = LavinMQ::AMQP::ConsumerOffsets::MIN_FILE_SIZE
        entry_size = LavinMQ::AMQP::ConsumerOffsets.entry_size("c1")

        offsets = LavinMQ::AMQP::ConsumerOffsets.new(dir, min_size, nil)
        offsets.store("c1", 2_i64) { 0_i64 }
        offsets.close

        # Append a torn tag: length byte 5 with only 2 tag bytes following.
        File.open(path, "ab", &.write(Bytes[5, 0x61, 0x62]))

        offsets = LavinMQ::AMQP::ConsumerOffsets.new(dir, min_size, nil)
        offsets.last_offset_by_tag("c1").should eq 2_i64
        offsets.size.should eq entry_size
        offsets.store("c1", 9_i64) { 0_i64 }
        offsets.close

        offsets = LavinMQ::AMQP::ConsumerOffsets.new(dir, min_size, nil)
        offsets.last_offset_by_tag("c1").should eq 9_i64
        offsets.size.should eq(2 * entry_size)
        offsets.close
      end
    end

    it "ConsumerOffsets#restore_positions ignores standalone torn EOF record" do
      with_datadir do |dir|
        path = File.join(dir, "consumer_offsets")
        min_size = LavinMQ::AMQP::ConsumerOffsets::MIN_FILE_SIZE

        File.open(path, "wb") do |f|
          f.write_bytes AMQ::Protocol::ShortString.new("c1")
          f.write Bytes[1, 2, 3]
        end

        offsets = LavinMQ::AMQP::ConsumerOffsets.new(dir, min_size, nil)
        offsets.last_offset_by_tag("c1").should be_nil
        offsets.size.should eq 0
        offsets.close
      end
    end
  end

  describe "Restarting the broker" do
    queue_name = Random::Secure.hex
    it "should load a stream" do
      with_amqp_server do |s|
        args = {"x-queue-type": "stream"}
        with_channel(s) do |ch|
          q = ch.queue(queue_name, args: AMQP::Client::Arguments.new(args))
          q.publish_confirm "test message"
        end
        restart_server(s)
        with_channel(s) do |ch|
          ch.prefetch 1
          q = ch.queue(queue_name, args: AMQP::Client::Arguments.new(args))
          stream = s.vhosts["/"].queue(queue_name).as(LavinMQ::AMQP::Stream)
          stream.message_count.should eq 1

          msgs = Channel(AMQP::Client::DeliverMessage).new
          q.subscribe(no_ack: false, args: AMQP::Client::Arguments.new({"x-stream-offset": 0})) do |msg|
            msgs.send msg
            msg.ack
          end
          if msg = msgs.receive
            msg.body_io.to_s.should eq "test message"
          else
            fail("Did not receive message after the restart")
          end
        end
      end
    end

    it "should resume consuming from the correct position after a restart" do
      queue_name = Random::Secure.hex
      consumer_tag = Random::Secure.hex
      c_args = AMQP::Client::Arguments.new({"x-stream-offset": 0, "x-stream-automatic-offset-tracking": "true"})

      with_amqp_server do |s|
        StreamSpecHelpers.publish(s, queue_name, 2)

        # tracks offset
        msg = StreamSpecHelpers.consume_one(s, queue_name, consumer_tag, c_args)
        StreamSpecHelpers.offset_from_headers(msg.properties.headers).should eq 1

        restart_server(s)

        # should continue from tracked offset
        msg = StreamSpecHelpers.consume_one(s, queue_name, consumer_tag, c_args)
        StreamSpecHelpers.offset_from_headers(msg.properties.headers).should eq 2
      end
    end

    it "loads when trailing segment has only the 4-byte schema header" do
      with_datadir do |data_dir|
        # Push 2 large msgs so segment 1 fills and segment 2 is opened.
        store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        msg_size = LavinMQ::Config.instance.segment_size.to_u64 - (LavinMQ::BytesMessage::MIN_BYTESIZE + 5)
        msg = LavinMQ::Message.new(RoughTime.unix_ms, "e", "k",
          AMQ::Protocol::Properties.new, msg_size, IO::Memory.new("a" * msg_size))
        2.times { store.push(msg) }
        store.@segments.size.should be >= 2
        last_seg_path = store.@segments.last_value.path
        store.close

        # Simulate "killed after open_new_segment but before first message":
        # truncate the trailing segment to its 4-byte schema header and remove
        # its meta file so produce_metadata runs on reload.
        File.open(last_seg_path, "r+", &.truncate(4))
        meta_path = last_seg_path.sub("msgs.", "meta.")
        File.delete(meta_path) if File.exists?(meta_path)

        # Reload must not raise IndexError on the empty trailing segment.
        store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        last_seg_id = store.@segments.last_key
        store.@segment_msg_count[last_seg_id].should eq 0
        store.push(msg) # the trailing segment should still be writable
        store.@segment_msg_count[last_seg_id].should eq 1
        store.close
      end
    end

    # state of the meta file of zero-filled segment 2 => first offset of segment 3 after the load
    {kept: 3i64, deleted: 2i64, zero_filled: 2i64}.each do |meta, offset|
      it "numbers the offsets after a zero-filled segment whose meta file is #{meta}, also after a second restart" do
        with_datadir do |data_dir|
          store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
          StreamSpecHelpers.push(store, 3, LavinMQ::Config.instance.segment_size // 2)
          store.@segments.size.should eq 3
          store.close
          segment = File.join(data_dir, "msgs.0000000002")
          File.write(segment, Bytes.new(File.size(segment))) # a power loss can leave a segment zero-filled
          meta_file = File.join(data_dir, "meta.0000000002")
          File.delete(meta_file) if meta == :deleted
          File.write(meta_file, Bytes.new(File.size(meta_file))) if meta == :zero_filled

          2.times do
            store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
            store.@segment_first_offset[1u32].should eq 1
            store.@segment_first_offset[3u32].should eq offset
            store.last_offset.should eq offset
            store.@segment_first_offset[4u32].should eq offset + 1
            store.close
          end
        end
      end
    end

    it "reads past an empty segment that isn't the write segment" do
      with_datadir do |data_dir|
        store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        StreamSpecHelpers.push(store, 3, LavinMQ::Config.instance.segment_size // 2)
        store.@segments.size.should eq 3
        store.close
        # A crash right after a rollover leaves a segment with only the schema version
        File.open(File.join(data_dir, "msgs.0000000004"), "w", &.write_bytes(LavinMQ::Schema::VERSION))

        store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        # Larger than a segment: rolls over and leaves the empty segment behind
        StreamSpecHelpers.push(store, 1, LavinMQ::Config.instance.segment_size + 1)
        store.@segments.last_key.should eq 5
        cursor = store.cursor(LavinMQ::AMQP::StreamOffset::First.new)
        offsets = Array(Int64).new
        while env = store.shift?(cursor)
          offsets << StreamSpecHelpers.offset_from_headers(env.message.properties.headers)
        end
        offsets.should eq [1, 2, 3, 4]
        # Finding an offset walks the segments too
        store.find_offset(LavinMQ::AMQP::StreamOffset::Absolute.new(4)).should eq({4i64, 5u32, 4u32})
        store.find_offset(LavinMQ::AMQP::StreamOffset::Timestamp.new(StreamSpecHelpers::T0 + 1.hour)).should eq({5i64, 5u32, store.@segments[5u32].size.to_u32})
        store.close
      end
    end

    it "keeps the stream running when a consumer reads past an empty segment [#2839]" do
      queue_name = Random::Secure.hex
      args = AMQP::Client::Arguments.new({"x-queue-type" => "stream"})
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue(queue_name, args: args)
          3.times { |i| q.publish_confirm "m#{i}" }
        end
        data_dir = s.vhosts["/"].queue(queue_name).as(LavinMQ::AMQP::Stream).@data_dir
        s.stop
        # A crash right after a rollover leaves a segment with only the schema version
        File.open(File.join(data_dir, "msgs.0000000002"), "w", &.write_bytes(LavinMQ::Schema::VERSION))
        restart_server(s)
        with_channel(s) do |ch|
          q = ch.queue(queue_name, args: args)
          # Larger than a segment: rolls over and leaves the empty segment behind
          q.publish_confirm "x" * (LavinMQ::Config.instance.segment_size + 1)
          ch.prefetch 10
          offsets = Channel(Int64).new(10)
          q.subscribe(no_ack: false, args: AMQP::Client::Arguments.new({"x-stream-offset" => "first"})) do |msg|
            offsets.send StreamSpecHelpers.offset_from_headers(msg.properties.headers)
            msg.ack
          end
          {1i64, 2i64, 3i64, 4i64, 5i64}.each do |offset|
            q.publish_confirm "new" if offset == 5 # the consumer waits at the tail for it
            select
            when got = offsets.receive then got.should eq offset
            when timeout(5.seconds) then fail "no message at offset #{offset}"
            end
          end
        end
        s.vhosts["/"].queue(queue_name).as(LavinMQ::AMQP::Stream).state.running?.should be_true
      end
    end

    it "loads when the trailing record is torn mid-body" do
      with_datadir do |data_dir|
        store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        body = "a stream message"
        msg = LavinMQ::Message.new(RoughTime.unix_ms, "e", "k",
          AMQ::Protocol::Properties.new, body.bytesize.to_u64, IO::Memory.new(body))
        store.push(msg)
        torn_pos = store.push(msg).position
        seg_path = store.@segments.last_value.path
        store.close

        # Cut the last few body bytes of the final record, and remove the meta
        # file so produce_metadata has to rebuild the segment metadata.
        File.open(seg_path, "r+") { |f| f.truncate(f.size - 3) }
        meta_path = seg_path.sub("msgs.", "meta.")
        File.delete(meta_path) if File.exists?(meta_path)

        store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        store.@size.should eq 1
        store.@segments.last_value.size.should eq torn_pos
        store.close
      end
    end

    it "appends after a torn trailing record was dropped" do
      with_datadir do |data_dir|
        store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        body = "a stream message"
        msg = LavinMQ::Message.new(RoughTime.unix_ms, "e", "k",
          AMQ::Protocol::Properties.new, body.bytesize.to_u64, IO::Memory.new(body))
        store.push(msg)
        torn_pos = store.push(msg).position
        seg_path = store.@segments.last_value.path
        store.close

        File.open(seg_path, "r+") { |f| f.truncate(f.size - 3) }
        meta_path = seg_path.sub("msgs.", "meta.")
        File.delete(meta_path) if File.exists?(meta_path)

        store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        seg_id = store.@segments.last_key
        store.push(msg).position.should eq torn_pos
        store.close

        store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        store.@size.should eq 2
        offset = LavinMQ::AMQP::StreamOffset::Absolute.new(2)
        cursor = store.cursor(offset)
        env = store.shift?(cursor).should_not be_nil
        env.segment_position.segment.should eq seg_id
        env.segment_position.position.should eq torn_pos
        String.new(env.message.body).should eq body
        store.close
      end
    end
  end

  describe "max-age loop" do
    it "drops expired segments without any new publishes", tags: "slow" do
      queue_name = Random::Secure.hex
      data = Bytes.new(LavinMQ::Config.instance.segment_size)
      with_amqp_server do |s|
        with_channel(s) do |ch|
          args = {"x-queue-type": "stream", "x-max-age": "1s"}
          q = ch.queue(queue_name, args: AMQP::Client::Arguments.new(args))
          2.times { q.publish_confirm data }
        end
        stream = s.vhosts["/"].queue(queue_name).as(LavinMQ::AMQP::Stream)
        stream.message_count.should eq 2
        wait_for(3.seconds) { stream.message_count == 1 }
      end
    end

    it "only runs for streams with max-age" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          ch.queue("no-max-age", args: stream_queue_args)
          ch.queue("with-max-age", args: AMQP::Client::Arguments.new({"x-queue-type": "stream", "x-max-age": "1h"}))
        end
        s.vhosts["/"].queue("no-max-age").as(LavinMQ::AMQP::Stream).@max_age_loop_running.should be_false
        s.vhosts["/"].queue("with-max-age").as(LavinMQ::AMQP::Stream).@max_age_loop_running.should be_true
      end
    end

    it "starts with a max-age policy and stops when it is removed" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          ch.queue("max-age-policy-loop", args: stream_queue_args)
        end
        stream = s.vhosts["/"].queue("max-age-policy-loop").as(LavinMQ::AMQP::Stream)
        stream.@max_age_loop_running.should be_false
        s.vhosts["/"].add_policy("ma", "max-age-policy-loop", "queues", {"max-age" => JSON::Any.new("1h")}, 0i8)
        wait_for { stream.@max_age_loop_running }
        s.vhosts["/"].delete_policy("ma")
        wait_for { !stream.@max_age_loop_running }
      end
    end

    it "stops when the stream is closed" do
      with_amqp_server do |s|
        with_channel(s) do |ch|
          ch.queue("max-age-close", args: AMQP::Client::Arguments.new({"x-queue-type": "stream", "x-max-age": "1h"}))
        end
        stream = s.vhosts["/"].queue("max-age-close").as(LavinMQ::AMQP::Stream)
        stream.@max_age_loop_running.should be_true
        stream.close
        wait_for { !stream.@max_age_loop_running }
      end
    end

    it "store's unmap_if_unused is a no-op after the store is closed instead of raising" do
      # Regression: MessageStore#close closes each segment's MFile but leaves
      # them in @segments, so an unmap that runs after the store closed used
      # to hit mfile.dontneed -> IO::Error: Closed mfile.
      with_datadir do |data_dir|
        store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        msg_size = LavinMQ::Config.instance.segment_size.to_u64 - (LavinMQ::BytesMessage::MIN_BYTESIZE + 5)
        msg = LavinMQ::Message.new(RoughTime.unix_ms, "e", "k",
          AMQ::Protocol::Properties.new, msg_size, IO::Memory.new("a" * msg_size))
        2.times { store.push(msg) }
        store.@segments.size.should be >= 2
        store.close

        store.unmap_if_unused(store.@segments.first_key)
      end
    end
  end

  describe "length retention" do
    {
      {"x-max-length", 2},
      {"x-max-length-bytes", 200},
    }.each do |arg, limit|
      it "#{arg} keeps a segment if dropping it would go below the limit" do
        queue_name = Random::Secure.hex
        with_amqp_server do |s|
          with_channel(s) do |ch|
            args = {"x-queue-type" => "stream", arg => limit}
            q = ch.queue(queue_name, args: AMQP::Client::Arguments.new(args))
            6.times { q.publish_confirm Bytes.new(50) }
            # Opens a new segment, the first one holds all 6 small messages
            q.publish_confirm Bytes.new(LavinMQ::Config.instance.segment_size)
          end
          stream = s.vhosts["/"].queue(queue_name).as(LavinMQ::AMQP::Stream)
          stream.stream_msg_store.@segments.size.should eq 2
          stream.message_count.should eq 7
        end
      end

      it "#{arg} drops old segments on rollover once newer ones meet the limit" do
        queue_name = Random::Secure.hex
        data = Bytes.new(LavinMQ::Config.instance.segment_size // 4)
        with_amqp_server do |s|
          with_channel(s) do |ch|
            args = {"x-queue-type" => "stream", arg => limit}
            q = ch.queue(queue_name, args: AMQP::Client::Arguments.new(args))
            20.times { q.publish_confirm data }
          end
          stream = s.vhosts["/"].queue(queue_name).as(LavinMQ::AMQP::Stream)
          store = stream.stream_msg_store
          store.@segments.first_key.should be > 1
          if arg == "x-max-length"
            stream.message_count.should be >= limit
          else
            store.bytesize.should be >= limit
          end
        end
      end
    end
  end

  describe "ack files" do
    it "deletes leftover ack files and counts every message on load" do
      with_datadir do |data_dir|
        store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        msg = LavinMQ::Message.new(RoughTime.unix_ms, "e", "k",
          AMQ::Protocol::Properties.new, 1u64, IO::Memory.new("a"))
        3.times { store.push(msg) }
        store.close

        ack_path = File.join(data_dir, "acks.0000000001")
        File.open(ack_path, "w") do |f|
          f.write_bytes 4u32
          f.write_bytes 4u32 + LavinMQ::BytesMessage::MIN_BYTESIZE + 1
        end

        store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        File.exists?(ack_path).should be_false
        store.size.should eq 3
        store.close
      end
    end
  end

  {% if flag?(:linux) %}
    describe "requeued redeliveries" do
      # Rejects (the client's read fiber) push to the consumer's requeued
      # Deque while its deliver loop, possibly on another thread, shifts from it
      it "redelivers every message requeued while the consumer delivers, once", tags: "slow" do
        queue_name = Random::Secure.hex
        msg_count = 3_000
        with_amqp_server do |s|
          with_channel(s) do |ch|
            ch.prefetch 65_535
            vhost = s.vhosts["/"]
            vhost.declare_queue(queue_name, true, false, stream_queue_args)
            stream = vhost.queue(queue_name).as(LavinMQ::AMQP::Stream)
            msg_count.times { stream.publish(LavinMQ::Message.new("", queue_name, "m")) }
            server_ch = s.connections.first.as(LavinMQ::AMQP::Client).channels.first.as(LavinMQ::AMQP::Channel)
            frame = AMQ::Protocol::Frame::Basic::Consume.new(server_ch.id, 0_u16, queue_name, "requeue-race",
              false, false, false, false, AMQ::Protocol::Table.new({"x-stream-offset" => "first"}))
            consumer = LavinMQ::AMQP::StreamConsumer.new(server_ch, stream, frame)
            ctx = Fiber::ExecutionContext::Parallel.new("stream-requeue-race", 4)
            wg = WaitGroup.new(1)
            ctx.spawn do
              stream.add_consumer(consumer) do # its deliver loop runs in ctx
                server_ch.@consumers_lock.synchronize { server_ch.@consumers[consumer.tag] = consumer }
              end
            ensure
              wg.done
            end
            wg.wait
            # The consumer counts a delivery before the channel records it,
            # and the deliver loop may be on another thread
            wait_for do
              consumer.unacked == msg_count &&
                server_ch.@unack_lock.synchronize { server_ch.unacked.size } == msg_count
            end
            sps = server_ch.@unack_lock.synchronize { server_ch.unacked.map(&.sp) }
            sps.size.should eq msg_count

            wg = WaitGroup.new(3)
            3.times do |t|
              ctx.spawn do
                sps.each_with_index do |sp, i|
                  consumer.reject(sp, requeue: true) if i % 3 == t
                end
              ensure
                wg.done
              end
            end
            wg.wait
            wait_for { stream.@redeliver_count.get >= msg_count }
            sleep 100.milliseconds # any duplicate redelivery
            stream.@redeliver_count.get.should eq msg_count
            consumer.unacked.should eq msg_count
            consumer.cursor.requeued.should be_empty
          end
        end
      end

      it "keeps an older segment mapped until its last requeued message is redelivered" do
        queue_name = Random::Secure.hex
        # Two messages per segment
        data = Bytes.new(LavinMQ::Config.instance.segment_size // 3)
        with_amqp_server do |s|
          with_channel(s) do |ch|
            q = ch.queue(queue_name, args: stream_queue_args)
            6.times { q.publish_confirm data }
            stream = s.vhosts["/"].queue(queue_name).as(LavinMQ::AMQP::Stream)
            store = stream.stream_msg_store
            first_seg, first = store.@segments.first

            ch.prefetch 10
            msgs = Channel(AMQP::Client::DeliverMessage).new(10)
            q.subscribe(no_ack: false, args: AMQP::Client::Arguments.new({"x-stream-offset": "first"})) do |msg|
              msgs.send msg
            end
            6.times { msgs.receive.ack }
            consumer = stream.consumers.first.as(LavinMQ::AMQP::StreamConsumer)
            wait_for { consumer.cursor.segment != first_seg }
            # Stop the deliver loop so the spec drives the redeliveries
            ch.flow(false)

            sp1, sp2 = stream.@msg_store_lock.synchronize do
              cursor = store.cursor(LavinMQ::AMQP::StreamOffset::First.new)
              sps = Array.new(2) { store.shift?(cursor).not_nil!.segment_position }
              cursor.close
              sps
            end
            sp1.segment.should eq first_seg
            sp2.segment.should eq first_seg
            consumer.cursor.requeue(sp1)
            consumer.cursor.requeue(sp2)

            stream.@msg_store_lock.synchronize { store.shift?(consumer.cursor) }
            StreamSpecHelpers.mapped_rss_kb(first.path).should be > 0
            stream.@msg_store_lock.synchronize { store.shift?(consumer.cursor) }
            StreamSpecHelpers.mapped_rss_kb(first.path).should eq 0
          end
        end
      end
    end

    describe "segment rollover" do
      it "unmaps the first segment when the stream has no consumers" do
        queue_name = Random::Secure.hex
        data = Bytes.new(LavinMQ::Config.instance.segment_size * 3 // 4)
        with_amqp_server do |s|
          with_channel(s) do |ch|
            q = ch.queue(queue_name, args: stream_queue_args)
            2.times { q.publish_confirm data }
          end
          stream = s.vhosts["/"].queue(queue_name).as(LavinMQ::AMQP::Stream)
          first = stream.stream_msg_store.@segments.first_value
          mapped_rss_kb(first.path).should eq 0
        end
      end

      it "gives readahead to a full segment a consumer moves into after reading the previous one fast" do
        queue_name = Random::Secure.hex
        data = Bytes.new(LavinMQ::Config.instance.segment_size // 2)
        with_amqp_server do |s|
          with_channel(s) do |ch|
            q = ch.queue(queue_name, args: stream_queue_args)
            3.times { q.publish_confirm data }
            store = s.vhosts["/"].queue(queue_name).as(LavinMQ::AMQP::Stream).stream_msg_store
            first, second, third = store.@segments.values
            third.should eq store.@wfile
            store.@segments.each_value { |segment| vm_flags(segment.path).should contain "rr" }

            received = Channel(Nil).new(3)
            ch.prefetch 1
            q.subscribe(no_ack: false, args: AMQP::Client::Arguments.new({"x-stream-offset": "first"})) do |msg|
              msg.ack
              received.send nil
            end
            3.times { received.receive }
            vm_flags(first.path).should contain "rr" # no read before it to go by
            vm_flags(second.path).should_not contain "rr"
            vm_flags(second.path).should_not contain "sr"
            vm_flags(third.path).should contain "rr" # the write segment
          end
        end
      end

      it "keeps random access on a segment being read when it's full" do
        queue_name = Random::Secure.hex
        data = Bytes.new(LavinMQ::Config.instance.segment_size // 2)
        with_amqp_server do |s|
          with_channel(s) do |ch|
            q = ch.queue(queue_name, args: stream_queue_args)
            q.publish_confirm "m"
            store = s.vhosts["/"].queue(queue_name).as(LavinMQ::AMQP::Stream).stream_msg_store
            first_seg, first = store.@segments.first
            ch.prefetch 1
            q.subscribe(no_ack: false, args: AMQP::Client::Arguments.new({"x-stream-offset": "first"})) { }
            wait_for { store.@segment_readers.has_key?(first_seg) }
            2.times { q.publish_confirm data }
            store.@wfile.should_not eq first
            vm_flags(first.path).should contain "rr"
          end
        end
      end

      it "restores readahead on a full segment before scanning it for an offset" do
        queue_name = Random::Secure.hex
        data = Bytes.new(LavinMQ::Config.instance.segment_size // 2)
        with_amqp_server do |s|
          with_channel(s) do |ch|
            q = ch.queue(queue_name, args: stream_queue_args)
            3.times { q.publish_confirm data }
            stream = s.vhosts["/"].queue(queue_name).as(LavinMQ::AMQP::Stream)
            store = stream.stream_msg_store
            first = store.@segments.first_value
            vm_flags(first.path).should contain "rr"
            stream.@msg_store_lock.synchronize { store.find_offset(LavinMQ::AMQP::StreamOffset::Absolute.new(1)) }
            vm_flags(first.path).should_not contain "rr"
            vm_flags(first.path).should_not contain "sr"
          end
        end
      end
    end
  {% end %}

  describe "segment readers" do
    it "tracks which segment each consumer is reading and releases on cancel" do
      queue_name = Random::Secure.hex
      data = Bytes.new(LavinMQ::Config.instance.segment_size // 2)
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue(queue_name, args: stream_queue_args)
          3.times { q.publish_confirm data }
          stream = s.vhosts["/"].queue(queue_name).as(LavinMQ::AMQP::Stream)
          store = stream.stream_msg_store
          last_seg = store.@segments.last_key

          ch.prefetch 1
          msgs = Channel(AMQP::Client::DeliverMessage).new
          tag = q.subscribe(no_ack: false, args: AMQP::Client::Arguments.new({"x-stream-offset": "first"})) do |msg|
            msgs.send msg
          end
          3.times { msgs.receive.ack }
          wait_for { store.@segment_readers == {last_seg => 1u32} }

          q.unsubscribe(tag)
          wait_for { store.@segment_readers.empty? }
        end
      end
    end

    it "keeps the count for consumers still in a shared segment" do
      queue_name = Random::Secure.hex
      with_amqp_server do |s|
        with_channel(s) do |ch|
          q = ch.queue(queue_name, args: stream_queue_args)
          q.publish_confirm "m"
          stream = s.vhosts["/"].queue(queue_name).as(LavinMQ::AMQP::Stream)
          store = stream.stream_msg_store
          seg = store.@segments.first_key

          ch.prefetch 1
          args = AMQP::Client::Arguments.new({"x-stream-offset": "first"})
          tag1 = q.subscribe(no_ack: false, args: args, &.ack)
          q.subscribe(no_ack: false, args: args, &.ack)
          wait_for { store.@segment_readers == {seg => 2u32} }

          q.unsubscribe(tag1)
          wait_for { store.@segment_readers == {seg => 1u32} }
        end
      end
    end
  end
end

describe LavinMQ::AMQP::StreamOffset do
  describe ".from_amqp" do
    it "parses first, last and next" do
      LavinMQ::AMQP::StreamOffset.from_amqp("first").should eq LavinMQ::AMQP::StreamOffset::First.new
      LavinMQ::AMQP::StreamOffset.from_amqp("last").should eq LavinMQ::AMQP::StreamOffset::Last.new
      LavinMQ::AMQP::StreamOffset.from_amqp("next").should eq LavinMQ::AMQP::StreamOffset::Next.new
    end

    it "parses non-negative integers of any width as absolute offsets" do
      LavinMQ::AMQP::StreamOffset.from_amqp(0).should eq LavinMQ::AMQP::StreamOffset::Absolute.new(0)
      LavinMQ::AMQP::StreamOffset.from_amqp(5u8).should eq LavinMQ::AMQP::StreamOffset::Absolute.new(5)
      LavinMQ::AMQP::StreamOffset.from_amqp(7i64).should eq LavinMQ::AMQP::StreamOffset::Absolute.new(7)
    end

    it "parses negative integers as a count from the end" do
      LavinMQ::AMQP::StreamOffset.from_amqp(-2).should eq LavinMQ::AMQP::StreamOffset::FromEnd.new(2)
    end

    it "saturates Int64::MIN" do
      LavinMQ::AMQP::StreamOffset.from_amqp(Int64::MIN).should eq LavinMQ::AMQP::StreamOffset::FromEnd.new(Int64::MAX)
    end

    it "parses timestamps" do
      t = Time.unix(1_700_000_000)
      LavinMQ::AMQP::StreamOffset.from_amqp(t).should eq LavinMQ::AMQP::StreamOffset::Timestamp.new(t)
    end

    it "returns nil when no offset is given" do
      LavinMQ::AMQP::StreamOffset.from_amqp(nil).should be_nil
    end

    it "rejects other values" do
      ["foo", 1.5, true].each do |value|
        expect_raises(LavinMQ::Error::PreconditionFailed, /x-stream-offset must be/) do
          LavinMQ::AMQP::StreamOffset.from_amqp(value)
        end
      end
    end
  end

  describe ".parse" do
    it "parses first, last, next and non-negative integers" do
      LavinMQ::AMQP::StreamOffset.parse("first").should eq LavinMQ::AMQP::StreamOffset::First.new
      LavinMQ::AMQP::StreamOffset.parse("last").should eq LavinMQ::AMQP::StreamOffset::Last.new
      LavinMQ::AMQP::StreamOffset.parse("next").should eq LavinMQ::AMQP::StreamOffset::Next.new
      LavinMQ::AMQP::StreamOffset.parse("12").should eq LavinMQ::AMQP::StreamOffset::Absolute.new(12)
    end

    it "parses negative integers as a count from the end, like x-stream-offset" do
      LavinMQ::AMQP::StreamOffset.parse("-2").should eq LavinMQ::AMQP::StreamOffset::FromEnd.new(2)
      LavinMQ::AMQP::StreamOffset.parse(-2i64).should eq LavinMQ::AMQP::StreamOffset::FromEnd.new(2)
      LavinMQ::AMQP::StreamOffset.parse(Int64::MIN).should eq LavinMQ::AMQP::StreamOffset::FromEnd.new(Int64::MAX)
    end

    it "parses integers" do
      LavinMQ::AMQP::StreamOffset.parse(12i64).should eq LavinMQ::AMQP::StreamOffset::Absolute.new(12)
    end

    it "parses ISO 8601 timestamps" do
      time = Time.utc(2026, 11, 17, 15, 4, 38)
      ["2026-11-17T15:04:38Z", "2026-11-17T16:04:38+01:00"].each do |value|
        LavinMQ::AMQP::StreamOffset.parse(value).should eq LavinMQ::AMQP::StreamOffset::Timestamp.new(time)
      end
    end

    it "defaults to first" do
      LavinMQ::AMQP::StreamOffset.parse(nil).should eq LavinMQ::AMQP::StreamOffset::First.new
    end

    it "rejects anything else" do
      ["foo", "1.5", "", "-", "99999999999999999999", "2026-13-45T00:00:00Z", 1.5, true, [1]].each do |value|
        expect_raises(LavinMQ::AMQP::StreamOffset::Error, "invalid offset #{value}") do
          LavinMQ::AMQP::StreamOffset.parse(value)
        end
      end
    end
  end
end

describe "LavinMQ::AMQP::StreamMessageStore#find_offset" do
  t0 = StreamSpecHelpers::T0

  it "resolves offsets within one segment" do
    with_datadir do |data_dir|
      store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
      StreamSpecHelpers.push(store, 5, 10)
      store.last_offset.should eq 5
      find = ->(o : LavinMQ::AMQP::StreamOffset::Any) { store.find_offset(o)[0] }
      find.call(LavinMQ::AMQP::StreamOffset::First.new).should eq 1
      find.call(LavinMQ::AMQP::StreamOffset::Last.new).should eq 1 # first message of the last segment
      find.call(LavinMQ::AMQP::StreamOffset::Next.new).should eq 6
      find.call(LavinMQ::AMQP::StreamOffset::Absolute.new(0)).should eq 1
      find.call(LavinMQ::AMQP::StreamOffset::Absolute.new(3)).should eq 3
      find.call(LavinMQ::AMQP::StreamOffset::Absolute.new(5)).should eq 5
      find.call(LavinMQ::AMQP::StreamOffset::Absolute.new(100)).should eq 6
      find.call(LavinMQ::AMQP::StreamOffset::FromEnd.new(1)).should eq 5
      find.call(LavinMQ::AMQP::StreamOffset::FromEnd.new(2)).should eq 4
      find.call(LavinMQ::AMQP::StreamOffset::FromEnd.new(100)).should eq 1
      find.call(LavinMQ::AMQP::StreamOffset::Timestamp.new(t0 - 1.second)).should eq 1
      find.call(LavinMQ::AMQP::StreamOffset::Timestamp.new(t0 + 2.seconds)).should eq 3
      find.call(LavinMQ::AMQP::StreamOffset::Timestamp.new(t0 + 2500.milliseconds)).should eq 4
      find.call(LavinMQ::AMQP::StreamOffset::Timestamp.new(t0 + 1.minute)).should eq 6
      store.close
    end
  end

  it "returns the segment and position of the offset" do
    with_datadir do |data_dir|
      store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
      StreamSpecHelpers.push(store, 2, 10)
      first_seg = store.@segments.first_key
      store.find_offset(LavinMQ::AMQP::StreamOffset::First.new).should eq({1i64, first_seg, 4u32})
      _, seg, pos = store.find_offset(LavinMQ::AMQP::StreamOffset::Absolute.new(2))
      seg.should eq first_seg
      pos.should be > 4u32
      store.find_offset(LavinMQ::AMQP::StreamOffset::Next.new).should eq({3i64, first_seg, store.@segments.last_value.size.to_u32})
      store.close
    end
  end

  it "resolves offsets across segments" do
    with_datadir do |data_dir|
      store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
      StreamSpecHelpers.push(store, 3, LavinMQ::Config.instance.segment_size // 2)
      store.@segments.size.should be >= 2
      last_seg = store.@segments.last_key
      last_first_offset = store.@segment_first_offset[last_seg]
      store.find_offset(LavinMQ::AMQP::StreamOffset::Last.new).should eq({last_first_offset, last_seg, 4u32})
      store.find_offset(LavinMQ::AMQP::StreamOffset::Absolute.new(3))[0].should eq 3
      store.find_offset(LavinMQ::AMQP::StreamOffset::FromEnd.new(1))[0].should eq 3
      store.find_offset(LavinMQ::AMQP::StreamOffset::Timestamp.new(t0 + 1.second))[0].should eq 2
      store.close
    end
  end

  it "resolves offsets below a segment dropped by retention to the first retained" do
    with_datadir do |data_dir|
      store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
      StreamSpecHelpers.push(store, 3, LavinMQ::Config.instance.segment_size // 2)
      store.max_length = 1
      store.drop_overflow
      first_retained = store.@segment_first_offset[store.@segments.first_key]
      first_retained.should be > 1
      store.find_offset(LavinMQ::AMQP::StreamOffset::Absolute.new(1))[0].should eq first_retained
      store.find_offset(LavinMQ::AMQP::StreamOffset::First.new)[0].should eq first_retained
      store.find_offset(LavinMQ::AMQP::StreamOffset::FromEnd.new(100))[0].should eq first_retained
      store.close
    end
  end

  it "raises ClosedError when the store is closed" do
    with_datadir do |data_dir|
      store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
      store.close
      expect_raises(LavinMQ::MessageStore::ClosedError) do
        store.find_offset(LavinMQ::AMQP::StreamOffset::First.new)
      end
    end
  end
end

describe LavinMQ::AMQP::StreamCursor do
  big = LavinMQ::Config.instance.segment_size // 2
  first = LavinMQ::AMQP::StreamOffset::First.new

  offsets = ->(store : LavinMQ::AMQP::StreamMessageStore, cursor : LavinMQ::AMQP::StreamCursor) do
    result = [] of Int64
    while env = store.shift?(cursor)
      result << StreamSpecHelpers.offset_from_headers(env.message.properties.headers)
    end
    result
  end

  it "reads messages in order across segments, with their offsets" do
    with_datadir do |data_dir|
      store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
      StreamSpecHelpers.push(store, 3, big)
      store.@segments.size.should be >= 2
      cursor = store.cursor(first)
      offsets.call(store, cursor).should eq [1, 2, 3]
      cursor.offset.should eq 4
      StreamSpecHelpers.push(store, 1)
      offsets.call(store, cursor).should eq [4]
      store.close
    end
  end

  it "is caught up at first/last on an empty stream" do
    [first, LavinMQ::AMQP::StreamOffset::Last.new].each do |start|
      with_datadir do |data_dir|
        store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
        cursor = store.cursor(start)
        cursor.caught_up?.should be_true
        StreamSpecHelpers.push(store, 1)
        offsets.call(store, cursor).should eq [1]
        store.close
      end
    end
  end

  it "starts at the resolved offset" do
    with_datadir do |data_dir|
      store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
      StreamSpecHelpers.push(store, 5)
      cursor = store.cursor(LavinMQ::AMQP::StreamOffset::FromEnd.new(2))
      offsets.call(store, cursor).should eq [4, 5]
      store.close
    end
  end

  it "steps over messages not matching its filter one shift at a time" do
    with_datadir do |data_dir|
      store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
      foo = AMQ::Protocol::Table.new({"x-stream-filter-value": "foo"})
      bar = AMQ::Protocol::Table.new({"x-stream-filter-value": "bar"})
      StreamSpecHelpers.push(store, 1, headers: bar)
      StreamSpecHelpers.push(store, 1, headers: foo)
      filter = LavinMQ::AMQP::ConsumerFilter.from_arguments(AMQ::Protocol::Table.new({"x-stream-filter": "foo"}))
      cursor = store.cursor(first, filter)
      store.shift?(cursor).should be_nil
      cursor.offset.should eq 2
      env = store.shift?(cursor).should_not be_nil
      StreamSpecHelpers.offset_from_headers(env.message.properties.headers).should eq 2
      cursor.caught_up?.should be_true
      store.close
    end
  end

  it "redelivers requeued messages first" do
    with_datadir do |data_dir|
      store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
      StreamSpecHelpers.push(store, 3)
      cursor = store.cursor(first)
      sp = store.shift?(cursor).should_not be_nil
      store.shift?(cursor)
      cursor.requeue(sp.segment_position)
      env = store.shift?(cursor).should_not be_nil
      env.redelivered.should be_true
      StreamSpecHelpers.offset_from_headers(env.message.properties.headers).should eq 1
      env = store.shift?(cursor).should_not be_nil
      env.redelivered.should be_false
      StreamSpecHelpers.offset_from_headers(env.message.properties.headers).should eq 3
      store.close
    end
  end

  it "skips requeued messages whose segment was dropped" do
    with_datadir do |data_dir|
      store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
      sps = StreamSpecHelpers.push(store, 3, big)
      cursor = store.cursor(LavinMQ::AMQP::StreamOffset::Absolute.new(3))
      cursor.requeue(sps.first)
      store.max_length = 1
      store.drop_overflow
      store.@segments.has_key?(sps.first.segment).should be_false
      offsets.call(store, cursor).should eq [3]
      store.close
    end
  end

  it "continues at the first retained offset when its segment is dropped" do
    with_datadir do |data_dir|
      store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
      StreamSpecHelpers.push(store, 6, LavinMQ::Config.instance.segment_size // 3) # two per segment
      cursor = store.cursor(first)
      store.shift?(cursor) # stays in the first segment
      store.max_length = 2
      store.drop_overflow
      store.@segments.has_key?(cursor.segment).should be_false
      first_retained = store.@segment_first_offset[store.@segments.first_key]
      first_retained.should be > 2
      offsets.call(store, cursor).should eq (first_retained..6).to_a
      store.close
    end
  end

  it "is caught up when there is nothing to read" do
    with_datadir do |data_dir|
      store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
      StreamSpecHelpers.push(store, 1)
      cursor = store.cursor(first)
      cursor.caught_up?.should be_false
      env = store.shift?(cursor).should_not be_nil
      cursor.caught_up?.should be_true
      cursor.requeue(env.segment_position)
      cursor.caught_up?.should be_false
      store.close
    end
  end

  it "pins its segment from the first shift until closed" do
    with_datadir do |data_dir|
      store = LavinMQ::AMQP::StreamMessageStore.new(data_dir, nil)
      StreamSpecHelpers.push(store, 3, big)
      first_seg = store.@segments.first_key
      last_seg = store.@segments.last_key
      cursor = store.cursor(first)
      store.@segment_readers.should be_empty
      store.shift?(cursor)
      store.@segment_readers.should eq({first_seg => 1u32})
      offsets.call(store, cursor)
      store.@segment_readers.should eq({last_seg => 1u32})
      cursor.close
      store.@segment_readers.should be_empty
      cursor.close
      store.@segment_readers.should be_empty
      StreamSpecHelpers.push(store, 1)
      store.shift?(cursor).should be_nil
      store.@segment_readers.should be_empty
      store.close
    end
  end
end
