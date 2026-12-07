# Durability check tool for workstream A.
#   msgcheck publish <uri> <queue-prefix> <queues> <count-per-queue> <ids-file>
#     declares durable queues <prefix>0..N-1 (+ a stream queue <prefix>-stream),
#     publishes persistent messages with body "<queue>:<seq>" with publisher
#     confirms, appends every confirmed body to <ids-file>
#   msgcheck consume <uri> <queue-prefix> <queues> <ids-file>
#     consumes everything from the queues (and reads the stream from the start),
#     diffs against <ids-file>: prints missing (confirmed but not received) and duplicates
require "amqp-client"

def queues(prefix, n)
  (0...n).map { |i| "#{prefix}#{i}" }
end

cmd, uri, prefix, nq = ARGV[0], ARGV[1], ARGV[2], ARGV[3].to_i
case cmd
when "publish"
  count = ARGV[4].to_i
  file = File.open(ARGV[5], "a")
  batch = Time.utc.to_unix_ms
  AMQP::Client.start(uri) do |c|
    ch = c.channel
    names = queues(prefix, nq)
    names.each { |q| ch.queue_declare(q, durable: true) }
    ch.queue_declare("#{prefix}-stream", durable: true, args: AMQP::Client::Arguments.new({"x-queue-type" => "stream"}))
    ch.confirm_select
    (names + ["#{prefix}-stream"]).each do |q|
      count.times do |i|
        body = "#{q}:#{batch}:#{i}"
        ch.basic_publish_confirm(body, "", q, props: AMQP::Client::Properties.new(delivery_mode: 2_u8))
        file.puts body
      end
      file.flush
    end
  end
  file.close
  puts "published #{(nq + 1) * count} confirmed"
when "consume"
  expected = File.read_lines(ARGV[4]).to_set
  got = Hash(String, Int32).new(0)
  AMQP::Client.start(uri) do |c|
    ch = c.channel
    queues(prefix, nq).each do |q|
      while msg = ch.basic_get(q, no_ack: true)
        got[msg.body_io.to_s] += 1
      end
    end
    ch.prefetch(1000)
    done = Channel(Nil).new
    n = 0
    target = expected.count(&.starts_with?("#{prefix}-stream:"))
    if target > 0
      ch.basic_consume("#{prefix}-stream", no_ack: false, args: AMQP::Client::Arguments.new({"x-stream-offset" => "first"})) do |msg|
        got[msg.body_io.to_s] += 1
        msg.ack
        n += 1
        done.send(nil) if n == target
      end
      select
      when done.receive
      when timeout(30.seconds)
        STDERR.puts "stream: timeout after #{n}/#{target}"
      end
    end
  end
  missing = expected.reject { |e| got.has_key?(e) }
  dups = got.select { |_, v| v > 1 }
  extra = got.keys.reject { |k| expected.includes?(k) }
  puts "expected=#{expected.size} received_unique=#{got.size} missing=#{missing.size} duplicates=#{dups.size} unconfirmed_extra=#{extra.size}"
  missing.first(10).each { |m| puts "  missing #{m}" }
end
