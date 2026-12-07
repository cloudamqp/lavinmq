# Confirmed-publish load generator / drainer for durability checks.
# publish: loadgen pub <uris,comma> <queue> <confirmed_out> [batch=20] [sleep_ms=5]
#   Writes each confirmed id (one per line, flushed) and gap events to stderr.
#   Runs until SIGTERM/SIGINT; prints max confirm gap (downtime) on exit.
# consume: loadgen sub <uris,comma> <queue> <out>   drains until 5 s idle.
require "amqp-client"

mode, uris_s, qname, out_path = ARGV[0], ARGV[1], ARGV[2], ARGV[3]
uris = uris_s.split(',')
batch = (ARGV[4]? || "20").to_i
sleep_ms = (ARGV[5]? || "5").to_i
STDOUT.sync = true

def ts
  Time.utc.to_s("%H:%M:%S.%L")
end

if mode == "pub"
  out = File.open(out_path, "a")
  stop = Atomic(Bool).new(false)
  Signal::TERM.trap { stop.set(true) }
  Signal::INT.trap { stop.set(true) }
  id = (File.exists?(out_path + ".next") ? File.read(out_path + ".next").to_i64 : 0_i64)
  last_ok = Time.instant
  max_gap = Time::Span.zero
  gaps = [] of String
  confirmed = 0
  i = 0
  until stop.get
    uri = uris[i % uris.size]; i += 1
    begin
      c = AMQP::Client.new(uri).connect
      begin
        ch = c.channel
        ch.confirm_select
        q = ch.queue(qname, durable: true)
        STDERR.puts "#{ts} connected #{uri}"
        props = AMQP::Client::Properties.new(delivery_mode: 2_u8)
        until stop.get
          ids = Array(Int64).new(batch) { id += 1 }
          ids.each { |x| q.publish(x.to_s, props: props) }
          raise "nack" unless ch.wait_for_confirms
          ids.each { |x| out.puts x }
          out.flush
          confirmed += ids.size
          now = Time.instant
          gap = now - last_ok
          if gap > 1.second
            gaps << "#{ts} gap #{gap.total_seconds.round(2)}s"
            STDERR.puts gaps.last
          end
          max_gap = gap if gap > max_gap
          last_ok = now
          sleep sleep_ms.milliseconds if sleep_ms > 0
        end
      ensure
        c.close rescue nil
      end
    rescue ex
      STDERR.puts "#{ts} #{uri}: #{ex.class} #{ex.message}"
      sleep 200.milliseconds
    end
  end
  File.write(out_path + ".next", id.to_s)
  puts "confirmed=#{confirmed} max_gap=#{max_gap.total_seconds.round(2)}s gaps=#{gaps.size}"
else
  out = File.open(out_path, "w")
  n = 0
  uris.each do |uri|
    begin
      c = AMQP::Client.new(uri).connect
      begin
        ch = c.channel
        ch.prefetch(1000)
        q = ch.queue(qname, durable: true)
        idle = Channel(Nil).new
        last = Atomic(Int64).new(Time.utc.to_unix_ms)
        q.subscribe(no_ack: true) do |m|
          out.puts m.body_io.to_s
          n += 1
          last.set(Time.utc.to_unix_ms)
        end
        until Time.utc.to_unix_ms - last.get > 5000
          sleep 500.milliseconds
        end
      ensure
        c.close rescue nil
      end
      break
    rescue ex
      STDERR.puts "#{uri}: #{ex.message}"
    end
  end
  out.close
  puts "consumed=#{n}"
end
