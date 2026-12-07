# Confirmed-publish load generator. Records every confirmed message id.
# Usage: loadgen URIS QUEUE OUTDIR [rate=500] [size=256] [window=128]
# Stops when OUTDIR/stop exists. Rotates over URIS on connection failure.
require "amqp-client"

uris = ARGV[0].split(',')
queue = ARGV[1]
outdir = ARGV[2]
rate = (ARGV[3]? || "500").to_i
size = (ARGV[4]? || "256").to_i
window = (ARGV[5]? || "128").to_i
Dir.mkdir_p outdir
confirmed = File.open(File.join(outdir, "confirmed.txt"), "a")
nacked = File.open(File.join(outdir, "unconfirmed_on_close.txt"), "a")
log = File.open(File.join(outdir, "loadgen.log"), "a")
log.sync = true

def ts : String
  Time.utc.to_s("%H:%M:%S.%3N")
end

seq = 0_i64
count = 0_i64
last_confirm = Time.monotonic
max_gap = Time::Span.zero
gap_threshold = 300.milliseconds
lock = Mutex.new
stop_file = File.join(outdir, "stop")
idx = 0

spawn do
  loop do
    sleep 1.second
    lock.synchronize { confirmed.flush; nacked.flush }
    log.puts "#{ts} stat confirmed=#{count} seq=#{seq} uri=#{uris[idx % uris.size]}"
  end
end

pad = "x" * {size - 24, 0}.max
# A proc per id: Crystal closures capture loop variables by reference
make_cb = ->(id : Int64, sem : ::Channel(Nil)) do
  ->(ok : Bool) do
    sem.receive?
    now = Time.monotonic
    lock.synchronize do
      if ok
        gap = now - last_confirm
        if gap > gap_threshold
          log.puts "#{ts} gap #{gap.total_seconds.round(3)}s before id=#{id}"
          max_gap = gap if gap > max_gap
        end
        last_confirm = now
        count += 1
        confirmed.puts id
      else
        nacked.puts id
      end
    end
    nil
  end
end
until File.exists?(stop_file)
  uri = uris[idx % uris.size]
  begin
    c = AMQP::Client.new(uri).connect
    begin
      ch = c.channel
      ch.queue_declare(queue, durable: true)
      ch.confirm_select
      log.puts "#{ts} connected #{uri}"
      sem = ::Channel(Nil).new(window) # fresh window per connection
      interval = rate > 0 ? (1.0 / rate).seconds : Time::Span.zero
      nxt = Time.monotonic
      until File.exists?(stop_file)
        loop do
          select
          when sem.send(nil) then break
          when timeout(200.milliseconds)
            stalled = Time.monotonic - last_confirm
            if stalled > 10.seconds
              log.puts "#{ts} STALL no confirm for #{stalled.total_seconds.round(1)}s on #{uri}, channel_closed=#{ch.closed?} conn_closed=#{c.closed?}"
              system("ss -tnpe state all '( dport = :5672 or sport = :5672 )' >> #{outdir}/stall_ss.txt 2>&1")
              raise "stalled" if stalled > 30.seconds
            end
            if c.closed?
              log.puts "#{ts} connection closed while waiting for confirm window"
              raise "closed"
            end
          end
        end
        seq += 1
        id = seq
        body = "#{id}|#{pad}".to_slice
        ch.basic_publish(body, body.size, "", queue, props: AMQP::Client::Properties.new(delivery_mode: 2_u8), blk: make_cb.call(id, sem))
        if rate > 0
          nxt += interval
          d = nxt - Time.monotonic
          if d > Time::Span.zero
            sleep d
          else
            nxt = Time.monotonic if d < -1.second
          end
        end
      end
      ch.wait_for_confirms
    ensure
      c.close rescue nil
    end
  rescue ex
    log.puts "#{ts} error #{uri}: #{ex.class} #{ex.message}"
    idx += 1
    sleep 0.2.seconds
  end
end
lock.synchronize { confirmed.flush; nacked.flush }
log.puts "#{ts} done confirmed=#{count} published=#{seq} max_gap=#{max_gap.total_seconds.round(3)}s"
