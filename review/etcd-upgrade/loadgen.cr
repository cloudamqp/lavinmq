# Usage:
#   loadgen pub  <uri,uri,...> <out> [batch=50] [batch_interval_ms=100]
#   loadgen con  <uri,uri,...> <out>
#   loadgen drain <uri> <out>
# pub writes "id\tunix_ms" per confirmed message; con/drain write "id" per delivery (before ack).
require "amqp-client"

QUEUE = ENV.fetch("Q", "loadq")
mode, uris_s, outpath = ARGV[0], ARGV[1], ARGV[2]
uris = uris_s.split(",")
file = File.open(outpath, "a")
file.sync = true
running = true
Signal::TERM.trap { running = false; exit if mode == "con" }
Signal::INT.trap { running = false }

def ts
  Time.utc.to_unix_ms
end

def log(msg)
  STDERR.puts "#{Time.utc.to_s("%H:%M:%S.%L")} #{msg}"
end

case mode
when "pub"
  batch = (ARGV[3]? || "50").to_i
  interval = (ARGV[4]? || "100").to_i.milliseconds
  id = (ENV["START_ID"]? || "1").to_i64
  i = 0
  while running
    uri = uris[i % uris.size]; i += 1
    begin
      c = AMQP::Client.new(uri).connect
      begin
        ch = c.channel
        ch.queue_declare(QUEUE, durable: true)
        ch.confirm_select
        log "pub connected #{uri}"
        props = AMQP::Client::Properties.new(delivery_mode: 2_u8)
        while running
          first = id
          batch.times { ch.basic_publish(id.to_s, "", QUEUE, props: props); id += 1 }
          if ch.wait_for_confirms
            t = ts
            (first...id).each { |n| file.puts "#{n}\t#{t}" }
          else
            log "nack batch #{first}..#{id - 1}"
          end
          sleep interval
        end
      ensure
        c.close rescue nil
      end
    rescue ex
      log "pub error #{uri}: #{ex.class} #{ex.message}"
      sleep 0.2.seconds
    end
  end
when "con"
  i = 0
  while running
    uri = uris[i % uris.size]; i += 1
    begin
      c = AMQP::Client.new(uri).connect
      begin
        ch = c.channel
        ch.prefetch(200)
        ch.queue_declare(QUEUE, durable: true)
        log "con connected #{uri}"
        ch.basic_consume(QUEUE, no_ack: false, block: true) do |m|
          file.puts m.body_io.to_s
          m.ack
        end
      ensure
        c.close rescue nil
      end
    rescue ex
      log "con error #{uri}: #{ex.class} #{ex.message}"
      sleep 0.2.seconds
    end
  end
when "drain"
  c = AMQP::Client.new(uris[0]).connect
  begin
    ch = c.channel
    q = ch.queue_declare(QUEUE, durable: true)
    n = 0
    while m = ch.basic_get(QUEUE, no_ack: false)
      file.puts m.body_io.to_s
      m.ack
      n += 1
    end
    log "drained #{n}"
  ensure
    c.close rescue nil
  end
end
file.close
