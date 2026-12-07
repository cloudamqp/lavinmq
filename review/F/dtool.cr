# Durability load tool: publish with confirms (or tx), record confirmed ids; consume & diff.
# dtool publish <outprefix> <duration_s> [tx|confirm] uri1 uri2 ...
# dtool consume <out> uri
require "amqp-client"

QUEUE = ENV.fetch("DQ", "dq")
RATE  = ENV.fetch("RATE", "0").to_f

def now_s : Float64
  Time.utc.to_unix_f
end

class Pub
  @confirmed : File
  @events : File
  @seq = 0_i64
  @gen = 0
  @total_confirmed = 0_i64
  @nacked = 0_i64
  @late = 0_i64
  @last_progress = Time.instant
  @down_since : Float64? = nil
  @outages = [] of Float64

  def initialize(prefix, @mode : String)
    @confirmed = File.open("#{prefix}.confirmed", "w")
    @events = File.open("#{prefix}.events", "w")
  end

  def ev(s)
    @events.puts "#{now_s} #{s}"
    @events.flush
  end

  def progress(uri)
    @last_progress = Time.instant
    if ds = @down_since
      d = now_s - ds
      @outages << d
      ev "recovered downtime=#{d.round(3)} via #{uri}"
      @down_since = nil
    end
  end

  def worker(uri, gen, deadline)
    conn = AMQP::Client.new(uri + "?heartbeat=0").connect
    begin
      ch = conn.channel
      ch.queue_declare(QUEUE, durable: true)
      @mode == "tx" ? ch.tx_select : ch.confirm_select
      ev "connected #{uri} gen=#{gen}"
      props = AMQP::Client::Properties.new(delivery_mode: 2_u8)
      while Time.instant < deadline && gen == @gen
        if @mode == "tx"
          ids = (1..20).map { @seq += 1 }
          ids.each { |id| ch.basic_publish(id.to_s, "", QUEUE, props: props) }
          ch.tx_commit
          ids.each { |id| @confirmed.puts id }
          @total_confirmed += ids.size
          progress(uri)
        else
          100.times do
            id = (@seq += 1)
            ch.basic_publish(id.to_s, "", QUEUE, props: props) do |ok|
              if ok
                @confirmed.puts id
                @total_confirmed += 1
                if gen != @gen
                  @late += 1
                  ev "late confirm id=#{id} on abandoned gen=#{gen} #{uri}"
                end
                progress(uri)
              else
                @nacked += 1
              end
            end
          end
          ch.wait_for_confirms
          if (r = RATE) > 0
            sleep (100.0 / r).seconds
          end
        end
        @confirmed.flush
      end
    ensure
      conn.close(no_wait: true) rescue nil
    end
  rescue ex
    @down_since ||= now_s
    ev "error #{uri} gen=#{gen} #{ex.class}: #{ex.message}"
  ensure
    @confirmed.flush
  end

  # A method, so each fiber gets its own done channel (a block would capture the loop variable)
  def spawn_worker(uri, gen, deadline, done)
    spawn { worker(uri, gen, deadline); done.send nil }
  end

  def run(duration, uris, stall)
    deadline = Time.instant + duration.seconds
    ui = 0
    prog = File.open(@confirmed.path.sub(".confirmed", ".progress"), "w")
    spawn do
      last = -1_i64
      while Time.instant < deadline + 2.seconds
        if @total_confirmed != last
          prog.puts "#{now_s.round(3)} #{@total_confirmed}"
          prog.flush
          last = @total_confirmed
        end
        sleep 0.05.seconds
      end
    end
    while Time.instant < deadline
      uri = uris[ui % uris.size]
      ui += 1
      gen = (@gen += 1)
      done = Channel(Nil).new(1)
      @last_progress = Time.instant
      spawn_worker(uri, gen, deadline, done)
      loop do
        select
        when done.receive
          break
        when timeout(0.2.seconds)
          if Time.instant - @last_progress > stall.seconds
            @down_since ||= now_s
            ev "stall #{uri} gen=#{gen}, abandoning connection"
            @gen += 1 # tells the worker to stop if it ever wakes
            break
          end
        end
      end
      sleep 0.1.seconds if Time.instant < deadline
    end
    sleep 1.second # late confirms from abandoned workers
    @confirmed.flush
    summary = "published_attempted=#{@seq} confirmed=#{@total_confirmed} nack_or_unconfirmed_on_close=#{@nacked} late_confirms_on_abandoned_conn=#{@late} outages=#{@outages.size} max_down=#{(@outages.max? || 0).round(3)} avg_down=#{(@outages.empty? ? 0 : @outages.sum / @outages.size).round(3)} still_down=#{!@down_since.nil?}"
    @events.puts summary
    puts summary
    @events.flush
  end
end

def publish(prefix, duration, mode, uris)
  Pub.new(prefix, mode).run(duration, uris, ENV.fetch("STALL", "4").to_i)
end

def consume(path, uri)
  f = File.open(path, "w")
  n = 0
  last = Time.instant
  conn = AMQP::Client.new(uri).connect
  ch = conn.channel
  q = ch.queue_declare(QUEUE, durable: true, passive: true)
  STDERR.puts "queue has #{q[:message_count]}"
  ch.prefetch 1000
  ch.basic_consume(QUEUE, no_ack: true, block: false) do |msg|
    f.puts msg.body_io.to_s
    n += 1
    last = Time.instant
  end
  until Time.instant - last > 3.seconds
    sleep 0.5.seconds
  end
  f.close
  puts "consumed=#{n}"
end

# Broker responsiveness: basic.qos round trip every 0.5 s on a dedicated connection
# (heartbeat HB); logs "ts latency_s" or "ts error ...", reconnects on errors.
def ping(path, secs, uris)
  f = File.open(path, "w")
  deadline = Time.instant + secs.seconds
  ui = 0
  while Time.instant < deadline
    uri = uris[ui % uris.size]; ui += 1
    begin
      conn = AMQP::Client.new(uri + "?heartbeat=#{ENV.fetch("HB", "10")}").connect
      ch = conn.channel
      while Time.instant < deadline
        t = Time.instant
        ch.basic_qos(1)
        f.puts "#{now_s.round(3)} #{(Time.instant - t).total_seconds.round(4)}"
        f.flush
        sleep 0.5.seconds
      end
      conn.close rescue nil
    rescue ex
      f.puts "#{now_s.round(3)} error #{uri} #{ex.class}: #{ex.message}"
      f.flush
      sleep 0.2.seconds
    end
  end
  f.close
end

case ARGV[0]
when "publish" then publish(ARGV[1], ARGV[2].to_i, ARGV[3], ARGV[4..])
when "consume" then consume(ARGV[1], ARGV[2])
when "ping"    then ping(ARGV[1], ARGV[2].to_i, ARGV[3..])
end
