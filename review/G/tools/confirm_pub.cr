# Publishes persistent messages with ids 0.. and publisher confirms to any
# node, reconnecting on errors, and appends every confirmed id to a file.
# Usage: confirm_pub OUT_FILE SECONDS [hosts=127.0.0.1,127.0.0.2,127.0.0.3] [inflight=50]
require "amqp-client"

outf = File.open(ARGV[0], "a")
outf.sync = true
duration = ARGV[1].to_i.seconds
hosts = (ARGV[2]? || "127.0.0.1,127.0.0.2,127.0.0.3").split(',')
inflight = (ARGV[3]? || "50").to_i
deadline = Time.instant + duration
next_id = 0i64
# confirmed, nacked; a method so each callback captures its own id
counts = StaticArray(Int64, 2).new(0i64).to_a
def on_confirm(id : Int64, file : IO, sem : Channel(Nil), counts : Array(Int64)) : Proc(Bool, Nil)
  ->(ok : Bool) do
    if ok
      file.puts id
      counts[0] += 1
    else
      counts[1] += 1
    end
    sem.receive?
    nil
  end
end
errors = 0
props = AMQP::Client::Properties.new(delivery_mode: 2u8)
while Time.instant < deadline
  host = hosts.sample
  begin
    AMQP::Client.new("amqp://test:test@#{host}:5672").connect.tap do |c|
      ch = c.channel
      ch.queue_declare("fence", durable: true)
      ch.confirm_select
      sem = Channel(Nil).new(inflight)
      while Time.instant < deadline
        id = next_id
        next_id += 1
        loop do
          select
          when sem.send(nil) then break
          when timeout(1.second)
            raise "channel closed with unconfirmed publishes" if ch.closed? || c.closed?
          end
        end
        body = id.to_s.to_slice
        ch.basic_publish(body, body.size, "", "fence", props: props, blk: on_confirm(id, outf, sem, counts))
      end
      ch.wait_for_confirms rescue nil
      c.close
    end
  rescue ex
    errors += 1
    STDERR.puts "#{Time.utc} #{host}: #{ex.class} #{ex.message}"
    sleep 0.2.seconds
  end
end
STDERR.puts "published_upto=#{next_id} confirmed=#{counts[0]} nacked=#{counts[1]} reconnects=#{errors}"
