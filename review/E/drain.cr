# Drains QUEUE, writes the ids of all messages to OUTP
require "amqp-client"
uri, queue, outp = ARGV[0], ARGV[1], ARGV[2]
f = File.open(outp, "w")
n = 0
c = AMQP::Client.new(uri).connect
ch = c.channel
q = ch.queue_declare(queue, durable: true, passive: true)
STDERR.puts "messages=#{q[:message_count]}"
last = Time.monotonic
ch.basic_consume(queue, no_ack: true) do |msg|
  f.puts msg.body_io.to_s.split('|', 2)[0]
  n += 1
  last = Time.monotonic
end
loop do
  sleep 1.second
  break if Time.monotonic - last > 3.seconds
end
c.close
f.close
STDERR.puts "drained=#{n}"
