# Drains queue "fence" via any node and prints every message body (one per line)
require "amqp-client"
hosts = (ARGV[0]? || "127.0.0.1,127.0.0.2,127.0.0.3").split(',')
hosts.each do |host|
  AMQP::Client.new("amqp://test:test@#{host}:5672").connect.tap do |c|
    ch = c.channel
    q = ch.queue_declare("fence", durable: true, passive: true)
    while msg = ch.basic_get("fence", no_ack: true)
      puts msg.body_io.to_s
    end
    c.close
  end
  exit 0
rescue ex
  STDERR.puts "#{host}: #{ex.message}"
end
exit 1
