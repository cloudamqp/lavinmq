# MQTT QoS1 durability publisher: records the payload id of every PUBACKed publish.
# mqttpub <outprefix> <duration_s> host1 host2 ...   (topic dur/<id>, port 1883, user t/t)
require "socket"
require "mqtt-protocol"

prefix, duration, hosts = ARGV[0], ARGV[1].to_i, ARGV[2..]
confirmed = File.open("#{prefix}.confirmed", "w")
events = File.open("#{prefix}.events", "w")
rate = ENV.fetch("RATE", "1000").to_f
seq = 0_i64
total = 0_i64
outages = [] of Float64
down_since : Float64? = nil
deadline = Time.instant + duration.seconds
hi = 0
while Time.instant < deadline
  host = hosts[hi % hosts.size]; hi += 1
  begin
    sock = TCPSocket.new(host, 1883, connect_timeout: 2.seconds)
    sock.read_timeout = 4.seconds
    sock.write_timeout = 4.seconds
    io = MQTT::Protocol::IO.new(sock)
    MQTT::Protocol::Connect.new(client_id: "durpub", clean_session: true, keepalive: 60u16,
      username: "t", password: "t".to_slice, will: nil).to_io(io)
    sock.flush
    ack = MQTT::Protocol::Packet.from_io(io)
    raise "no connack: #{ack.class}" unless ack.is_a?(MQTT::Protocol::Connack) && ack.return_code.accepted?
    events.puts "#{Time.utc.to_unix_f} connected #{host}"; events.flush
    pid = 0u16
    while Time.instant < deadline
      inflight = {} of UInt16 => Int64
      50.times do
        id = (seq += 1)
        pid = pid == UInt16::MAX ? 1u16 : pid + 1
        inflight[pid] = id
        MQTT::Protocol::Publish.new(topic: "dur/x", payload: id.to_s.to_slice, packet_id: pid, dup: false, qos: 1u8, retain: false).to_io(io)
      end
      sock.flush
      until inflight.empty?
        pkt = MQTT::Protocol::Packet.from_io(io)
        if pkt.is_a?(MQTT::Protocol::PubAck)
          if id = inflight.delete(pkt.packet_id)
            confirmed.puts id
            total += 1
            if ds = down_since
              outages << Time.utc.to_unix_f - ds
              events.puts "#{Time.utc.to_unix_f} recovered downtime=#{(Time.utc.to_unix_f - ds).round(3)} via #{host}"; events.flush
              down_since = nil
            end
          end
        end
      end
      confirmed.flush
      sleep (50.0 / rate).seconds
    end
    sock.close
  rescue ex
    down_since ||= Time.utc.to_unix_f
    events.puts "#{Time.utc.to_unix_f} error #{host} #{ex.class}: #{ex.message}"; events.flush
    sock.try &.close rescue nil
    confirmed.flush
    sleep 0.1.seconds
  end
end
s = "published_attempted=#{seq} confirmed=#{total} outages=#{outages.size} max_down=#{(outages.max? || 0).round(3)} avg_down=#{(outages.empty? ? 0 : outages.sum / outages.size).round(3)}"
events.puts s; puts s
confirmed.close; events.close
