require "./spec_helper"
require "../src/lavinmqperf/perf"
require "../src/lavinmqperf/ticker"
require "../src/lavinmqperf/amqp/*"
require "../src/lavinmqperf/mqtt/*"
require "./mqtt/spec_helper"

# Monkey-patch to redirect output to captured IO
module LavinMQPerf
  class Perf
    def puts(*args, **options)
      @io.puts(*args, **options)
    end

    def print(*args)
      @io.print(*args)
    end
  end
end

private module MqttServer
  extend MqttHelpers

  # Leaves a QoS 2 delivery to consumer-0 without its PUBCOMP
  def self.interrupt_consumer(server, publisher)
    with_client_io(server) do |client|
      connect(client, client_id: "consumer-0", clean_session: false)
      subscribe(client, topic_filters: mk_topic_filters({"perf-test", 2u8}))
      publish(publisher, topic: "perf-test", qos: 2u8, packet_id: 1u16)
      id = read_packet(client).as(MQTT::Protocol::Publish).packet_id.should_not be_nil
      MQTT::Protocol::PubRec.new(id).to_io(client)
      read_packet(client).should be_a(MQTT::Protocol::PubRel)
    end
  end
end

describe "LavinMQPerf" do
  describe "Perf base class" do
    it "should have AMQP banner" do
      perf = LavinMQPerf::Perf.new
      perf.amqp_banner.should contain("throughput")
      perf.amqp_banner.should contain("bind-churn")
      perf.amqp_banner.should contain("queue-churn")
    end

    it "should have MQTT banner" do
      perf = LavinMQPerf::Perf.new
      perf.mqtt_banner.should contain("throughput")
    end

    it "should capture output with IO parameter" do
      io = IO::Memory.new
      perf = LavinMQPerf::Perf.new(io)
      perf.amqp_banner.should_not be_empty
    end
  end

  describe "AMQP::Throughput" do
    it "should accept IO parameter" do
      io = IO::Memory.new
      throughput = LavinMQPerf::AMQP::Throughput.new(io)
      throughput.should_not be_nil
    end

    it "should fail with invalid argument" do
      io = IO::Memory.new
      throughput = LavinMQPerf::AMQP::Throughput.new(io, io)

      # abort writes to err_io and calls exit, which raises SpecExit in tests
      expect_raises(SpecExit) do
        throughput.run(["--invalid-flag"])
      end
    end

    it "should verify summary averages are correct", tags: "slow" do
      with_amqp_server do |s|
        io = IO::Memory.new
        throughput = LavinMQPerf::AMQP::Throughput.new(io)

        throughput.run([
          "--uri=amqp://guest:guest@localhost:#{amqp_port(s)}",
          "-x", "1",
          "-y", "1",
          "-z", "2",
        ])

        # Parse output line by line
        io.rewind
        publish_rates = [] of Int32
        consume_rates = [] of Int32
        reported_avg_publish = 0
        reported_avg_consume = 0

        while line = io.gets
          if match = line.match(/Publish rate: (\d+) msgs\/s Consume rate: (\d+) msgs\/s/)
            publish_rates << match[1].to_i
            consume_rates << match[2].to_i
          elsif match = line.match(/Average publish rate: (\d+) msgs\/s/)
            reported_avg_publish = match[1].to_i
          elsif match = line.match(/Average consume rate: (\d+) msgs\/s/)
            reported_avg_consume = match[1].to_i
          end
        end

        # Verify we got rate reports (should be ~2 reports for a 2 second test)
        publish_rates.size.should be > 0
        consume_rates.size.should be > 0

        # Verify summary values are in a reasonable range (within 50% of reported rates)
        # This accounts for timing variations and difference in calculations
        reported_avg_publish.should be > 0
        measured_avg_publish = publish_rates.sum / publish_rates.size
        (reported_avg_publish.to_f / measured_avg_publish).should be_close(1.0, 0.5)
        reported_avg_consume.should be > 0
        measured_avg_consume = consume_rates.sum / consume_rates.size
        (reported_avg_consume.to_f / measured_avg_consume).should be_close(1.0, 0.5)
      end
    end
  end

  describe "Ticker" do
    # A stalled process only runs ops late, never ahead of schedule, so this holds under load
    it "paces evenly across the configured rate window" do
      rate = 500
      total_ops = 250
      timestamps = Array(Time::Span).new(total_ops)
      start = Time.instant # before the ticker's own start
      ticker = LavinMQPerf::Ticker.new(rate)
      total_ops.times do
        ticker.tick
        timestamps << Time.instant - start
      end

      timestamps.each_with_index(1) do |ts, op|
        ts.should be >= (op / rate).seconds - LavinMQPerf::Ticker::SLEEP_GRANULARITY
      end
    end

    # The consume path hands the ticker to a helper method per message, so it
    # must keep state across calls — a value type would reset every call and
    # skip pacing. Ticking through an indirection locks that in.
    it "keeps pacing when ticked through another method" do
      ticker = LavinMQPerf::Ticker.new(500)
      tick = ->(t : LavinMQPerf::Ticker) { t.tick }
      start = Time.instant
      250.times { tick.call(ticker) }
      (Time.instant - start).should be >= (250.0 / 500).seconds * 0.7
    end
  end

  describe "MQTT::Throughput" do
    it "should accept IO parameter" do
      io = IO::Memory.new
      throughput = LavinMQPerf::MQTT::Throughput.new(io)
      throughput.should_not be_nil
    end

    it "should fail with invalid argument" do
      io = IO::Memory.new
      throughput = LavinMQPerf::MQTT::Throughput.new(io, io)

      # abort writes to err_io and calls exit, which raises SpecExit in tests
      expect_raises(SpecExit) do
        throughput.run(["--invalid-flag"])
      end
    end

    {0, 1, 2}.each do |qos|
      it "should publish and consume at QoS #{qos}" do
        # A window of one packet id stops the flow at the first unfinished handshake
        LavinMQ::Config.instance.max_inflight_messages = 1_u16
        LavinMQ::Config.instance.max_awaiting_pubrel = 1_u16
        MqttServer.with_server do |server|
          port = server.mqtt_server.@listeners.select(TCPServer).first.local_address.port
          io = IO::Memory.new
          LavinMQPerf::MQTT::Throughput.new(io).run([
            "--uri=mqtt://localhost:#{port}",
            "--qos=#{qos}", "--verify", "--quiet", "--json",
            "-C", "50", "-D", "50", "-z", "5",
          ])

          summary = JSON.parse(io.to_s.lines.find!(&.starts_with?('{')))
          summary["total_published"].should eq 50
          summary["total_consumed"].should eq 50
        end
      ensure
        LavinMQ::Config.instance.max_inflight_messages = UInt16::MAX
        LavinMQ::Config.instance.max_awaiting_pubrel = UInt16::MAX
      end
    end

    {1, 2}.each do |qos|
      it "should publish every QoS #{qos} message after a publisher stopped mid-handshake" do
        MqttServer.with_server do |server|
          MqttServer.with_client_io(server) do |client|
            MqttServer.connect(client, client_id: "publisher-0", clean_session: false)
            MqttServer.publish(client, topic: "other", qos: 2u8, packet_id: 1u16)
          end

          port = server.mqtt_server.@listeners.select(TCPServer).first.local_address.port
          io = IO::Memory.new
          LavinMQPerf::MQTT::Throughput.new(io).run([
            "--uri=mqtt://localhost:#{port}", "--qos=#{qos}", "--quiet", "--json",
            "-C", "50", "-D", "50", "-z", "5",
          ])

          summary = JSON.parse(io.to_s.lines.find!(&.starts_with?('{')))
          summary["total_consumed"].should eq 50
        end
      end
    end

    it "should resume the session of a consumer that stopped mid-handshake" do
      MqttServer.with_server do |server|
        MqttServer.with_client_io(server) do |publisher|
          MqttServer.connect(publisher, client_id: "other")
          MqttServer.interrupt_consumer(server, publisher)
          MqttServer.publish(publisher, topic: "perf-test", qos: 2u8, packet_id: 2u16)
        end

        port = server.mqtt_server.@listeners.select(TCPServer).first.local_address.port
        io = IO::Memory.new
        LavinMQPerf::MQTT::Throughput.new(io).run([
          "--uri=mqtt://localhost:#{port}", "--qos=2", "--quiet", "--json",
          "-C", "50", "-D", "52", "-z", "5",
        ])

        summary = JSON.parse(io.to_s.lines.find!(&.starts_with?('{')))
        summary["total_consumed"].should eq 52
      end
    end

    it "should stop at the consume limit when a resumed session reaches it" do
      MqttServer.with_server do |server|
        MqttServer.with_client_io(server) do |publisher|
          MqttServer.connect(publisher, client_id: "other")
          MqttServer.interrupt_consumer(server, publisher)
        end

        port = server.mqtt_server.@listeners.select(TCPServer).first.local_address.port
        io = IO::Memory.new
        LavinMQPerf::MQTT::Throughput.new(io).run([
          "--uri=mqtt://localhost:#{port}", "--qos=2", "--quiet", "--json",
          "-x", "0", "-D", "1", "-z", "8",
        ])

        summary = JSON.parse(io.to_s.lines.find!(&.starts_with?('{')))
        summary["total_consumed"].should eq 1
        summary["elapsed_seconds"].as_f.should be < 5
      end
    end
  end
end
