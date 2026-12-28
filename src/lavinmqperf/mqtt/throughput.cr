require "../../lavinmq/mqtt/protocol"
require "json"
require "wait_group"
require "../perf"
require "atomic"
require "openssl"

module LavinMQPerf
  module MQTT
    class Throughput < Perf
      @publishers = 1
      @consumers = 1
      @size = 16
      @verify = false
      @topic = "perf-test"
      @qos = 0
      @rate = 0
      @consume_rate = 0
      @quiet = false
      @json_output = false
      @timeout = Time::Span.zero
      @pmessages = 0
      @cmessages = 0
      @random_bodies = false
      @random = Random.new
      @retain = false
      @clean_session = false
      @uri = URI.parse("mqtt://localhost:1883")

      def initialize(io : IO = STDOUT, err_io : IO = STDERR)
        super(io, err_io)
        @parser.on("-x publishers", "--publishers=number", "Number of publishers (default 1)") do |v|
          @publishers = v.to_i
        end
        @parser.on("-y consumers", "--consumers=number", "Number of consumers (default 1)") do |v|
          @consumers = v.to_i
        end
        @parser.on("-s msgsize", "--size=bytes", "Size of each message (default 16 bytes)") do |v|
          @size = v.to_i
        end
        @parser.on("-V", "--verify", "Verify the message body") do
          @verify = true
        end
        @parser.on("--qos=level", "QoS level (0, 1 or 2)") do |v|
          @qos = v.to_i
        end
        @parser.on("-t topic", "--topic=name", "Topic name (default perf-test)") do |v|
          @topic = v
        end
        @parser.on("-r pub-rate", "--rate=number", "Max publish rate (default 0)") do |v|
          @rate = v.to_i
        end
        @parser.on("-R consumer-rate", "--consumer-rate=number", "Max consume rate (default 0)") do |v|
          @consume_rate = v.to_i
        end
        @parser.on("-j", "--json", "Output result as JSON") do
          @json_output = true
        end
        @parser.on("-z seconds", "--time=seconds", "Only run for X seconds") do |v|
          @timeout = Time::Span.new(seconds: v.to_i)
        end
        @parser.on("-q", "--quiet", "Quiet, only print the summary") do
          @quiet = true
        end
        @parser.on("-C messages", "--pmessages=messages", "Publish max X number of messages") do |v|
          @pmessages = v.to_i
        end
        @parser.on("-D messages", "--cmessages=messages", "Consume max X number of messages") do |v|
          @cmessages = v.to_i
        end
        @parser.on("--random-bodies", "Each message body is random") do
          @random_bodies = true
        end
        @parser.on("--retain", "Set retain flag on published messages") do
          @retain = true
        end
        @parser.on("--clean-session", "Use clean session") do
          @clean_session = true
        end
        @parser.on("-u uri", "--uri=uri", "MQTT broker URI (default mqtt://localhost:1883)") do |v|
          @uri = URI.parse(v)
        end
      end

      @pubs = Atomic(UInt64).new(0_u64)
      @consumes = Atomic(UInt64).new(0_u64)
      @stopped = false

      private def create_client(id : Int32, role : String, clean_session = @clean_session) : {IO, LavinMQ::MQTT::Protocol::IO}
        if @uri.host == @uri.port == nil
          @uri = URI.parse("mqtt://#{@uri.scheme}:#{@uri.path}")
        end

        tls = @uri.scheme == "mqtts"
        host = @uri.host || "localhost"
        port = @uri.port || (tls ? 8883 : 1883)
        user = @uri.user || "guest"
        password = @uri.password || "guest"

        socket = connect_socket(host, port, tls)
        io = LavinMQ::MQTT::Protocol::IO.new(socket)

        client_id = "#{role}-#{id}"
        connect_packet = LavinMQ::MQTT::Protocol::Connect.new(
          client_id: client_id,
          clean_session: clean_session,
          keepalive: 0,
          username: user,
          password: password.to_slice,
          will: nil
        )

        connect_packet.to_io(io)
        io.flush

        response = LavinMQ::MQTT::Protocol::Packet.from_io(io)
        unless response.is_a?(LavinMQ::MQTT::Protocol::Connack) &&
               response.as(LavinMQ::MQTT::Protocol::Connack).return_code == LavinMQ::MQTT::Protocol::Connack::ReturnCode::Accepted
          socket.try &.close rescue nil
          raise "Failed to connect: #{response.inspect}"
        end

        @io.puts "Connected to broker with --uri=#{@uri}"
        {socket, io}
      end

      private def connect_socket(host : String, port : Int32, tls : Bool) : IO
        tcp_socket = TCPSocket.new(host, port)
        tcp_socket.keepalive = true
        tcp_socket.tcp_nodelay = false
        tcp_socket.sync = false

        if tls
          ssl_context = OpenSSL::SSL::Context::Client.new
          if verify_param = @uri.query_params["verify"]?
            if verify_mode = OpenSSL::SSL::VerifyMode.parse?(verify_param)
              ssl_context.verify_mode = verify_mode
            end
          end
          begin
            ssl_socket = OpenSSL::SSL::Socket::Client.new(tcp_socket, context: ssl_context, sync_close: true, hostname: host)
          rescue ex
            tcp_socket.close rescue nil
            raise ex
          end
          ssl_socket.sync = false
          return ssl_socket
        end

        tcp_socket
      end

      def run(args = ARGV)
        super(args)
        mt = Fiber::ExecutionContext::Parallel.new("Consumer", maximum: System.cpu_count.to_i)
        mt2 = Fiber::ExecutionContext::Parallel.new("Publisher", maximum: System.cpu_count.to_i)
        done = WaitGroup.new(@consumers + @publishers)
        connected = WaitGroup.new(@consumers + @publishers)
        @consumers.times do |i|
          mt.spawn { rerun_on_exception(done) { consume(i, connected) } }
        end

        sleep 1.second # Give consumers time to connect

        @publishers.times do |i|
          mt2.spawn { rerun_on_exception(done) { pub(i, connected) } }
        end

        if @timeout != Time::Span.zero
          spawn do
            sleep @timeout
            @stopped = true
          end
        end

        connected.wait # wait for all clients to connect
        start = Time.instant
        Process.on_terminate do
          abort "Aborting" if @stopped
          @stopped = true
          summary(start)
          exit 0
        end

        spawn do
          done.wait
          @stopped = true
        end

        loop do
          break if @stopped
          pubs_last = @pubs.get(:relaxed)
          consumes_last = @consumes.get(:relaxed)
          sleep 1.seconds
          unless @quiet
            @io.puts "Publish rate: #{@pubs.get(:relaxed) - pubs_last} msgs/s Consume rate: #{@consumes.get(:relaxed) - consumes_last} msgs/s"
          end
        end
        summary(start)
      end

      private def summary(start : Time::Instant)
        stop = Time.instant
        elapsed = (stop - start).total_seconds
        avg_pub = (@pubs.get(:relaxed) / elapsed).round(1)
        avg_consume = (@consumes.get(:relaxed) / elapsed).round(1)
        puts
        if @json_output
          JSON.build(@io) do |json|
            json.object do
              json.field "elapsed_seconds", elapsed
              json.field "avg_pub_rate", avg_pub
              json.field "avg_consume_rate", avg_consume
              json.field "total_published", @pubs.get(:relaxed)
              json.field "total_consumed", @consumes.get(:relaxed)
            end
          end
          puts
        else
          @io.puts "Summary:"
          @io.puts "Average publish rate: #{avg_pub} msgs/s"
          @io.puts "Average consume rate: #{avg_consume} msgs/s"
          @io.puts "Total published: #{@pubs.get(:relaxed)}"
          @io.puts "Total consumed: #{@consumes.get(:relaxed)}"
        end
      end

      private def pub(id : Int32, connected) # ameba:disable Metrics/CyclomaticComplexity
        discard_publisher_session(id) if @qos == 2
        socket, io = create_client(id, "publisher")

        data = Bytes.new(@size) { |i| ((i % 27 + 64)).to_u8 }
        Fiber.yield

        start = Time.instant
        pubs_this_second = 0
        packet_id_generator = (1_u16..UInt16::MAX).cycle
        wait_until_all_are_connected(connected)
        until @stopped
          @random.random_bytes(data) if @random_bodies
          packet_id = @qos > 0 ? packet_id_generator.next.as(UInt16) : nil

          publish = LavinMQ::MQTT::Protocol::Publish.new(
            topic: @topic,
            payload: data,
            packet_id: packet_id,
            qos: @qos.to_u8,
            retain: @retain,
            dup: false
          )
          publish.to_io(io)
          io.flush

          wait_for_ack(io, packet_id) if packet_id

          pubs = @pubs.add(1, :relaxed) + 1
          break if @pmessages > 0 && pubs >= @pmessages

          if !@rate.zero?
            pubs_this_second += 1
            if pubs_this_second >= @rate
              until_next_second = (start + 1.seconds) - Time.instant
              if until_next_second > Time::Span.zero
                sleep until_next_second
              end
              start = Time.instant
              pubs_this_second = 0
            end
          end
        end
        LavinMQ::MQTT::Protocol::Disconnect.new.to_io(io) if socket && !socket.closed?
      ensure
        socket.try &.close rescue nil
      end

      # The broker drops a PUBLISH whose id an interrupted handshake still holds
      private def discard_publisher_session(id : Int32) : Nil
        socket, io = create_client(id, "publisher", clean_session: true)
        LavinMQ::MQTT::Protocol::Disconnect.new.to_io(io)
      ensure
        socket.try &.close rescue nil
      end

      private def wait_for_ack(io, packet_id : UInt16) : Nil
        if @qos == 2
          expect_ack(io, LavinMQ::MQTT::Protocol::PubRec)
          LavinMQ::MQTT::Protocol::PubRel.new(packet_id).to_io(io)
          io.flush
          expect_ack(io, LavinMQ::MQTT::Protocol::PubComp)
        else
          expect_ack(io, LavinMQ::MQTT::Protocol::PubAck)
        end
      end

      private def expect_ack(io, type : T.class) : Nil forall T
        ack = LavinMQ::MQTT::Protocol::Packet.from_io(io)
        raise "Expected #{T.name.split("::").last.upcase} but got #{ack.inspect}" unless ack.is_a?(T)
      end

      # A resumed session can deliver before it answers the SUBSCRIBE
      private def wait_for_suback(io, data) : Nil
        loop do
          case packet = LavinMQ::MQTT::Protocol::Packet.from_io(io)
          when LavinMQ::MQTT::Protocol::SubAck
            break
          when LavinMQ::MQTT::Protocol::Publish, LavinMQ::MQTT::Protocol::PubRel
            @consumes.add(1, :relaxed) if received?(packet, io, data)
          else
            raise "Expected SUBACK but got #{packet.inspect}"
          end
        end
      end

      # A QoS 2 message counts once its PUBREL arrives, a PUBLISH can be a resend
      private def received?(packet : LavinMQ::MQTT::Protocol::PubRel, io, data) : Bool
        LavinMQ::MQTT::Protocol::PubComp.new(packet.packet_id).to_io(io)
        io.flush
        true
      end

      private def received?(packet : LavinMQ::MQTT::Protocol::Publish, io, data) : Bool
        if @verify
          raise "Invalid data: #{packet.payload}" if packet.payload != data
        end

        if packet.qos > 0 && (packet_id = packet.packet_id)
          if packet.qos == 2
            LavinMQ::MQTT::Protocol::PubRec.new(packet_id).to_io(io)
          else
            LavinMQ::MQTT::Protocol::PubAck.new(packet_id).to_io(io)
          end
          io.flush
        end
        packet.qos < 2
      end

      # ameba:disable Metrics/CyclomaticComplexity
      private def consume(id : Int32, connected)
        socket, io = create_client(id, "consumer")
        data = Bytes.new(@size) { |i| ((i % 27 + 64)).to_u8 }
        Fiber.yield

        start = Time.instant
        consumes_this_second = 0

        topic_filter = LavinMQ::MQTT::Protocol::Subscribe::TopicFilter.new(@topic, @qos.to_u8)
        LavinMQ::MQTT::Protocol::Subscribe.new([topic_filter], packet_id: 1_u16).to_io(io)
        io.flush

        wait_for_suback(io, data)
        individual_consumes = 0
        wait_until_all_are_connected(connected)
        until @stopped || (@cmessages > 0 && @consumes.get(:relaxed) >= @cmessages)
          begin
            packet = LavinMQ::MQTT::Protocol::Packet.from_io(io)
            case packet
            when LavinMQ::MQTT::Protocol::Publish, LavinMQ::MQTT::Protocol::PubRel
              next unless received?(packet, io, data)

              @consumes.add(1, :relaxed)
              individual_consumes += 1

              if !@consume_rate.zero?
                consumes_this_second += 1
                if consumes_this_second >= @consume_rate
                  until_next_second = (start + 1.seconds) - Time.instant
                  if until_next_second > Time::Span.zero
                    sleep until_next_second
                  end
                  start = Time.instant
                  consumes_this_second = 0
                end
              else
                Fiber.yield if individual_consumes % (128 * 1024) == 0
              end
            when LavinMQ::MQTT::Protocol::PingReq
              LavinMQ::MQTT::Protocol::PingResp.new.to_io(io)
              io.flush
            end
          rescue ex : IO::TimeoutError
            @io.puts ex
            next
          end
        end
        if socket && !socket.closed?
          LavinMQ::MQTT::Protocol::Disconnect.new.to_io(io)
          io.flush
        end
      ensure
        socket.try &.close rescue nil
      end

      private def rerun_on_exception(done, &)
        loop do
          break yield
        rescue ex
          @io.puts ex.message
          sleep 1.seconds
        end
      ensure
        done.done
      end

      # Announce that the client is connected
      # and then wait for all other clients to be connected too
      private def wait_until_all_are_connected(connected)
        connected.done
        connected.wait
      rescue
        # when we reconnect a broker the waitgroup will have a negative counter
      end
    end
  end
end
