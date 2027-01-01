require "openssl"
require "socket"
require "sync/exclusive"
require "./channel"
require "../client"
require "../error"
require "../logger"
require "../name_validator"
require "./channel_reply_code"
require "./connection_reply_code"
require "./reply_text"
require "../rough_time"
require "../connection_info"
require "../auth/permission_cache"
require "../../stdlib/io_buffered_discard"
require "../../stdlib/socket_shutdown"

module LavinMQ
  module AMQP
    class Client < LavinMQ::Client
      include Stats
      getter vhost, log, name
      getter user
      getter max_frame_size : UInt32
      getter channel_max : UInt16
      getter heartbeat_timeout : UInt16
      getter auth_mechanism : String
      getter client_properties : AMQP::Table
      getter connection_info : ConnectionInfo

      @connected_at = RoughTime.unix_ms
      @channels = Hash(UInt16, Client::Channel).new
      @actual_channel_max : UInt16
      @exclusive_queues = Sync::Exclusive(Set(Queue)).new(Set(Queue).new, :unchecked)
      @heartbeat_interval_ms : Int64?
      @running = true
      @last_recv_frame = RoughTime.instant
      @last_sent_frame = RoughTime.instant
      # Closed when the read loop ends
      @read_loop_done = ::Channel(Nil).new
      rate_stats({"send_oct", "recv_oct"})
      Log = LavinMQ::Log.for "amqp.client"

      # Channel accessors

      def channel_count : Int32
        @channels.size
      end

      def each_channel(& : Client::Channel ->) : Nil
        @channels.each_value { |ch| yield ch }
      end

      def channels : Array(Client::Channel)
        @channels.values
      end

      def channel?(id : UInt16) : Client::Channel?
        @channels[id]?
      end

      def initialize(@socket : IO,
                     @connection_info : ConnectionInfo,
                     @vhost : VHost,
                     @user : Auth::BaseUser,
                     tune_ok,
                     start_ok)
        @max_frame_size = tune_ok.frame_max

        # keep 0 = unlimited in ui/api for consistency with the spec
        @channel_max = tune_ok.channel_max
        # use @actual_channel_max for limit check
        @actual_channel_max = @channel_max.zero? ? UInt16::MAX : @channel_max

        @heartbeat_timeout = tune_ok.heartbeat
        @heartbeat_interval_ms = tune_ok.heartbeat.zero? ? nil : ((tune_ok.heartbeat / 2) * 1000).to_i64
        @auth_mechanism = start_ok.mechanism
        @name = "#{@connection_info.remote_address} -> #{@connection_info.local_address}"
        @client_properties = start_ok.client_properties
        connection_name = @client_properties["connection_name"]?.try(&.as?(String))
        @metadata =
          if connection_name
            ::Log::Metadata.new(nil, {vhost: @vhost.name, address: @connection_info.remote_address.to_s, name: connection_name})
          else
            ::Log::Metadata.new(nil, {vhost: @vhost.name, address: @connection_info.remote_address.to_s})
          end
        @log = Logger.new(Log, @metadata)
      end

      def run : Nil
        @log.info { "Connection established for user=#{@user.name}" }
        case user = @user
        when Auth::OAuthUser
          user.on_expiration do
            send_connection_close(nil, ConnectionReplyCode::CONNECTION_FORCED, "token expired")
          end
        end
        read_loop
      end

      # Returns client provided connection name if set, else server generated name
      def client_name
        @client_properties["connection_name"]?.try(&.as(String)) || @name
      end

      def channel_name_prefix
        @connection_info.remote_address.to_s
      end

      def details_tuple
        {
          channels:          @channels.size,
          connected_at:      @connected_at,
          type:              "network",
          channel_max:       @channel_max,
          frame_max:         @max_frame_size,
          timeout:           @heartbeat_timeout,
          client_properties: @client_properties,
          vhost:             @vhost.name,
          user:              @user.name,
          protocol:          "AMQP 0-9-1",
          auth_mechanism:    @auth_mechanism,
          host:              @connection_info.local_address.address,
          port:              @connection_info.local_address.port,
          peer_host:         @connection_info.remote_address.address,
          peer_port:         @connection_info.remote_address.port,
          name:              @name,
          pid:               @name,
          ssl:               @connection_info.ssl?,
          tls_version:       @connection_info.ssl_version,
          cipher:            @connection_info.ssl_cipher,
          state:             state,
        }.merge(current_stats_details)
      end

      def to_json(json : JSON::Builder)
        details_tuple.merge(stats_details).to_json(json)
      end

      def search_match?(value : String) : Bool
        @name.includes?(value) ||
          @user.name.includes?(value) ||
          @client_properties["connection_name"]?.try(&.to_s.includes?(value)) || false
      end

      def search_match?(value : Regex) : Bool
        value === @name ||
          value === @user.name ||
          value === @client_properties["connection_name"]?
      end

      private def read_loop
        received_bytes = 0_u32
        stream = AMQ::Protocol::Stream.new(@socket, @max_frame_size)
        stamped_reads = nil
        loop do
          stream.next_frame do |frame|
            {% unless flag?(:release) %}
              @log.trace { "Received #{frame.inspect}" }
            {% end %}
            # Frames that arrived in the same socket read were received at the
            # same time, so the clock is only read once per socket read
            reads = socket_reads
            if reads.nil? || reads != stamped_reads
              stamped_reads = reads
              received_from_socket
            end
            if (received_bytes &+= frame.bytesize) > Config.instance.yield_each_received_bytes
              received_bytes = 0_u32
              Fiber.yield
            end
            frame_size_ok?(frame) || return
            case frame
            when AMQP::Frame::Connection::Close
              @log.debug { "Client disconnected: #{frame.reply_text}" } unless frame.reply_text.empty?
              close_channels
              send AMQP::Frame::Connection::CloseOk.new
              @running = false
              next
            when AMQP::Frame::Connection::CloseOk
              @log.debug { "Confirmed disconnect" }
              @running = false
              return
            when AMQP::Frame::Connection::UpdateSecret
              handle_update_secret(frame)
              next
            end
            if @running
              process_frame(frame)
            else
              case frame
              when AMQP::Frame::Body
                @log.debug { "Skipping body, waiting for CloseOk" }
                frame.body.skip(frame.body_size)
              else
                @log.debug { "Discarding #{frame.class.name}, waiting for CloseOk" }
              end
            end
          rescue e : LavinMQ::Error::PreconditionFailed
            send_precondition_failed(frame, e.message)
          rescue e : LavinMQ::Exchange::AccessRefused
            send_access_refused(frame, e.message)
          end
        rescue IO::TimeoutError
          send_heartbeat || break
        rescue ex : AMQ::Protocol::Error::FrameSizeError
          @log.error { ex.inspect }
          send_frame_error(ex.message)
          break
        rescue ex : AMQ::Protocol::Error::NotImplemented
          @log.error { ex.inspect }
          send_not_implemented(ex)
        rescue ex : AMQ::Protocol::Error::FrameDecode | AMQ::Protocol::Error::InvalidFrameEnd
          @log.error(exception: ex) { "AMQP frame decode error" }
          send_frame_error(ex.message)
          break
        rescue ex : IO::Error | OpenSSL::SSL::Error
          @log.debug(exception: ex) { "Lost connection, while reading (#{ex.inspect})" } unless closed?
          break
        rescue ex : Clustering::Coordinator::StaleLeadership
          @log.debug { ex.message }
          send_connection_close(nil, ConnectionReplyCode::CONNECTION_FORCED, "Not the leader anymore")
          break
        rescue ex : Exception
          @log.error(exception: ex) { "Unexpected error, while reading: #{ex.message}" }
          send_internal_error(ex.message)
          break
        end
      ensure
        @read_loop_done.close
        cleanup
        close_socket
        @log.info { "Connection disconnected for user=#{@user.name} duration=#{duration}" }
      end

      private def duration
        ms = RoughTime.unix_ms - @connected_at
        seconds = (ms / 1000).round.to_i
        Time::Span.new(seconds: seconds)
      end

      private def frame_size_ok?(frame) : Bool
        if frame.bytesize > @max_frame_size
          send_frame_error("frame size #{frame.bytesize} exceeded max #{@max_frame_size} bytes")
          return false
        end
        true
      end

      # Reads from the socket so far, nil if the socket doesn't buffer reads
      # (socket_buffer_size = 0), as its buffer is never filled then
      private def socket_reads : UInt32?
        socket = @socket
        socket.buffer_fills if socket.is_a?(IO::Buffered) && socket.read_buffering?
      end

      # A client that keeps sending never lets the read time out, so this is
      # where heartbeats are sent to it when nothing else was
      private def received_from_socket : Nil
        now = RoughTime.instant
        @last_recv_frame = now
        if heartbeat_interval_ms = @heartbeat_interval_ms
          if @last_sent_frame + heartbeat_interval_ms.milliseconds < now
            send AMQP::Frame::Heartbeat.new
          end
        end
      end

      private def send_heartbeat
        now = RoughTime.instant
        if @last_recv_frame + @heartbeat_timeout.seconds + Config.instance.heartbeat_timeout_grace < now
          @log.info { "Heartbeat timeout (#{@heartbeat_timeout}), last seen frame #{(now - @last_recv_frame).total_seconds} s ago, sent frame #{(now - @last_sent_frame).total_seconds} s ago" }
          false
        else
          send AMQP::Frame::Heartbeat.new
        end
      end

      private def handle_update_secret(frame : AMQP::Frame::Connection::UpdateSecret)
        if user = @user.as?(Auth::OAuthUser)
          user.refresh(frame.secret)
          send AMQP::Frame::Connection::UpdateSecretOk.new
        else
          send_connection_close(frame, ConnectionReplyCode::ACCESS_REFUSED, "update-secret not supported for current authentication mechanism")
        end
      rescue ex : Auth::JWT::Error
        send_connection_close(frame, ConnectionReplyCode::ACCESS_REFUSED, ex.message)
      rescue ex : Exception
        @log.error(exception: ex) { "UpdateSecret failed for user '#{@user.name}': #{ex.message}" }
        send_connection_close(frame, ConnectionReplyCode::INTERNAL_ERROR, "Failed to update secret: #{ex.message}")
      end

      def send(frame : AMQP::Frame, channel_is_open : Bool? = nil) : Bool
        return false if closed?
        if channel_is_open.nil?
          channel_is_open = frame.channel.zero? || @channels[frame.channel]?.try &.running?
        end
        unless channel_is_open
          @log.debug { "Channel #{frame.channel} is closed so is not sending #{frame.inspect}" }
          return false
        end
        {% unless flag?(:release) %}
          @log.trace { "Send #{frame.inspect}" }
        {% end %}
        @write_lock.synchronize do
          s = @socket
          s.write_bytes frame, IO::ByteFormat::NetworkEndian
          s.flush
          @last_sent_frame = RoughTime.instant
          @unflushed_deliveries = false
        end
        @send_oct_count.add(8_u64 + frame.bytesize, :relaxed)
        @vhost.add_send_bytes(8_u64 + frame.bytesize)
        if frame.is_a?(AMQP::Frame::Connection::CloseOk)
          return false
        end
        true
      rescue ex : IO::Error | OpenSSL::SSL::Error
        @log.debug { "Lost connection, while sending (#{ex.inspect})" } unless closed?
        close_socket
        false
      rescue ex : IO::TimeoutError
        @log.info { "Timeout while sending (#{ex.inspect})" }
        close_socket
        false
      rescue ex
        @log.error { "Unexpected error, while sending: #{ex.inspect_with_backtrace}" }
        send_internal_error(ex.message)
        false
      end

      def connection_details
        {
          peer_host: @connection_info.remote_address.address,
          peer_port: @connection_info.remote_address.port,
          name:      @name,
        }
      end

      @write_lock = Mutex.new(:checked)
      # Deliveries written but not flushed yet, guarded by @write_lock
      @unflushed_deliveries = false

      def deliver(frame, msg, flush = true)
        return false if closed?
        @write_lock.synchronize do
          socket = @socket
          websocket = socket.is_a? WebSocketIO
          {% unless flag?(:release) %}
            @log.trace { "Send #{frame.inspect}" }
          {% end %}
          socket.write_bytes frame, ::IO::ByteFormat::NetworkEndian
          socket.flush if websocket
          @send_oct_count.add(8_u64 + frame.bytesize, :relaxed)
          @vhost.add_send_bytes(8_u64 + frame.bytesize)
          # Remove BCC header to not expose it to clients.
          # Table#delete will always make the underlying IO writable, even if
          # key doesn't exists. Therefore we do the has_key? check to not
          # allocate and copy memory unnecessarily.
          if (headers = msg.properties.headers) && headers.has_key?("BCC")
            headers.delete("BCC")
            msg.properties.headers = headers
          end
          header = AMQP::Frame::Header.new(frame.channel, 60_u16, 0_u16, msg.bodysize, msg.properties)
          {% unless flag?(:release) %}
            @log.trace { "Send #{header.inspect}" }
          {% end %}
          socket.write_bytes header, ::IO::ByteFormat::NetworkEndian
          socket.flush if websocket
          @send_oct_count.add(8_u64 + header.bytesize, :relaxed)
          @vhost.add_send_bytes(8_u64 + header.bytesize)
          pos = 0
          while pos < msg.bodysize
            length = Math.min(msg.bodysize - pos, @max_frame_size - 8).to_u32
            {% unless flag?(:release) %}
              @log.trace { "Send BodyFrame (pos #{pos}, length #{length})" }
            {% end %}
            body = case msg
                   in BytesMessage
                     AMQP::Frame::BytesBody.new(frame.channel, length, msg.body[pos, length])
                   in Message
                     AMQP::Frame::Body.new(frame.channel, length, msg.body_io)
                   end
            socket.write_bytes body, ::IO::ByteFormat::NetworkEndian
            socket.flush if websocket
            @send_oct_count.add(8_u64 + body.bytesize, :relaxed)
            @vhost.add_send_bytes(8_u64 + body.bytesize)
            pos += length
          end
          socket.flush if flush && !websocket # Websockets need to send one frame per WS frame
          if flush || websocket
            @last_sent_frame = RoughTime.instant
            @unflushed_deliveries = false
          else
            @unflushed_deliveries = true
          end
        end
        true
      rescue ex : IO::Error | OpenSSL::SSL::Error
        @log.debug { "Lost connection, while sending message (#{ex.inspect})" } unless closed?
        close_socket
        Fiber.yield
        false
      rescue ex : AMQ::Protocol::Error::FrameEncode
        @log.warn { "Error encoding frame (#{ex.inspect})" }
        close_socket
        false
      rescue ex : IO::TimeoutError
        @log.info { "Timeout while sending (#{ex.inspect})" }
        close_socket
        false
      rescue ex
        @log.error { "Delivery exception: #{ex.inspect_with_backtrace}" }
        raise ex
      end

      def state
        !@running ? "closed" : (@vhost.flow? ? "running" : "flow")
      end

      private def with_channel(frame, &)
        if ch = @channels[frame.channel]?
          if ch.running?
            yield ch
          else
            case frame
            when AMQP::Frame::Basic::Publish, AMQP::Frame::Header
              @log.trace { "Discarding #{frame.class.name}, waiting for Close(Ok)" }
            when AMQP::Frame::Body
              @log.trace { "Discarding #{frame.class.name}, waiting for Close(Ok)" }
              frame.body.skip(frame.body_size)
            else
              @log.trace { "Discarding #{frame.inspect}, waiting for Close(Ok)" }
            end
          end
        else
          case frame
          when AMQP::Frame::Basic::Publish, AMQP::Frame::Header
            @log.trace { "Discarding #{frame.class.name}, waiting for Close(Ok)" }
          when AMQP::Frame::Body
            @log.trace { "Discarding #{frame.class.name}, waiting for Close(Ok)" }
            frame.body.skip(frame.body_size)
          when AMQP::Frame::Basic::Ack, AMQP::Frame::Basic::Nack, AMQP::Frame::Basic::Reject
            # A settlement can race a channel close in another fiber and arrive
            # after we've removed the channel; discard it rather than killing the
            # connection.
            @log.warn { "Discarding #{frame.class.name} for unknown channel #{frame.channel}" }
          else
            reject_unknown_channel(frame)
          end
        end
      end

      private def reject_unknown_channel(frame) : Nil
        @log.error { "Channel #{frame.channel} not open while processing #{frame.class.name}" }
        send_connection_close(frame, ConnectionReplyCode::CHANNEL_ERROR, "Channel #{frame.channel} not open")
      end

      private def open_channel(frame)
        if @channels.has_key? frame.channel
          send_connection_close(frame, ConnectionReplyCode::CHANNEL_ERROR, "second 'channel.open' seen")
        elsif @channels.size >= @actual_channel_max
          reply_text = "number of channels opened (#{@channels.size})" \
                       " has reached the negotiated channel_max (#{@actual_channel_max})"
          send_connection_close(frame, ConnectionReplyCode::NOT_ALLOWED, reply_text)
        else
          add_channel(frame.channel)
          send AMQP::Frame::Channel::OpenOk.new(frame.channel)
        end
      end

      private def add_channel(id : UInt16) : Client::Channel
        channel = AMQP::Channel.new(self, id)
        @channels[id] = channel
        @vhost.event_tick(EventType::ChannelCreated)
        channel
      end

      private def close_channels : Nil
        i = 0u32
        @channels.values.each do |ch|
          close_channel(ch)
          Fiber.yield if (i &+= 1) % 512 == 0
        end
        @channels.clear
      end

      # Stays registered until Channel::CloseOk, so in-flight frames are discarded.
      protected def close_channel(channel : Client::Channel?) : Nil
        return unless channel
        if channel.close
          @vhost.event_tick(EventType::ChannelClosed)
        end
      end

      # The Channel::Close handshake is over, so the client can reuse the id.
      private def finish_channel_close(id : UInt16) : Nil
        close_channel(@channels.delete(id))
      end

      # ameba:disable Metrics/CyclomaticComplexity
      private def process_frame(frame) : Nil
        @recv_oct_count.add(8_u64 + frame.bytesize, :relaxed)
        @vhost.add_recv_bytes(8_u64 + frame.bytesize)
        case frame
        when AMQP::Frame::Channel::Open
          open_channel(frame)
        when AMQP::Frame::Channel::Close
          finish_channel_close(frame.channel)
          send AMQP::Frame::Channel::CloseOk.new(frame.channel), true
        when AMQP::Frame::Channel::CloseOk
          finish_channel_close(frame.channel)
        when AMQP::Frame::Channel::Flow
          with_channel frame, &.flow(frame.active)
        when AMQP::Frame::Channel::FlowOk
          # noop
        when AMQP::Frame::Confirm::Select
          with_channel frame, &.confirm_select(frame)
        when AMQP::Frame::Exchange::Declare
          declare_exchange(frame)
        when AMQP::Frame::Exchange::Delete
          delete_exchange(frame)
        when AMQP::Frame::Exchange::Bind
          bind_exchange(frame)
        when AMQP::Frame::Exchange::Unbind
          unbind_exchange(frame)
        when AMQP::Frame::Queue::Declare
          declare_queue(frame)
        when AMQP::Frame::Queue::Bind
          bind_queue(frame)
        when AMQP::Frame::Queue::Unbind
          unbind_queue(frame)
        when AMQP::Frame::Queue::Delete
          delete_queue(frame)
        when AMQP::Frame::Queue::Purge
          purge_queue(frame)
        when AMQP::Frame::Basic::Publish
          start_publish(frame)
        when AMQP::Frame::Header
          with_channel frame, &.next_msg_headers(frame)
        when AMQP::Frame::Body
          with_channel frame, &.add_content(frame)
        when AMQP::Frame::Basic::Consume
          consume(frame)
        when AMQP::Frame::Basic::Get
          basic_get(frame)
        when AMQP::Frame::Basic::Ack
          with_channel frame, &.basic_ack(frame)
        when AMQP::Frame::Basic::Reject
          with_channel frame, &.basic_reject(frame)
        when AMQP::Frame::Basic::Nack
          with_channel frame, &.basic_nack(frame)
        when AMQP::Frame::Basic::Cancel
          with_channel frame, &.cancel_consumer(frame)
        when AMQP::Frame::Basic::Qos
          with_channel frame, &.basic_qos(frame)
        when AMQP::Frame::Basic::Recover
          with_channel frame, &.basic_recover(frame)
        when AMQP::Frame::Tx::Select
          with_channel frame, &.tx_select(frame)
        when AMQP::Frame::Tx::Commit
          with_channel frame, &.tx_commit(frame)
        when AMQP::Frame::Tx::Rollback
          with_channel frame, &.tx_rollback(frame)
        when AMQP::Frame::Heartbeat
          unless frame.channel.zero?
            send_connection_close(frame, ConnectionReplyCode::UNEXPECTED_FRAME, "Heartbeat frame must be on channel 0")
            return
          end
        else
          send_not_implemented(frame)
        end
      rescue ex : LavinMQ::Error::UnexpectedFrame
        @log.error { ex.inspect }
        send_channel_close(ex.frame, ChannelReplyCode::UNEXPECTED_FRAME, ex.frame.class.name)
      end

      private def cleanup
        @running = false
        close_channels
        # Iterate a snapshot because Queue#close deletes exclusive queues,
        # which calls back into #exclusive_queue_deleted.
        @exclusive_queues.lock(&.to_a).each(&.close)
        @exclusive_queues.lock &.clear
        case user = @user
        when Auth::OAuthUser
          user.cleanup
        end
      end

      # The connection is first shut down, which makes an ongoing write,
      # e.g. of a large message to a slowly reading client, fail right away
      # instead of holding the write lock. The socket is then closed under
      # the write lock, so that closing never runs concurrently with a write.
      # Buffered data is dropped instead of flushed: after a failed write it
      # may already have been partly sent, and the connection is being
      # abandoned anyway.
      private def close_socket
        @running = false
        socket = @socket
        socket.shutdown_read_write if socket.responds_to?(:shutdown_read_write)
        @write_lock.synchronize do
          socket.discard_write_buffer if socket.responds_to?(:discard_write_buffer)
          socket.close
        end
      rescue ex
        @log.debug { "#{ex.inspect} when closing socket" }
      end

      # *timeout* applies to new socket writes, not to one already blocked on a
      # client that doesn't read. *force_close_timeout* shuts the socket down if
      # the client hasn't confirmed the close by then: a dead or stuck client
      # never sends CloseOk, and its exclusive queues and consumers are only
      # released when the read loop ends.
      def close(reason = nil, timeout : Time::Span = 5.seconds, force_close_timeout : Time::Span? = nil)
        reason ||= "Connection closed"
        @log.info { "Closing: #{reason}" }

        socket = @socket
        if socket.responds_to?(:"write_timeout=")
          socket.write_timeout = timeout
          socket.read_timeout = timeout
        end

        start_force_close_timer(force_close_timeout) if force_close_timeout
        code = ConnectionReplyCode::CONNECTION_FORCED
        send AMQP::Frame::Connection::Close.new(code.value, ReplyText.build(code, reason), 0_u16, 0_u16)
      ensure
        @running = false
      end

      private def start_force_close_timer(force_close_timeout : Time::Span) : Nil
        spawn(name: "AMQP::Client#close force close timer") do
          select
          when @read_loop_done.receive?
          when timeout(force_close_timeout)
            @log.info { "The client didn't confirm the close within #{force_close_timeout.total_seconds}s, shutting the connection down" }
            close_socket
          end
        end
      end

      def force_close
        close_socket
      end

      def closed?
        !@running
      end

      private def send_channel_close(frame : AMQ::Protocol::Frame, code : ChannelReplyCode, text)
        if frame.channel.zero?
          return send_connection_close(frame, ConnectionReplyCode::UNEXPECTED_FRAME, text)
        end
        text = ReplyText.build(code, text)
        case frame
        when AMQ::Protocol::Frame::Method
          send AMQP::Frame::Channel::Close.new(frame.channel, code.value, text, frame.class_id, frame.method_id)
        else
          send AMQP::Frame::Channel::Close.new(frame.channel, code.value, text, 0, 0)
        end
        close_channel(@channels[frame.channel]?)
      end

      private def send_connection_close(frame : AMQ::Protocol::Frame?, code : ConnectionReplyCode, text)
        @log.info { "Closing, #{code} - #{text}" }
        text = ReplyText.build(code, text)
        case frame
        when AMQ::Protocol::Frame::Method
          send AMQP::Frame::Connection::Close.new(code.value, text, frame.class_id, frame.method_id)
        else
          send AMQP::Frame::Connection::Close.new(code.value, text, 0_u16, 0_u16)
        end
        @log.info { "Connection=#{@name} disconnected" }
      ensure
        @running = false
      end

      def send_access_refused(frame, text)
        @log.warn { "Access refused channel=#{frame.channel} reason=\"#{text}\"" }
        send_channel_close(frame, ChannelReplyCode::ACCESS_REFUSED, text)
      end

      def send_internal_queue_refused(frame, name)
        send_access_refused(frame, "Queue '#{name}' in vhost '#{@vhost.name}' is an internal queue")
      end

      def send_not_found(frame, text = "")
        @log.warn { "Not found channel=#{frame.channel} reason=\"#{text}\"" }
        send_channel_close(frame, ChannelReplyCode::NOT_FOUND, text)
      end

      def send_passive_not_found(frame, text = "")
        @log.info { "Not found channel=#{frame.channel} reason=\"#{text}\"" }
        send_channel_close(frame, ChannelReplyCode::NOT_FOUND, text)
      end

      def send_resource_locked(frame, text)
        @log.warn { "Resource locked channel=#{frame.channel} reason=\"#{text}\"" }
        send_channel_close(frame, ChannelReplyCode::RESOURCE_LOCKED, text)
      end

      def send_not_allowed(frame, text)
        send_connection_close(frame, ConnectionReplyCode::NOT_ALLOWED, text)
      end

      def send_precondition_failed(frame, text)
        @log.warn { "Precondition failed channel=#{frame.channel} reason=\"#{text}\"" }
        send_channel_close(frame, ChannelReplyCode::PRECONDITION_FAILED, text)
      end

      def send_not_implemented(frame, text = nil)
        @log.error { "Not implemented frame=#{frame.class} channel=#{frame.channel} reason=\"#{text}\"" }
        send_channel_close(frame, ChannelReplyCode::NOT_IMPLEMENTED, text)
      end

      def send_not_implemented(ex : AMQ::Protocol::Error::NotImplemented)
        code = ConnectionReplyCode::NOT_IMPLEMENTED
        if ex.channel.zero?
          send AMQP::Frame::Connection::Close.new(code.value, ReplyText.build(code, ex.message), ex.class_id, ex.method_id)
          @running = false
        else
          send AMQP::Frame::Channel::Close.new(ex.channel, code.value, ReplyText.build(code, ex.message), ex.class_id, ex.method_id)
          close_channel(@channels[ex.channel]?)
        end
      end

      def send_internal_error(message)
        send_connection_close(nil, ConnectionReplyCode::INTERNAL_ERROR, "Unexpected error, please report")
      end

      def send_resource_error(frame, message)
        @log.warn { "Resource error channel=#{frame.channel} reason=\"#{message}\"" }
        send_channel_close(frame, ChannelReplyCode::RESOURCE_ERROR, message)
      end

      def send_frame_error(message = nil)
        send_connection_close(nil, ConnectionReplyCode::FRAME_ERROR, message)
      end

      private def declare_exchange(frame)
        if !NameValidator.valid_entity_name?(frame.exchange_name)
          send_precondition_failed(frame, "Exchange name isn't valid")
        elsif frame.exchange_name.empty?
          send_access_refused(frame, "Not allowed to declare the default exchange")
        elsif e = @vhost.exchange?(frame.exchange_name)
          redeclare_exchange(e, frame)
        elsif frame.passive
          send_passive_not_found(frame, "Exchange '#{frame.exchange_name}' doesn't exists")
        elsif NameValidator.reserved_prefix?(frame.exchange_name)
          send_access_refused(frame, "Prefix #{NameValidator::PREFIX_LIST} forbidden, please choose another name")
        else
          declare_new_exchange(frame)
        end
      end

      private def declare_new_exchange(frame)
        ae = frame.arguments["x-alternate-exchange"]?.try &.as?(String)
        ae_ok = ae.nil? || (@user.can_write?(@vhost.name, ae) && @user.can_read?(@vhost.name, frame.exchange_name))
        unless ae_ok && @user.can_config?(@vhost.name, frame.exchange_name)
          send_access_refused(frame, "User '#{@user.name}' doesn't have permissions to declare exchange '#{frame.exchange_name}'")
          return
        end
        if frame.exchange_type == "x-mqtt-topic" && !@user.can_read?(@vhost.name, MQTT::EXCHANGE)
          send_access_refused(frame, "User '#{@user.name}' doesn't have read permissions to exchange '#{MQTT::EXCHANGE}', " \
                                     "which declaring an x-mqtt-topic exchange requires")
          return
        end
        begin
          if @vhost.declare_exchange(frame) && !frame.auto_delete
            @log.info { "action=exchange.declare name=#{frame.exchange_name.inspect} type=#{frame.exchange_type.inspect} user=#{@user.name.inspect}" }
          end
        rescue e : LavinMQ::Error::ExchangeTypeError
          send_precondition_failed(frame, e.message)
        end
        send AMQP::Frame::Exchange::DeclareOk.new(frame.channel) unless frame.no_wait
      end

      private def redeclare_exchange(e, frame)
        if frame.passive || e.match?(frame)
          unless frame.no_wait
            send AMQP::Frame::Exchange::DeclareOk.new(frame.channel)
          end
        else
          send_precondition_failed(frame, "Existing exchange '#{frame.exchange_name}' declared with other arguments")
        end
      end

      private def delete_exchange(frame)
        if !NameValidator.valid_entity_name?(frame.exchange_name)
          send_precondition_failed(frame, "Exchange name isn't valid")
        elsif frame.exchange_name.empty?
          send_access_refused(frame, "Not allowed to delete the default exchange")
        elsif NameValidator.reserved_prefix?(frame.exchange_name)
          send_access_refused(frame, "Prefix #{NameValidator::PREFIX_LIST} forbidden, please choose another name")
        elsif !@vhost.exchange_exists?(frame.exchange_name)
          # should return not_found according to spec but we make it idempotent
          send AMQP::Frame::Exchange::DeleteOk.new(frame.channel) unless frame.no_wait
        elsif !@user.can_config?(@vhost.name, frame.exchange_name)
          send_access_refused(frame, "User '#{@user.name}' doesn't have permissions to delete exchange '#{frame.exchange_name}'")
        elsif frame.if_unused && @vhost.exchange(frame.exchange_name).in_use?
          send_precondition_failed(frame, "Exchange '#{frame.exchange_name}' in use")
        else
          exchange = @vhost.exchange?(frame.exchange_name)
          log_deleted_exchange(frame, exchange) if @vhost.delete_exchange(frame)
          send AMQP::Frame::Exchange::DeleteOk.new(frame.channel) unless frame.no_wait
        end
      end

      private def log_deleted_exchange(frame, exchange)
        return if exchange.nil? || exchange.auto_delete?
        @log.info { "action=exchange.delete name=#{frame.exchange_name.inspect} user=#{@user.name.inspect}" }
      end

      # ameba:disable Metrics/CyclomaticComplexity
      private def delete_queue(frame)
        if frame.queue_name.empty? && (last_queue_name = @last_queue_name)
          frame.queue_name = last_queue_name
        end
        if !NameValidator.valid_entity_name?(frame.queue_name)
          send_precondition_failed(frame, "Queue name isn't valid")
          return
        end
        q = @vhost.queue?(frame.queue_name)
        if q.nil?
          send AMQP::Frame::Queue::DeleteOk.new(frame.channel, 0_u32) unless frame.no_wait
        elsif q.internal?
          send_internal_queue_refused(frame, frame.queue_name)
        elsif queue_exclusive_to_other_client?(q)
          send_resource_locked(frame, "Queue '#{q.name}' is exclusive")
        elsif frame.if_unused && !q.consumer_count.zero?
          send_precondition_failed(frame, "Queue '#{q.name}' in use")
        elsif frame.if_empty && !q.message_count.zero?
          send_precondition_failed(frame, "Queue '#{q.name}' is not empty")
        elsif !@user.can_config?(@vhost.name, frame.queue_name)
          send_access_refused(frame, "User '#{@user.name}' doesn't have permissions to delete queue '#{q.name}'")
        else
          size = q.message_count
          log_deleted_queue(frame, q) if @vhost.delete_queue(frame)
          exclusive_queue_deleted(q) if q.exclusive?
          send AMQP::Frame::Queue::DeleteOk.new(frame.channel, size) unless frame.no_wait
        end
      end

      private def log_deleted_queue(frame, q)
        return if temporary?(q.exclusive? || q.auto_delete?, q.arguments)
        @log.info { "action=queue.delete name=#{frame.queue_name.inspect} user=#{@user.name.inspect}" }
      end

      def queue_exclusive_to_other_client?(q)
        q.exclusive? && !@exclusive_queues.lock(&.includes?(q))
      end

      # Called by Queue#delete on the queue's exclusive owner
      def exclusive_queue_deleted(q : Queue) : Nil
        @exclusive_queues.lock &.delete(q)
      end

      private def declare_queue(frame)
        if !frame.queue_name.empty? && !NameValidator.valid_entity_name?(frame.queue_name)
          send_precondition_failed(frame, "Queue name isn't valid")
        elsif q = @vhost.queue?(frame.queue_name)
          redeclare_queue(frame, q)
        elsif {"amq.rabbitmq.reply-to", "amq.direct.reply-to"}.includes? frame.queue_name
          unless frame.no_wait
            send AMQP::Frame::Queue::DeclareOk.new(frame.channel, frame.queue_name, 0_u32, 0_u32)
          end
        elsif frame.queue_name.starts_with?("amq.direct.reply-to.")
          consumer_tag = frame.queue_name[20..]
          if @vhost.direct_reply_consumer_has_key?(consumer_tag)
            send AMQP::Frame::Queue::DeclareOk.new(frame.channel, frame.queue_name, 0_u32, 1_u32)
          else
            send_not_found(frame, "Queue '#{frame.queue_name}' doesn't exists")
          end
        elsif frame.passive
          send_passive_not_found(frame, "Queue '#{frame.queue_name}' doesn't exists")
        elsif NameValidator.reserved_prefix?(frame.queue_name)
          send_access_refused(frame, "Prefix #{NameValidator::PREFIX_LIST} forbidden, please choose another name")
        elsif @vhost.queue_limit_reached?
          send_access_refused(frame, "queue limit in vhost '#{@vhost.name}' (#{@vhost.max_queues}) is reached")
        else
          declare_new_queue(frame)
        end
      end

      private def redeclare_queue(frame, q)
        if q.internal?
          send_internal_queue_refused(frame, frame.queue_name)
        elsif queue_exclusive_to_other_client?(q) || invalid_exclusive_redclare?(frame, q)
          send_resource_locked(frame, "Exclusive queue")
        elsif frame.passive || q.match?(frame)
          q.redeclare
          unless frame.no_wait
            send AMQP::Frame::Queue::DeclareOk.new(frame.channel, q.name,
              q.message_count, q.consumer_count)
          end
          @last_queue_name = frame.queue_name
        elsif frame.exclusive && !q.exclusive?
          send_resource_locked(frame, "Not an exclusive queue")
        else
          send_precondition_failed(frame, "Existing queue '#{q.name}' declared with other arguments")
        end
      end

      private def invalid_exclusive_redclare?(frame, q)
        q.exclusive? && !frame.passive && !frame.exclusive
      end

      @last_queue_name : String?

      private def declare_new_queue(frame)
        if frame.queue_name.empty?
          frame.queue_name = AMQP::Queue.generate_name
        end
        return unless queue_declare_allowed?(frame)
        if @vhost.declare_queue(frame) && !temporary?(frame.exclusive || frame.auto_delete, frame.arguments)
          @log.info { "action=queue.declare name=#{frame.queue_name.inspect} user=#{@user.name.inspect}" }
        end
        @last_queue_name = frame.queue_name
        if frame.exclusive
          q = @vhost.queue(frame.queue_name)
          @exclusive_queues.lock &.add(q)
          q.exclusive_owner = self
        end
        unless frame.no_wait
          send AMQP::Frame::Queue::DeclareOk.new(frame.channel, frame.queue_name, 0_u32, 0_u32)
        end
      end

      # Clients can make these all the time, so they aren't logged
      private def temporary?(exclusive_or_auto_delete, arguments) : Bool
        exclusive_or_auto_delete || arguments.has_key?("x-expires")
      end

      private def queue_declare_allowed?(frame) : Bool
        queue = frame.queue_name
        # Dead lettering reads from the queue and publishes to the DLX
        dlx = frame.arguments["x-dead-letter-exchange"]?.try &.as?(String)
        if !@vhost.flow?
          send_precondition_failed(frame, "Server low on disk space, can not create queue")
        elsif !@user.can_config?(@vhost.name, queue)
          send_access_refused(frame, "User '#{@user.name}' doesn't have configure permissions to queue '#{queue}'")
        elsif dlx && !@user.can_read?(@vhost.name, queue)
          send_access_refused(frame, "User '#{@user.name}' doesn't have read permissions to queue '#{queue}'")
        elsif dlx && !@user.can_write?(@vhost.name, dlx)
          send_access_refused(frame, "User '#{@user.name}' doesn't have write permissions to exchange '#{dlx}'")
        else
          return true
        end
        false
      end

      private def bind_queue(frame)
        if frame.queue_name.empty? && (last_queue_name = @last_queue_name)
          frame.queue_name = last_queue_name
          # according to spec if both queue name and routing key is empty,
          # then substitute them with the name of the last declared queue
          if frame.routing_key.empty?
            frame.routing_key = last_queue_name
          end
        end
        return unless valid_q_bind_unbind?(frame)
        return unless q = bindable_queue?(frame)

        if !@user.can_read?(@vhost.name, frame.exchange_name)
          send_access_refused(frame, "User '#{@user.name}' doesn't have read permissions to exchange '#{frame.exchange_name}'")
        elsif !@user.can_write?(@vhost.name, frame.queue_name)
          send_access_refused(frame, "User '#{@user.name}' doesn't have write permissions to queue '#{frame.queue_name}'")
        elsif queue_exclusive_to_other_client?(q)
          send_resource_locked(frame, "Exclusive queue")
        else
          log_queue_binding("queue.bind", frame, q) if @vhost.bind_queue(frame)
          send AMQP::Frame::Queue::BindOk.new(frame.channel) unless frame.no_wait
        end
      end

      private def log_queue_binding(action, frame, q)
        return if temporary?(q.exclusive? || q.auto_delete?, q.arguments)
        @log.info { "action=#{action} queue=#{frame.queue_name.inspect} exchange=#{frame.exchange_name.inspect} #{binding_fields(frame)}" }
      end

      private def binding_fields(frame) : String
        arguments = " arguments=#{frame.arguments.to_json.inspect}" unless frame.arguments.empty?
        "binding-key=#{frame.routing_key.inspect}#{arguments} user=#{@user.name.inspect}"
      end

      private def bindable_queue?(frame) : Queue?
        q = @vhost.queue?(frame.queue_name)
        if q.nil?
          send_not_found frame, "Queue '#{frame.queue_name}' not found"
        elsif q.internal?
          send_internal_queue_refused(frame, frame.queue_name)
        elsif !@vhost.exchange_exists?(frame.exchange_name)
          send_not_found frame, "Exchange '#{frame.exchange_name}' not found"
        else
          return q
        end
        nil
      end

      private def unbind_queue(frame)
        if frame.queue_name.empty? && (last_queue_name = @last_queue_name)
          frame.queue_name = last_queue_name
        end
        return unless valid_q_bind_unbind?(frame)

        q = @vhost.queue?(frame.queue_name)
        if q.nil?
          # should return not_found according to spec but we make it idempotent
          send AMQP::Frame::Queue::UnbindOk.new(frame.channel)
        elsif q.internal?
          send_internal_queue_refused(frame, frame.queue_name)
        elsif !@vhost.exchange_exists?(frame.exchange_name)
          # should return not_found according to spec but we make it idempotent
          send AMQP::Frame::Queue::UnbindOk.new(frame.channel)
        elsif !@user.can_read?(@vhost.name, frame.exchange_name)
          send_access_refused(frame, "User doesn't have read permissions to exchange '#{frame.exchange_name}'")
        elsif !@user.can_write?(@vhost.name, frame.queue_name)
          send_access_refused(frame, "User doesn't have write permissions to queue '#{frame.queue_name}'")
        elsif queue_exclusive_to_other_client?(q)
          send_resource_locked(frame, "Exclusive queue")
        else
          log_queue_binding("queue.unbind", frame, q) if @vhost.unbind_queue(frame)
          send AMQP::Frame::Queue::UnbindOk.new(frame.channel)
        end
      end

      private def valid_q_bind_unbind?(frame) : Bool
        if !NameValidator.valid_entity_name?(frame.queue_name)
          send_precondition_failed(frame, "Queue name isn't valid")
          return false
        elsif !NameValidator.valid_entity_name?(frame.exchange_name)
          send_precondition_failed(frame, "Exchange name isn't valid")
          return false
        end
        true
      end

      private def bind_exchange(frame)
        source = @vhost.exchange?(frame.source)
        destination = @vhost.exchange?(frame.destination)
        if destination.nil?
          send_not_found frame, "Exchange '#{frame.destination}' doesn't exists"
        elsif source.nil?
          send_not_found frame, "Exchange '#{frame.source}' doesn't exists"
        elsif !@user.can_read?(@vhost.name, frame.source)
          send_access_refused(frame, "User '#{@user.name}' doesn't have read permissions to exchange '#{frame.source}'")
        elsif !@user.can_write?(@vhost.name, frame.destination)
          send_access_refused(frame, "User '#{@user.name}' doesn't have write permissions to exchange '#{frame.destination}'")
        elsif source.default_exchange? || destination.default_exchange?
          send_access_refused(frame, "Not allowed to bind to the default exchange")
        else
          log_exchange_binding("exchange.bind", frame, destination) if @vhost.bind_exchange(frame)
          send AMQP::Frame::Exchange::BindOk.new(frame.channel) unless frame.no_wait
        end
      end

      private def log_exchange_binding(action, frame, destination)
        return if destination.auto_delete?
        @log.info { "action=#{action} destination=#{frame.destination.inspect} source=#{frame.source.inspect} #{binding_fields(frame)}" }
      end

      private def unbind_exchange(frame)
        source = @vhost.exchange?(frame.source)
        destination = @vhost.exchange?(frame.destination)
        if destination.nil?
          # should return not_found according to spec but we make it idempotent
          send AMQP::Frame::Exchange::UnbindOk.new(frame.channel)
        elsif source.nil?
          # should return not_found according to spec but we make it idempotent
          send AMQP::Frame::Exchange::UnbindOk.new(frame.channel)
        elsif !@user.can_read?(@vhost.name, frame.source)
          send_access_refused(frame, "User '#{@user.name}' doesn't have read permissions to exchange '#{frame.source}'")
        elsif !@user.can_write?(@vhost.name, frame.destination)
          send_access_refused(frame, "User '#{@user.name}' doesn't have write permissions to exchange '#{frame.destination}'")
        elsif source.default_exchange? || destination.default_exchange?
          send_access_refused(frame, "Not allowed to unbind from the default exchange")
        else
          log_exchange_binding("exchange.unbind", frame, destination) if @vhost.unbind_exchange(frame)
          send AMQP::Frame::Exchange::UnbindOk.new(frame.channel) unless frame.no_wait
        end
      end

      private def purge_queue(frame)
        if frame.queue_name.empty? && (last_queue_name = @last_queue_name)
          frame.queue_name = last_queue_name
        end
        unless @user.can_read?(@vhost.name, frame.queue_name)
          send_access_refused(frame, "User '#{@user.name}' doesn't have write permissions to queue '#{frame.queue_name}'")
          return
        end
        if !NameValidator.valid_entity_name?(frame.queue_name)
          send_precondition_failed(frame, "Queue name isn't valid")
        elsif q = @vhost.queue?(frame.queue_name)
          if q.internal?
            send_internal_queue_refused(frame, frame.queue_name)
          elsif queue_exclusive_to_other_client?(q)
            send_resource_locked(frame, "Queue '#{q.name}' is exclusive")
          else
            messages_purged = q.purge
            send AMQP::Frame::Queue::PurgeOk.new(frame.channel, messages_purged) unless frame.no_wait
          end
        else
          send_not_found(frame, "Queue '#{frame.queue_name}' not found")
        end
      end

      @acl_write_cache = Auth::PermissionCache.new

      private def start_publish(frame)
        if @user.can_write?(@vhost.name, frame.exchange, @acl_write_cache)
          with_channel frame, &.start_publish(frame)
        else
          send_access_refused(frame, "User '#{@user.name}' not allowed to publish to exchange '#{frame.exchange}'")
        end
      end

      private def consume(frame)
        if frame.queue.empty? && (last_queue_name = @last_queue_name)
          frame.queue = last_queue_name
        end
        if !NameValidator.valid_entity_name?(frame.queue)
          send_precondition_failed(frame, "Queue name isn't valid")
          return
        end
        unless @user.can_read?(@vhost.name, frame.queue)
          send_access_refused(frame, "User '#{@user.name}' doesn't have permissions to queue '#{frame.queue}'")
          return
        end
        with_channel frame, &.consume(frame)
      end

      private def basic_get(frame)
        if frame.queue.empty? && (last_queue_name = @last_queue_name)
          frame.queue = last_queue_name
        end
        if !NameValidator.valid_entity_name?(frame.queue)
          send_precondition_failed(frame, "Queue name isn't valid")
          return
        end
        unless @user.can_read?(@vhost.name, frame.queue)
          send_access_refused(frame, "User '#{@user.name}' doesn't have permissions to queue '#{frame.queue}'")
          return
        end
        # yield so that msg expiration, consumer delivery etc gets priority
        Fiber.yield
        with_channel frame, &.basic_get(frame)
      end

      # Consumers flush whenever their deliver loop waits, also when they
      # haven't written anything. Only a flush of deliveries sends data, and
      # stamping an empty flush would hold back the heartbeats to a client
      # whose own heartbeats keep the read from timing out.
      def flush
        @write_lock.synchronize do
          @socket.flush
          @last_sent_frame = RoughTime.instant if @unflushed_deliveries
          @unflushed_deliveries = false
        end
      end
    end
  end
end
