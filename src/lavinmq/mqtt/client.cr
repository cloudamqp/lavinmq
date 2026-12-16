require "openssl"
require "socket"
require "../client"
require "../error"
require "../rough_time"
require "../../stdlib/io_buffered_discard"
require "../../stdlib/socket_shutdown"
require "./session"
require "./protocol"
require "../bool_channel"
require "./consts"
require "./publish_context"
require "../stats"
require "../persister"
require "sync/exclusive"

module LavinMQ
  module MQTT
    # Protocol level from the CONNECT packet:
    # level 3 is MQTT 3.1 (MQIsdp), level 4 is MQTT 3.1.1 (MQTT).
    enum ProtocolVersion : UInt8
      V3_1   = 3
      V3_1_1 = 4

      def name
        case self
        in .v3_1?   then "MQTT 3.1"
        in .v3_1_1? then "MQTT 3.1.1"
        end
      end
    end

    class Client < LavinMQ::Client
      include Stats
      include Persister::ConfirmTarget

      enum Reply
        PubAck
        PubRec
        PubRel
        PubComp
        Replay
      end

      record Confirm, seq : UInt64, synced : Bool
      record PendingReply, seq : UInt64, kind : Reply, id : UInt16, received : UInt64
      @received : Set(UInt16)? # clean publisher, owned by its read loop
      @last_received = 0u64
      @unknown_ids : Set(UInt16)?
      @reader_done = false
      @closed = Atomic(Bool).new(false)

      getter log, name, user, client_id, socket, connection_info
      getter? clean_session
      @connected_at = RoughTime.unix_ms
      @channels = Hash(UInt16, Client::Channel).new
      property session : MQTT::Session?
      @publish_context = PublishContext.new
      @protocol : String
      @publish_seq = 0u64
      @pending_replies = Sync::Exclusive(Deque(PendingReply)).new(Deque(PendingReply).new, :unchecked)
      # Created along with the writer on the first deferred reply
      @reply_mailbox : ::Channel(Confirm)?
      rate_stats({"send_oct", "recv_oct"})
      Log = LavinMQ::Log.for "mqtt.client"

      def vhost
        @broker.vhost
      end

      # Stub channel accessors for polymorphic dispatch with AMQP::Client

      def channel_count : Int32
        0
      end

      def each_channel(& : LavinMQ::Client::Channel ->) : Nil
      end

      def channels : Array(LavinMQ::Client::Channel)
        [] of LavinMQ::Client::Channel
      end

      def channel?(id : UInt16) : LavinMQ::Client::Channel?
        nil
      end

      def initialize(@io : Protocol::IO,
                     @connection_info : ConnectionInfo,
                     @user : Auth::BaseUser,
                     @broker : MQTT::Broker,
                     @client_id : String,
                     protocol_version : ProtocolVersion,
                     @clean_session : Bool = false,
                     @keepalive : UInt16 = 30,
                     @will : Protocol::Will? = nil)
        @protocol = protocol_version.name
        @permission_context = PermissionService::Context.new(@user.name, @client_id)
        @lock = Mutex.new
        @waitgroup = WaitGroup.new(1)
        @name = "#{@connection_info.remote_address} -> #{@connection_info.local_address}"
        metadata = ::Log::Metadata.new(nil, {vhost: @broker.vhost.name, address: @connection_info.remote_address.to_s, client_id: client_id})
        @log = Logger.new(Log, metadata)
      end

      def run : Nil
        @log.info { "Connection established for user=#{@user.name}" }
        case user = @user
        when Auth::OAuthUser
          user.on_expiration do
            close("token expired")
          end
        end
        read_loop
      end

      def client_name
        "mqtt-client-#{@client_id}"
      end

      private def read_loop
        received_bytes = 0_u32
        socket = @io.io
        if socket.responds_to?(:"read_timeout=")
          # 50% grace period according to [MQTT-3.1.2-24]
          socket.read_timeout = @keepalive.zero? ? nil : (@keepalive * 1.5).seconds
        end
        loop do
          @log.trace { "waiting for packet" }
          packet = read_and_handle_packet
          if (received_bytes &+= packet.bytesize) > Config.instance.yield_each_received_bytes
            received_bytes = 0_u32
            Fiber.yield
          end
          # The disconnect packet has been handled and the socket has been closed.
          # If we dont breakt the loop here we'll get a IO/Error on next read.
          if packet.is_a?(Protocol::Disconnect)
            @log.debug { "Received disconnect" }
            break
          end
        end
      rescue ex : Protocol::Error::PacketDecode
        @log.warn(exception: ex) { "Packet decode error" }
        publish_will
      rescue ex : ::IO::TimeoutError
        @log.warn { "Keepalive timeout (keepalive:#{@keepalive}): #{ex.message}" }
        publish_will
      rescue ex : ::IO::Error
        @log.error { "Client unexpectedly closed connection: #{ex.message}" } unless @closed.get
        publish_will
      rescue ex
        @log.error(exception: ex) { "Read Loop error" }
        publish_will
      ensure
        case user = @user
        when Auth::OAuthUser
          user.cleanup
        end
        @pending_replies.lock do
          @reader_done = true
          @reply_mailbox.try &.close
        end
        @waitgroup.done
        close_socket
        @log.info { "Connection disconnected for user=#{@user.name} duration=#{duration}" }
      end

      private def duration
        ms = RoughTime.unix_ms - @connected_at
        seconds = (ms / 1000).round.to_i
        Time::Span.new(seconds: seconds)
      end

      def read_and_handle_packet
        packet = @io.read_packet
        @log.trace { "Received packet:  #{packet.inspect}" }
        @recv_oct_count.add(packet.bytesize, :relaxed)
        vhost.add_recv_bytes(packet.bytesize.to_u64)

        validate_packet_id(packet)

        case packet
        when Protocol::Publish then recieve_publish(packet)
        when Protocol::PubAck  then recieve_puback(packet)
        when Protocol::PubRec
          if session = @session
            session.pubrec(self, packet.packet_id)
          else
            (@unknown_ids ||= Set(UInt16).new) << packet.packet_id
            enqueue_reply(Reply::PubRel, packet.packet_id)
          end
        when Protocol::PubComp
          @unknown_ids.try &.delete(packet.packet_id)
          @session.try &.pubcomp(self, packet.packet_id)
        when Protocol::PubRel
          id = packet.packet_id
          @received.try &.delete(id)
          @session.try &.release(self, id) unless clean_session?
          enqueue_reply(Reply::PubComp, id)
        when Protocol::Subscribe   then recieve_subscribe(packet)
        when Protocol::Unsubscribe then recieve_unsubscribe(packet)
        when Protocol::PingReq     then receive_pingreq(packet)
        when Protocol::Disconnect  then return packet
        else                            raise "received unexpected packet: #{packet}"
        end
        packet
      end

      private def validate_packet_id(packet)
        # Packet id 0 is illegal [MQTT-2.3.1-1]. Handled like a packet that
        # can't be decoded, as there is nothing valid to acknowledge.
        case packet
        when Protocol::Publish, Protocol::Subscribe, Protocol::Unsubscribe,
             Protocol::PubRec, Protocol::PubRel, Protocol::PubComp, Protocol::PubAck
          if packet.packet_id == 0
            raise Protocol::Error::PacketDecode.new("#{packet.class.name} with packet id 0")
          end
        end

        case packet
        when Protocol::Subscribe, Protocol::Unsubscribe
          check_available(packet.packet_id)
        end
      end

      # Over WebSocket every packet is flushed, one WebSocket frame per packet like the AMQP path
      def send(packet, flush = true)
        @lock.synchronize do
          @io.write_packet(packet)
          @io.flush if flush || websocket?
          @send_oct_count.add(packet.bytesize, :relaxed)
          vhost.add_send_bytes(packet.bytesize.to_u64)
        end
        case packet
        when Protocol::Publish
          if packet.dup?
            vhost.event_tick(EventType::ClientRedeliver)
          else
            vhost.event_tick(EventType::ClientDeliverNoAck) if packet.qos == 0
            vhost.event_tick(EventType::ClientDeliver) if packet.qos > 0
          end
        when Protocol::PubAck, Protocol::PubRec
          vhost.event_tick(EventType::ClientPublishConfirm)
        end
      end

      def flush
        @lock.synchronize { @io.flush }
      end

      private def websocket?
        @io.io.is_a?(LavinMQ::WebSocketIO)
      end

      # PUBREC is legal even before this client first subscribes.
      def take_unknown_ids(& : UInt16 ->)
        @unknown_ids.try &.each { |id| yield id }
        @unknown_ids = nil
      end

      def receive_pingreq(packet : Protocol::PingReq)
        send Protocol::PingResp.new
      end

      def recieve_publish(packet : Protocol::Publish)
        if Config.instance.mqtt_permission_check_enabled? && !user.can_write?(@broker.vhost.name, EXCHANGE)
          Log.debug { "Access refused: user '#{user.name}' does not have permissions" }
          disconnect
          return
        end
        if packet.qos == 2
          receive_qos2(packet)
          return
        end
        id = packet.packet_id
        check_available(id) if id
        route(packet)
        enqueue_reply(Reply::PubAck, id) if id
      end

      private def check_available(id)
        if @received.try(&.includes?(id)) || @session.try(&.held?(id))
          raise IO::Error.new("Packet id #{id} awaiting PUBREL")
        end
      end

      private def route(packet) : Nil
        # A topic denial acks and drops. For QoS 2 the id is still held,
        # even if permissions change before a retransmission.
        return unless @broker.permission_service.can_write?(@permission_context, packet.topic)
        unless @broker.publish(packet, @publish_context)
          @log.warn { "Publish refused, server low on disk space" }
          disconnect
          raise IO::Error.new("Publish refused")
        end
        vhost.event_tick(EventType::ClientPublish)
      end

      private def receive_qos2(packet)
        id = packet.packet_id || raise IO::Error.new("Missing QoS 2 packet id")
        seq = 0u64
        if clean_session?
          received = @received ||= Set(UInt16).new
          unless received.includes?(id)
            raise IO::Error.new("Too many outstanding publishes") if received.size >= Config.instance.max_awaiting_pubrel
            route(packet)
            received << id
          end
        else
          if Config.instance.mqtt_permission_check_enabled?
            name = @session.try(&.name) || "#{SESSION_PREFIX}#{client_id}"
            raise IO::Error.new("Session access refused") unless user.can_write?(vhost.name, name)
          end
          unless session = @session
            raise IO::Error.new("Server low on disk space") unless vhost.flow?
            session = @broker.sessions.declare(self) || raise IO::Error.new("Cannot create MQTT session")
          end
          seq = session.receive(self, id) { route(packet) }
        end
        enqueue_reply(Reply::PubRec, id, seq)
      end

      # Both the reader and the delivery loop can request replies. The sequence,
      # queue order and cumulative confirm requests must all agree.
      def enqueue_reply(kind : Reply, id : UInt16, received = 0u64) : Nil
        @pending_replies.lock do |pending|
          return if @reader_done
          unless @reply_mailbox
            mailbox = @reply_mailbox = ::Channel(Confirm).new(1)
            spawn reply_writer(mailbox), name: "MQTT client #{@client_id} reply writer"
          end
          seq = @publish_seq &+= 1
          @last_received = Math.max(@last_received, received)
          pending.push(PendingReply.new(seq, kind, id, @last_received))
          vhost.enqueue_ack(self, seq)
        end
      end

      def requires_sync_baseline? : Bool
        true
      end

      # Non-blocking; if the 1-slot mailbox is full, the stale seq is dropped
      # (confirms are cumulative).
      def enqueue_confirm_ack(msgid : UInt64) : Nil
        enqueue_confirm_ack(msgid, false)
      end

      def enqueue_confirm_ack(msgid : UInt64, synced : Bool) : Nil
        mailbox = @reply_mailbox || return
        loop do
          return if mailbox.try_send(Confirm.new(msgid, synced))
          mailbox.try_receive?
        end
      rescue ::Channel::ClosedError
      end

      private def reply_writer(mailbox : ::Channel(Confirm))
        confirmed = 0u64
        while confirm = mailbox.receive?
          seq = confirm.seq
          through = @pending_replies.lock do |pending|
            # Sequence numbers are contiguous. Only use the prefix present
            # when the drain was requested, even if the reader ran ahead.
            if first = pending.first?
              pending[(seq &- first.seq).to_i].received
            end
          end
          if confirm.synced && through && through > confirmed
            @session.try &.confirmed(self, through)
            confirmed = through
          end
          while reply = next_reply(seq)
            case reply.kind
            in .pub_ack? then send(Protocol::PubAck.new(reply.id), flush: false)
            in .pub_rec? then send(Protocol::PubRec.new(reply.id), flush: false)
            in .pub_rel? then send(Protocol::PubRel.new(reply.id), flush: false)
            in .replay?
              send(Protocol::PubRel.new(reply.id), flush: false)
              @session.try &.replayed(self)
            in .pub_comp? then send(Protocol::PubComp.new(reply.id), flush: false)
            end
          end
          flush
        end
      rescue ex
        @log.debug(exception: ex) { "Failed to send MQTT reply" }
        close_socket
      end

      private def next_reply(seq : UInt64) : PendingReply?
        @pending_replies.lock do |pending|
          pending.shift if pending.first?.try(&.seq.<= seq)
        end
      end

      def recieve_puback(packet : Protocol::PubAck)
        # No session means we never delivered anything to ack
        unless session = @session
          @log.warn { "Received PubAck from client without a session" }
          disconnect
          return
        end
        session.ack(self, packet.packet_id)
        vhost.event_tick(EventType::ClientAck)
      end

      def recieve_subscribe(packet : Protocol::Subscribe)
        if Config.instance.mqtt_permission_check_enabled?
          unless user.can_read?(@broker.vhost.name, EXCHANGE) && user.can_write?(@broker.vhost.name, "mqtt.#{client_id}")
            Log.debug { "Access refused: user '#{user.name}' does not have permissions" }
            disconnect
            return
          end
        end
        # Topic permissions are enforced at delivery, not at SUBSCRIBE, so a client
        # may subscribe to a filter it cannot read. Mosquitto also filters at
        # delivery, but it additionally refuses the filter in the SUBACK.
        qos = @broker.subscribe(self, packet.topic_filters)
        send(Protocol::SubAck.new(qos, packet.packet_id))
      end

      def recieve_unsubscribe(packet : Protocol::Unsubscribe)
        @broker.unsubscribe(client_id, packet.topics)
        send(Protocol::UnsubAck.new(packet.packet_id))
      end

      def details_tuple
        {
          vhost:             @broker.vhost.name,
          user:              @user.name,
          protocol:          @protocol,
          client_id:         @client_id,
          name:              @name,
          timeout:           @keepalive,
          connected_at:      @connected_at,
          state:             state,
          host:              @connection_info.local_address.address,
          port:              @connection_info.local_address.port,
          peer_host:         @connection_info.remote_address.address,
          peer_port:         @connection_info.remote_address.port,
          ssl:               @connection_info.ssl?,
          tls_version:       @connection_info.ssl_version,
          cipher:            @connection_info.ssl_cipher,
          client_properties: NamedTuple.new,
        }.merge(current_stats_details)
      end

      def to_json(json : JSON::Builder)
        details_tuple.merge(stats_details).to_json(json)
      end

      def search_match?(value : String) : Bool
        @name.includes?(value) ||
          @user.name.includes?(value)
      end

      def search_match?(value : Regex) : Bool
        value === @name ||
          value === @user.name
      end

      private def publish_will
        if will = @will
          if Config.instance.mqtt_permission_check_enabled? && !user.can_write?(@broker.vhost.name, EXCHANGE)
            Log.debug { "Access refused: user '#{user.name}' does not have permissions" }
            return
          end
          unless @broker.permission_service.can_write?(@permission_context, will.topic)
            Log.debug { "Will publish refused: no topic permission rule allows user '#{@user.name}' (client '#{@client_id}') to write topic '#{will.topic}'" }
            return
          end
          published = @broker.publish(Protocol::Publish.new(
            topic: will.topic,
            payload: will.payload,
            packet_id: nil,
            qos: will.qos,
            retain: will.retain?,
            dup: false,
          ), @publish_context)
          @log.warn { "Will publish refused, server low on disk space" } unless published
        end
      rescue ex
        @log.warn { "Failed to publish will: #{ex.message}" }
      end

      # The old reader can still be finishing a publish after closing its socket.
      def stop_reader : Nil
        close("Session taken over")
        @waitgroup.wait
      end

      # Called from outside the read loop
      def close(reason = "")
        return if @closed.swap(true)
        @log.info { "Closing connection: #{reason}" }
        close_socket
        @waitgroup.wait
      end

      def state
        @closed.get ? "closed" : (@broker.vhost.flow? ? "running" : "flow")
      end

      def force_close
        close_socket
      end

      # For closing from the read loop, which then doesn't log the close as
      # unexpected (see #close for closing from elsewhere)
      private def disconnect : Nil
        @closed.set(true)
        close_socket
      end

      # The connection is first shut down, which makes an ongoing write,
      # e.g. of a large message to a slowly reading client, fail right away
      # instead of holding the write lock. The socket is then closed under
      # the write lock, so that closing never runs concurrently with a write.
      # Buffered data is dropped instead of flushed: after a failed write it
      # may already have been partly sent, and the connection is being
      # abandoned anyway.
      private def close_socket
        socket = @io.io # Protocol::IO forwards methods, which responds_to? doesn't see
        socket.shutdown_read_write if socket.responds_to?(:shutdown_read_write)
        @lock.synchronize do
          socket.discard_write_buffer if socket.responds_to?(:discard_write_buffer)
          socket.close
        end
      rescue ::IO::Error | OpenSSL::SSL::Error
      end
    end
  end
end
