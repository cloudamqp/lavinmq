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

    class PublishRefused < Exception; end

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

      record PendingReply, kind : Reply, id : UInt16, batch : UInt64
      @received : Set(UInt16)? # clean publisher, owned by its read loop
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
      @confirmed_batch = Atomic(UInt64).new(0)
      @pending_replies = Sync::Exclusive(Deque(PendingReply)).new(Deque(PendingReply).new, :unchecked)
      # Created along with the writer on the first deferred reply
      @reply_mailbox : ::Channel(Nil)?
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
        @waitgroup = WaitGroup.new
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
      ensure
        @waitgroup.done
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
          bytes = read_and_handle_packet || break
          if (received_bytes &+= bytes) > Config.instance.yield_each_received_bytes
            received_bytes = 0_u32
            Fiber.yield
          end
        end
      rescue ex : Protocol::Error::PacketDecode
        @log.warn(exception: ex) { "Packet decode error" }
        publish_will
      rescue ex : PublishRefused
        @log.warn { "Publish refused: #{ex.message}" }
        publish_will
      rescue ex : ::IO::TimeoutError
        @log.warn { "Keepalive timeout (keepalive:#{@keepalive}): #{ex.message}" }
        publish_will
      rescue ex : ::IO::Error
        @log.error { "MQTT I/O failed: #{ex.message}" } unless @closed.get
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
        close_socket
        @log.info { "Connection disconnected for user=#{@user.name} duration=#{duration}" }
      end

      private def duration
        ms = RoughTime.unix_ms - @connected_at
        seconds = (ms / 1000).round.to_i
        Time::Span.new(seconds: seconds)
      end

      private def read_packet
        packet = @io.read_packet
        @log.trace { "Received packet:  #{packet.inspect}" }
        @recv_oct_count.add(packet.bytesize, :relaxed)
        vhost.add_recv_bytes(packet.bytesize.to_u64)

        validate_packet_id(packet)
        packet
      end

      private def read_and_handle_packet : UInt32?
        packet = read_packet
        case packet
        when Protocol::Publish then recieve_publish(packet)
        when Protocol::PubAck  then recieve_puback(packet)
        when Protocol::PubRec  then receive_pubrec(packet)
        when Protocol::PubComp
          return read_ack_batch(packet, 0x70) do |ids|
            @unknown_ids.try { |unknown| ids.each { |id| unknown.delete(id) } }
            @session.try &.pubcomp(self, ids)
          end
        when Protocol::PubRel
          return read_ack_batch(packet, 0x62) do |ids|
            @received.try { |received| ids.each { |id| received.delete(id) } }
            @session.try &.release(self, ids) unless clean_session?
            ids.each { |id| enqueue_reply(Reply::PubComp, id) }
          end
        when Protocol::Subscribe   then recieve_subscribe(packet)
        when Protocol::Unsubscribe then recieve_unsubscribe(packet)
        when Protocol::PingReq     then receive_pingreq(packet)
        when Protocol::Disconnect  then return
        else                            raise Protocol::Error::PacketDecode.new("Unexpected packet: #{packet}")
        end
        packet.bytesize
      end

      # Only group adjacent, complete frames already in the read buffer.
      # Never wait for more traffic or keep a journal append pending across
      # packets. The regular decoder validates every frame and counts bytes.
      private def read_ack_batch(first : T, header, & : Slice(UInt16) ->) : UInt32 forall T
        ids = uninitialized UInt16[QoS2Journal::BATCH_SIZE]
        ids[0] = first.packet_id
        count = 1
        while count < ids.size && buffered_ack?(@io.io, header)
          ids[count] = read_packet.as(T).packet_id
          count += 1
        end
        yield ids.to_slice[0, count]
        first.bytesize * count.to_u32
      end

      private def buffered_ack?(socket : ::IO::Buffered, header) : Bool
        bytes = socket.buffered_input
        bytes.size >= 4 && bytes[0] == header && bytes[1] == 2 && !(bytes[2].zero? && bytes[3].zero?)
      end

      private def buffered_ack?(socket, header) : Bool
        false
      end

      private def receive_pubrec(packet)
        if session = @session
          session.pubrec(self, packet.packet_id)
        else
          (@unknown_ids ||= Set(UInt16).new) << packet.packet_id
          enqueue_reply(Reply::PubRel, packet.packet_id)
        end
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
          raise Protocol::Error::PacketDecode.new("Packet id #{id} awaiting PUBREL")
        end
      end

      private def route(packet) : Nil
        # A topic denial acks and drops. For QoS 2 the id is still held,
        # even if permissions change before a retransmission.
        return unless @broker.permission_service.can_write?(@permission_context, packet.topic)
        unless @broker.publish(packet, @publish_context)
          raise PublishRefused.new("Server low on disk space")
        end
        vhost.event_tick(EventType::ClientPublish)
      end

      private def receive_qos2(packet)
        id = packet.packet_id || raise Protocol::Error::PacketDecode.new("Missing QoS 2 packet id")
        if clean_session?
          received = @received ||= Set(UInt16).new
          unless received.includes?(id)
            raise PublishRefused.new("Too many outstanding publishes") if received.size >= Config.instance.max_awaiting_pubrel
            route(packet)
            received << id
          end
        else
          if Config.instance.mqtt_permission_check_enabled?
            name = @session.try(&.name) || "#{SESSION_PREFIX}#{client_id}"
            raise PublishRefused.new("Session access refused") unless user.can_write?(vhost.name, name)
          end
          unless session = @session
            raise PublishRefused.new("Server low on disk space") unless vhost.flow?
            session = @broker.sessions.declare(self) || raise PublishRefused.new("Cannot create MQTT session")
          end
          session.receive(self, id) { route(packet) }
        end
        enqueue_reply(Reply::PubRec, id)
      end

      # The reader and delivery loop share one ordered queue. Read the
      # batch after marking the writes. A concurrent swap can move the
      # request to a later drain, never to an earlier one.
      def enqueue_reply(kind : Reply, id : UInt16) : Nil
        @pending_replies.lock do |pending|
          return if @reader_done
          unless @reply_mailbox
            mailbox = @reply_mailbox = ::Channel(Nil).new(1)
            spawn reply_writer(mailbox), name: "MQTT client #{@client_id} reply writer"
          end
          batch = vhost.persister.batch_id
          requested = pending.last?.try(&.batch) == batch
          pending.push(PendingReply.new(kind, id, batch))
          vhost.enqueue_ack(self, batch) unless requested
        end
      end

      def requires_sync_baseline? : Bool
        true
      end

      # Only the persister advances the watermark. Coalescing wakeups
      # is safe even if a socket write spans several drains.
      def enqueue_confirm_ack(msgid : UInt64) : Nil
        @confirmed_batch.set(msgid, :release)
        @reply_mailbox.try &.try_send(nil)
      rescue ::Channel::ClosedError
      end

      private def reply_writer(mailbox : ::Channel(Nil))
        loop do
          mailbox.receive
          confirmed = @confirmed_batch.get(:acquire)
          # Refill a pipelined publisher's window while a large batch
          # is still being written, without a socket write per packet.
          sent = 0
          while reply = @pending_replies.lock { |queue| queue.shift if queue.first?.try(&.batch.<= confirmed) }
            sent += 1
            case reply.kind
            in .pub_ack? then send(Protocol::PubAck.new(reply.id), flush: sent % 8 == 0)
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
      rescue ::Channel::ClosedError
      rescue ex
        @log.debug(exception: ex) { "Failed to send MQTT reply" }
        close_socket
      end

      def recieve_puback(packet : Protocol::PubAck)
        # No session means we never delivered anything to ack
        unless session = @session
          @log.warn { "Received PubAck from client without a session" }
          disconnect
          return
        end
        session.ack(self, packet.packet_id)
      end

      def recieve_subscribe(packet : Protocol::Subscribe)
        check_available(packet.packet_id)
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
        check_available(packet.packet_id)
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

      def write_connack(&) : Nil
        @lock.synchronize { yield }
      rescue ex : IO::Error | OpenSSL::SSL::Error
        raise ex unless @closed.get
        @log.debug { "Connection closed during CONNACK" }
      end

      def start_reader(&) : Bool
        @waitgroup.add
        return false if @closed.get
        yield
        started = true
      ensure
        @waitgroup.done unless started
      end

      # Interrupt a pending CONNACK without waiting for the socket writer.
      # Its owner closes the socket on unwind. An active reader must finish
      # even if it is still processing a packet after closing the socket.
      def stop_reader : Nil
        @closed.set(true)
        socket = @io.io
        socket.shutdown_read_write if socket.responds_to?(:shutdown_read_write)
        @waitgroup.wait
      end

      # Called from outside the read loop
      def close(reason = "")
        unless @closed.swap(true)
          @log.info { "Closing connection: #{reason}" }
          close_socket
        end
        # A concurrent close may have interrupted the socket while its
        # reader is still routing. Detach must wait for that receipt.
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
