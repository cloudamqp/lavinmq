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
    # Raised by a packet handler when the client violates the protocol in a way
    # that must tear the connection down with a reason code. Caught centrally in
    # Client#read_loop, which sends a v5 DISCONNECT carrying the reason (v3 has
    # no server DISCONNECT, so it just closes).
    class ProtocolViolation < MQTT::Error
      getter reason : Protocol::Disconnect::ReasonCode

      def initialize(@reason : Protocol::Disconnect::ReasonCode, message : String = reason.to_s)
        super(message)
      end
    end

    class Client < LavinMQ::Client
      include Stats
      include Persister::ConfirmTarget

      # An acknowledgement packet (3.1.1 4.3) that leaves once the state it
      # answers for is durable. `seq` orders them, so the persister's
      # cumulative confirm releases every one up to it.
      record PendingAck, seq : UInt64, type : PacketType, packet_id : UInt16 do
        enum PacketType : UInt8
          PubAck
          PubRec
          PubRel
          PubComp
        end
      end

      getter log, name, user, client_id, socket, connection_info, session
      @connected_at = RoughTime.unix_ms
      @started = false
      getter? closed = false
      @channels = Hash(UInt16, Client::Channel).new
      @publish_context = PublishContext.new
      @ack_seq = 0u64
      @pending_acks = Sync::Exclusive(Deque(PendingAck)).new(Deque(PendingAck).new, :unchecked)
      # Created with the ack writer fiber on the first queued ack of any kind (PUBACK, PUBREC, PUBREL, PUBCOMP)
      @ack_mailbox : ::Channel(UInt64)?
      # Set by the read loop on exit, which also stops the ack writer
      @read_loop_done = false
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
                     @session : MQTT::Session,
                     @client_id : String,
                     @keepalive : UInt16 = 30,
                     @will : Protocol::Will? = nil)
        @permission_context = PermissionService::Context.new(@user.name, @client_id)
        @lock = Mutex.new
        @waitgroup = WaitGroup.new(1)
        @name = "#{@connection_info.remote_address} -> #{@connection_info.local_address}"
        metadata = ::Log::Metadata.new(nil, {vhost: @broker.vhost.name, address: @connection_info.remote_address.to_s, client_id: client_id})
        @log = Logger.new(Log, metadata)
      end

      # Attaching can yield on the store lock, so it comes after `@started`,
      # which makes a takeover's `close` wait for this fiber to finish.
      def run : Nil
        @started = true
        case user = @user
        when Auth::OAuthUser
          user.on_expiration do
            close("token expired")
          end
        end
        read_loop
      ensure
        # Here rather than in `read_loop`: attaching can raise before it starts,
        # after queueing PUBRELs that started the ack writer
        case user = @user
        when Auth::OAuthUser
          user.cleanup
        end
        stop_ack_writer
        close_socket
        @log.info { "Connection disconnected for user=#{@user.name} duration=#{duration}" }
        @waitgroup.done
      end

      def client_name
        "mqtt-client-#{@client_id}"
      end

      private def protocol_name : String
        case @io.version
        when .v5?   then "MQTT 5.0"
        when .v3_1? then "MQTT 3.1"
        else             "MQTT 3.1.1"
        end
      end

      private def apply_keepalive_timeout
        socket = @io.io
        return unless socket.responds_to?(:"read_timeout=")
        # 50% grace period according to [MQTT-3.1.2-24]
        socket.read_timeout = @keepalive.zero? ? nil : (@keepalive * 1.5).seconds
      end

      private def read_loop
        # Inside the rescues below, so an attach that fails on a disk error
        # still logs and publishes the Will [MQTT-3.1.2-8]
        @session.client = self
        @log.info { "Connection established for user=#{@user.name}" }
        received_bytes = 0_u32
        apply_keepalive_timeout
        loop do
          @log.trace { "waiting for packet" }
          packet, bytesize = read_and_handle_packet
          if (received_bytes &+= bytesize) > Config.instance.yield_each_received_bytes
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
      rescue ex : Sessions::LimitReached | Sessions::NameTaken | Sessions::NotPermitted
        @log.warn { "Closing connection, its session cannot become a queue: #{ex.message}" }
        publish_will
      rescue ex : ProtocolViolation
        # The Will publishes from here as it does on every other close without a
        # DISCONNECT [MQTT-3.1.2-8]; 3.1.2.5 names a server close on a protocol
        # error as one of those situations.
        @log.warn { "Protocol violation, disconnecting client: #{ex.message}" }
        disconnect(ex.reason)
        publish_will
      rescue ex : Session::AwaitingPubrelLimitReached
        @log.warn { "Closing connection: #{ex.message}" }
        publish_will
      rescue ex : Protocol::Error::PacketDecode
        @log.warn(exception: ex) { "Packet decode error" }
        publish_will
      rescue ex : ::IO::TimeoutError
        @log.warn { "Keepalive timeout (keepalive:#{@keepalive}): #{ex.message}" }
        publish_will
      rescue ex : ::IO::Error
        @log.error { "Client unexpectedly closed connection: #{ex.message}" } unless closed_by_server?
        publish_will
      rescue ex
        @log.error(exception: ex) { "Read Loop error" }
        publish_will
      end

      # A deleted session closes only the socket, not the client, and logs why.
      private def closed_by_server? : Bool
        @closed || @session.deleting?
      end

      private def duration
        ms = RoughTime.unix_ms - @connected_at
        seconds = (ms / 1000).round.to_i
        Time::Span.new(seconds: seconds)
      end

      def read_and_handle_packet
        packet = @io.read_packet
        @log.trace { "Received packet:  #{packet.inspect}" }
        bytesize = @io.bytesize(packet)
        @recv_oct_count.add(bytesize, :relaxed)
        vhost.add_recv_bytes(bytesize.to_u64)

        # Packet id 0 is illegal [MQTT-2.3.1-1]. Handled like a packet that
        # can't be decoded, as there is nothing valid to acknowledge.
        case packet
        when Protocol::Publish, Protocol::Subscribe, Protocol::Unsubscribe,
             Protocol::PubAck, Protocol::PubRec, Protocol::PubRel, Protocol::PubComp
          if packet.packet_id == 0
            raise Protocol::Error::PacketDecode.new("#{packet.class.name} with packet id 0")
          end
        end

        case packet
        when Protocol::Publish     then receive_publish(packet)
        when Protocol::PubAck      then receive_puback(packet)
        when Protocol::PubRec      then receive_pubrec(packet)
        when Protocol::PubRel      then receive_pubrel(packet)
        when Protocol::PubComp     then receive_pubcomp(packet)
        when Protocol::Subscribe   then receive_subscribe(packet)
        when Protocol::Unsubscribe then receive_unsubscribe(packet)
        when Protocol::PingReq     then receive_pingreq(packet)
        when Protocol::Disconnect  then return {packet, bytesize}
        else                            raise "received unexpected packet: #{packet}"
        end
        {packet, bytesize}
      end

      # Over WebSocket every packet is flushed, one WebSocket frame per packet like the AMQP path
      def send(packet, flush = true)
        @lock.synchronize do
          @io.write_packet(packet)
          @io.flush if flush || websocket?
          bytesize = @io.bytesize(packet)
          @send_oct_count.add(bytesize, :relaxed)
          vhost.add_send_bytes(bytesize.to_u64)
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

      # Server-initiated disconnect. v5 clients get a DISCONNECT carrying the
      # reason code; v3 has no server DISCONNECT packet, so we just let the
      # caller's cleanup close the socket. The socket close itself happens in
      # read_loop's ensure block.
      private def disconnect(reason : Protocol::Disconnect::ReasonCode)
        send(Protocol::Disconnect.new(reason)) if @io.version.v5?
      rescue ::IO::Error
        # peer may already be gone; read_loop's ensure still closes the socket
      end

      def receive_pingreq(packet : Protocol::PingReq)
        send Protocol::PingResp.new
      end

      def receive_publish(packet : Protocol::Publish)
        if Config.instance.mqtt_permission_check_enabled? && !user.can_write?(@broker.vhost.name, EXCHANGE)
          Log.debug { "Access refused: user '#{user.name}' does not have permissions" }
          disconnect
          return
        end
        packet_id = packet.packet_id
        # A topic denial acks and drops, it never closes the connection. QoS 2
        # takes a PUBREC, and the PUBREL that follows is answered by
        # `receive_pubrel` like any unknown id.
        unless @broker.permission_service.can_write?(@permission_context, packet.topic)
          Log.debug { "Publish refused: no topic permission rule allows user '#{@user.name}' (client '#{@client_id}') to write topic '#{packet.topic}'" }
          # Queued like the others, so acknowledgements leave in publish order
          if packet.qos > 0 && packet_id
            queue_ack(ack_type(packet.qos), packet_id)
          end
          return
        end
        if packet.qos == 2 && packet_id
          receive_qos2_publish(packet, packet_id)
          return
        end
        unless @broker.publish(packet, @publish_context)
          refuse_publish_low_disk
          return
        end
        vhost.event_tick(EventType::ClientPublish)
        # Ok to not send anything if qos = 0 (fire and forget)
        if packet.qos > 0 && packet_id
          queue_ack(ack_type(packet.qos), packet_id)
        end
      end

      # MQTT 3.1.1 has no negative PUBACK or PUBREC, so closing is the only way
      # to tell the client its publish wasn't accepted
      private def refuse_publish_low_disk : Nil
        @log.warn { "Publish refused, server low on disk space" }
        disconnect
      end

      private def ack_type(qos : UInt8) : PendingAck::PacketType
        qos == 2u8 ? PendingAck::PacketType::PubRec : PendingAck::PacketType::PubAck
      end

      # The ack writer waits for persistence so callers can keep processing
      # packets. Once the read loop exits, no one can stop a new writer.
      # The session resends outstanding PUBRELs on the next connection.
      # One hold, as other fibers call it too: confirming a seq releases every
      # lower one, so acks must reach the persister in seq order.
      def queue_ack(type : PendingAck::PacketType, packet_id : UInt16) : Nil
        @pending_acks.lock do |pending|
          next if @read_loop_done
          unless @ack_mailbox
            mailbox = @ack_mailbox = ::Channel(UInt64).new(1)
            spawn ack_writer(mailbox), name: "MQTT client #{@client_id} ack writer"
          end
          seq = @ack_seq &+= 1
          pending.push(PendingAck.new(seq, type, packet_id))
          enqueue_ack(seq)
        end
      end

      # A stopped persister never confirms, so the writer would wait forever
      private def enqueue_ack(seq : UInt64) : Nil
        @ack_mailbox.try &.close unless vhost.enqueue_ack(self, seq)
      end

      def enqueue_confirm_ack(msgid : UInt64) : Nil
        Persister::ConfirmTarget.offer(@ack_mailbox, msgid)
      end

      private def ack_writer(mailbox : ::Channel(UInt64))
        while seq = mailbox.receive?
          while pending = next_ack(seq)
            send_ack(pending)
          end
        end
      rescue ex
        # Without a writer every later ack would wait forever
        @log.error(exception: ex) { "Ack writer failed" }
        close("ack writer failed")
      end

      # Close the socket on any send failure. A partially written packet
      # would corrupt the next packet on this connection.
      private def send_ack(pending : PendingAck) : Nil
        send(ack_packet(pending))
      rescue ex : ::IO::TimeoutError
        @log.info { "Timeout while sending #{pending.type} (#{ex.inspect})" }
        close_socket
      rescue ::IO::Error | OpenSSL::SSL::Error
        close_socket
      rescue ex
        @log.warn(exception: ex) { "Failed to send #{pending.type}" }
        close_socket
      end

      # The writer only uses this connection's socket. After a takeover the
      # client retries its packets and the session resends outstanding PUBRELs.
      private def stop_ack_writer : Nil
        @pending_acks.lock do
          @read_loop_done = true
          @ack_mailbox.try &.close
        end
      end

      private def ack_packet(pending : PendingAck) : Protocol::Packet
        id = pending.packet_id
        case pending.type
        in .pub_ack?  then Protocol::PubAck.new(id)
        in .pub_rec?  then Protocol::PubRec.new(id)
        in .pub_rel?  then Protocol::PubRel.new(id)
        in .pub_comp? then Protocol::PubComp.new(id)
        end
      end

      private def next_ack(seq : UInt64) : PendingAck?
        @pending_acks.lock do |pending|
          pending.shift if pending.first?.try(&.seq.<= seq)
        end
      end

      # For a new PUBLISH, reserve the id in memory, route the message, then
      # log the id before queuing PUBREC. The persister confirms both writes
      # together. A repeated id only needs another PUBREC. The DUP flag alone
      # cannot tell us whether we saw the first PUBLISH (MQTT 3.3.1.1, Figure 4.3).
      private def receive_qos2_publish(packet : Protocol::Publish, packet_id : UInt16)
        # A durable session needs a queue to recover its packet ids on restart.
        # If registration fails we must disconnect. [MQTT-3.3.5-2]
        @broker.register_session(@session) if @session.durable? && !@session.registered?
        if @session.publish_received(packet_id)
          published = begin
            @broker.publish(packet, @publish_context)
          rescue ex
            # Keeping the id would make us discard the publisher's retry.
            @session.forget_publish_received(packet_id)
            raise ex
          end
          unless published
            @session.forget_publish_received(packet_id)
            refuse_publish_low_disk
            return
          end
          vhost.event_tick(EventType::ClientPublish)
          # Record the id before reading the next packet.
          @session.publish_routed(packet_id)
          queue_ack(PendingAck::PacketType::PubRec, packet_id)
          return
        end
        # Retry the log write if it failed on the first attempt.
        @session.publish_resent(packet_id)
        queue_ack(PendingAck::PacketType::PubRec, packet_id)
      end

      def receive_pubrec(packet : Protocol::PubRec)
        @session.pubrec(packet)
      end

      def receive_pubcomp(packet : Protocol::PubComp)
        @session.pubcomp(packet)
      end

      def receive_pubrel(packet : Protocol::PubRel)
        id = packet.packet_id
        unless @session.pubrel_received(id)
          # PUBCOMP is the only answer that lets the client release the id, and
          # an unknown id is ordinary: a new clean session holds none of the
          # client's ids, and a topic denial PUBRECs without holding the id.
          @log.debug { "PUBREL for unknown packet id '#{id}', answering PUBCOMP anyway" }
        end
        queue_ack(PendingAck::PacketType::PubComp, id)
      end

      def receive_puback(packet : Protocol::PubAck)
        @session.puback(packet)
        vhost.event_tick(EventType::ClientAck)
      end

      def receive_subscribe(packet : Protocol::Subscribe)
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

      def receive_unsubscribe(packet : Protocol::Unsubscribe)
        @broker.unsubscribe(self, packet.topics)
        send(Protocol::UnsubAck.new(packet.packet_id))
      end

      def details_tuple
        {
          vhost:             @broker.vhost.name,
          user:              @user.name,
          protocol:          protocol_name,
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

      # On takeover, wait for the old read fiber to finish routing and
      # recording packet ids even if the socket is already closing.
      # If the client hasn't started yet, Broker#run_client sees closed?
      # and skips the read loop.
      def close(reason = "")
        unless @closed
          @log.info { "Closing connection: #{reason}" }
          @closed = true
          close_socket
        end
        @waitgroup.wait if @started
      end

      def state
        @closed ? "closed" : (@broker.vhost.flow? ? "running" : "flow")
      end

      def force_close
        close_socket
      end

      # For closing from the read loop, which then doesn't log the close as
      # unexpected (see #close for closing from elsewhere)
      private def disconnect : Nil
        @closed = true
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
