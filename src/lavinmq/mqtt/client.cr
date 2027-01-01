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

    # Why the server closed a connection, with the reason codes from MQTT 5.
    # MQTT 3.1 and 3.1.1 have no way to tell the client.
    enum CloseReason : UInt8
      UnspecifiedError       = 0x80
      MalformedPacket        = 0x81
      ProtocolError          = 0x82
      NotAuthorized          = 0x87
      ServerShuttingDown     = 0x8B
      KeepAliveTimeout       = 0x8D
      SessionTakenOver       = 0x8E
      ReceiveMaximumExceeded = 0x93
      QuotaExceeded          = 0x97
      AdministrativeAction   = 0x98
    end

    class Client < LavinMQ::Client
      include Stats
      include Persister::ConfirmTarget

      record PendingAck, seq : UInt64, type : PacketType, packet_id : UInt16, generation : UInt32 = 0u32 do
        enum PacketType : UInt8
          PubAck
          PubRec
          PubRel
          PubComp
        end

        def needs_receipt? : Bool
          !generation.zero?
        end
      end

      # A receipt sync must never confirm a later PUBLISH on the same connection.
      private class ReceiptBatch
        include Persister::ConfirmTarget

        getter receipts = Array(PendingAck).new
        @done = ::Channel(Bool).new(1)

        def sync(vhost : VHost) : Bool
          return false unless vhost.enqueue_ack(self, 0u64)
          @done.receive? || false
        end

        def enqueue_confirm_ack(msgid : UInt64) : Nil
          @done.try_send(true)
        end

        def confirm_discarded : Nil
          @done.close
        end
      end

      getter log, name, user, client_id, socket, connection_info, session
      @connected_at = RoughTime.unix_ms
      # Guards @started and @close_reason, so a takeover either waits for the read fiber or stops it from starting.
      @state_lock = Mutex.new
      @started = false
      @close_reason : CloseReason?
      @channels = Hash(UInt16, Client::Channel).new
      @publish_context = PublishContext.new
      @protocol : String
      @ack_seq = 0u64
      @pending_acks = Sync::Exclusive(Deque(PendingAck)).new(Deque(PendingAck).new, :unchecked)
      @ack_mailbox : ::Channel(UInt64)?
      @read_loop_done = Atomic(Bool).new(false)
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
                     protocol_version : ProtocolVersion,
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
        # A takeover must wait for this fiber even if the session attach blocks.
        @state_lock.synchronize do
          return if @close_reason
          @started = true
        end
        case user = @user
        when Auth::OAuthUser
          user.on_expiration do
            close("token expired", :not_authorized)
          end
        end
        read_loop
      ensure
        case user = @user
        when Auth::OAuthUser
          user.cleanup
        end
        # The session can queue PUBREL before the attach fails.
        stop_ack_writer
        close_socket
        @log.info { "Connection disconnected for user=#{@user.name} duration=#{duration}" }
        @waitgroup.done
      end

      def client_name
        "mqtt-client-#{@client_id}"
      end

      private def read_loop
        # A failed session attach must still trigger the Will.
        @session.client = self
        @log.info { "Connection established for user=#{@user.name}" }
        received_bytes = 0_u32
        set_keepalive_timeout
        loop do
          @log.trace { "waiting for packet" }
          packet = read_and_handle_packet
          if (received_bytes &+= packet.bytesize) > Config.instance.yield_each_received_bytes
            received_bytes = 0_u32
            Fiber.yield
          end
          if packet.is_a?(Protocol::Disconnect)
            @log.debug { "Received disconnect" }
            break
          end
        end
      rescue ex : Sessions::LimitReached | Sessions::NameTaken | Sessions::NotPermitted
        @log.warn { "Closing connection, its session cannot become a queue: #{ex.message}" }
        publish_will
        disconnect(session_refused_reason(ex))
      rescue ex : Session::ProtocolViolation | Session::AwaitingPubrelLimitReached
        @log.warn { "Closing connection: #{ex.message}" }
        publish_will
        disconnect(ex.is_a?(Session::ProtocolViolation) ? CloseReason::ProtocolError : CloseReason::ReceiveMaximumExceeded)
      rescue ex : Protocol::Error::PacketDecode
        @log.warn(exception: ex) { "Packet decode error" }
        publish_will
        disconnect(:malformed_packet)
      rescue ex : ::IO::TimeoutError
        @log.warn { "Connection timed out (keepalive:#{@keepalive}): #{ex.message}" }
        publish_will
        disconnect(:keep_alive_timeout)
      rescue ex : ::IO::Error
        @log.error { "Client unexpectedly closed connection: #{ex.message}" } unless closed?
        publish_will
      rescue ex : Clustering::Coordinator::StaleLeadership
        # Another node leads now, the client reconnects to it. A will
        # published here couldn't be made durable either.
        @log.info { "Closing connection: #{ex.message}" }
        disconnect(:server_shutting_down)
      rescue ex
        @log.error(exception: ex) { "Read Loop error" }
        publish_will
        disconnect(:unspecified_error)
      end

      private def session_refused_reason(ex : MQTT::Error) : CloseReason
        case ex
        when Sessions::NotPermitted then CloseReason::NotAuthorized
        when Sessions::LimitReached then CloseReason::QuotaExceeded
        else                             CloseReason::UnspecifiedError
        end
      end

      private def set_keepalive_timeout : Nil
        socket = @io.io
        if socket.responds_to?(:"read_timeout=")
          # 50% grace period according to [MQTT-3.1.2-24]
          socket.read_timeout = @keepalive.zero? ? nil : (@keepalive * 1.5).seconds
        end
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
        when Protocol::Disconnect  then return packet
        else                            raise Session::ProtocolViolation.new("received unexpected packet: #{packet.class.name}")
        end
        packet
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
      rescue ex : ::IO::TimeoutError
        disconnect(:unspecified_error) # or the read loop takes it for a keepalive timeout
        raise ex
      end

      def flush
        @lock.synchronize { @io.flush }
      rescue ex : ::IO::TimeoutError
        disconnect(:unspecified_error)
        raise ex
      end

      private def websocket?
        @io.io.is_a?(LavinMQ::WebSocketIO)
      end

      def receive_pingreq(packet : Protocol::PingReq)
        send Protocol::PingResp.new
      end

      def receive_publish(packet : Protocol::Publish)
        if Config.instance.mqtt_permission_check_enabled? && !user.can_write?(@broker.vhost.name, EXCHANGE)
          Log.debug { "Access refused: user '#{user.name}' does not have permissions" }
          disconnect(:not_authorized)
          return
        end
        id = packet.packet_id
        if packet.qos == 2 && id
          receive_qos2_publish(packet, id)
        else
          @session.check_inbound_id(id) if id
          return refuse_publish_low_disk unless route(packet)
          queue_ack(PendingAck::PacketType::PubAck, id) if id
        end
      end

      private def route(packet : Protocol::Publish) : Bool
        unless @broker.permission_service.can_write?(@permission_context, packet.topic)
          @log.debug { "Publish refused for user '#{@user.name}' on topic '#{packet.topic}'" }
          # Keep the QoS 2 id so a retry after a permission change cannot deliver it.
          return true
        end
        return false unless @broker.publish(packet, @publish_context)
        vhost.event_tick(EventType::ClientPublish)
        true
      end

      # MQTT 3.1.1 has no negative PUBACK or PUBREC.
      private def refuse_publish_low_disk : Nil
        @log.warn { "Publish refused, server low on disk space" }
        disconnect(:quota_exceeded)
      end

      # Assign and enqueue each sequence under one lock because confirms are cumulative.
      def queue_ack(type : PendingAck::PacketType, packet_id : UInt16, generation = 0u32) : Nil
        @pending_acks.lock do |pending|
          next if @read_loop_done.get(:acquire)
          unless @ack_mailbox
            mailbox = @ack_mailbox = ::Channel(UInt64).new(1)
            spawn ack_writer(mailbox), name: "MQTT client #{@client_id} ack writer"
          end
          seq = @ack_seq &+= 1
          pending.push(PendingAck.new(seq, type, packet_id, generation))
          @ack_mailbox.try &.close unless vhost.enqueue_ack(self, seq)
        end
      end

      def enqueue_confirm_ack(msgid : UInt64) : Nil
        Persister::ConfirmTarget.offer(@ack_mailbox, msgid)
      end

      def confirm_discarded : Nil
        @ack_mailbox.try &.close
      end

      private def confirm_receipts(batch : ReceiptBatch, first : PendingAck, seq : UInt64) : Bool
        batch.receipts.clear
        batch.receipts << first
        @pending_acks.lock do |pending|
          pending.each do |ack|
            break if ack.seq > seq
            batch.receipts << ack if ack.needs_receipt?
          end
        end
        # Release the ack lock first. PUBREL takes the store lock before the ack lock.
        @session.confirm_receipts(batch.receipts)
        # Another connection may have logged the receipt after our first sync.
        return true if batch.sync(vhost)
        # The persister stopped after we wrote the log; flush it before exiting.
        sync_on_shutdown
        false
      end

      private def ack_writer(mailbox : ::Channel(UInt64))
        batch = nil
        writable = true
        while seq = mailbox.receive?
          receipts_ready = false
          pending = next_ack(seq)
          while pending
            if pending.needs_receipt? && !receipts_ready
              batch ||= ReceiptBatch.new
              return close_socket unless confirm_receipts(batch, pending, seq)
              receipts_ready = true
            end
            following = next_ack(seq)
            flush = !following || (following.needs_receipt? && !receipts_ready)
            if writable && !send_ack(pending, flush)
              writable = false
              discard_acks_without_receipt
            end
            pending = following
          end
        end
      rescue ex
        @log.error(exception: ex) { "Ack writer failed" }
        close("ack writer failed", :unspecified_error)
      end

      # A partial write would corrupt the next packet, so any failure closes the connection.
      private def send_ack(pending : PendingAck, flush : Bool) : Bool
        return false if @read_loop_done.get(:acquire)
        send(ack_packet(pending), flush: flush)
        true
      rescue ex : ::IO::TimeoutError
        @log.info { "Timeout while sending #{pending.type} (#{ex.inspect})" }
        close_socket
        false
      rescue ::IO::Error | OpenSSL::SSL::Error
        close_socket
        false
      rescue ex
        @log.warn(exception: ex) { "Failed to send #{pending.type}" }
        close_socket
        false
      end

      # Failing each ack on the closed socket would block all other fibers.
      private def discard_acks_without_receipt : Nil
        @pending_acks.lock do |pending|
          # Deque#select! is quadratic when receipts are kept
          pending.size.times do
            ack = pending.shift
            pending.push(ack) if ack.needs_receipt?
          end
        end
      end

      # Pending receipts must reach the log even after the client disconnects.
      # When the vhost or persister is closing, VHost#record_pending_receipts
      # records them instead, so close the mailbox and let the ack writer exit.
      private def stop_ack_writer : Nil
        @pending_acks.lock do |pending|
          @read_loop_done.set(true, :release)
          if vhost.closed? || @ack_mailbox.try(&.closed?)
            pending.clear
            @ack_mailbox.try &.close
          elsif pending.none?(&.needs_receipt?)
            @ack_mailbox.try &.close
          end
        end
      end

      def read_loop_done? : Bool
        @read_loop_done.get(:acquire)
      end

      private def sync_on_shutdown : Nil
        vhost.sync
      rescue ex : Clustering::Coordinator::StaleLeadership | IO::Error
        @log.warn { "Failed to sync QoS 2 receipts on shutdown: #{ex.message}" }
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
          if pending.empty?
            @ack_mailbox.try &.close if @read_loop_done.get(:acquire)
          elsif pending.first.seq <= seq
            return pending.shift
          end
          nil
        end
      end

      # DUP alone cannot tell us whether the original PUBLISH arrived.
      private def receive_qos2_publish(packet : Protocol::Publish, packet_id : UInt16)
        @broker.register_session(@session) if @session.durable? && !@session.registered?
        fresh, generation = @session.publish_received(packet_id)
        if fresh
          published = begin
            route(packet)
          rescue ex
            # The publisher must be able to retry this id.
            @session.forget_publish_received(packet_id)
            raise ex
          end
          unless published
            @session.forget_publish_received(packet_id)
            refuse_publish_low_disk
            return
          end
        end
        queue_ack(PendingAck::PacketType::PubRec, packet_id, generation)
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
          @log.debug { "PUBREL for unknown packet id '#{id}', answering PUBCOMP anyway" }
        end
        queue_ack(PendingAck::PacketType::PubComp, id)
      end

      def receive_puback(packet : Protocol::PubAck)
        @session.puback(packet)
        vhost.event_tick(EventType::ClientAck)
      end

      def receive_subscribe(packet : Protocol::Subscribe)
        @session.check_inbound_id(packet.packet_id)
        if Config.instance.mqtt_permission_check_enabled?
          unless user.can_read?(@broker.vhost.name, EXCHANGE) && user.can_write?(@broker.vhost.name, "mqtt.#{client_id}")
            Log.debug { "Access refused: user '#{user.name}' does not have permissions" }
            disconnect(:not_authorized)
            return
          end
        end
        # Topic permissions apply at delivery.
        qos = @broker.subscribe(self, packet.topic_filters)
        send(Protocol::SubAck.new(qos, packet.packet_id))
      end

      def receive_unsubscribe(packet : Protocol::Unsubscribe)
        @session.check_inbound_id(packet.packet_id)
        @broker.unsubscribe(self, packet.topics)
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

      # A takeover must wait for the read fiber even if the socket has already closed.
      def close(message = "", reason : CloseReason = default_close_reason)
        disconnect(reason, message)
        # Client#run can't start once there is a close reason
        @waitgroup.wait if @state_lock.synchronize { @started }
      end

      def closed? : Bool
        !close_reason.nil?
      end

      def close_reason : CloseReason?
        @state_lock.synchronize { @close_reason }
      end

      # The vhost and the HTTP API close AMQP and MQTT clients alike, with only a message.
      private def default_close_reason : CloseReason
        vhost.closed? && !vhost.deleting? ? CloseReason::ServerShuttingDown : CloseReason::AdministrativeAction
      end

      def state
        closed? ? "closed" : (@broker.vhost.flow? ? "running" : "flow")
      end

      # Only closes the socket, for when the caller can't wait and has no reason to give.
      def force_close
        close_socket
      end

      # Every close with a reason ends up here. The first reason wins.
      # Doesn't wait for the read fiber, so the read fiber can use it too.
      protected def disconnect(reason : CloseReason, message : String? = nil) : Nil
        first = @state_lock.synchronize do
          next false if @close_reason
          @close_reason = reason
          true
        end
        @log.info { "Closing connection: #{message}" } if first && message
        close_socket
      end

      # Shutdown interrupts a blocked write before we take the lock.
      # The buffer may contain a partially sent packet.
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
