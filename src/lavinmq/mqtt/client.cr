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

      # A union of the packet structs occupies the size of the largest
      # protocol packet in Crystal. Queue only the type and id until sync.
      private enum Ack : UInt8
        PubAck
        PubRec
        PubRel
        PubComp
      end

      private record PendingAck, type : Ack, id : UInt16

      # A durable publisher first confirms routed data. Only then can
      # its journal safely suppress a retry, even after a power failure.
      private class ReceiptBatch < Persister::Confirmation
        getter ids = Array(UInt16).new

        def initialize(@session : Session)
        end

        def commit(client : Client) : Bool
          return true if @ids.empty?
          return true unless @session.record_receipts(client, @ids)
          sync(@session.vhost.persister)
        ensure
          @ids.clear
        end
      end

      @receipts : ReceiptBatch?

      getter log, name, user, client_id, socket, connection_info
      getter? clean_session
      @connected_at = RoughTime.unix_ms
      @closed = Atomic(Bool).new(false)
      @connecting = WaitGroup.new(1)
      @removed = WaitGroup.new(1)
      @channels = Hash(UInt16, Client::Channel).new
      # Only the connection's read fiber attaches and detaches the session.
      getter session : MQTT::Session?
      @publisher_session : Session?
      # Clean publishers need no session queue. Only the read loop uses this set.
      @clean_received : Set(UInt16)?
      @publish_context = PublishContext.new
      @protocol : String
      @ack_seq = 0u64
      @pending_acks = Sync::Exclusive(Deque(PendingAck)).new(Deque(PendingAck).new, :unchecked)
      # Created on the first publish that needs a confirmation
      @ack_mailbox : ::Channel(UInt64)?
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
        @name = "#{@connection_info.remote_address} -> #{@connection_info.local_address}"
        metadata = ::Log::Metadata.new(nil, {vhost: @broker.vhost.name, address: @connection_info.remote_address.to_s, client_id: client_id})
        @log = Logger.new(Log, metadata)
      end

      # A simultaneous third CONNECT waits for the second to finish its
      # own takeover, without holding the broker's client registry lock.
      def wait_for_connect : Nil
        @connecting.wait
      end

      def finish_connect : Nil
        @connecting.done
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
        @pending_acks.lock do
          @closed.set(true)
          @ack_mailbox.try &.close
          @receipts.try &.close
        end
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
        when Protocol::Publish then receive_publish(packet)
        when Protocol::PubAck, Protocol::PubRec, Protocol::PubComp
          receive_ack(packet)
        when Protocol::PubRel      then receive_pubrel(packet)
        when Protocol::Subscribe   then receive_subscribe(packet)
        when Protocol::Unsubscribe then receive_unsubscribe(packet)
        when Protocol::PingReq     then receive_pingreq(packet)
        when Protocol::Disconnect  then return packet
        else                            raise "received unexpected packet: #{packet}"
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
        when Protocol::PubAck, Protocol::PubComp
          vhost.event_tick(EventType::ClientPublishConfirm)
        end
      end

      def flush
        @lock.synchronize { @io.flush }
      end

      private def websocket?
        @io.io.is_a?(LavinMQ::WebSocketIO)
      end

      def receive_pingreq(packet : Protocol::PingReq)
        send Protocol::PingResp.new
      end

      private def receive_publish(packet : Protocol::Publish)
        if Config.instance.mqtt_permission_check_enabled? && !user.can_write?(@broker.vhost.name, EXCHANGE)
          Log.debug { "Access refused: user '#{user.name}' does not have permissions" }
          return disconnect
        end

        if packet.qos == 2 && (id = packet.packet_id)
          receive_qos2(packet, id)
        elsif route_publish(packet) && (id = packet.packet_id)
          enqueue_ack(Ack::PubAck, id)
        end
      end

      # MQTT 4.3.3, method B: route immediately and remember only the id.
      private def receive_qos2(packet : Protocol::Publish, id : UInt16)
        if @clean_session
          received = @clean_received ||= Set(UInt16).new
          unless received.includes?(id)
            PacketIds.check_limit(received.size)
            return unless route_publish(packet)
            received.add(id)
          end
        else
          # Even a publisher without subscriptions can resume the exchange.
          session = @publisher_session ||= publisher_session
          return disconnect unless session
          return unless session.receive_publish(id) { route_publish(packet) }
        end
        enqueue_ack(Ack::PubRec, id, session)
      end

      private def publisher_session : Session?
        if Config.instance.mqtt_permission_check_enabled?
          return unless user.can_write?(vhost.name, "#{SESSION_PREFIX}#{client_id}")
        end
        @session || @broker.sessions.declare(self)
      end

      private def route_publish(packet : Protocol::Publish) : Bool
        # A topic denial still completes the handshake.
        unless @broker.permission_service.can_write?(@permission_context, packet.topic)
          Log.debug { "Publish refused: no topic permission rule allows user '#{@user.name}' (client '#{@client_id}') to write topic '#{packet.topic}'" }
          return true
        end
        unless @broker.publish(packet, @publish_context)
          @log.warn { "Publish refused, server low on disk space" }
          disconnect
          return false
        end
        vhost.event_tick(EventType::ClientPublish)
        true
      end

      private def receive_pubrel(packet : Protocol::PubRel)
        # A lost PUBCOMP can cause a repeat PUBREL, even after reconnect.
        id = packet.packet_id
        if @clean_session
          @clean_received.try &.delete(id)
        else
          @session.try &.release_publish(id)
        end
        enqueue_ack(Ack::PubComp, id)
      end

      def attach(session : Session) : Session
        @session = session
        session.client = self
        session
      end

      # The persister's cumulative confirm releases every response up to seq
      # in order, without holding up the read loop on disk or replication.
      private def enqueue_ack(type : Ack, id : UInt16, publisher : Session? = nil) : Nil
        # PUBREL may also be queued during reconnect, purge or recovery.
        # Keep the sequence and the order seen by the persister identical.
        @pending_acks.lock do |acks|
          return if @closed.get
          unless @ack_mailbox
            mailbox = @ack_mailbox = ::Channel(UInt64).new(1)
            spawn ack_writer(mailbox), name: "MQTT client #{@client_id} ack writer"
          end
          @receipts ||= ReceiptBatch.new(publisher) if publisher
          acks.push(PendingAck.new(type, id))
          @ack_seq &+= 1
          vhost.enqueue_ack(self, @ack_seq)
        end
      end

      def queue_pubrel(id : UInt16) : Nil
        enqueue_ack(Ack::PubRel, id)
      end

      # Non-blocking; if the 1-slot mailbox is full, the stale seq is dropped
      # (confirms are cumulative).
      def enqueue_confirm_ack(msgid : UInt64) : Nil
        mailbox = @ack_mailbox || return
        loop do
          return if mailbox.try_send(msgid)
          mailbox.try_receive?
        end
      rescue ::Channel::ClosedError
      end

      # Inspect only the confirmed prefix. PUBREL can be enqueued while
      # holding the session lock, so release the ack lock before journaling.
      private def confirm_receipts(count : UInt64) : Bool
        batch = @pending_acks.lock do |acks|
          receipts = @receipts || return true
          count.times do |index|
            ack = acks[index]
            receipts.ids << ack.id if ack.type.pub_rec?
          end
          receipts
        end
        batch.commit(self)
      end

      private def ack_writer(mailbox : ::Channel(UInt64))
        # The sequence number counts all queued replies.
        # One flush per durable batch. WebSocket frames are always flushed.
        sent = 0u64
        while seq = mailbox.receive?
          return close_socket unless @clean_session || confirm_receipts(seq &- sent)
          until sent == seq
            ack = @pending_acks.lock &.shift
            sent &+= 1
            flush = sent == seq
            case ack.type
            in .pub_ack?  then send(Protocol::PubAck.new(ack.id), flush)
            in .pub_rec?  then send(Protocol::PubRec.new(ack.id), flush)
            in .pub_rel?  then send(Protocol::PubRel.new(ack.id), flush)
            in .pub_comp? then send(Protocol::PubComp.new(ack.id), flush)
            end
          end
        end
      rescue ex : ::IO::TimeoutError
        @log.info { "Timeout while sending publish acknowledgement (#{ex.inspect})" }
        close_socket
      rescue ::IO::Error | OpenSSL::SSL::Error
        close_socket
      rescue ex
        # The reader must not keep accepting publishes without a writer.
        @log.error(exception: ex) { "Failed to write MQTT acknowledgment" }
        close_socket
      end

      private def receive_ack(packet : Protocol::PubAck | Protocol::PubRec | Protocol::PubComp)
        session = @session || return disconnect
        if packet.is_a?(Protocol::PubRec)
          session.pubrec(packet.packet_id)
        else
          session.ack(packet)
          vhost.event_tick(EventType::ClientAck)
        end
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
        if session = @session
          packet.topics.each { |tf| session.unsubscribe(tf) }
        end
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

      # Called outside the read loop. A replacement must wait until the
      # previous connection has stopped reading *and* detached its session.
      def close(reason = "")
        unless @closed.swap(true)
          @log.info { "Closing connection: #{reason}" }
          close_socket
        end
        @removed.wait
      end

      def removed : Nil
        @removed.done
      end

      def state
        @closed.get ? "closed" : (@broker.vhost.flow? ? "running" : "flow")
      end

      # Can run under the definitions lock. Never wait for the reader here.
      def force_close
        disconnect
      end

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
