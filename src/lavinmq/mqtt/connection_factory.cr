require "log"
require "socket"
require "./protocol"
require "./client"
require "./broker"
require "../vhost_store"
require "../auth/base_user"
require "../client/connection_factory"
require "../auth/authenticator"

module LavinMQ
  module MQTT
    class ConnectionFactory < LavinMQ::ConnectionFactory
      Log = LavinMQ::Log.for "mqtt.connection_factory"

      def initialize(@authenticator : Auth::Authenticator,
                     @vhosts : VHostStore, @config : Config)
      end

      def start(socket : ::IO, connection_info : ConnectionInfo)
        metadata = ::Log::Metadata.build({address: connection_info.remote_address.to_s})
        logger = Logger.new(Log, metadata)
        begin
          io = Protocol::IO.new(socket, @config.mqtt_max_packet_size)
          packet = read_connect(io)
          logger.trace { "recv #{packet.inspect}" }
          if (will = packet.will) && will.topic.bytesize > MAX_TOPIC_BYTESIZE
            # No CONNACK return code fits in MQTT 3.1.1, so refuse without one
            raise TopicTooLong.new("will topic is #{will.topic.bytesize} bytes, max #{MAX_TOPIC_BYTESIZE}")
          end
          user, broker = authenticate(packet, connection_info)
          packet = assign_client_id(packet, user.name) if packet.client_id.empty?
          validate_client_id!(packet.client_id, user.name)
          if broker.connection_limit_reached?(packet.client_id)
            raise Protocol::Error::ServerUnavailable.new(
              "too many connections to vhost \"#{broker.vhost.name}\"")
          end
          broker.run_client(io, connection_info, user, packet) do |session_present|
            @vhosts.mqtt_client_connected!
            connack io, session_present, Protocol::Connack::ReasonCode::Success
          end
        rescue ex : Protocol::Error::Connect
          logger.warn { "Connect error #{ex.inspect}" }
          if io
            # An MQTT 5 client is refused with a 3.1.1 CONNACK [MQTT-3.1.2-2]
            io = Protocol::IO.v3(socket) if io.version.v5?
            connack io, false, ex.reason_code
          end
          socket.close
        rescue ::IO::EOFError
          socket.close
        rescue ex
          logger.warn { "Received invalid Connect packet: #{ex.inspect}" }
          socket.close
        end
      end

      # MQTT 5 is refused for its protocol level, even if the rest can't be decoded.
      private def read_connect(io : Protocol::IO) : Protocol::Connect
        packet = io.read_connect
        raise Protocol::Error::UnacceptableProtocolVersion.new("MQTT 5.0 is not supported") if packet.version.v5?
        packet
      rescue ex : Protocol::Error::PacketDecode
        raise ex unless io.version.v5?
        raise Protocol::Error::UnacceptableProtocolVersion.new("MQTT 5.0 is not supported")
      end

      private def connack(io : Protocol::IO, session_present : Bool, reason_code : Protocol::Connack::ReasonCode)
        Protocol::Connack.new(session_present, reason_code).to_io(io)
        io.flush
      end

      def authenticate(packet, connection_info : ConnectionInfo)
        username = packet.username
        password = packet.password
        raise Protocol::Error::NotAuthorized.new("missing credentials") unless username && password

        vhost = @config.default_mqtt_vhost
        if split_pos = username.index(':')
          vhost = username[0, split_pos]
          username = username[split_pos + 1..]
        end

        context = Auth::Context.new(username, password, loopback: connection_info.loopback?)

        user = @authenticator.authenticate(context)
        raise Protocol::Error::NotAuthorized.new("authentication failure for user \"#{username}\"") unless user
        raise Protocol::Error::NotAuthorized.new("user \"#{username}\" lacks permission for vhost \"#{vhost}\"") unless user.find_permission(vhost)
        v = @vhosts[vhost]?
        raise Protocol::Error::NotAuthorized.new("no broker for vhost \"#{vhost}\"") if v.nil? || v.closed?

        {user, v.mqtt_broker}
      end

      def assign_client_id(packet, username : String)
        client_id = case @config.mqtt_client_id_validation
                    in .none?     then Random::Secure.base64(32)
                    in .username? then username
                    end
        packet.copy_with(client_id: client_id)
      end

      private def validate_client_id!(client_id : String, username : String) : Nil
        if client_id.bytesize > MAX_CLIENT_ID_BYTESIZE
          raise Protocol::Error::IdentifierRejected.new(
            "client_id rejected: it is #{client_id.bytesize} bytes, max #{MAX_CLIENT_ID_BYTESIZE}")
        end
        case @config.mqtt_client_id_validation
        in .none?
          return
        in .username?
          return if client_id == username
          raise Protocol::Error::IdentifierRejected.new(
            %(client_id "#{client_id}" rejected: it must be the same as the username "#{username}"))
        end
      end
    end
  end
end
