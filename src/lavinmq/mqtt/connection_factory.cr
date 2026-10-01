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
          # CONNECT carries the protocol version on the wire, so bootstrap with a
          # v3 IO and reframe to the negotiated version (v3.1 / v3.1.1 / v5) for
          # every subsequent packet. Keeping the v3 boot IO in scope lets the
          # rescue below still answer a parse-time Connect error with a CONNACK.
          io = Protocol::IO::V3.new(socket, @config.mqtt_max_packet_size)
          if packet = io.read_packet.as?(Protocol::Connect)
            io = io.reframe(packet.version)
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
              connack io, session_present, Protocol::Connack::ReturnCode::Accepted
            end
          end
        rescue ex : Protocol::Error::Connect
          logger.warn { "Connect error #{ex.inspect}" }
          if io
            connack io, false, Protocol::Connack::ReturnCode.new(ex.return_code)
          end
          socket.close
        rescue ::IO::EOFError
          socket.close
        rescue ex
          logger.warn { "Received invalid Connect packet: #{ex.inspect}" }
          socket.close
        end
      end

      private def connack(io : Protocol::IO, session_present : Bool, return_code : Protocol::Connack::ReturnCode)
        Protocol::Connack.new(session_present, return_code).to_io(io)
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
        Protocol::Connect.new(client_id,
          packet.clean_session?,
          packet.keepalive,
          packet.username,
          packet.password,
          packet.will,
          packet.version)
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
