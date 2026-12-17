require "./session"
require "../vhost"

module LavinMQ
  module MQTT
    class Sessions
      def initialize(@vhost : VHost)
      end

      # A client ID has a single reader. Queue declarations and API deletes
      # also use the definitions lock, including imports of plain AMQP queues.
      def resume(client : Client) : Tuple(Session?, Bool)
        name = "#{SESSION_PREFIX}#{client.client_id}"
        @vhost.synchronize_definitions do
          if @vhost.queue?(name)
            raise Protocol::Error::IdentifierRejected.new("Queue name #{name} is in use")
          end
          if session = @vhost.session?(name)
            if client.clean_session? || session.clean_session?
              session.delete
            elsif session.closed?
              raise Protocol::Error::ServerUnavailable.new("Cannot resume closed session #{name}")
            else
              return {session, true}
            end
          end
          {nil, @vhost.connect_empty_session(name, client.clean_session?)}
        end
      end

      def [](client_id : String) : Session
        @vhost.synchronize_definitions { @vhost.session("#{SESSION_PREFIX}#{client_id}") }
      end

      def declare(client : Client) : Session?
        name = "#{SESSION_PREFIX}#{client.client_id}"
        session = @vhost.synchronize_definitions do
          return if @vhost.queue?(name) || @vhost.session?(name) || @vhost.queue_limit_reached?
          @vhost.declare_queue(name, !client.clean_session?, client.clean_session?, Session::ARGUMENTS)
          @vhost.session(name)
        end
        client.attach(session)
      rescue ex : File::AlreadyExistsError
        Log.warn(exception: ex) { "Cannot create MQTT session directory for #{name}" }
        nil
      end
    end
  end
end
