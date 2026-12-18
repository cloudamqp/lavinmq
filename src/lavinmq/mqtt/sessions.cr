require "./session"
require "../vhost"

module LavinMQ
  module MQTT
    class Sessions
      def initialize(@vhost : VHost)
      end

      # Lookup follows the live definitions. CONNECT also waits for pending disposal.
      def []?(client_id : String) : Session?
        name = "#{SESSION_PREFIX}#{client_id}"
        @vhost.synchronize_definitions { @vhost.session?(name) }
      end

      def [](client_id : String) : Session
        name = "#{SESSION_PREFIX}#{client_id}"
        @vhost.synchronize_definitions { @vhost.session(name) }
      end

      # Returns nil if creating the session would exceed the vhost's max-queues
      # limit. An existing session is always returned, reusing one consumes no
      # new resource.
      def declare(client : Client) : Session?
        if session = client.session
          return session unless session.closed?
          return
        end
        name = "#{SESSION_PREFIX}#{client.client_id}"
        @vhost.synchronize_definitions do
          return if client.session || @vhost.session?(name) || @vhost.queue?(name) || @vhost.queue_limit_reached?
          begin
            @vhost.declare_queue(name, !client.clean_session?, client.clean_session?, Session::ARGUMENTS)
          rescue ex : File::Error
            Session::Log.warn(exception: ex) { "Cannot create session #{name}" }
            return
          end
          session = @vhost.session(name)
          session.client = client
          session
        end
      end
    end
  end
end
