require "./session"
require "../vhost"

module LavinMQ
  module MQTT
    class Sessions
      class LimitReached < MQTT::Error; end

      # A queue that is not a session already has the session's name. AMQP and
      # the HTTP API refuse the prefix, but a definitions import does not.
      class NameTaken < MQTT::Error; end

      # With `permission_check_enabled`, the user may not write to the queue
      class NotPermitted < MQTT::Error; end

      def initialize(@vhost : VHost)
      end

      # A session stays in the vhost until its delete finishes, which can wait
      # for the definitions lock, so a reconnecting client waits it out rather
      # than getting the dying session
      def []?(client_id : String) : Session?
        name = "#{SESSION_PREFIX}#{client_id}"
        session = @vhost.session?(name) || return
        return session unless session.deleting?
        session.wait_for_deletion
        @vhost.session?(name).try { |s| s unless s.deleting? }
      end

      # A connection's session. It becomes a queue only once it needs one,
      # see `#register`, so a publish-only client costs no queue.
      # The interval is the single input: it decides durability, auto-delete
      # and, carried in the arguments, survives a restart.
      def build(client_id : String, session_expiry_interval : UInt32) : Session
        arguments = AMQP::Table.new({
          "x-queue-type"     => "mqtt",
          SESSION_EXPIRY_ARG => session_expiry_interval,
        })
        Session.new(@vhost, "#{SESSION_PREFIX}#{client_id}", session_expiry_interval.zero?, arguments, registered: false)
      end

      # A queue that is not a session has the session's name
      def name_taken?(client_id : String) : Bool
        !@vhost.queue?("#{SESSION_PREFIX}#{client_id}").nil?
      end

      # Makes `session` a queue. Raises rather than returning false, so a
      # caller can tell the failures apart. A new durable session fsyncs the
      # definitions file, once: a reconnect finds it registered.
      def register(session : Session) : Nil
        return if session.registered?
        unless @vhost.register_session(session)
          raise NameTaken.new("queue \"#{session.name}\" in vhost \"#{@vhost.name}\" is not an MQTT session")
        end
        session.registered!
      end
    end
  end
end
