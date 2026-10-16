require "./session"
require "../vhost"

module LavinMQ
  module MQTT
    class Sessions
      class LimitReached < MQTT::Error; end

      # A queue that is not a session already has the session's name. AMQP and
      # the HTTP API refuse the prefix, but a definitions import does not.
      class NameTaken < MQTT::Error; end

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

      # Raises rather than returning nil, so a caller can tell the failures
      # apart. An existing session is always returned, reusing one consumes no
      # new resource.
      def declare(client_id : String, clean_session : Bool) : Session
        if session = self[client_id]?
          return session
        end
        raise LimitReached.new if @vhost.queue_limit_reached?
        # A new durable session fsyncs the definitions file. Only its first
        # CONNECT pays: a reconnect returns the existing one above.
        name = "#{SESSION_PREFIX}#{client_id}"
        @vhost.declare_queue(name, !clean_session, clean_session, AMQP::Table.new({"x-queue-type": "mqtt"}))
        self[client_id]? || raise NameTaken.new(name)
      end
    end
  end
end
