require "./session"
require "../vhost"

module LavinMQ
  module MQTT
    class Sessions
      Log = LavinMQ::Log.for "mqtt.sessions"

      def initialize(@vhost : VHost)
      end

      def []?(client_id : String) : Session?
        find("#{SESSION_PREFIX}#{client_id}")
      end

      def [](client_id : String) : Session
        @vhost.session("#{SESSION_PREFIX}#{client_id}")
      end

      # Runs per PUBACK, so it uses the name the client built once
      def []?(client : Client) : Session?
        find(client.session_name)
      end

      # Returns nil if the session can't be created: the client may not
      # subscribe, the vhost's max-queues limit is reached, or an AMQP queue has
      # the session's name. An existing session is always returned, reusing one
      # consumes no new resource.
      def declare(client : Client) : Session?
        if session = self[client]?
          return session
        end
        return if @vhost.closed?
        unless client.can_subscribe?
          Log.debug { "No session for client_id=#{client.client_id}, user '#{client.user.name}' may not subscribe" }
          return
        end
        name = client.session_name
        if @vhost.queue_exists?(name)
          Log.warn { "No session for client_id=#{client.client_id}, a queue named '#{name}' exists in vhost '#{@vhost.name}'" }
          return
        end
        if @vhost.queue_limit_reached?
          Log.warn { "No session for client_id=#{client.client_id}, queue limit in vhost '#{@vhost.name}' (#{@vhost.max_queues}) is reached" }
          return
        end
        @vhost.declare_queue(name, !client.clean_session?, client.clean_session?, AMQP::Table.new({"x-queue-type": "mqtt"}))
        self[client]?
      end

      # A session stays in the vhost until its delete finishes, which can wait
      # for the definitions lock, so a reconnecting client waits it out rather
      # than getting the dying session
      private def find(name : String) : Session?
        session = @vhost.session?(name) || return
        return session unless session.deleting?
        session.wait_for_deletion
        @vhost.session?(name).try { |s| s unless s.deleting? }
      end
    end
  end
end
