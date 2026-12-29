require "./session"
require "../vhost"

module LavinMQ
  module MQTT
    class Sessions
      class LimitReached < MQTT::Error; end

      # A definitions import can create a regular queue with the MQTT prefix.
      class NameTaken < MQTT::Error; end

      class NotPermitted < MQTT::Error; end

      def initialize(@vhost : VHost)
      end

      # The vhost can still return a session while deletion waits for the definitions lock.
      def []?(client_id : String) : Session?
        name = "#{SESSION_PREFIX}#{client_id}"
        session = @vhost.session?(name) || return
        return session unless session.deleting?
        session.wait_for_deletion
        @vhost.session?(name).try { |s| s unless s.deleting? }
      end

      def build(client_id : String, expiry_interval : UInt32) : Session
        Session.new(@vhost, "#{SESSION_PREFIX}#{client_id}", expiry_interval, registered: false)
      end

      def name_taken?(client_id : String) : Bool
        !@vhost.queue?("#{SESSION_PREFIX}#{client_id}").nil?
      end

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
