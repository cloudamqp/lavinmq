require "json"
require "./topic_filter"

module LavinMQ
  module MQTT
    class PermissionGroup
      include JSON::Serializable

      # Rule identifiers make individual rules addressable in the HTTP API.
      IDENTIFIER_PATTERN = /\A[A-Za-z0-9-]+\z/
      # Group names travel in URL paths; the charset keeps them unambiguous there.
      NAME_PATTERN = /\A[A-Za-z0-9_-]{1,255}\z/
      DEFAULT_NAME = "default"

      struct Rule
        include JSON::Serializable
        getter identifier : String
        getter pattern : String
        getter? read : Bool = false
        getter? write : Bool = false
        # Narrows a write rule to publishes with this retain flag. Absent, the
        # rule matches both, so rules from before the condition existed are
        # unchanged
        getter retain : Bool?

        def initialize(@identifier : String, @pattern : String, @read : Bool = false, @write : Bool = false,
                       @retain : Bool? = nil)
        end
      end

      getter name : String
      getter vhost : String
      getter members = Array(String).new
      getter rules = Array(Rule).new

      def initialize(@name : String,
                     @vhost : String,
                     @members = Array(String).new,
                     @rules = Array(Rule).new)
      end

      # The group every vhost gets until somebody configures it: every user may
      # read and write every topic.
      def self.default(vhost : String) : self
        rule = Rule.new("allow-all", "#", read: true, write: true)
        new(DEFAULT_NAME, vhost, ["*"], [rule])
      end

      def validate! : self
        unless @name.matches?(NAME_PATTERN)
          raise ArgumentError.new("Invalid group name #{@name.inspect}, only alphanumerics, hyphens and underscores are allowed, max 255 characters")
        end
        identifiers = Set(String).new
        @rules.each do |rule|
          unless rule.identifier.matches?(IDENTIFIER_PATTERN)
            raise ArgumentError.new("Invalid rule identifier #{rule.identifier.inspect} in permission group #{@name.inspect}, only alphanumerics and hyphens are allowed")
          end
          unless identifiers.add?(rule.identifier)
            raise ArgumentError.new("Duplicate rule identifier #{rule.identifier.inspect} in permission group #{@name.inspect}")
          end
          unless TopicFilter.valid_filter?(rule.pattern)
            raise ArgumentError.new("Invalid MQTT topic filter #{rule.pattern.inspect} in permission group #{@name.inspect}")
          end
        end
        self
      end
    end
  end
end
