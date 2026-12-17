require "socket"

module LavinMQ
  module Auth
    struct Context
      getter username, password
      # From `ConnectionInfo#loopback?` of the connection the credentials came on
      getter? loopback

      def initialize(
        @username : String,
        @password : Bytes,
        *,
        @loopback : Bool = false,
      )
      end

      # Leaves out the password
      def inspect(io : IO) : Nil
        io << self.class << "(@username="
        @username.inspect(io)
        io << ", @loopback=" << @loopback << ")"
      end
    end
  end
end
