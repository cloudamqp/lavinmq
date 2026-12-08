require "socket"
require "../secret"

module LavinMQ
  module Auth
    struct Context
      getter username, password
      getter? loopback

      def self.new(username : String, password : Bytes, address : ::Socket::Address?)
        loopback = case address
                   when Socket::IPAddress   then address.loopback?
                   when Socket::UNIXAddress then true
                   else                          false
                   end
        new(username, password, loopback: loopback)
      end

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
