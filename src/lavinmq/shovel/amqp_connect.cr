require "amqp-client"
require "../secret"

module LavinMQ
  module Shovel
    # Connects to *uri*, adding *password* to it only for the length of the
    # connect. This keeps the direct user's password a `Secret` instead of a
    # String in a URI that lives as long as the shovel.
    def self.amqp_connect(uri : URI, password : Secret?) : ::AMQP::Client::Connection
      if password
        uri = uri.dup
        uri.password = password.reveal
      end
      ::AMQP::Client.new(uri).connect
    end
  end
end
