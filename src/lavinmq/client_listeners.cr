require "socket"
require "openssl"
require "./config"
require "./client_forwarder"
require "./client_route"
require "./amqp/server"
require "./mqtt/server"
require "./http/http_server"
require "./bool_channel"
require "./clustering/replication/client"

module LavinMQ
  # The client ports (AMQP, MQTT and HTTP, with TLS and on unix sockets),
  # bound once for the process. What they accept goes one route at a time:
  # to this node's brokers while it serves (#serve), to the leader while it
  # follows (#forward), so a client can connect to any node, and otherwise
  # it waits in the listen backlog (#hold). Only the runner's role loop
  # changes the route, directly or through the service it starts and stops.
  class ClientListeners < ClientRoute
    Log = LavinMQ::Log.for "listeners"

    enum Kind
      AMQP
      MQTT
      HTTP
    end

    # It's forwarded to the leader's port for *target_protocol* ("amqp",
    # "amqps" etc, see Clustering::Replication::Client::Leader), or to *target_port*, this
    # node's own port for it, if the leader doesn't advertise it. Nil when
    # there is no such port (a unix socket without the plain TCP port). With
    # *tls_passthrough* TLS is forwarded unterminated, to the leader's TLS
    # port, as there's no plain one to forward the plaintext to.
    record Listener, kind : Kind, server : Socket::Server, address : String,
      tls : OpenSSL::SSL::Context::Server?, target_port : Int32?, tls_passthrough : Bool = false do
      def target_protocol : String
        tls_passthrough ? "#{kind.to_s.downcase}s" : kind.to_s.downcase
      end
    end

    alias Brokers = {AMQP::Server, MQTT::Server, HTTP::Server}

    @listeners = Array(Listener).new
    # Where connections go: this node's brokers, the leader, or nowhere yet
    @route : (Brokers | Clustering::Replication::Client::Leader)? = nil
    @lock = Mutex.new
    @closed = false
    # Open while what's accepted has somewhere to go. The accept loops wait
    # for it, so that meanwhile connections wait in the listen backlog
    # instead of being closed. Also open once closed, for them to see that.
    @accepting = BoolChannel.new(false)

    @forwarder : ClientForwarder

    def initialize(@config : Config)
      @forwarder = ClientForwarder.new(@config)
    end

    # Raises Socket::BindError if a port is in use
    def bind(amqp_tls : OpenSSL::SSL::Context::Server?, mqtt_tls : OpenSSL::SSL::Context::Server?,
             http_tls : OpenSSL::SSL::Context::Server?) : Nil
      c = @config
      bind(Kind::AMQP, c.amqp_bind, c.amqp_port, c.amqps_port, amqp_tls, c.unix_path)
      bind(Kind::MQTT, c.mqtt_bind, c.mqtt_port, c.mqtts_port, mqtt_tls, c.mqtt_unix_path)
      bind(Kind::HTTP, c.http_bind, c.http_port, c.https_port, http_tls, c.http_unix_path)
      @listeners.each do |l|
        spawn(name: "#{l.kind} listener #{l.address}") { accept_loop(l) }
      end
    end

    private def bind(kind, address, port, tls_port, tls, unix_path) : Nil
      if port > 0
        add kind, tcp_server(address, port), nil, port
      end
      if tls_port > 0 && tls
        # Terminated here and forwarded to the leader's plain port, as the
        # leader may not have a certificate for this node's name
        if port > 0
          add kind, tcp_server(address, tls_port), tls, port
        else
          add kind, tcp_server(address, tls_port), tls, tls_port, tls_passthrough: true
        end
      end
      unless unix_path.empty?
        File.delete?(unix_path)
        server = UNIXServer.new(unix_path)
        File.chmod(unix_path, 0o666)
        # To the leader's plain TCP port, unix sockets are local only
        add kind, server, nil, port > 0 ? port : nil
      end
    end

    # Accepted sockets inherit TCP_NODELAY from it, see HTTP.tcp_listener
    private def tcp_server(address, port) : TCPServer
      server = TCPServer.new(address, port)
      server.tcp_nodelay = @config.tcp_nodelay?
      server
    end

    private def add(kind, server, tls, target_port, tls_passthrough = false) : Nil
      address = server.local_address.to_s
      Log.info { "Bound #{kind} to #{address}#{" (TLS)" if tls}" }
      @listeners << Listener.new(kind, server, address, tls, target_port, tls_passthrough)
    end

    # Hands what's accepted to these servers from now on. Connections
    # forwarded to the old leader are closed, so their clients reconnect to
    # this node.
    def serve(amqp : AMQP::Server, mqtt : MQTT::Server, http : HTTP::Server) : Nil
      forwarded = route({amqp, mqtt, http}) { @forwarder.take_forwarded } || return
      forwarded.each { |io| io.close rescue nil }
      @listeners.each do |l|
        case l.kind
        in .amqp? then amqp.adopt(l.server)
        in .mqtt? then mqtt.adopt(l.server)
        in .http?
        end
      end
    end

    def forward(leader : Clustering::Replication::Client::Leader) : Nil
      route(leader) { }
    end

    # Connections already forwarded stay connected
    def hold : Nil
      route(nil) { }
    end

    def close : Nil
      @lock.synchronize do
        @closed = true
        @route = nil
        @accepting.set(true)
      end
      @forwarder.close
      @listeners.each { |l| l.server.close rescue nil }
    end

    # Sets the route, and yields under the same lock, so that no dispatch
    # sees the old route once the block has run
    private def route(to, &)
      @lock.synchronize do
        return if @closed
        @route = to
        @accepting.set(!to.nil?)
        yield
      end
    end

    private def accept_loop(l : Listener) : Nil
      AcceptLoop.each(l.server, "#{l.kind} listener", @accepting) do |client|
        dispatch(l, client.as(Socket))
      end
    rescue ex : IO::Error
      Log.error(exception: ex) { "#{l.kind} listener failed" } unless @lock.synchronize { @closed }
    end

    private def dispatch(l : Listener, client : Socket) : Nil
      loop do
        brokers = @lock.synchronize do
          return client.close if @closed
          case route = @route
          in Brokers then route
          in Clustering::Replication::Client::Leader
            # Tracked under the lock, so #serve closes it if it comes next
            return @forwarder.forward(l, client, route)
          in Nil then nil
          end
        end
        unless brokers
          # Held since it was accepted: it waits like the ones in the backlog
          @accepting.when_true.receive
          next
        end
        amqp, mqtt, http = brokers
        case l.kind
        in .amqp? then amqp.accept(client, l.tls)
        in .mqtt? then mqtt.accept(client, l.tls)
        in .http? then http.accept(client, l.tls)
        end
        return
      end
    end
  end
end
