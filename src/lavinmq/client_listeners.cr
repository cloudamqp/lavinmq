require "socket"
require "openssl"
require "./config"
require "./client_forwarder"
require "./follower"
require "./amqp/server"
require "./mqtt/server"
require "./http/http_server"
require "./bool_channel"
require "./clustering/replication/client"

module LavinMQ
  # The client ports (AMQP, MQTT and HTTP, with TLS and on unix sockets),
  # bound once for the process. While this node serves, what they accept is
  # handed to the broker (#serve). While it follows, it's forwarded to the
  # leader (#follow), so a client can connect to any node, and the ports stay
  # open through leadership changes. Otherwise it waits.
  class ClientListeners < Follower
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

    @listeners = Array(Listener).new
    # Where connections go while this node serves, swapped as one so that a
    # connection never sees servers of different brokers
    @brokers : {AMQP::Server, MQTT::Server, HTTP::Server}? = nil
    @lock = Mutex.new
    @closed = false
    @listening = Atomic(Bool).new(false)
    # Open while what's accepted has somewhere to go, see #update_accepting.
    # The accept loops wait for it, so that meanwhile connections wait in the
    # listen backlog instead of being closed. Also open once closed, for them
    # to see that.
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

    # Starts accepting, while this node serves or forwards to the leader.
    # #serve also starts it.
    def listen : Nil
      return if @listening.swap(true)
      update_accepting
      @listeners.each do |l|
        spawn(name: "#{l.kind} listener #{l.address}") { accept_loop(l) }
      end
    end

    # Hands what's accepted to these servers from now on. Connections
    # forwarded to the old leader are closed, so their clients reconnect to
    # this node.
    def serve(amqp : AMQP::Server, mqtt : MQTT::Server, http : HTTP::Server) : Nil
      # The forwarder refuses connections only once the servers take them
      @lock.synchronize { @brokers = {amqp, mqtt, http} }
      @forwarder.serving = true
      update_accepting
      listen
      @listeners.each do |l|
        case l.kind
        in .amqp? then amqp.adopt(l.server)
        in .mqtt? then mqtt.adopt(l.server)
        in .http?
        end
      end
    end

    def follow(leader : Clustering::Replication::Client::Leader) : Nil
      @forwarder.leader = leader
      update_accepting
    end

    def stop_following : Nil
      @forwarder.leader = nil
      update_accepting
    end

    # Hands what's accepted to the leader from now on, while following
    def stop_serving : Nil
      @forwarder.serving = false
      @lock.synchronize { @brokers = nil }
      update_accepting
    end

    def close : Nil
      @lock.synchronize do
        @closed = true
        @brokers = nil
      end
      @forwarder.close
      update_accepting
      @listeners.each { |l| l.server.close rescue nil }
    end

    # Opens @accepting while what's accepted has somewhere to go, and shuts
    # it otherwise. Each call reads the state under the lock, so the last
    # one leaves it right whatever order they ran in.
    private def update_accepting : Nil
      @lock.synchronize do
        @accepting.set(@closed || !@brokers.nil? || @forwarder.forwarding?)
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
        closed, brokers = @lock.synchronize { {@closed, @brokers} }
        return client.close if closed
        if brokers # Leader or standalone: this node's brokers serve it
          amqp, mqtt, http = brokers
          case l.kind
          in .amqp? then amqp.accept(client, l.tls)
          in .mqtt? then mqtt.accept(client, l.tls)
          in .http? then http.accept(client, l.tls)
          end
          return
        end
        # Follower: to the leader. Unless this node began serving or closed
        # meanwhile, then it goes where things go now.
        return if @forwarder.forward(l, client)
        # Follower with no known leader, e.g. during an election: it waits
        # like the ones in the backlog
        update_accepting
        @accepting.when_true.receive
      end
    end
  end
end
