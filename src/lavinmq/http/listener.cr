require "../accept_loop"
require "../connection_info"

module LavinMQ
  module HTTP
    # Accepted sockets inherit TCP_NODELAY from the listener
    def self.tcp_listener(address, port, & : TCPServer ->) : TCPServer
      tcp = TCPServer.new(address, port, backlog: AcceptLoop::BACKLOG)
      tcp.tcp_nodelay = Config.instance.tcp_nodelay?
      yield tcp
      tcp
    rescue ex
      tcp.try &.close
      raise ex
    end

    # The ConnectionInfo of the connection that *request* came on. The HTTP
    # listeners read no PROXY header and X-Forwarded-For isn't used, so on a
    # TCP listener the remote address is the peer of the accepted socket. A
    # request on a Unix socket has no addresses and doesn't count as loopback.
    # *follower* tells if an address is a cluster follower's, see
    # `LavinMQ::Server#follower?`.
    def self.connection_info(request : ::HTTP::Request, follower : Socket::IPAddress -> Bool) : ConnectionInfo
      remote = request.remote_address.as?(Socket::IPAddress)
      local = request.local_address.as?(Socket::IPAddress)
      return ConnectionInfo.placeholder unless remote && local
      ConnectionInfo.accepted(remote, local, from_follower: follower.call(remote))
    end
  end
end
