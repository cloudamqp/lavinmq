require "socket"

module LavinMQ
  class ConnectionInfo
    getter remote_address : IPAddress
    getter local_address : IPAddress
    property? ssl : Bool = false
    property? ssl_verify : Bool = false
    property ssl_version : String?
    property ssl_cipher : String?
    property ssl_key_alg : String?
    property ssl_sig_alg : String?
    property ssl_cn : String?
    # True only for a connection that a listener of this broker accepted
    # directly from a loopback address, see `.accepted`. With
    # default_user_only_loopback, the default user can only log in on such
    # connections.
    getter? loopback : Bool = false

    # Remote and local addresses from the server's perspective. The connection
    # doesn't count as loopback, whatever the addresses are: they may come from
    # a PROXY header or be placeholders. Only `.accepted` makes one that does.
    def initialize(remote_address, local_address)
      @remote_address = IPAddress.new(remote_address)
      @local_address = IPAddress.new(local_address)
    end

    # The only way to make a ConnectionInfo that counts as loopback.
    # *remote_address* must be the peer of a TCP socket that a listener of this
    # broker accepted, with no PROXY header in front. Anything that relays
    # connections hides where the client is, so every other path (PROXY
    # headers, Unix sockets, cluster followers) is left out rather than let in.
    # A follower forwards clients from other hosts, so a connection
    # *from_follower* doesn't count, even when the follower runs on this host.
    def self.accepted(remote_address : Socket::IPAddress, local_address : Socket::IPAddress,
                      *, from_follower : Bool) : self
      info = new(remote_address, local_address)
      info.loopback = remote_address.loopback? && !from_follower
      info
    end

    protected setter loopback : Bool

    # For a connection without IP addresses, such as on a Unix socket. It
    # doesn't count as loopback: a Unix socket can be served to a proxy.
    def self.placeholder
      src = Socket::IPAddress.new("127.0.0.1", 0)
      dst = Socket::IPAddress.new("127.0.0.1", 0)
      new(src, dst)
    end

    # Suspecting memory problem with Socket::IPAddress in Crystal 1.15.0
    struct IPAddress
      private IPV4_MAPPED_IPV6_PREFIX = "::ffff:"

      getter address : String
      getter port : UInt16

      def initialize(ip_address : Socket::IPAddress)
        @address = unmap_ipv6(ip_address.address)
        @port = ip_address.port.to_u16!
      end

      def to_s(io)
        io << @address << ':' << @port
      end

      private def unmap_ipv6(address : String) : String
        return address unless address.starts_with?(IPV4_MAPPED_IPV6_PREFIX)

        address.byte_slice(IPV4_MAPPED_IPV6_PREFIX.bytesize)
      end
    end
  end
end
