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
    # True when the addresses come from a PROXY protocol header
    getter? proxied : Bool
    # True only for a connection that a listener accepted directly from a
    # loopback address (`.accepted`) or on a Unix socket (`.accepted_unix`), or
    # that a follower vouches for (`#accepted_on_follower`). With
    # default_user_only_loopback, the default user can only log in on such
    # connections.
    getter? loopback : Bool = false

    # Remote and local addresses from the server's perspective. Doesn't count as
    # loopback, whatever the addresses are, so that a path that forgets to
    # decide refuses the default user rather than lets it in.
    def initialize(remote_address, local_address, *, @proxied : Bool = false)
      @remote_address = IPAddress.new(remote_address)
      @local_address = IPAddress.new(local_address)
    end

    # For a TCP connection a listener of this node accepted, with no PROXY
    # header in front. A follower forwards clients from other hosts, so a
    # connection *from_follower* doesn't count as loopback, even when the
    # follower runs on this host.
    def self.accepted(remote_address : Socket::IPAddress, local_address : Socket::IPAddress,
                      *, from_follower : Bool) : self
      info = new(remote_address, local_address)
      info.loopback = remote_address.loopback? && !from_follower
      info
    end

    # The connection is one that a follower accepted and forwarded. *loopback*
    # must be what the follower signed, see `Clustering::ForwardedClient`.
    def accepted_on_follower(*, loopback : Bool) : self
      self.loopback = loopback
      self
    end

    protected setter loopback : Bool

    # For a connection on a Unix socket, with no PROXY header in front. A proxy
    # must send one, else its clients can't be told from local ones.
    def self.accepted_unix : self
      info = placeholder
      info.loopback = true
      info
    end

    # For a connection without IP addresses, doesn't count as loopback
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
        @address = IPAddress.unmap_ipv6(ip_address.address)
        @port = ip_address.port.to_u16!
      end

      def to_s(io)
        io << @address << ':' << @port
      end

      # An IPv4 address as a dual-stack listener reports it ("::ffff:10.0.0.2")
      # as an IPv4 listener does ("10.0.0.2")
      def self.unmap_ipv6(address : String) : String
        return address unless address.starts_with?(IPV4_MAPPED_IPV6_PREFIX)

        address.byte_slice(IPV4_MAPPED_IPV6_PREFIX.bytesize)
      end
    end
  end
end
