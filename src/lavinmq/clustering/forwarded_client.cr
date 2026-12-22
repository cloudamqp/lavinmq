require "../clustering"
require "../logger"
require "../proxy_protocol"

module LavinMQ
  module Clustering
    # How a follower tells the leader whether a client it forwards connected
    # over loopback on the follower: a TLV in the PROXY v2 header, signed with
    # the clustering password. The leader only recognizes followers by address,
    # and other clients or relays can share it, so the addresses in a header
    # prove nothing by themselves. The value is a flag, when it was signed (unix
    # seconds, big endian) and the MAC.
    module ForwardedClient
      Log = LavinMQ::Log.for "clustering.forwarded_client"

      # The first type the PROXY protocol reserves for custom use (PP2_TYPE_MIN_CUSTOM)
      TLV_TYPE = 0xE0u8

      # How long a captured header can be replayed, and how much the clocks of
      # the nodes may differ
      MAX_AGE = 1.minute

      private SIGNED_SIZE = 1 + sizeof(Int64)

      # *tlvs* are kept, but aren't covered by the signature
      def self.header(password : String, src : Socket::IPAddress, dst : Socket::IPAddress,
                      loopback : Bool, tlvs = Array(ProxyProtocol::V2::TLV).new,
                      signed_at : Time = Time.utc) : ProxyProtocol::V2
        value = Bytes.new(SIGNED_SIZE + MAC_SIZE)
        value[0] = loopback ? 1u8 : 0u8
        IO::ByteFormat::BigEndian.encode(signed_at.to_unix, value + 1)
        mac(password, src, dst, value[0, SIGNED_SIZE]).copy_to(value + SIGNED_SIZE)
        tlvs = tlvs.reject { |t| t.type == TLV_TYPE } << ProxyProtocol::V2::TLV.new(TLV_TYPE, value)
        ProxyProtocol::V2.new(src, dst, tlvs)
      end

      # Whether the client connected over loopback, nil unless a node that
      # knows the password signed the header. False when it was signed too long
      # ago: clocks that differ then only affect the default user.
      def self.loopback?(password : String, header : ProxyProtocol::V1 | ProxyProtocol::V2) : Bool?
        return unless header.is_a?(ProxyProtocol::V2)
        return unless (src = header.src) && (dst = header.dst)
        return unless tlv = header.tlvs.find { |t| t.type == TLV_TYPE }
        value = tlv.value
        return unless value.size == SIGNED_SIZE + MAC_SIZE
        return unless Clustering.verify_mac(value + SIGNED_SIZE, mac(password, src, dst, value[0, SIGNED_SIZE]))
        return false unless value[0] == 1u8
        age = Time.utc.to_unix - IO::ByteFormat::BigEndian.decode(Int64, value + 1)
        return true if age.abs <= MAX_AGE.total_seconds
        Log.warn { "Not treating forwarded client #{src} as local, its PROXY header was signed #{age}s ago. Are the clocks of the nodes in sync?" }
        false
      end

      # Starts with a purpose of its own, so that it can't be mistaken for the
      # other MACs made with the same password
      private def self.mac(password, src, dst, signed : Bytes) : Bytes
        Clustering.hmac(password) do |io|
          io << "lavinmq forwarded client\n"
          io.write signed
          io << src.address << '\n' << src.port << '\n'
          io << dst.address << '\n' << dst.port
        end
      end
    end
  end
end
