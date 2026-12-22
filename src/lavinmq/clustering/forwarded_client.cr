require "../clustering"
require "../proxy_protocol"

module LavinMQ
  module Clustering
    # How a follower tells the leader whether a client it forwards connected
    # over loopback on the follower: a TLV in the PROXY v2 header, signed with
    # the clustering password. The leader only recognizes followers by address,
    # and other clients or relays can share it, so the addresses in a header
    # prove nothing by themselves.
    module ForwardedClient
      # The first type the PROXY protocol reserves for custom use (PP2_TYPE_MIN_CUSTOM)
      TLV_TYPE = 0xE0u8

      def self.header(password : String, src : Socket::IPAddress, dst : Socket::IPAddress,
                      loopback : Bool) : ProxyProtocol::V2
        value = Bytes.new(1 + MAC_SIZE)
        value[0] = loopback ? 1u8 : 0u8
        mac(password, src, dst, value[0]).copy_to(value + 1)
        ProxyProtocol::V2.new(src, dst, [ProxyProtocol::V2::TLV.new(TLV_TYPE, value)])
      end

      # Whether the client connected over loopback, nil unless a node that
      # knows the password signed the header
      def self.loopback?(password : String, header : ProxyProtocol::V1 | ProxyProtocol::V2) : Bool?
        return unless header.is_a?(ProxyProtocol::V2)
        return unless (src = header.src) && (dst = header.dst)
        return unless tlv = header.tlvs.find { |t| t.type == TLV_TYPE }
        value = tlv.value
        return unless value.size == 1 + MAC_SIZE
        return unless Clustering.verify_mac(value + 1, mac(password, src, dst, value[0]))
        value[0] == 1u8
      end

      # Starts with a purpose of its own, so that it can't be mistaken for the
      # other MACs made with the same password
      private def self.mac(password, src, dst, flag : UInt8) : Bytes
        Clustering.hmac(password) do |io|
          io << "lavinmq forwarded client\n" << flag << '\n'
          io << src.address << '\n' << src.port << '\n'
          io << dst.address << '\n' << dst.port
        end
      end
    end
  end
end
