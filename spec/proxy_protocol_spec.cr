require "./spec_helper"
require "../src/lavinmq/proxy_protocol"
require "log/spec"

# Counts the writes it gets, to check that a header isn't written in pieces
private class WriteCountingIO < IO
  getter writes = 0
  getter bytes_written = 0

  def read(slice : Bytes)
    0
  end

  def write(slice : Bytes) : Nil
    @writes += 1
    @bytes_written += slice.size
  end
end

describe "ProxyProtocol" do
  describe "v1" do
    it "can parse valid data" do
      r, w = IO.pipe
      w.write "PROXY TCP4 1.2.3.4 127.0.0.2 34567 1234\r\n".to_slice

      conn_info = LavinMQ::ProxyProtocol::V1.from_io(r).to_conn_info
      conn_info.remote_address.to_s.should eq "1.2.3.4:34567"
      conn_info.local_address.to_s.should eq "127.0.0.2:1234"
      conn_info.ssl?.should be_false
    end

    it "raises for the UNKNOWN family so the connection is closed" do
      r, w = IO.pipe
      w.write "PROXY UNKNOWN\r\n".to_slice

      expect_raises(LavinMQ::ProxyProtocol::InvalidFamily) do
        LavinMQ::ProxyProtocol::V1.from_io(r)
      end
    end

    it "raises for a family that is not TCP4 or TCP6" do
      r, w = IO.pipe
      w.write "PROXY TCP 1.2.3.4 127.0.0.2 34567 1234\r\n".to_slice

      expect_raises(LavinMQ::ProxyProtocol::InvalidFamily, "TCP") do
        LavinMQ::ProxyProtocol::V1.from_io(r)
      end
    end

    it "raises an Error for an invalid address" do
      r, w = IO.pipe
      w.write "PROXY TCP4 a 127.0.0.2 34567 1234\r\n".to_slice
      expect_raises(LavinMQ::ProxyProtocol::Error, /Invalid IP address/) do
        LavinMQ::ProxyProtocol::V1.from_io(r)
      end
    end

    it "raises an Error for a port that isn't a number" do
      r, w = IO.pipe
      w.write "PROXY TCP4 1.2.3.4 127.0.0.2 x 1234\r\n".to_slice
      expect_raises(LavinMQ::ProxyProtocol::Error, /Invalid port/) do
        LavinMQ::ProxyProtocol::V1.from_io(r)
      end
    end

    it "raises an Error for a port out of range" do
      r, w = IO.pipe
      w.write "PROXY TCP4 1.2.3.4 127.0.0.2 34567 65536\r\n".to_slice
      expect_raises(LavinMQ::ProxyProtocol::Error, /Invalid port/) do
        LavinMQ::ProxyProtocol::V1.from_io(r)
      end
    end

    it "raises an Error for a header with missing fields" do
      r, w = IO.pipe
      w.write "PROXY TCP4 1.2.3.4\r\n".to_slice
      expect_raises(LavinMQ::ProxyProtocol::Error, /Truncated/) do
        LavinMQ::ProxyProtocol::V1.from_io(r)
      end
    end

    it "can handle invalid data" do
      r, w = IO.pipe
      w.write "GET / HTTP/1.1\r\n".to_slice
      expect_raises(LavinMQ::ProxyProtocol::InvalidSignature) do
        LavinMQ::ProxyProtocol::V1.from_io(r)
      end
    end

    it "can write a header for TCP4 addresses" do
      io = IO::Memory.new
      src = Socket::IPAddress.new("1.1.1.1", 80)
      dst = Socket::IPAddress.new("2.2.2.2", 8080)
      io.write_bytes LavinMQ::ProxyProtocol::V1.new(src, dst)
      io.to_s.should eq "PROXY TCP4 1.1.1.1 2.2.2.2 80 8080\r\n"
    end

    it "can write a header for TCPv6 addresses" do
      io = IO::Memory.new
      src = Socket::IPAddress.new("::1", 80)
      dst = Socket::IPAddress.new("::2", 8080)
      io.write_bytes LavinMQ::ProxyProtocol::V1.new(src, dst)
      io.to_s.should eq "PROXY TCP6 ::1 ::2 80 8080\r\n"
    end
  end

  describe "v2" do
    it "can parse valid data" do
      r, w = IO.pipe
      pp_bytes = UInt8.static_array(
        0x0d, 0x0a, 0x0d, 0x0a, 0x00, 0x0d, 0x0a, 0x51,
        0x55, 0x49, 0x54, 0x0a, 0x21, 0x11, 0x00, 0x4e,
        0x7f, 0x00, 0x00, 0x01, 0x7f, 0x00, 0x00, 0x01,
        0x92, 0x30, 0x16, 0x27, 0x20, 0x00, 0x3f, 0x01,
        0x00, 0x00, 0x00, 0x00, 0x21, 0x00, 0x07, 0x54,
        0x4c, 0x53, 0x76, 0x31, 0x2e, 0x33, 0x25, 0x00,
        0x07, 0x52, 0x53, 0x41, 0x32, 0x30, 0x34, 0x38,
        0x24, 0x00, 0x0a, 0x52, 0x53, 0x41, 0x2d, 0x53,
        0x48, 0x41, 0x32, 0x35, 0x36, 0x23, 0x00, 0x16,
        0x54, 0x4c, 0x53, 0x5f, 0x41, 0x45, 0x53, 0x5f,
        0x32, 0x35, 0x36, 0x5f, 0x47, 0x43, 0x4d, 0x5f,
        0x53, 0x48, 0x41, 0x33, 0x38, 0x34, 0x41, 0x4d,
        0x51, 0x50, 0x00, 0x00, 0x09, 0x01
      )
      w.write pp_bytes.to_slice

      conn_info = LavinMQ::ProxyProtocol::V2.from_io(r).to_conn_info.should_not be_nil
      conn_info.remote_address.to_s.should eq "127.0.0.1:37424"
      conn_info.local_address.to_s.should eq "127.0.0.1:5671"
      conn_info.ssl?.should be_true
      conn_info.ssl_version.should eq "TLSv1.3"
      conn_info.ssl_cipher.should eq "TLS_AES_256_GCM_SHA384"
      # A loopback address from a header never counts as loopback
      conn_info.loopback?.should be_false
    end

    it "can handle invalid data" do
      r, w = IO.pipe
      w.write "GET / HTTP/1.1\r\n".to_slice
      expect_raises(LavinMQ::ProxyProtocol::InvalidSignature) do
        LavinMQ::ProxyProtocol::V2.from_io(r)
      end
    end

    it "can write header for TCPv4 addresses" do
      io = IO::Memory.new
      src = Socket::IPAddress.new("127.0.0.1", 37424)
      dst = Socket::IPAddress.new("127.0.0.1", 5671)
      io.write_bytes LavinMQ::ProxyProtocol::V2.new(src, dst), IO::ByteFormat::NetworkEndian
      io.to_slice.should eq UInt8.static_array(
        0x0d, 0x0a, 0x0d, 0x0a, 0x00, 0x0d, 0x0a, 0x51,
        0x55, 0x49, 0x54, 0x0a, 0x21, 0x11, 0x00, 0x0c,
        0x7f, 0x00, 0x00, 0x01, 0x7f, 0x00, 0x00, 0x01,
        0x92, 0x30, 0x16, 0x27
      ).to_slice
    end

    it "writes a parsed header back unchanged, TLVs included" do
      pp_bytes = UInt8.static_array(
        0x0d, 0x0a, 0x0d, 0x0a, 0x00, 0x0d, 0x0a, 0x51,
        0x55, 0x49, 0x54, 0x0a, 0x21, 0x11, 0x00, 0x1e,
        0x7f, 0x00, 0x00, 0x01, 0x7f, 0x00, 0x00, 0x01,
        0x92, 0x30, 0x16, 0x27, 0x20, 0x00, 0x0f, 0x01,
        0x00, 0x00, 0x00, 0x00, 0x21, 0x00, 0x07, 0x54,
        0x4c, 0x53, 0x76, 0x31, 0x2e, 0x33,
      ).to_slice
      header = LavinMQ::ProxyProtocol::V2.from_io(IO::Memory.new(pp_bytes))
      header.tlvs.size.should eq 1
      header.to_conn_info.should_not(be_nil).ssl_version.should eq "TLSv1.3"
      io = IO::Memory.new
      io.write_bytes header, IO::ByteFormat::NetworkEndian
      io.to_slice.should eq pp_bytes
    end

    it "writes a header in a single write" do
      io = WriteCountingIO.new
      src = Socket::IPAddress.new("2001:db8::1", 37424)
      dst = Socket::IPAddress.new("2001:db8::2", 5671)
      tlvs = [LavinMQ::ProxyProtocol::V2::TLV.new(0x04u8, Bytes.new(8))]
      io.write_bytes LavinMQ::ProxyProtocol::V2.new(src, dst, tlvs), IO::ByteFormat::NetworkEndian
      io.writes.should eq 1
      io.bytes_written.should eq 16 + 36 + 3 + 8
    end

    it "writes and parses TCPv6 addresses" do
      src = Socket::IPAddress.new("2001:db8::1", 37424)
      dst = Socket::IPAddress.new("fe80::a:b", 5671)
      io = IO::Memory.new
      io.write_bytes LavinMQ::ProxyProtocol::V2.new(src, dst), IO::ByteFormat::NetworkEndian
      io.to_slice[12, 4].should eq Bytes[0x21, 0x21, 0x00, 0x24]
      io.rewind
      conn_info = LavinMQ::ProxyProtocol::V2.from_io(io).to_conn_info.should_not be_nil
      conn_info.remote_address.address.should eq "2001:db8::1"
      conn_info.remote_address.port.should eq 37424
      conn_info.local_address.address.should eq "fe80::a:b"
      conn_info.local_address.port.should eq 5671
    end

    it "writes and parses a LOCAL header without addresses" do
      io = IO::Memory.new
      local = LavinMQ::ProxyProtocol::V2.new(nil, nil, command: LavinMQ::ProxyProtocol::V2::Command::Local)
      io.write_bytes local, IO::ByteFormat::NetworkEndian
      io.to_slice[12, 4].should eq Bytes[0x20, 0x00, 0x00, 0x00]
      io.rewind
      header = LavinMQ::ProxyProtocol::V2.from_io(io)
      header.command.should eq LavinMQ::ProxyProtocol::V2::Command::Local
      header.src.should be_nil
      header.to_conn_info.should be_nil
    end

    it "uses no addresses from a LOCAL header" do
      pp_bytes = UInt8.static_array(
        0x0d, 0x0a, 0x0d, 0x0a, 0x00, 0x0d, 0x0a, 0x51,
        0x55, 0x49, 0x54, 0x0a, 0x20, 0x11, 0x00, 0x0c,
        0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00,
      ).to_slice
      r, w = IO.pipe
      w.write pp_bytes
      LavinMQ::ProxyProtocol.parse(r).should be_nil
    end

    it "discards the protocol block of a LOCAL header, whatever its family" do
      pp_bytes = UInt8.static_array(
        0x0d, 0x0a, 0x0d, 0x0a, 0x00, 0x0d, 0x0a, 0x51,
        0x55, 0x49, 0x54, 0x0a, 0x20, 0x31, 0x00, 0x05, # LOCAL, UNIX stream, 5 bytes
        0x01, 0x02, 0x03, 0x04, 0x05,
        0x41, 0x4d, 0x51, 0x50, # payload after the header
      ).to_slice
      io = IO::Memory.new(pp_bytes)
      header = LavinMQ::ProxyProtocol::V2.from_io(io)
      header.local?.should be_true
      header.to_conn_info.should be_nil
      io.gets_to_end.should eq "AMQP"
    end

    it "skips TLVs it doesn't understand" do
      pp_bytes = UInt8.static_array(
        0x0d, 0x0a, 0x0d, 0x0a, 0x00, 0x0d, 0x0a, 0x51,
        0x55, 0x49, 0x54, 0x0a, 0x21, 0x11, 0x00, 0x16,
        0x7f, 0x00, 0x00, 0x01, 0x7f, 0x00, 0x00, 0x01,
        0x92, 0x30, 0x16, 0x27,
        0x04, 0x00, 0x02, 0x00, 0x00, # NOOP
        0xea, 0x00, 0x02, 0x41, 0x42, # vendor specific (AWS)
      ).to_slice
      conn_info = LavinMQ::ProxyProtocol::V2.from_io(IO::Memory.new(pp_bytes)).to_conn_info.should_not be_nil
      conn_info.remote_address.to_s.should eq "127.0.0.1:37424"
    end

    it "doesn't mark a connection as TLS when the SSL TLV says the client didn't use it" do
      pp_bytes = UInt8.static_array(
        0x0d, 0x0a, 0x0d, 0x0a, 0x00, 0x0d, 0x0a, 0x51,
        0x55, 0x49, 0x54, 0x0a, 0x21, 0x11, 0x00, 0x14,
        0x7f, 0x00, 0x00, 0x01, 0x7f, 0x00, 0x00, 0x01,
        0x92, 0x30, 0x16, 0x27,
        0x20, 0x00, 0x05, 0x00, 0x00, 0x00, 0x00, 0x00, # SSL, client: 0, verify: 0
      ).to_slice
      conn_info = LavinMQ::ProxyProtocol::V2.from_io(IO::Memory.new(pp_bytes)).to_conn_info.should_not be_nil
      conn_info.ssl?.should be_false
      conn_info.ssl_verify?.should be_false
    end

    it "refuses a TLV that is longer than the header" do
      pp_bytes = UInt8.static_array(
        0x0d, 0x0a, 0x0d, 0x0a, 0x00, 0x0d, 0x0a, 0x51,
        0x55, 0x49, 0x54, 0x0a, 0x21, 0x11, 0x00, 0x10,
        0x7f, 0x00, 0x00, 0x01, 0x7f, 0x00, 0x00, 0x01,
        0x92, 0x30, 0x16, 0x27, 0x20, 0x00, 0x0e, 0x01,
      ).to_slice
      expect_raises(LavinMQ::ProxyProtocol::Error, "Truncated TLV") do
        LavinMQ::ProxyProtocol::V2.from_io(IO::Memory.new(pp_bytes))
      end
    end
  end

  describe "auto-detection" do
    it "auto-detects V1 protocol" do
      r, w = IO.pipe
      w.write "PROXY TCP4 1.2.3.4 127.0.0.2 34567 1234\r\n".to_slice

      conn_info = LavinMQ::ProxyProtocol.parse(r).should_not be_nil
      conn_info.remote_address.to_s.should eq "1.2.3.4:34567"
      conn_info.local_address.to_s.should eq "127.0.0.2:1234"
    end

    it "auto-detects V2 protocol" do
      r, w = IO.pipe
      pp_bytes = UInt8.static_array(
        0x0d, 0x0a, 0x0d, 0x0a, 0x00, 0x0d, 0x0a, 0x51,
        0x55, 0x49, 0x54, 0x0a, 0x21, 0x11, 0x00, 0x4e,
        0x7f, 0x00, 0x00, 0x01, 0x7f, 0x00, 0x00, 0x01,
        0x92, 0x30, 0x16, 0x27, 0x20, 0x00, 0x3f, 0x01,
        0x00, 0x00, 0x00, 0x00, 0x21, 0x00, 0x07, 0x54,
        0x4c, 0x53, 0x76, 0x31, 0x2e, 0x33, 0x25, 0x00,
        0x07, 0x52, 0x53, 0x41, 0x32, 0x30, 0x34, 0x38,
        0x24, 0x00, 0x0a, 0x52, 0x53, 0x41, 0x2d, 0x53,
        0x48, 0x41, 0x32, 0x35, 0x36, 0x23, 0x00, 0x16,
        0x54, 0x4c, 0x53, 0x5f, 0x41, 0x45, 0x53, 0x5f,
        0x32, 0x35, 0x36, 0x5f, 0x47, 0x43, 0x4d, 0x5f,
        0x53, 0x48, 0x41, 0x33, 0x38, 0x34, 0x41, 0x4d,
        0x51, 0x50, 0x00, 0x00, 0x09, 0x01
      )
      w.write pp_bytes.to_slice

      conn_info = LavinMQ::ProxyProtocol.parse(r).should_not be_nil
      conn_info.remote_address.to_s.should eq "127.0.0.1:37424"
      conn_info.ssl?.should be_true
      # A loopback address from a header never counts as loopback
      conn_info.loopback?.should be_false
    end

    it "returns nil for AMQP protocol header" do
      r, w = IO.pipe
      w.write "AMQP\x00\x00\x09\x01".to_slice

      conn_info = LavinMQ::ProxyProtocol.parse(r)
      conn_info.should be_nil
    end

    it "returns nil for MQTT protocol header" do
      r, w = IO.pipe
      w.write Bytes[0x10, 0x0e, 0x00, 0x04, 0x4d, 0x51, 0x54, 0x54]

      conn_info = LavinMQ::ProxyProtocol.parse(r)
      conn_info.should be_nil
    end

    it "returns nil for HTTP request" do
      r, w = IO.pipe
      w.write "GET / HTTP/1.1\r\n".to_slice

      conn_info = LavinMQ::ProxyProtocol.parse(r)
      conn_info.should be_nil
    end

    it "times out on the initial peek when the peer sends nothing" do
      r, _w = IO.pipe
      expect_raises(IO::TimeoutError) do
        LavinMQ::ProxyProtocol.parse(r, timeout: 100.milliseconds)
      end
      # read_timeout must be reset so it doesn't leak into the connection handler
      r.read_timeout.should be_nil
    end

    it "detects a V2 header split across TCP segments" do
      pp_bytes = UInt8.static_array(
        0x0d, 0x0a, 0x0d, 0x0a, 0x00, 0x0d, 0x0a, 0x51,
        0x55, 0x49, 0x54, 0x0a, 0x21, 0x11, 0x00, 0x0c,
        0x7f, 0x00, 0x00, 0x01, 0x7f, 0x00, 0x00, 0x01,
        0x92, 0x30, 0x16, 0x27
      )
      r, w = IO.pipe
      ch = Channel(LavinMQ::ConnectionInfo?).new
      spawn { ch.send LavinMQ::ProxyProtocol.parse(r) }

      # First segment carries fewer than the 12 signature bytes
      w.write pp_bytes.to_slice[0, 6]
      Fiber.yield
      w.write pp_bytes.to_slice[6..]

      conn_info = ch.receive.should_not be_nil
      conn_info.remote_address.to_s.should eq "127.0.0.1:37424"
    end

    it "detects a V1 header split across TCP segments" do
      header = "PROXY TCP4 1.2.3.4 127.0.0.2 34567 1234\r\n".to_slice
      r, w = IO.pipe
      ch = Channel(LavinMQ::ConnectionInfo?).new
      spawn { ch.send LavinMQ::ProxyProtocol.parse(r) }

      w.write header[0, 3] # "PRO"
      Fiber.yield
      w.write header[3..]

      conn_info = ch.receive.should_not be_nil
      conn_info.remote_address.to_s.should eq "1.2.3.4:34567"
    end
  end

  describe "trusted sources" do
    it "parses individual IPv4 addresses" do
      config = LavinMQ::Config.new
      config.proxy_protocol_trusted_sources = LavinMQ::IPMatcher.parse_list("192.168.1.1, 10.0.0.1")

      config.proxy_protocol_trusted_sources.size.should eq 2
      config.proxy_protocol_trusted_sources[0].matches?("192.168.1.1").should be_true
      config.proxy_protocol_trusted_sources[0].matches?("192.168.1.2").should be_false
    end

    it "parses IPv4 CIDR notation" do
      config = LavinMQ::Config.new
      config.proxy_protocol_trusted_sources = LavinMQ::IPMatcher.parse_list("192.168.0.0/24")

      config.proxy_protocol_trusted_sources.size.should eq 1
      config.proxy_protocol_trusted_sources[0].matches?("192.168.0.1").should be_true
      config.proxy_protocol_trusted_sources[0].matches?("192.168.0.255").should be_true
      config.proxy_protocol_trusted_sources[0].matches?("192.168.1.1").should be_false
    end

    it "parses IPv6 CIDR notation" do
      config = LavinMQ::Config.new
      config.proxy_protocol_trusted_sources = LavinMQ::IPMatcher.parse_list("2001:db8::/32")

      config.proxy_protocol_trusted_sources.size.should eq 1
      config.proxy_protocol_trusted_sources[0].matches?("2001:db8::1").should be_true
      config.proxy_protocol_trusted_sources[0].matches?("2001:db8:ffff:ffff:ffff:ffff:ffff:ffff").should be_true
      config.proxy_protocol_trusted_sources[0].matches?("2001:db9::1").should be_false
    end

    it "parses mixed IPs and CIDR notation" do
      config = LavinMQ::Config.new
      config.proxy_protocol_trusted_sources = LavinMQ::IPMatcher.parse_list(
        "10.0.0.1, 192.168.0.0/24, 2001:db8::/32, ::1")

      config.proxy_protocol_trusted_sources.size.should eq 4

      # Exact IPv4
      config.proxy_protocol_trusted_sources[0].matches?("10.0.0.1").should be_true
      config.proxy_protocol_trusted_sources[0].matches?("10.0.0.2").should be_false

      # IPv4 CIDR
      config.proxy_protocol_trusted_sources[1].matches?("192.168.0.50").should be_true
      config.proxy_protocol_trusted_sources[1].matches?("192.168.1.50").should be_false

      # IPv6 CIDR
      config.proxy_protocol_trusted_sources[2].matches?("2001:db8::100").should be_true
      config.proxy_protocol_trusted_sources[2].matches?("2001:db9::1").should be_false

      # Exact IPv6
      config.proxy_protocol_trusted_sources[3].matches?("::1").should be_true
      config.proxy_protocol_trusted_sources[3].matches?("::2").should be_false
    end

    it "raises on an invalid entry mixed with valid ones" do
      # A typo must fail loudly rather than silently dropping the entry and
      # degrading the allow-list (potentially to trust-all).
      expect_raises(ArgumentError, /Invalid IP\/CIDR 'invalid-ip'/) do
        LavinMQ::IPMatcher.parse_list("10.0.0.1, invalid-ip, 192.168.0.0/24")
      end
    end

    it "raises when every entry is invalid instead of collapsing to trust-all" do
      # Regression for #2083: an all-invalid list must not parse to an empty
      # array (which trusted_proxy_source? treats as trust-all).
      expect_raises(ArgumentError, /Invalid IP\/CIDR/) do
        LavinMQ::IPMatcher.parse_list("10.0.0.0/33, 300.0.0.1")
      end
    end

    it "handles whitespace correctly" do
      config = LavinMQ::Config.new
      config.proxy_protocol_trusted_sources = LavinMQ::IPMatcher.parse_list(
        "  10.0.0.1  ,  192.168.0.0/24  ")

      config.proxy_protocol_trusted_sources.size.should eq 2
      config.proxy_protocol_trusted_sources[0].matches?("10.0.0.1").should be_true
      config.proxy_protocol_trusted_sources[1].matches?("192.168.0.50").should be_true
    end

    it "returns empty array for empty config" do
      config = LavinMQ::Config.new
      config.proxy_protocol_trusted_sources = LavinMQ::IPMatcher.parse_list("")

      config.proxy_protocol_trusted_sources.size.should eq 0
    end

    it "fails loudly on an invalid entry (does not collapse to trust-all)" do
      expect_raises(ArgumentError, /Invalid IP\/CIDR/) do
        LavinMQ::IPMatcher.parse_list("10.0.0.0/33, not-an-ip")
      end
    end

    it "matches an IPv4 trusted source for an IPv4-mapped IPv6 peer (dual-stack)" do
      sources = LavinMQ::IPMatcher.parse_list("10.0.0.0/24")
      # An IPv4 load balancer behind a `bind = ::` listener arrives mapped
      sources.any?(&.matches?("::ffff:10.0.0.5")).should be_true
      sources.any?(&.matches?("::ffff:10.0.1.5")).should be_false
    end
  end

  it "closes a connection whose PROXY header comes from an untrusted source" do
    with_amqp_server do |s|
      with_proxy_protocol([LavinMQ::IPMatcher.parse("10.9.9.9")]) do
        socket = TCPSocket.new("localhost", amqp_port(s))
        socket.read_timeout = 5.seconds
        socket.write "PROXY TCP4 203.0.113.7 127.0.0.1 40000 5672\r\n".to_slice
        socket.write AMQ::Protocol::PROTOCOL_START_0_9_1.to_slice
        read = begin
          socket.read(Bytes.new(1))
        rescue ex : IO::TimeoutError
          raise ex
        rescue IO::Error # reset, as what was sent wasn't read
          0
        end
        read.should eq 0
      ensure
        socket.try &.close
      end
    end
  end

  it "reads a load balancer's header in front of a TLS handshake" do
    with_amqp_server(tls: true) do |s|
      s.@config.tcp_proxy_protocol = true
      tcp_client = TCPSocket.new("localhost", amqp_tls_port(s))
      tcp_client.read_timeout = 5.seconds
      tcp_client.write "PROXY TCP4 203.0.113.7 127.0.0.1 40000 5671\r\n".to_slice
      client_ctx = OpenSSL::SSL::Context::Client.new
      client_ctx.verify_mode = OpenSSL::SSL::VerifyMode::NONE
      ssl_client = OpenSSL::SSL::Socket::Client.new(tcp_client, client_ctx, sync_close: true)
      ssl_client.write AMQ::Protocol::PROTOCOL_START_0_9_1.to_slice
      ssl_client.flush
      AMQ::Protocol::Stream.new(ssl_client).next_frame.should be_a(AMQ::Protocol::Frame::Connection::Start)
    ensure
      ssl_client.try &.close rescue nil
      tcp_client.try &.close rescue nil
    end
  end

  it "logs an invalid PROXY header in front of a TLS handshake as a warning" do
    with_amqp_server(tls: true) do |s|
      s.@config.tcp_proxy_protocol = true
      Log.capture("lmq.server", :warn) do |logs|
        socket = TCPSocket.new("localhost", amqp_tls_port(s))
        socket.read_timeout = 5.seconds
        socket.write "PROXY TCP4 1.2.3.4 127.0.0.2 x 1234\r\n".to_slice
        socket.read(Bytes.new(1)).should eq 0 # closed by the server
        socket.close
        logs.check(:warn, /^Error accepting TLS connection from /).empty
      end
    end
  end
end
