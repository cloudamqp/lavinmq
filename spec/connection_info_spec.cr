require "spec"
require "../src/lavinmq/connection_info"

describe LavinMQ::ConnectionInfo::IPAddress do
  describe "#address" do
    it "unmaps IPv4-mapped IPv6 addresses" do
      addr = LavinMQ::ConnectionInfo::IPAddress.new(Socket::IPAddress.new("::ffff:127.0.0.1", 1234))

      addr.address.should eq "127.0.0.1"
      addr.to_s.should eq "127.0.0.1:1234"
    end

    it "preserves plain IPv4 addresses" do
      addr = LavinMQ::ConnectionInfo::IPAddress.new(Socket::IPAddress.new("10.1.2.3", 1234))

      addr.address.should eq "10.1.2.3"
    end

    it "preserves native IPv6 addresses" do
      addr = LavinMQ::ConnectionInfo::IPAddress.new(Socket::IPAddress.new("::1", 1234))

      addr.address.should eq "::1"
    end
  end
end

describe LavinMQ::ConnectionInfo do
  loopback = Socket::IPAddress.new("127.0.0.1", 5672)
  remote = Socket::IPAddress.new("10.1.2.3", 5672)

  describe "#loopback?" do
    it "is true for a connection accepted from a loopback address" do
      LavinMQ::ConnectionInfo.accepted(loopback, loopback, from_follower: false).loopback?.should be_true
    end

    it "is true for a connection accepted from an IPv4-mapped IPv6 loopback address" do
      mapped = Socket::IPAddress.new("::ffff:127.0.0.1", 0)
      LavinMQ::ConnectionInfo.accepted(mapped, mapped, from_follower: false).loopback?.should be_true
    end

    it "is false for a connection accepted from another address" do
      LavinMQ::ConnectionInfo.accepted(remote, loopback, from_follower: false).loopback?.should be_false
    end

    it "is false for a connection accepted from a follower on a loopback address" do
      LavinMQ::ConnectionInfo.accepted(loopback, loopback, from_follower: true).loopback?.should be_false
    end

    # The addresses may come from a PROXY header
    it "is false for loopback addresses that a listener didn't accept" do
      LavinMQ::ConnectionInfo.new(loopback, loopback).loopback?.should be_false
    end

    it "is true for a Unix socket" do
      LavinMQ::ConnectionInfo.accepted_unix.loopback?.should be_true
    end

    it "is false for the placeholder" do
      LavinMQ::ConnectionInfo.placeholder.loopback?.should be_false
    end
  end
end
