require "./spec_helper"
require "../src/lavinmq/auth/context"

describe LavinMQ::Auth::Context do
  describe "basic initialization" do
    it "stores username, password, and loopback flag" do
      ctx = LavinMQ::Auth::Context.new("user", "pass".to_slice, loopback: true)
      ctx.username.should eq "user"
      ctx.password.should eq "pass".to_slice
      ctx.loopback?.should be_true
    end

    it "defaults to non-loopback" do
      ctx = LavinMQ::Auth::Context.new("user", "pass".to_slice)
      ctx.loopback?.should be_false
    end

    it "inspects without the password" do
      ctx = LavinMQ::Auth::Context.new("user", "pass".to_slice)
      ctx.inspect.should_not contain "pass".to_slice.inspect
      ctx.inspect.should contain "user"
    end
  end
end
