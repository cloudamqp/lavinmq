require "./spec_helper"
require "log/spec"

describe LavinMQ::Secret do
  it "redacts to_s, inspect and string interpolation" do
    secret = LavinMQ::Secret.new("hunter2")
    secret.to_s.should eq "[REDACTED]"
    secret.inspect.should eq "Secret([REDACTED])"
    "pw=#{secret}".should eq "pw=[REDACTED]"
  end

  it "stays redacted inside other objects' inspect" do
    secret = LavinMQ::Secret.new("hunter2")
    {password: secret}.inspect.should_not contain "hunter2"
    [secret].to_s.should_not contain "hunter2"
  end

  it "is redacted in log messages" do
    secret = LavinMQ::Secret.new("hunter2")
    Log.capture("lmq.spec", :info) do |logs|
      LavinMQ::Log.for("spec").info { "connecting with #{secret}" }
      logs.check(:info, "connecting with [REDACTED]")
    end
  end

  it "refuses JSON serialization, also when nested" do
    secret = LavinMQ::Secret.new("hunter2")
    expect_raises(LavinMQ::Secret::NotSerializableError) { secret.to_json }
    expect_raises(LavinMQ::Secret::NotSerializableError) { {password: secret}.to_json }
  end

  it "reveals the value only when asked" do
    secret = LavinMQ::Secret.new("hunter2")
    secret.reveal.should eq "hunter2"
    secret.reveal { |b| String.new(b) }.should eq "hunter2"
    secret.bytesize.should eq 7
  end

  it "copies the value, so changing the source doesn't change the secret" do
    source = "hunter2".to_slice.dup
    secret = LavinMQ::Secret.new(source)
    source.fill(0u8)
    secret.reveal.should eq "hunter2"
  end

  it "compares against bytes, strings and other secrets" do
    secret = LavinMQ::Secret.new("hunter2")
    secret.matches?("hunter2").should be_true
    secret.matches?("hunter2".to_slice).should be_true
    secret.matches?(LavinMQ::Secret.new("hunter2")).should be_true
    secret.matches?("hunter3").should be_false
    secret.matches?("hunter").should be_false
    secret.matches?("").should be_false
  end

  it "generates distinct random secrets" do
    a = LavinMQ::Secret.random_urlsafe_base64
    b = LavinMQ::Secret.random_urlsafe_base64
    a.matches?(b).should be_false
    a.bytesize.should eq 43 # 32 bytes, URL-safe Base64 without padding
  end
end

describe LavinMQ::Auth::User do
  it "keeps the hidden user's generated password as a Secret that matches its hash" do
    user = LavinMQ::Auth::User.create_hidden_user("__direct")
    secret = user.plain_text_password.should be_a LavinMQ::Secret
    hash = user.password.should_not be_nil
    hash.verify(secret.reveal).should be_true
    user.inspect.should_not contain secret.reveal
  end
end
