require "../spec_helper"

private def with_auth_handler(follower = ->(_address : Socket::IPAddress) { false },
                              & : LavinMQ::HTTP::AuthHandler, LavinMQ::Auth::UserStore ->)
  users = LavinMQ::Auth::UserStore.new(LavinMQ::Config.instance.data_dir, nil)
  handler = LavinMQ::HTTP::AuthHandler.new(
    LavinMQ::Auth::LocalAuthenticator.new(users), users.direct_user,
    LavinMQ::Config.instance.control_unix_path, follower)
  yield handler, users
end

private def request_context(headers = ::HTTP::Headers.new,
                            remote_address : Socket::Address = Socket::IPAddress.new("127.0.0.1", 1234)) : ::HTTP::Server::Context
  request = ::HTTP::Request.new("GET", "/api/overview", headers)
  request.remote_address = remote_address
  request.local_address = remote_address.is_a?(Socket::IPAddress) ? Socket::IPAddress.new("127.0.0.1", 15672) : remote_address
  response = ::HTTP::Server::Response.new(IO::Memory.new)
  ::HTTP::Server::Context.new(request, response)
end

private def basic_auth_headers(credentials) : ::HTTP::Headers
  ::HTTP::Headers{"Authorization" => "Basic #{Base64.strict_encode(credentials)}"}
end

describe LavinMQ::HTTP::AuthHandler do
  describe "a request already authenticated by a previous handler" do
    it "authenticates as the user named by valid explicit credentials" do
      with_auth_handler do |handler, users|
        context = request_context(basic_auth_headers("guest:guest"))
        context.user = users.direct_user
        handler.call(context)
        context.user.try(&.name).should eq "guest"
      end
    end

    it "is rejected when explicit credentials are invalid" do
      with_auth_handler do |handler, users|
        context = request_context(basic_auth_headers("guest:wrong"))
        context.user = users.direct_user
        handler.call(context)
        context.user.should be_nil
      end
    end

    it "stays authenticated when no credentials are sent" do
      with_auth_handler do |handler, users|
        context = request_context
        context.user = users.direct_user
        handler.call(context)
        context.user.should eq users.direct_user
      end
    end

    it "authenticates via the Authorization header when the passwordless OAuth identity cookie accompanies it" do
      with_auth_handler do |handler, users|
        value = URI.encode_path_segment(Base64.strict_encode("sso-user:"))
        headers = basic_auth_headers("guest:guest")
        headers["Cookie"] = "m=|oauth:#{value}"
        context = request_context(headers)
        context.user = users.direct_user
        handler.call(context)
        context.user.try(&.name).should eq "guest"
      end
    end

    it "stays authenticated when only the passwordless OAuth identity cookie is sent" do
      with_auth_handler do |handler, users|
        value = URI.encode_path_segment(Base64.strict_encode("sso-user:"))
        context = request_context(::HTTP::Headers{"Cookie" => "m=|oauth:#{value}"})
        context.user = users.direct_user
        handler.call(context)
        context.user.should eq users.direct_user
      end
    end

    it "stays authenticated when the OAuth identity cookie username contains a colon" do
      with_auth_handler do |handler, users|
        value = URI.encode_path_segment(Base64.strict_encode("f:realm:alice:"))
        context = request_context(::HTTP::Headers{"Cookie" => "m=|oauth:#{value}"})
        context.user = users.direct_user
        handler.call(context)
        context.user.should eq users.direct_user
      end
    end
  end

  describe "the default user" do
    it "logs in from a loopback address" do
      with_auth_handler do |handler, _users|
        context = request_context(basic_auth_headers("guest:guest"))
        handler.call(context)
        context.user.try(&.name).should eq "guest"
      end
    end

    it "can't log in from another address" do
      with_auth_handler do |handler, _users|
        context = request_context(basic_auth_headers("guest:guest"), Socket::IPAddress.new("10.1.2.3", 1234))
        handler.call(context)
        context.user.should be_nil
      end
    end

    # A reverse proxy can serve the Unix socket to clients on other hosts
    it "can't log in on a Unix socket" do
      with_auth_handler do |handler, _users|
        context = request_context(basic_auth_headers("guest:guest"), Socket::UNIXAddress.new("/tmp/lavinmq-http.sock"))
        handler.call(context)
        context.user.should be_nil
      end
    end

    # A follower forwards HTTP from clients on other hosts, also when it runs on the leader's host
    it "can't log in through a follower on a loopback address" do
      with_auth_handler(->(address : Socket::IPAddress) { address.loopback? }) do |handler, _users|
        context = request_context(basic_auth_headers("guest:guest"))
        handler.call(context)
        context.user.should be_nil
      end
    end

    it "logs in on a Unix socket when default_user_only_loopback is disabled" do
      LavinMQ::Config.instance.default_user_only_loopback = false
      with_auth_handler do |handler, _users|
        context = request_context(basic_auth_headers("guest:guest"), Socket::UNIXAddress.new("/tmp/lavinmq-http.sock"))
        handler.call(context)
        context.user.try(&.name).should eq "guest"
      end
    end
  end
end
