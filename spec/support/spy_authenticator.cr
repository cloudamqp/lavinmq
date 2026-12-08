# Wraps an authenticator and keeps the password buffer of every login, along
# with a copy of what it held during the call, so specs can check that the
# caller zeroed the buffer afterwards.
class SpyAuthenticator < LavinMQ::Auth::Authenticator
  getter passwords = Array({Bytes, String}).new

  def initialize(@inner : LavinMQ::Auth::Authenticator)
  end

  def authenticate(context : LavinMQ::Auth::Context) : LavinMQ::Auth::BaseUser?
    @passwords << {context.password, String.new(context.password)}
    @inner.authenticate(context)
  end

  def cleanup
    @inner.cleanup
  end
end
