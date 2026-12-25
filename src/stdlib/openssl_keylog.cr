require "openssl"

lib LibSSL
  {% if compare_versions(OPENSSL_VERSION, "1.1.1") >= 0 || compare_versions(LIBRESSL_VERSION, "3.4.1") >= 0 %}
    fun ssl_ctx_set_keylog_callback = SSL_CTX_set_keylog_callback(ctx : SSLContext, cb : (SSL, LibC::Char*) ->)
  {% end %}
  fun ssl_get_ssl_ctx = SSL_get_SSL_CTX(ssl : SSL) : SSLContext
end

class OpenSSL::SSL::Context::Server
  # Registry mapping SSL context handles to keylog files.
  # Required because OpenSSL's keylog callback doesn't support user data.
  # Handshakes on other threads read it while a reload builds new contexts
  # or closes the old ones' keylog files.
  @@keylog_files = Hash(LibSSL::SSLContext, File).new
  @@keylog_lock = Mutex.new

  {% if LibSSL.has_method?(:ssl_ctx_set_keylog_callback) %}
    private KEYLOG_CALLBACK = ->(ssl : LibSSL::SSL, line : LibC::Char*) do
      begin
        ssl_ctx = LibSSL.ssl_get_ssl_ctx(ssl).as(LibSSL::SSLContext)
        @@keylog_lock.synchronize do
          if f = @@keylog_files[ssl_ctx]?
            len = LibC.strlen(line)
            str = String.new(len + 1) do |buf|
              buf.copy_from(line, len)
              buf[len] = '\n'.ord.to_u8
              {len + 1, len + 1}
            end
            f.print(str)
          end
        end
      rescue
        # Never unwind a Crystal exception through OpenSSL C frames
      end
    end
  {% end %}

  # Sets the SSL keylog file path for this context. When set, TLS session keys
  # will be logged to this file in NSS Key Log Format, which can be used to
  # decrypt TLS traffic.
  # Pass `nil` to disable key logging.
  # Requires OpenSSL 1.1.1+ or LibreSSL 3.4.1+.
  def keylog_file=(path : String?)
    {% if LibSSL.has_method?(:ssl_ctx_set_keylog_callback) %}
      file = File.open(path, "a").tap(&.sync = true) if path
      old = @@keylog_lock.synchronize do
        prev = @@keylog_files.delete(@handle)
        @@keylog_files[@handle] = file if file
        prev
      end
      old.try { |f| f.close rescue nil }
      if file
        LibSSL.ssl_ctx_set_keylog_callback(@handle, KEYLOG_CALLBACK)
      else
        LibSSL.ssl_ctx_set_keylog_callback(@handle, nil)
      end
    {% else %}
      raise NotImplementedError.new("SSL keylog requires OpenSSL 1.1.1+ or LibreSSL 3.4.1+")
    {% end %}
  end

  # Removes and closes this context's keylog file without mutating the SSL_CTX,
  # so handshakes or connections still using it on other threads cannot race
  # with OpenSSL reading the callback pointer.
  def close_keylog : Nil
    {% if LibSSL.has_method?(:ssl_ctx_set_keylog_callback) %}
      file = @@keylog_lock.synchronize { @@keylog_files.delete(@handle) }
      file.try { |f| f.close rescue nil }
    {% end %}
  end
end
