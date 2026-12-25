require "../../src/stdlib/openssl_keylog"

class OpenSSL::SSL::Context::Server
  def self.spec_keylog_file(ctx : self) : File?
    @@keylog_lock.synchronize { @@keylog_files[ctx.to_unsafe]? }
  end
end
