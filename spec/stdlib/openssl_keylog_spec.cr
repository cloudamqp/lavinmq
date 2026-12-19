require "spec"
require "../../src/stdlib/openssl_keylog"

describe OpenSSL::SSL::Context::Server do
  describe "#keylog_file=" do
    it "logs TLS keys during handshake" do
      keylog_path = File.tempname("keylog", ".txt")
      begin
        ctx = OpenSSL::SSL::Context::Server.new
        ctx.certificate_chain = "spec/resources/server_certificate.pem"
        ctx.private_key = "spec/resources/server_key.pem"
        ctx.keylog_file = keylog_path

        tcp_server = TCPServer.new("localhost", 0)
        port = tcp_server.local_address.port

        done = Channel(Nil).new

        spawn do
          client_ctx = OpenSSL::SSL::Context::Client.new
          client_ctx.verify_mode = OpenSSL::SSL::VerifyMode::NONE
          tcp = TCPSocket.new("localhost", port)
          ssl = OpenSSL::SSL::Socket::Client.new(tcp, client_ctx)
          ssl.sync = true
          ssl.puts "hello"
          ssl.gets
          ssl.close
          tcp.close
          done.send nil
        end

        tcp_client = tcp_server.accept
        ssl_client = OpenSSL::SSL::Socket::Server.new(tcp_client, ctx)
        ssl_client.gets.should eq "hello"
        ssl_client.puts "world"
        ssl_client.close
        tcp_client.close
        tcp_server.close

        done.receive

        content = File.read(keylog_path)
        content.should_not be_empty
        content.should contain("CLIENT_HANDSHAKE_TRAFFIC_SECRET")
      ensure
        ctx.try(&.keylog_file=(nil))
        File.delete?(keylog_path)
      end
    end

    it "logs TLS keys for multiple SNI hosts to same file without interleaving" do
      keylog_path = File.tempname("keylog_shared", ".txt")
      begin
        # Default context
        default_ctx = OpenSSL::SSL::Context::Server.new
        default_ctx.certificate_chain = "spec/resources/server_certificate.pem"
        default_ctx.private_key = "spec/resources/server_key.pem"
        default_ctx.keylog_file = keylog_path

        # SNI context for "localhost"
        sni_ctx = OpenSSL::SSL::Context::Server.new
        sni_ctx.certificate_chain = "spec/resources/server_certificate.pem"
        sni_ctx.private_key = "spec/resources/server_key.pem"
        sni_ctx.keylog_file = keylog_path

        default_ctx.on_server_name do |hostname|
          hostname == "localhost" ? sni_ctx : nil
        end

        tcp_server = TCPServer.new("localhost", 0)
        port = tcp_server.local_address.port

        done = Channel(Nil).new(2)

        # Spawn two concurrent clients
        2.times do
          spawn do
            client_ctx = OpenSSL::SSL::Context::Client.new
            client_ctx.verify_mode = OpenSSL::SSL::VerifyMode::NONE
            tcp = TCPSocket.new("localhost", port)
            ssl = OpenSSL::SSL::Socket::Client.new(tcp, client_ctx, hostname: "localhost")
            ssl.sync = true
            ssl.puts "hello"
            ssl.gets
            ssl.close
            tcp.close
            done.send nil
          end
        end

        # Accept two connections
        2.times do
          tcp_client = tcp_server.accept
          spawn do
            ssl_client = OpenSSL::SSL::Socket::Server.new(tcp_client, default_ctx)
            ssl_client.gets
            ssl_client.puts "world"
            ssl_client.close
            tcp_client.close
          end
        end

        2.times { done.receive }
        tcp_server.close

        content = File.read(keylog_path)
        content.should_not be_empty
        content.should contain("CLIENT_HANDSHAKE_TRAFFIC_SECRET")

        # Verify no interleaved/empty lines - each line should match NSS keylog format
        lines = content.split("\n")
        lines.each do |line|
          next if line.empty? # last line after final newline
          line.should match(/^[A-Z_0-9]+ [0-9a-f]+ [0-9a-f]+$/)
        end
      ensure
        default_ctx.try(&.keylog_file=(nil))
        sni_ctx.try(&.keylog_file=(nil))
        File.delete?(keylog_path)
      end
    end
  end

  describe "#close_keylog" do
    it "closes the keylog file and leaves the context usable for in-flight handshakes" do
      keylog_path = File.tempname("keylog_close", ".txt")
      begin
        ctx = OpenSSL::SSL::Context::Server.new
        ctx.certificate_chain = "spec/resources/server_certificate.pem"
        ctx.private_key = "spec/resources/server_key.pem"
        ctx.keylog_file = keylog_path

        file = OpenSSL::SSL::Context::Server.class_keylog_file(ctx).should_not be_nil
        file.closed?.should be_false

        ctx.close_keylog
        file.closed?.should be_true
        OpenSSL::SSL::Context::Server.class_keylog_file(ctx).should be_nil

        # A handshake still running with the swapped-out context must succeed
        # without raising inside the OpenSSL keylog callback
        tcp_server = TCPServer.new("127.0.0.1", 0)
        done = Channel(Exception?).new(1)
        spawn do
          client_ctx = OpenSSL::SSL::Context::Client.new
          client_ctx.verify_mode = OpenSSL::SSL::VerifyMode::NONE
          tcp = TCPSocket.new("127.0.0.1", tcp_server.local_address.port)
          ssl = OpenSSL::SSL::Socket::Client.new(tcp, client_ctx, sync_close: true)
          ssl.puts "hello"
          ssl.flush
          ssl.gets.should eq "world"
          ssl.close
          done.send nil
        rescue ex
          done.send ex
        end

        tcp_client = tcp_server.accept
        ssl_client = OpenSSL::SSL::Socket::Server.new(tcp_client, ctx, sync_close: true)
        ssl_client.gets.should eq "hello"
        ssl_client.puts "world"
        ssl_client.flush
        ssl_client.close
        tcp_server.close
        done.receive.should be_nil

        File.read(keylog_path).should be_empty
      ensure
        ctx.try &.close_keylog
        File.delete?(keylog_path)
      end
    end

    it "is safe while handshakes run on another thread" do
      keylog_path = File.tempname("keylog_mt", ".txt")
      server = TCPServer.new("127.0.0.1", 0)
      port = server.local_address.port
      make_ctx = -> do
        ctx = OpenSSL::SSL::Context::Server.new
        ctx.certificate_chain = "spec/resources/server_certificate.pem"
        ctx.private_key = "spec/resources/server_key.pem"
        ctx.keylog_file = keylog_path
        ctx
      end
      current = Atomic(OpenSSL::SSL::Context::Server).new(make_ctx.call)
      errors = Channel(Exception).new(40)
      worker = Fiber::ExecutionContext::Concurrent.new("keylog-handshake-spec")
      accepted = Channel(Nil).new(1)

      worker.spawn do
        40.times do
          socket = server.accept
          ctx = current.get
          begin
            ssl = OpenSSL::SSL::Socket::Server.new(socket, ctx, sync_close: true)
            ssl.gets
            ssl.puts "ok"
            ssl.flush
            ssl.close
          rescue ex
            errors.send(ex)
            socket.close rescue nil
          end
        end
      ensure
        accepted.send nil
      end

      client_ctx = OpenSSL::SSL::Context::Client.new
      client_ctx.verify_mode = OpenSSL::SSL::VerifyMode::NONE
      clients_done = Channel(Exception?).new(1)
      Fiber::ExecutionContext::Isolated.new("keylog-client-spec") do
        40.times do
          tcp = TCPSocket.new("127.0.0.1", port)
          ssl = OpenSSL::SSL::Socket::Client.new(tcp, client_ctx, sync_close: true)
          ssl.puts "hi"
          ssl.flush
          ssl.gets
          ssl.close
        end
        clients_done.send nil
      rescue ex
        clients_done.send ex
      end

      30.times do
        next_ctx = make_ctx.call
        old = current.swap(next_ctx)
        old.close_keylog
        Fiber.yield
      end

      if ex = clients_done.receive
        raise ex
      end
      accepted.receive
      select
      when ex = errors.receive
        raise ex
      else
      end

      content = File.read(keylog_path)
      content.should_not be_empty
      content.each_line do |line|
        next if line.empty?
        line.should match(/^[A-Z_0-9]+ [0-9a-f]+ [0-9a-f]+$/)
      end
    ensure
      server.try &.close rescue nil
      current.try(&.get.close_keylog)
      keylog_path.try { |p| File.delete?(p) }
    end
  end
end

class OpenSSL::SSL::Context::Server
  def self.class_keylog_file(ctx : self) : File?
    @@keylog_lock.synchronize { @@keylog_files[ctx.to_unsafe]? }
  end
end
