# Black-box FIPS smoke test for LavinMQ.
#
# Verifies that LavinMQ starts, restarts, and serves AMQPS, MQTTS, and HTTPS
# under OpenSSL FIPS mode (e.g. RHEL/EL9 or Amazon Linux 2023 with
# `OPENSSL_FORCE_FIPS_MODE=1` and `update-crypto-policies --set FIPS`).
#
# Exercises:
# - FIPS enforcement self-check (MD5 must be rejected by OpenSSL)
# - RSA-2048 default certs + ECDSA P-256 SNI + mTLS across AMQPS, MQTTS, HTTPS
# - TLS 1.3 and TLS 1.2 FIPS cipher negotiation, plus rejection of non-FIPS
#   ciphers (ChaCha20) and legacy protocols (TLSv1.1)
# - AMQPS auth, durable queue declaration, publish/consume
# - MQTTS auth, retained message publish/subscribe, and restore across restart
# - HTTPS management API, user creation (password hashing), static ETag serving
# - lavinmqctl status over the control socket and error-free broker logs
#
# Usage:
#   make bin/lavinmq bin/lavinmqctl bin/fips-test
#   OPENSSL_FORCE_FIPS_MODE=1 bin/fips-test

require "amqp-client"
require "mqtt-protocol"
require "http/client"
require "openssl"
require "digest/md5"
require "socket"
require "json"
require "base64"
require "file_utils"
require "option_parser"

module FipsTest
  NON_FIPS_CIPHERS = /CHACHA20|RC4|DES|MD5|NULL|EXPORT/i

  class Runner
    @workdir : String
    @data_dir : String
    @certs_dir : String
    @config_path : String
    @control_sock : String
    @log_path : String
    @amqps_port : Int32
    @mqtts_port : Int32
    @https_port : Int32
    @ca_cert : String
    @ca_key : String
    @server_cert : String
    @server_key : String
    @ecdsa_cert : String
    @ecdsa_key : String
    @client_cert : String
    @client_key : String
    @untrusted_cert : String
    @untrusted_key : String
    @process : Process?

    def initialize(@lavinmq : String, @lavinmqctl : String)
      @workdir = File.tempname("lavinmq-fips-test")
      @data_dir = File.join(@workdir, "data")
      @certs_dir = File.join(@workdir, "certs")
      @config_path = File.join(@workdir, "lavinmq.ini")
      @control_sock = File.join(@workdir, "lavinmqctl.sock")
      @log_path = File.join(@workdir, "lavinmq.log")

      @amqps_port = unused_port
      @mqtts_port = unused_port
      @https_port = unused_port

      @ca_cert = File.join(@certs_dir, "ca.pem")
      @ca_key = File.join(@certs_dir, "ca.key")
      @server_cert = File.join(@certs_dir, "server.pem")
      @server_key = File.join(@certs_dir, "server.key")
      @ecdsa_cert = File.join(@certs_dir, "ecdsa.pem")
      @ecdsa_key = File.join(@certs_dir, "ecdsa.key")
      @client_cert = File.join(@certs_dir, "client.pem")
      @client_key = File.join(@certs_dir, "client.key")
      @untrusted_cert = File.join(@certs_dir, "untrusted.pem")
      @untrusted_key = File.join(@certs_dir, "untrusted.key")

      @process = nil
    end

    def run : Nil
      Dir.mkdir_p(@data_dir)
      Dir.mkdir_p(@certs_dir)

      check("OpenSSL FIPS mode active") { verify_fips_active }
      check("Generate FIPS certificates (RSA-2048 + ECDSA P-256 + mTLS)") { generate_certs }
      write_config

      check("Start broker under FIPS") { start_broker }
      check("lavinmqctl status") { verify_lavinmqctl }
      check("TLS 1.3 & 1.2 RSA handshakes on AMQPS, MQTTS, HTTPS") { verify_default_tls }
      check("SNI ECDSA P-256 + mTLS enforcement on AMQPS, MQTTS, HTTPS") { verify_sni_ecdsa_mtls }
      check("Reject non-FIPS cipher (ChaCha20) and legacy TLSv1.1") { verify_rejected_tls }
      check("AMQPS auth, durable queue, publish/consume (TLS 1.3 & 1.2)") { verify_amqps }
      check("MQTTS auth & retained message publish/subscribe") { verify_mqtts_retain }
      check("HTTPS management API, password hashing & static caching") { verify_https_api }

      check("Restart broker & verify retained MQTT + queue recovery") do
        stop_broker
        start_broker
        verify_mqtts_retained_restored
        verify_amqps_queue_restored
      end

      stop_broker
      check("Broker logs free of ERROR/FATAL/Unhandled exception") { verify_logs }
      puts "All FIPS tests passed."
    ensure
      stop_broker rescue nil
      FileUtils.rm_rf(@workdir) if Dir.exists?(@workdir)
    end

    private def check(name : String, &) : Nil
      print "-> #{name} ... "
      STDOUT.flush
      yield
      puts "OK"
    rescue ex
      puts "FAIL"
      if File.exists?(@log_path)
        STDERR.puts "--- lavinmq.log ---"
        STDERR.puts File.read(@log_path)
        STDERR.puts "-------------------"
      end
      raise ex
    end

    private def verify_fips_active : Nil
      Digest::MD5.hexdigest("fips-self-check")
      raise "Expected Digest::MD5 to fail in FIPS mode, but it succeeded"
    rescue OpenSSL::Digest::Error
      # Expected when OpenSSL FIPS provider is active
    end

    private def generate_certs : Nil
      # Root CA (RSA 2048, SHA-256)
      openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
        "-keyout", @ca_key, "-out", @ca_cert, "-days", "1",
        "-subj", "/CN=LavinMQ FIPS Test CA")

      # Default server cert (RSA 2048, SHA-256, SAN=DNS:localhost,IP:127.0.0.1)
      sign_cert(
        newkey: "rsa:2048",
        key_path: @server_key,
        cert_path: @server_cert,
        subj: "/CN=localhost",
        ext: "subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth",
      )

      # SNI server cert (ECDSA P-256, SHA-256, SAN=DNS:ecdsa.localhost)
      ec_param = File.join(@certs_dir, "ecparam.pem")
      openssl("ecparam", "-name", "prime256v1", "-out", ec_param)
      sign_cert(
        newkey: "ec:#{ec_param}",
        key_path: @ecdsa_key,
        cert_path: @ecdsa_cert,
        subj: "/CN=ecdsa.localhost",
        ext: "subjectAltName=DNS:ecdsa.localhost\nextendedKeyUsage=serverAuth",
      )

      # Trusted mTLS client cert (RSA 2048, SHA-256)
      sign_cert(
        newkey: "rsa:2048",
        key_path: @client_key,
        cert_path: @client_cert,
        subj: "/CN=fips-client",
        ext: "extendedKeyUsage=clientAuth",
      )

      # Untrusted self-signed client cert for negative mTLS test
      openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-sha256",
        "-keyout", @untrusted_key, "-out", @untrusted_cert, "-days", "1",
        "-subj", "/CN=untrusted-client")
    end

    private def sign_cert(newkey : String, key_path : String, cert_path : String, subj : String, ext : String) : Nil
      csr = "#{cert_path}.csr"
      ext_file = "#{cert_path}.ext"
      File.write(ext_file, "#{ext}\n")
      openssl("req", "-new", "-newkey", newkey, "-nodes", "-sha256",
        "-keyout", key_path, "-out", csr, "-subj", subj)
      openssl("x509", "-req", "-in", csr, "-CA", @ca_cert, "-CAkey", @ca_key,
        "-CAcreateserial", "-out", cert_path, "-days", "1", "-sha256",
        "-extfile", ext_file)
    end

    private def openssl(*args : String) : Nil
      err = IO::Memory.new
      status = Process.run("openssl", args, output: Process::Redirect::Close, error: err)
      raise "openssl #{args.join(" ")} failed:\n#{err}" unless status.success?
    end

    private def write_config : Nil
      File.write(@config_path, <<-INI)
        [main]
        data_dir = #{@data_dir}
        control_unix_path = #{@control_sock}
        metrics_http_port = -1
        tls_cert = #{@server_cert}
        tls_key = #{@server_key}

        [amqp]
        bind = 127.0.0.1
        port = -1
        tls_port = #{@amqps_port}

        [mqtt]
        bind = 127.0.0.1
        port = -1
        tls_port = #{@mqtts_port}

        [mgmt]
        bind = 127.0.0.1
        port = -1
        tls_port = #{@https_port}

        [sni:ecdsa.localhost]
        tls_cert = #{@ecdsa_cert}
        tls_key = #{@ecdsa_key}
        tls_verify_peer = true
        tls_ca_cert = #{@ca_cert}
        INI
    end

    private def start_broker : Nil
      log_file = File.open(@log_path, "a")
      @process = Process.new(
        @lavinmq,
        ["-c", @config_path],
        output: log_file,
        error: log_file,
      )
      log_file.close

      deadline = Time.instant + 30.seconds
      loop do
        if (proc = @process) && proc.terminated?
          raise "lavinmq exited prematurely with status #{proc.wait.exit_code}"
        end
        begin
          https_request("GET", "/api/overview") do |resp|
            return if resp.status_code == 200
          end
        rescue
          # Not ready yet
        end
        raise "Timed out waiting for lavinmq to become ready" if Time.instant > deadline
        sleep 100.milliseconds
      end
    end

    private def stop_broker : Nil
      return unless proc = @process
      @process = nil
      return if proc.terminated?
      proc.signal(Signal::TERM)
      deadline = Time.instant + 15.seconds
      until proc.terminated?
        if Time.instant > deadline
          proc.signal(Signal::KILL)
          proc.wait
          raise "lavinmq did not shut down within 15s"
        end
        sleep 50.milliseconds
      end
      status = proc.wait
      unless status.success?
        raise "lavinmq exited with non-zero status #{status.exit_code}"
      end
    end

    private def verify_lavinmqctl : Nil
      out_io = IO::Memory.new
      err_io = IO::Memory.new
      status = Process.run(
        @lavinmqctl,
        ["status"],
        env: {"LAVINMQCTL_CONTROL_UNIX_PATH" => @control_sock},
        output: out_io,
        error: err_io,
      )
      raise "lavinmqctl status failed: #{err_io}" unless status.success?
      raise "Unexpected lavinmqctl status output: #{out_io}" unless out_io.to_s.includes?("Version:")
    end

    private def client_tls_context(tls12_only = false, client_cert : String? = nil, client_key : String? = nil) : OpenSSL::SSL::Context::Client
      ctx = OpenSSL::SSL::Context::Client.new
      ctx.ca_certificates = @ca_cert
      ctx.verify_mode = OpenSSL::SSL::VerifyMode::PEER
      ctx.add_options(OpenSSL::SSL::Options::NO_TLS_V1_3) if tls12_only
      if client_cert && client_key
        ctx.certificate_chain = client_cert
        ctx.private_key = client_key
      end
      ctx
    end

    private def assert_tls_handshake(port : Int32, protocol : Symbol, hostname : String, expected_version : String, ctx : OpenSSL::SSL::Context::Client) : Nil
      tcp = TCPSocket.new("127.0.0.1", port, connect_timeout: 5.seconds)
      tcp.read_timeout = 5.seconds
      ssl = OpenSSL::SSL::Socket::Client.new(tcp, ctx, sync_close: true, hostname: hostname)
      begin
        version = ssl.tls_version
        cipher = ssl.cipher
        raise "Expected #{expected_version} on #{protocol} (#{hostname}), got #{version}" unless version == expected_version
        raise "Non-FIPS cipher negotiated on #{protocol}: #{cipher}" if cipher.matches?(NON_FIPS_CIPHERS)

        case protocol
        when :amqp
          ssl.write("AMQP\x00\x00\x09\x01".to_slice)
          ssl.flush
          header = Bytes.new(7)
          ssl.read_fully(header)
          raise "Expected AMQP method frame (type 1), got #{header[0]}" unless header[0] == 1u8
        when :mqtt
          io = MQTT::Protocol::IO.new(ssl)
          mqtt_connect(io, "fips-tls-probe")
          MQTT::Protocol::Disconnect.new.to_io(io)
          io.flush
        when :http
          ssl << "GET /login.html HTTP/1.1\r\nHost: #{hostname}\r\nConnection: close\r\n\r\n"
          ssl.flush
          status_line = ssl.gets
          raise "Expected HTTP 200 on #{hostname}, got #{status_line.inspect}" unless status_line.try &.includes?("200")
        end
      ensure
        ssl.close
      end
    end

    private def assert_tls_rejected(port : Int32, hostname : String, ctx : OpenSSL::SSL::Context::Client) : Nil
      tcp = TCPSocket.new("127.0.0.1", port, connect_timeout: 5.seconds)
      tcp.read_timeout = 3.seconds
      begin
        ssl = OpenSSL::SSL::Socket::Client.new(tcp, ctx, sync_close: true, hostname: hostname)
        begin
          # In TLS 1.3 the server's certificate alert arrives post-handshake on the first read
          buf = Bytes.new(1)
          bytes = ssl.read(buf)
          raise "Expected TLS rejection on port #{port} (#{hostname}), but read #{bytes} bytes" if bytes > 0
        rescue OpenSSL::SSL::Error | IO::Error
          # Expected
        ensure
          ssl.close rescue nil
        end
      rescue OpenSSL::SSL::Error | IO::Error
        # Expected
      ensure
        tcp.close rescue nil
      end
    end

    private def tls_endpoints
      [
        {:amqp, @amqps_port},
        {:mqtt, @mqtts_port},
        {:http, @https_port},
      ]
    end

    private def verify_default_tls : Nil
      tls_endpoints.each do |protocol, port|
        assert_tls_handshake(port, protocol, "localhost", "TLSv1.3", client_tls_context(tls12_only: false))
        assert_tls_handshake(port, protocol, "localhost", "TLSv1.2", client_tls_context(tls12_only: true))
      end
    end

    private def verify_sni_ecdsa_mtls : Nil
      tls_endpoints.each do |protocol, port|
        # Valid client cert against ECDSA P-256 SNI host succeeds on TLS 1.3 and 1.2
        ctx13 = client_tls_context(tls12_only: false, client_cert: @client_cert, client_key: @client_key)
        ctx12 = client_tls_context(tls12_only: true, client_cert: @client_cert, client_key: @client_key)
        assert_tls_handshake(port, protocol, "ecdsa.localhost", "TLSv1.3", ctx13)
        assert_tls_handshake(port, protocol, "ecdsa.localhost", "TLSv1.2", ctx12)

        # Missing client cert is rejected
        assert_tls_rejected(port, "ecdsa.localhost", client_tls_context(tls12_only: true))
        assert_tls_rejected(port, "ecdsa.localhost", client_tls_context(tls12_only: false))

        # Untrusted client cert is rejected
        untrusted = client_tls_context(tls12_only: true, client_cert: @untrusted_cert, client_key: @untrusted_key)
        assert_tls_rejected(port, "ecdsa.localhost", untrusted)
      end
    end

    private def verify_rejected_tls : Nil
      # Unset OPENSSL_FORCE_FIPS_MODE and bypass the system crypto policy on the
      # client so s_client actually offers disallowed ciphers/versions and we
      # verify the FIPS server rejects them with a TLS alert.
      assert_s_client_rejected("-tls1_3", "-ciphersuites", "TLS_CHACHA20_POLY1305_SHA256")
      assert_s_client_rejected("-tls1_1", "-cipher", "DEFAULT:@SECLEVEL=0")
    end

    private def assert_s_client_rejected(*extra_args : String) : Nil
      out_io = IO::Memory.new
      err_io = IO::Memory.new
      status = Process.run(
        "openssl",
        ["s_client", "-connect", "127.0.0.1:#{@https_port}", "-servername", "localhost", *extra_args],
        env: {"OPENSSL_FORCE_FIPS_MODE" => nil, "OPENSSL_CONF" => "/dev/null"},
        input: IO::Memory.new,
        output: out_io,
        error: err_io,
      )
      stderr = err_io.to_s
      if status.success? && out_io.to_s.includes?("Cipher is ") && !out_io.to_s.includes?("Cipher is (NONE)")
        raise "Expected openssl s_client #{extra_args.join(" ")} to be rejected, but handshake succeeded:\n#{out_io}"
      end
      unless stderr.matches?(/alert (handshake failure|protocol version|insufficient security)/i)
        raise "Expected a server TLS alert for #{extra_args.join(" ")}, got:\n#{stderr}"
      end
    end

    private def verify_amqps : Nil
      [false, true].each do |tls12_only|
        ctx = client_tls_context(tls12_only: tls12_only)
        AMQP::Client.start(host: "localhost", port: @amqps_port, user: "guest", password: "guest", tls: ctx) do |conn|
          ch = conn.channel
          q = ch.queue("fips-test-q", durable: true)
          payload = "hello-fips-tls12=#{tls12_only}"
          q.publish_confirm(payload)
          msg = q.get(no_ack: true) || raise "Expected AMQP message, got nil"
          body = msg.body_io.gets_to_end
          raise "Unexpected AMQP body: #{body.inspect}" unless body == payload
        end
      end

      # Leave a persistent message in the durable queue to verify recovery across restart
      AMQP::Client.start(host: "localhost", port: @amqps_port, user: "guest", password: "guest", tls: client_tls_context) do |conn|
        ch = conn.channel
        q = ch.queue("fips-test-q", durable: true)
        q.publish_confirm("persisted-under-fips", props: AMQ::Protocol::Properties.new(delivery_mode: 2u8))
      end
    end

    private def verify_amqps_queue_restored : Nil
      AMQP::Client.start(host: "localhost", port: @amqps_port, user: "guest", password: "guest", tls: client_tls_context) do |conn|
        ch = conn.channel
        q = ch.queue("fips-test-q", durable: true)
        msg = q.get(no_ack: true) || raise "Expected persisted AMQP message after restart, got nil"
        body = msg.body_io.gets_to_end
        raise "Unexpected persisted AMQP body: #{body.inspect}" unless body == "persisted-under-fips"
      end
    end

    private def with_mqtts_io(&) : Nil
      tcp = TCPSocket.new("127.0.0.1", @mqtts_port, connect_timeout: 5.seconds)
      tcp.read_timeout = 5.seconds
      ssl = OpenSSL::SSL::Socket::Client.new(tcp, client_tls_context, sync_close: true, hostname: "localhost")
      io = MQTT::Protocol::IO.new(ssl)
      begin
        yield io
      ensure
        ssl.close rescue nil
      end
    end

    private def mqtt_connect(io : MQTT::Protocol::IO, client_id : String) : Nil
      MQTT::Protocol::Connect.new(
        client_id: client_id,
        clean_session: true,
        keepalive: 30u16,
        username: "guest",
        password: "guest".to_slice,
        will: nil,
      ).to_io(io)
      io.flush
      pkt = MQTT::Protocol::Packet.from_io(io)
      unless pkt.is_a?(MQTT::Protocol::Connack) && pkt.return_code.accepted?
        raise "Expected MQTT Connack(accepted), got #{pkt.inspect}"
      end
    end

    private def verify_mqtts_retain : Nil
      with_mqtts_io do |io|
        mqtt_connect(io, "fips-pub")
        MQTT::Protocol::Publish.new(
          topic: "fips/retained",
          payload: "retained-under-fips".to_slice,
          packet_id: 1u16,
          qos: 1u8,
          retain: true,
          dup: false,
        ).to_io(io)
        io.flush
        ack = MQTT::Protocol::Packet.from_io(io)
        raise "Expected MQTT PubAck, got #{ack.inspect}" unless ack.is_a?(MQTT::Protocol::PubAck)
        MQTT::Protocol::Disconnect.new.to_io(io)
        io.flush
      end

      verify_mqtts_retained_restored
    end

    private def verify_mqtts_retained_restored : Nil
      with_mqtts_io do |io|
        mqtt_connect(io, "fips-sub")
        MQTT::Protocol::Subscribe.new(
          packet_id: 2u16,
          topic_filters: [MQTT::Protocol::Subscribe::TopicFilter.new("fips/retained", 1u8)],
        ).to_io(io)
        io.flush
        suback = MQTT::Protocol::Packet.from_io(io)
        raise "Expected MQTT SubAck, got #{suback.inspect}" unless suback.is_a?(MQTT::Protocol::SubAck)

        pub = MQTT::Protocol::Packet.from_io(io)
        unless pub.is_a?(MQTT::Protocol::Publish) && pub.topic == "fips/retained" && String.new(pub.payload) == "retained-under-fips"
          raise "Expected retained MQTT Publish, got #{pub.inspect}"
        end
        if pid = pub.packet_id
          MQTT::Protocol::PubAck.new(pid).to_io(io)
        end
        MQTT::Protocol::Disconnect.new.to_io(io)
        io.flush
      end
    end

    private def https_request(method : String, path : String, user = "guest", pass = "guest", body : String? = nil, headers : HTTP::Headers? = nil, tls12_only = false, &)
      client = HTTP::Client.new("localhost", @https_port, tls: client_tls_context(tls12_only: tls12_only))
      client.connect_timeout = 5.seconds
      client.read_timeout = 5.seconds
      hdrs = headers ? headers.dup : HTTP::Headers.new
      hdrs["Authorization"] = "Basic #{Base64.strict_encode("#{user}:#{pass}")}"
      hdrs["Content-Type"] = "application/json" if body
      begin
        client.exec(method, path, headers: hdrs, body: body) do |resp|
          yield resp
        end
      ensure
        client.close
      end
    end

    private def verify_https_api : Nil
      # Overview over both TLS 1.3 and TLS 1.2
      [false, true].each do |tls12_only|
        https_request("GET", "/api/overview", tls12_only: tls12_only) do |resp|
          raise "GET /api/overview returned #{resp.status_code}" unless resp.status_code == 200
          overview = JSON.parse(resp.body_io)
          raise "Missing lavinmq_version in overview" unless overview["lavinmq_version"]?
        end
      end

      # User creation exercises password hashing (SHA-256) under FIPS
      https_request("PUT", "/api/users/fips-user", body: %({"password":"fips-secret","tags":"administrator"})) do |resp|
        unless resp.status_code.in?(201, 204)
          raise "PUT /api/users/fips-user returned #{resp.status_code}: #{resp.body_io.gets_to_end}"
        end
      end

      # Authenticate as newly created user
      https_request("GET", "/api/whoami", user: "fips-user", pass: "fips-secret") do |resp|
        raise "GET /api/whoami as fips-user returned #{resp.status_code}" unless resp.status_code == 200
      end

      # Static file serving & conditional caching (Last-Modified unbaked, ETag baked)
      cond_header = https_request("GET", "/login.html") do |resp|
        raise "GET /login.html returned #{resp.status_code}" unless resp.status_code == 200
        resp.body_io.skip_to_end
        if last_modified = resp.headers["Last-Modified"]?
          {"If-Modified-Since", last_modified}
        elsif etag = resp.headers["ETag"]?
          {"If-None-Match", etag}
        else
          raise "Missing Last-Modified or ETag header on /login.html"
        end
      end

      https_request("GET", "/login.html", headers: HTTP::Headers{cond_header[0] => cond_header[1]}) do |resp|
        raise "Expected 304 Not Modified on /login.html with #{cond_header[0]}, got #{resp.status_code}" unless resp.status_code == 304
      end
    end

    private def verify_logs : Nil
      log = File.read(@log_path)
      bad_lines = log.each_line.select(&.matches?(/^[^ ]+ +(ERROR|FATAL) |^Unhandled exception/)).to_a
      unless bad_lines.empty?
        raise "Found error lines in lavinmq.log:\n#{bad_lines.join("\n")}"
      end
    end

    private def unused_port : Int32
      server = TCPServer.new("127.0.0.1", 0)
      port = server.local_address.port
      server.close
      port
    end
  end
end

lavinmq = "bin/lavinmq"
lavinmqctl = "bin/lavinmqctl"

OptionParser.parse do |parser|
  parser.banner = "Usage: fips-test [options]"
  parser.on("--lavinmq=PATH", "Path to lavinmq binary (default: bin/lavinmq)") { |p| lavinmq = p }
  parser.on("--lavinmqctl=PATH", "Path to lavinmqctl binary (default: bin/lavinmqctl)") { |p| lavinmqctl = p }
  parser.on("-h", "--help", "Show this help") do
    puts parser
    exit 0
  end
end

FipsTest::Runner.new(lavinmq, lavinmqctl).run
