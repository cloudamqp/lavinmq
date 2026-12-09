require "socket"
require "wait_group"
require "json"
require "openssl"
require "./logger"
require "./etcd/lease"

module LavinMQ
  class Etcd
    Log = LavinMQ::Log.for "etcd"

    record Endpoint, host : String, port : Int32, auth : String?, tls : Bool
    record Connection, socket : IO, tcp : TCPSocket, address : String, auth : String?
    record ElectionLeader, election : String, key : String, lease : Int64

    @endpoints : Array(Endpoint)

    def initialize(endpoints = "localhost:2379")
      @endpoints = endpoints.split(',').map { |ep| parse_endpoint(ep) }
    end

    private def parse_endpoint(endpoint) : Endpoint
      uri = endpoint.includes?("://") ? URI.parse(endpoint) : URI.parse("tcp://#{endpoint}")
      auth = uri.user && uri.password ? "Basic #{Base64.strict_encode("#{uri.user}:#{uri.password}")}" : nil
      Endpoint.new uri.host || "localhost", uri.port || 2379, auth, uri.scheme == "https"
    end

    def endpoints
      @endpoints.map { |e| "#{e.host}:#{e.port}" }
    end

    # Sets value if key doesn't exist
    # Return the value that was set or the value that was already stored
    def put_or_get(key, value) : String
      compare = %({"target":"CREATE","key":"#{Base64.strict_encode key}","create_revision":"0"})
      put = %({"requestPut":{"key":"#{Base64.strict_encode key}","value":"#{Base64.strict_encode value}"}})
      get = %({"requestRange":{"key":"#{Base64.strict_encode key}"}})
      request = %({"compare":[#{compare}],"success":[#{put}],"failure":[#{get}]})
      json = post("/v3/kv/txn", request)

      if stored_value = json.dig?("responses", 0, "response_range", "kvs", 0, "value").try &.as_s
        return Base64.decode_string stored_value
      elsif json.dig("responses", 0, "response_put")
        return value
      end

      raise Error.new("key #{key} not set")
    end

    # Like #get, but asks each endpoint once and raises Error when none
    # answers, where #get retries and exits the process. For a lookup when
    # etcd may be gone.
    def get_once(key) : String?
      body = %({"key":"#{Base64.strict_encode key}"})
      @endpoints.shuffle.each do |e|
        address = "#{e.host}:#{e.port}"
        tcp = create_tcp_socket(e.host, e.port)
        begin
          tcp.read_timeout = tcp.write_timeout = 5.seconds
          socket = e.tls ? wrap_with_tls(tcp, e.host) : tcp
          json = post_request(socket, address, e.auth, "/v3/kv/range", body)
          return json.dig?("kvs", 0, "value").try { |v| Base64.decode_string(v.as_s) }
        ensure
          # The TLS wrap may have failed, so close the TCP socket itself
          tcp.close rescue nil
        end
      rescue ex : IO::Error | Error | OpenSSL::SSL::Error
        Log.debug { "Could not read #{key} from #{address}: #{ex.message}" }
      end
      raise Error.new("No etcd endpoint answered")
    end

    # Like #put, but asks each endpoint once and raises Error when none
    # answers, see #get_once
    def put_once(key, value) : Nil
      body = %({"key":"#{Base64.strict_encode key}","value":"#{Base64.strict_encode value}"})
      @endpoints.shuffle.each do |e|
        address = "#{e.host}:#{e.port}"
        tcp = create_tcp_socket(e.host, e.port)
        begin
          tcp.read_timeout = tcp.write_timeout = 5.seconds
          socket = e.tls ? wrap_with_tls(tcp, e.host) : tcp
          post_request(socket, address, e.auth, "/v3/kv/put", body)
          return
        ensure
          tcp.close rescue nil
        end
      rescue ex : IO::Error | Error | OpenSSL::SSL::Error
        Log.debug { "Could not write #{key} to #{address}: #{ex.message}" }
      end
      raise Error.new("No etcd endpoint answered")
    end

    def get(key) : String?
      json = post("/v3/kv/range", %({"key":"#{Base64.strict_encode key}"}))
      if value = json.dig?("kvs", 0, "value").try(&.as_s)
        Base64.decode_string value
      end
    end

    def put(key, value) : String?
      body = %({"key":"#{Base64.strict_encode key}","value":"#{Base64.strict_encode value}","prev_kv":true})
      json = post("/v3/kv/put", body)
      if value = json.dig?("prev_kv", "value")
        Base64.decode_string value.as_s
      end
    end

    def put_if_election_leader(key, value, leader : ElectionLeader) : String?
      compare = %({"target":"LEASE","result":"EQUAL","key":"#{Base64.strict_encode leader.key}","lease":"#{leader.lease}"})
      put = %({"requestPut":{"key":"#{Base64.strict_encode key}","value":"#{Base64.strict_encode value}","prev_kv":true}})
      json = post("/v3/kv/txn", %({"compare":[#{compare}],"success":[#{put}]}))
      raise StaleLeadership.new(leader.election) unless json["succeeded"]?.try(&.as_bool)

      if previous = json.dig?("responses", 0, "response_put", "prev_kv", "value")
        Base64.decode_string previous.as_s
      end
    end

    def del(key) : Int32
      json = post("/v3/kv/deleterange", %({"key":"#{Base64.strict_encode key}"}))
      json.dig?("deleted").try(&.as_s.to_i) || 0
    end

    def watch(key, &)
      body = %({"create_request":{"key":"#{Base64.strict_encode key}"}})
      stream("/v3/watch", body) do |json|
        next if json.dig?("result", "created") == true # "watch created" is first event

        if value = json.dig?("result", "events", 0, "kv", "value")
          yield Base64.decode_string(value.as_s)
        elsif json.dig?("result", "events", 0, "type").try(&.as_s) == "DELETE"
          yield nil
        else
          raise Error.new("Unexpected response: #{json}")
        end
      end
    end

    # Returns {ID, TTL}
    def lease_grant(ttl = 10, id = 0) : Lease
      begin
        json, sent = post_timed("/v3/lease/grant", body: %({"TTL":"#{ttl}","ID":#{id}}))
      rescue LeaseAlreadyExists
        # Add two seconds to the TTL to make sure it has expired before we try again.
        expires_in = lease_ttl(id) + 2
        Log.warn { "Cluster ID #{id.to_s(36)} already leased, waits #{expires_in}s for it to expire" }
        sleep expires_in.seconds
        json, sent = post_timed("/v3/lease/grant", body: %({"TTL":"#{ttl}","ID":#{id}}))
      end
      ttl = json.dig("TTL").as_s.to_i
      id = json.dig("ID").as_s.to_i64
      Lease.grant(self, id, ttl, sent)
    end

    # Returns the TTL and when the request etcd answered was sent.
    # An etcd member holds a keepalive for an unresponsive etcd leader ~7 s,
    # a retry after *timeout* reaches the new leader instead
    def lease_keepalive(id, timeout : Time::Span? = nil) : {Int32, Time::Instant}
      json, sent = post_timed("/v3/lease/keepalive", body: %({"ID":"#{id}"}), read_timeout: timeout)
      if ttl = json.dig?("result", "TTL")
        {ttl.as_s.to_i, sent}
      else
        raise LeaseExpired.new(id)
      end
    end

    # etcd leaves out a TTL of 0, which a lease has in its last second
    def lease_ttl(id) : Int32
      json = post("/v3/lease/timetolive", body: %({"ID":"#{id}"}))
      json["TTL"]?.try(&.as_s.to_i) || 0
    end

    def lease_revoke(id) : Nil
      post("/v3/lease/revoke", body: %({"ID":"#{id}"}))
    end

    # Leader election campaign
    # Returns the leader key and lease when leadership is acquired.
    def election_campaign(name, value, lease = 0i64) : ElectionLeader
      body = %({"name":"#{Base64.strict_encode name}", "value":"#{Base64.strict_encode value}","lease":"#{lease}"})
      json = post("/v3/election/campaign", body: body)
      ElectionLeader.new(name, Base64.decode_string(json.dig("leader", "key").as_s), json.dig("leader", "lease").as_s.to_i64)
    end

    # Campaign for an election
    # Returns when elected leader
    # Returns a `Lease` instance
    def elect(name, value, ttl = 10, id = 0) : Lease
      lease = lease_grant(ttl, id)
      election_campaign(name, value, lease.id)
      lease
    end

    def elect_listen(name, &)
      stream("/v3/election/observe", %({"name":"#{Base64.strict_encode name}"})) do |json|
        if kv = json.dig?("result", "kv")
          if value = kv.dig?("value")
            yield Base64.decode_string(value.as_s)
          else
            yield nil
          end
        else
          raise Error.new("Unexpected election response: '#{json}'")
        end
      end
    end

    private def post(path, body) : JSON::Any
      post_timed(path, body)[0]
    end

    # Also returns when the attempt that got the answer was sent, as `with_tcp`
    # retries: a lease's TTL counts from no earlier than that.
    # A timed out read raises `Error`, so `with_tcp` closes the socket and retries
    private def post_timed(path, body, read_timeout : Time::Span? = nil) : {JSON::Any, Time::Instant}
      with_tcp do |conn|
        conn.tcp.read_timeout = read_timeout # TLS reads go through it too
        begin
          sent = Time.instant
          return {post_request(conn.socket, conn.address, conn.auth, path, body), sent}
        ensure
          conn.tcp.read_timeout = nil
        end
      end
    end

    private def post_request(tcp, address, auth, path, body) : JSON::Any
      send_request(tcp, address, auth, path, body)
      content_length = read_headers(tcp)
      case content_length
      when -1 # chunked response, expect only one chunk
        chunks = read_chunks(tcp)
        parse_json! chunks
      else
        body = read_string(tcp, content_length)
        parse_json! body
      end
    end

    private def stream(path, body, & : JSON::Any -> _)
      with_tcp do |conn|
        post_stream(conn.socket, conn.address, conn.auth, path, body) do |chunk|
          yield chunk
        end
      end
    end

    private def post_stream(tcp, address, auth, path, body, & : JSON::Any -> _)
      send_request(tcp, address, auth, path, body)
      content_length = read_headers(tcp)
      if content_length == -1 # Chunked response
        read_chunks(tcp) do |chunk|
          yield parse_json! chunk
        end
      else
        body = read_string(tcp, content_length)
        yield parse_json! body
      end
    end

    private def read_chunks(tcp, & : String -> _) : Nil
      loop do
        bytesize = read_chunk_size(tcp)
        chunk = read_string(tcp, bytesize)
        tcp.skip(2) # each chunk ends with \r\n
        break if bytesize.zero?
        yield chunk
      end
      response_finished = true
    ensure
      close_socket(tcp) unless response_finished # the server will otherwise keep sending chunks
    end

    private def read_chunks(tcp) : String
      String.build do |str|
        loop do
          bytesize = tcp.read_line.to_i(16)
          IO.copy(tcp, str, bytesize)
          tcp.skip(2) # each chunk ends with \r\n
          break if bytesize.zero?
        end
      end
    rescue ex : IO::Error
      raise Error.new("Read chunked response error", cause: ex)
    end

    def read_string(tcp, content_length) : String
      tcp.read_string(content_length)
    rescue ex : IO::Error
      raise Error.new("Read response error", cause: ex)
    end

    def read_chunk_size(tcp) : Int32
      tcp.read_line.to_i(16)
    rescue ex : IO::Error
      raise Error.new("Read response error", cause: ex)
    end

    private def send_request(tcp : IO, address : String, auth : String?, path : String, body : String)
      tcp << "POST " << path << " HTTP/1.1\r\n"
      tcp << "Host: " << address << "\r\n"
      tcp << "Content-Length: " << body.bytesize << "\r\n"
      tcp << "Authorization: " << auth << "\r\n" if auth
      tcp << "\r\n"
      tcp << body
      tcp.flush
    rescue ex : IO::Error
      raise Error.new("Send request error", cause: ex)
    end

    # Parse response headers, return Content-Length (-1 implies chunked response)
    private def read_headers(tcp) : Int32
      status_line = tcp.read_line
      content_length = 0
      loop do
        case tcp.read_line
        when "Transfer-Encoding: chunked" then content_length = -1
        when /^Content-Length: (\d+)$/    then content_length = $~[1].to_i
        when ""                           then break
        end
      end

      case status_line
      when "HTTP/1.1 200 OK"
      else
        if content_length == -1
          chunks = read_chunks(tcp)
          parse_json! chunks # should raise
          raise Error.new(status_line)
        else
          body = tcp.read_string(content_length)
          parse_json! body # should raise
          raise Error.new(status_line)
        end
      end
      content_length
    rescue ex : IO::Error
      raise Error.new("Read response error", cause: ex)
    end

    @connections = Deque(Connection).new
    @lock = Mutex.new

    private def with_tcp(& : Connection -> _)
      loop do
        conn = @lock.synchronize { @connections.shift? } || connect
        begin
          return yield(conn)
        rescue ex : LeaseAlreadyExists
          raise ex # don't retry
        rescue ex : NoLeader
          raise ex # don't retry when leader is missing
        rescue ex : LeaseNotFound
          raise ex # don't retry, lease needs to be re-created
        rescue ex : Error
          Log.warn { "Service Unavailable at #{conn.address}, #{ex.message}, retrying" }
          close_socket(conn.socket) rescue nil
          sleep 0.1.seconds
        ensure
          release(conn)
        end
      end
    end

    # Out of line: blocks yielded to with_tcp and read_chunks inline their
    # ensure clauses at every exit, and a close on IO dispatches over all IO types
    private def release(conn : Connection) : Nil
      @lock.synchronize { @connections.push(conn) } unless conn.socket.closed?
    end

    private def close_socket(socket : IO) : Nil
      socket.close
    end

    private def connect : Connection
      @endpoints.shuffle.each do |e|
        address = "#{e.host}:#{e.port}"
        tcp_socket = create_tcp_socket(e.host, e.port)
        socket = e.tls ? wrap_with_tls(tcp_socket, e.host) : tcp_socket

        Log.debug { "Connected to #{address}" }
        return Connection.new socket, tcp_socket, address, e.auth
      rescue ex : IO::Error
        Log.debug { "Could not connect to #{address}: #{ex}" }
        next
      end
      Log.fatal { "No etcd endpoint responded" }
      exit 5 # 5th character in the alphabet is E(etcd)
    end

    private def create_tcp_socket(host, port)
      socket = TCPSocket.new(host, port, connect_timeout: 1.seconds)
      socket.sync = false
      socket.read_buffering = true
      socket.keepalive = true
      socket.tcp_keepalive_idle = 5
      socket.tcp_keepalive_count = 3
      socket.tcp_keepalive_interval = 1
      socket
    end

    private def wrap_with_tls(tcp_socket, host)
      ssl_context = OpenSSL::SSL::Context::Client.new
      ssl_socket = OpenSSL::SSL::Socket::Client.new(tcp_socket, context: ssl_context, hostname: host)
      ssl_socket.sync = false
      ssl_socket
    end

    # Parses JSON but raises if there's a error message
    private def parse_json!(str : String) : JSON::Any
      json = JSON.parse(str)
      raise_if_error(json)
      json
    rescue JSON::ParseException
      part = str[0, 96]
      part += "..." if str.size > 96
      raise Error.new("Unexpected response from etcd endpoint: #{part}")
    end

    private def raise_if_error(json)
      # Etcd error formats:
      # - {"error": "..."} or {"error": {"message": "..."}}
      # - {"code": N, "message": "..."} (gRPC-gateway, code 0 = OK, >0 = error)
      #   See https://grpc.io/docs/guides/status-codes/
      error_msg = json.dig?("error", "message").try(&.as_s) ||
                  json["error"]?.try(&.as_s?)
      error_msg ||= json["message"]?.try(&.as_s) if json["code"]?.try(&.as_i).try { |c| c > 0 }
      return unless error_msg
      Log.debug { "etcd error: #{error_msg}" }
      case error_msg
      when "error reading from server: EOF"
        raise IO::EOFError.new(error_msg)
      when "etcdserver: no leader"
        raise NoLeader.new(error_msg)
      when "etcdserver: lease already exists"
        raise LeaseAlreadyExists.new(error_msg)
      when "etcdserver: requested lease not found"
        raise LeaseNotFound.new(error_msg)
      else
        raise Error.new(error_msg)
      end
    end

    class Error < Exception; end

    class NoLeader < Error; end

    class LeaseAlreadyExists < Error; end

    class LeaseNotFound < Error; end

    class StaleLeadership < Error
      def initialize(election_name : String)
        super("Not the leader for election #{election_name}")
      end
    end

    class LeaseExpired < Error
      def initialize(@id : Int64)
        # to_s(16) to match output from etcdctl list lease
        super("Lease #{@id.to_s(16)} expired")
      end
    end
  end
end
