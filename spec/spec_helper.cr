require "log"
Log.setup_from_env(default_level: :error)

Signal::SEGV.reset # Let the OS generate a coredump

class Log
  def self.setup
    # noop, don't override during spec
  end

  def self.setup(level : Severity, backend : Backend)
    # noop, don't override during spec
  end
end

require "spec"
require "file_utils"
require "../src/lavinmq/config" # have to be required first
require "../src/lavinmq/server"
require "../src/lavinmq/amqp/server"
require "../src/lavinmq/mqtt/server"
require "../src/lavinmq/http/http_server"
require "../src/lavinmq/http/metrics_server"
require "../src/lavinmq/standalone_runner"
require "../src/lavinmq/launcher"
require "../src/lavinmq/amqp_client_patches"
require "http/client"
require "amqp-client"
require "./support/*"

LavinMQ::GCPauseRecorder.install

# Applies the spec config defaults. Inherits the current per-example data dir
# (set by the `around_each` hook below) rather than hardcoding one, so a custom
# Config passed to `with_amqp_server`/mtls still ends up in the same dir that
# the hook created and cleans up.
def init_config(config = LavinMQ::Config.instance)
  config.data_dir = LavinMQ::Config.instance.data_dir
  config.segment_size = 512 * 1024
  config.consumer_timeout_loop_interval = 1
  config
end

# Servers created outside an example (at describe level) use this dir. It's
# unique per process, as `make test` runs several spec processes in parallel.
DEFAULT_SPEC_DATA_DIR = File.tempname("lavinmq", "spec")
at_exit { FileUtils.rm_rf DEFAULT_SPEC_DATA_DIR }
LavinMQ::Config.instance.data_dir = DEFAULT_SPEC_DATA_DIR
init_config

# Run the specs on several threads, to catch races, when LAVINMQ_WORKERS (or,
# as for the server, CRYSTAL_WORKERS) is set
SPEC_WORKERS = (ENV["LAVINMQ_WORKERS"]? || ENV["CRYSTAL_WORKERS"]?).try(&.to_i)
if workers = SPEC_WORKERS
  LavinMQ::Launcher.resize_default_execution_context(workers)
end

# Specs that start a Launcher use a fresh Config, whose `workers` doesn't come
# from the environment, and would resize the context for the rest of the run
class LavinMQ::Launcher
  private def resize_default_execution_context
    previous_def unless SPEC_WORKERS
  end
end

# Allow creating custom config objects for specs
module LavinMQ
  class Config
    def initialize(@io : IO = STDERR)
    end

    def self.instance=(instance)
      @@instance = instance
    end
  end
end

class LavinMQ::Server
  # Spec-only protocol/HTTP servers, lazily built on first access. The block
  # helpers below only yield the `Server`, so specs can resolve (and create on
  # demand) them from just the server without a global registry. The references
  # are collected with the (fresh per-spec) server, so no cleanup is needed.
  getter(amqp_server : LavinMQ::AMQP::Server) { LavinMQ::AMQP::Server.new(self, @config) }
  getter(mqtt_server : LavinMQ::MQTT::Server) { LavinMQ::MQTT::Server.new(self, @config) }
  getter(http_server : LavinMQ::HTTP::Server) { LavinMQ::HTTP::Server.new(self, amqp_server, mqtt_server, spec_runner) }

  # Close the spec-built servers (if any) before tearing down the stores, so
  # specs only have to close the server they were handed. HTTP first, since it
  # holds references to the protocol servers (matches BrokerService#close_servers order).
  def close
    @http_server.try &.close
    @amqp_server.try &.close
    @mqtt_server.try &.close
    previous_def
  end

  # Closes the stores but leaves the protocol servers listening, for specs that
  # reopen the stores with `restart_server`.
  def stop
    return if @closed.swap(true)
    close_log_exchange
    @vhosts.stop_links
    @persister.close
    @vhosts.close
    @replicator.try &.clear
    @authenticator.cleanup
    Fiber.yield
  end

  # Tear down the protocol servers so the next `#amqp_server`/`#mqtt_server`
  # access lazily builds a fresh one (used across a spec restart).
  def reset_protocol_servers_for_specs
    @amqp_server.try &.close
    @mqtt_server.try &.close
    @amqp_server = nil
    @mqtt_server = nil
  end

  def restart_stores_for_specs
    stop
    Dir.mkdir_p @data_dir
    LavinMQ::Schema.verify(@data_dir, @replicator)
    @persister = LavinMQ::Persister.new(@data_dir)
    @users = LavinMQ::Auth::UserStore.new(@data_dir, @replicator)
    @authenticator = LavinMQ::Auth::Chain.create(@config, @users)
    @vhosts = LavinMQ::VHostStore.new(@data_dir, @users, @replicator, @persister)
    @parameters = LavinMQ::ParameterStore(LavinMQ::Parameter).new(@data_dir, "parameters.json", @replicator)
    apply_parameter
    start_log_exchange
    @closed.set(false)
    Fiber.yield
  end
end

# Stands in for ClientListeners: accepts on listeners a spec binds and hands
# the connections to the server, until the server closes
module SpecListeners
  @spec_listeners = Array({Socket::Server, OpenSSL::SSL::Context::Server?}).new
  @spec_listeners_lock = Mutex.new

  def serve_for_specs(socket : Socket::Server, tls : OpenSSL::SSL::Context::Server? = nil) : Nil
    @spec_listeners_lock.synchronize { @spec_listeners << {socket, tls} }
    spawn(name: "spec listener #{socket.local_address}") do
      LavinMQ::AcceptLoop.each(socket, "Spec listener") { |client| accept(client.as(Socket), tls) }
    end
  end

  def serve_for_specs(host : String, port : Int32, tls : OpenSSL::SSL::Context::Server? = nil) : Socket::IPAddress
    socket = TCPServer.new(host, port)
    serve_for_specs(socket, tls)
    socket.local_address
  end

  def spec_listeners
    @spec_listeners_lock.synchronize { @spec_listeners.dup }
  end

  private def close_spec_listeners : Nil
    spec_listeners.each { |socket, _| socket.close rescue nil }
  end
end

abstract class LavinMQ::ProtocolServer
  include SpecListeners

  # Listed like the listeners ClientListeners hands over
  def serve_for_specs(socket : Socket::Server, tls : OpenSSL::SSL::Context::Server? = nil) : Nil
    adopt(socket)
    super
  end

  def close
    previous_def
    close_spec_listeners
  end
end

class LavinMQ::HTTP::Server
  include SpecListeners

  def close
    previous_def
    close_spec_listeners
  end
end

# The open TCP listeners a spec serves *server* on, to serve its replacement
# on the same ports after a restart
private def spec_tcp_listeners(server : LavinMQ::ProtocolServer)
  server.spec_listeners.compact_map do |socket, tls|
    {socket.local_address, tls} if socket.is_a?(TCPServer) && !socket.closed?
  end
end

# The restart only just closed the listener on this port, and binding it again
# right away sometimes fails with "Address already in use" on macOS, so retry
# for a while. The port must stay the same, as specs may hold URLs to it.
private def rebind_tcp(address : Socket::IPAddress) : TCPServer
  deadline = Time.instant + 5.seconds
  loop do
    return TCPServer.new(address.address, address.port)
  rescue ex : Socket::BindError
    raise ex if Time.instant >= deadline
    sleep 10.milliseconds
  end
end

# Lets a spec hold the publish confirm loop's drain, so what happens before
# the data is durable can be observed
class LavinMQ::Persister
  class_property drain_gate : ::Channel(Nil)? = nil

  private def drain : Nil
    @@drain_gate.try &.receive?
    previous_def
  end
end

# Holds the persister's drains until the block returns or #release_drain is
# called with the gate it yields
def with_drain_held(&)
  gate = ::Channel(Nil).new
  LavinMQ::Persister.drain_gate = gate
  begin
    yield gate
  ensure
    release_drain(gate)
  end
end

# This releases one drain. The persister can finish it after step_drain returns.
def step_drain(gate : ::Channel(Nil)) : Nil
  gate.send(nil)
end

# A timed out example releases its gate when it ends, and must not release
# the gate a later example holds
def release_drain(gate : ::Channel(Nil)) : Nil
  LavinMQ::Persister.drain_gate = nil if LavinMQ::Persister.drain_gate.same?(gate)
  gate.close
end

def restart_server(server : LavinMQ::Server)
  # Read the raw ivars (not the lazy getters) so we don't build a frontend a
  # spec never had just to capture its state.
  amqp_listeners = server.@amqp_server.try { |amqp| spec_tcp_listeners(amqp) }
  mqtt_listeners = server.@mqtt_server.try { |mqtt| spec_tcp_listeners(mqtt) }

  server.reset_protocol_servers_for_specs
  server.restart_stores_for_specs

  amqp_listeners.try &.each { |address, tls| server.amqp_server.serve_for_specs(rebind_tcp(address), tls) }
  mqtt_listeners.try &.each { |address, tls| server.mqtt_server.serve_for_specs(rebind_tcp(address), tls) }
  Fiber.yield
end

def with_stats_interval(ms : Int32, &)
  cfg = LavinMQ::Config.instance
  orig = cfg.stats_interval
  begin
    cfg.stats_interval = ms
    yield
  ensure
    cfg.stats_interval = orig
  end
end

def with_datadir(&)
  data_dir = File.tempname("lavinmq", "spec")
  Dir.mkdir_p data_dir
  yield data_dir
ensure
  FileUtils.rm_rf data_dir if data_dir
end

def with_channel(s : LavinMQ::Server, file = __FILE__, line = __LINE__, **args, &)
  name = "lavinmq-spec-#{file}:#{line}"
  # Nagle would hold a request sent after an unanswered frame until the server's delayed ACK
  args = {port: amqp_port(s), name: name, tcp: AMQP::Client::TCPConfig.new(nodelay: true)}.merge(args)
  conn = AMQP::Client.new(**args).connect
  ch = conn.channel
  yield ch
ensure
  conn.try &.close(no_wait: false)
end

def amqp_port(s)
  s.amqp_server.@listeners.select(TCPServer).first.local_address.port
end

def amqp_tls_port(s)
  s.amqp_server.spec_listeners.find! { |socket, tls| tls && socket.is_a?(TCPServer) }[0]
    .as(TCPServer).local_address.port
end

def with_raw_amqp_connection(s, heartbeat = 0_u16, &)
  io = TCPSocket.new("localhost", amqp_port(s))
  io.read_timeout = 5.seconds
  # Frames are written in pieces, which Nagle would hold until the server's delayed ACK
  io.tcp_nodelay = true

  io.write AMQ::Protocol::PROTOCOL_START_0_9_1.to_slice
  io.flush
  stream = AMQ::Protocol::Stream.new(io)
  stream.next_frame.as(AMQ::Protocol::Frame::Connection::Start)
  response = "\u0000guest\u0000guest"
  io.write_bytes(AMQ::Protocol::Frame::Connection::StartOk.new(
    AMQ::Protocol::Table.new, "PLAIN", response, ""),
    IO::ByteFormat::NetworkEndian)
  io.flush
  tune = stream.next_frame.as(AMQ::Protocol::Frame::Connection::Tune)
  io.write_bytes AMQ::Protocol::Frame::Connection::TuneOk.new(
    channel_max: tune.channel_max, frame_max: tune.frame_max, heartbeat: heartbeat),
    IO::ByteFormat::NetworkEndian
  io.write_bytes AMQ::Protocol::Frame::Connection::Open.new("/"), IO::ByteFormat::NetworkEndian
  io.flush
  stream.next_frame.as(AMQ::Protocol::Frame::Connection::OpenOk)

  yield io, stream
ensure
  io.try &.close
end

# Enables the PROXY protocol with the default user limited to loopback. The config is reset after each example.
def with_proxy_protocol(trusted_sources = Array(LavinMQ::IPMatcher).new, &)
  config = LavinMQ::Config.instance
  config.default_user_only_loopback = true
  config.tcp_proxy_protocol = true
  config.proxy_protocol_trusted_sources = trusted_sources
  yield
end

# Poll interval for the wait_for/should_eventually loops below. We sleep
# (rather than busy-spinning with Fiber.yield) so the polling fiber blocks on
# an event-loop timer instead of re-enqueueing itself every round. A tight
# `loop { Fiber.yield }` keeps the run queue non-empty, so the event loop is
# only ever polled non-blocking while the CPU spins at 100%; on slower/contended
# runners (e.g. macOS CI) that starves the IO-bound server fibers and makes the
# work we're waiting for crawl past the timeout. Sleeping frees the CPU for them.
private WAIT_FOR_INTERVAL = 1.millisecond

# Default timeout for the wait_for/should_eventually polling helpers. Matched to
# the per-example timeout (SPEC_TIMEOUT) so the example-level timeout is the real
# cap on a stuck spec rather than a second, tighter, less-informative deadline
# that fires first and turns legitimately-slow-but-correct work on a loaded
# runner (e.g. macOS CI re-establishing connections) into spurious "Execution
# expired" failures. Polling returns as soon as the condition holds, so this
# costs nothing on success. "slow"-tagged examples that genuinely need to wait
# longer use explicit sleeps/timeouts, not this default. Pass an explicit,
# shorter timeout only when *not* observing something within a bound is the test.
private WAIT_FOR_TIMEOUT = 15.seconds

def should_eventually(expectation, timeout = WAIT_FOR_TIMEOUT, file = __FILE__, line = __LINE__, &)
  sec = Time.instant
  loop do
    sleep WAIT_FOR_INTERVAL
    begin
      yield.should(expectation, file: file, line: line)
      return
    rescue ex
      raise ex if Time.instant - sec > timeout
    end
  end
end

def wait_for(timeout = WAIT_FOR_TIMEOUT, file = __FILE__, line = __LINE__, &)
  sec = Time.instant
  loop do
    sleep WAIT_FOR_INTERVAL
    res = yield
    return res if res
    break if Time.instant - sec > timeout
  end
  fail "Execution expired", file: file, line: line
end

# Receives from *channel*, also once it's closed, or fails with *message*
def await(channel : Channel, message : String, within = 5.seconds, file = __FILE__, line = __LINE__)
  select
  when value = channel.receive?
    value
  when timeout(within)
    fail message, file: file, line: line
  end
end

# The next value on *channel*, or nil if none arrives within *span*
def receive_within(channel : Channel(T), span : Time::Span) : T? forall T
  select
  when value = channel.receive
    value
  when timeout(span)
    nil
  end
end

# Lowers the soft limit on open files to 0 until the block returns, so that
# opening another file or socket fails with EMFILE, while open ones still work.
# Unlike a limit at the lowest free descriptor, it holds when a descriptor is
# closed meanwhile, like a closed server's stats loop closing its statm file
# when it wakes up. Waits in the block need a shorter timeout than the spec, as
# a spec that times out never returns from the block, which would leave the
# limit lowered for the specs after it.
def without_free_file_descriptors(&)
  rlimit = uninitialized LibC::Rlimit
  raise RuntimeError.from_errno("getrlimit") unless LibC.getrlimit(LibC::RLIMIT_NOFILE, pointerof(rlimit)) == 0
  original = rlimit.rlim_cur
  rlimit.rlim_cur = typeof(original).new(0)
  raise RuntimeError.from_errno("setrlimit") unless LibC.setrlimit(LibC::RLIMIT_NOFILE, pointerof(rlimit)) == 0
  begin
    yield
  ensure
    rlimit.rlim_cur = original
    LibC.setrlimit(LibC::RLIMIT_NOFILE, pointerof(rlimit))
  end
end

def with_amqp_server(tls = false, replicator = nil,
                     config = LavinMQ::Config.instance,
                     ktls = false,
                     authenticator : LavinMQ::Auth::Authenticator? = nil,
                     extra_tls_listener = false,
                     file = __FILE__, line = __LINE__, & : LavinMQ::Server -> Nil)
  LavinMQ::Config.instance = init_config(config)
  tcp_server = TCPServer.new("localhost", ENV.has_key?("NATIVE_PORTS") ? 5672 : 0)
  s = LavinMQ::Server.new(config, replicator, authenticator)
  amqp_server = s.amqp_server
  begin
    if tls
      ctx = OpenSSL::SSL::Context::Server.new
      ctx.certificate_chain = "spec/resources/server_certificate.pem"
      ctx.private_key = "spec/resources/server_key.pem"
      {% if OpenSSL::SSL::Options.has_constant?(:ENABLE_KTLS) %}
        ctx.add_options(OpenSSL::SSL::Options::ENABLE_KTLS) if ktls
      {% end %}
      amqp_server.serve_for_specs(tcp_server, ctx)
    else
      amqp_server.serve_for_specs(tcp_server)
    end
    if extra_tls_listener
      ctx = OpenSSL::SSL::Context::Server.new
      ctx.certificate_chain = "spec/resources/server_certificate.pem"
      ctx.private_key = "spec/resources/server_key.pem"
      amqp_server.serve_for_specs("localhost", 0, ctx)
    end
    Fiber.yield
    yield s
  ensure
    # A closed queue indicates that something failed that shouldn't. However, the error may be
    # silent and not causing a spec to fail. It's not even sure that the failing queue is related
    # to what the spec tests, but by failing on closed queues we may find bugs.
    # If a queue is supposed to be closed, it should be deleted in the end of the spec.

    # We yield a few times (if necessary) to make sure things has really settled, e.g.
    # everything has been cleaned up after a `with_channel` inside the `with_amqp_server`.
    closed_queues = 3.times do
      Fiber.yield
      queues = s.vhosts.flat_map { |_, vhost| vhost.queues.select &.closed? }
      break if queues.empty?
      queues
    end
    if closed_queues && !closed_queues.empty?
      msg = "Closed queues detected: #{closed_queues.map(&.name).join(", ")}\n\n" \
            "If they should be closed, please delete them in the end of the spec."
      raise Spec::AssertionFailed.new(msg, file, line)
    end
    s.close # also closes the protocol servers held by `s`
  end
end

# Every method a Clustering::Replication::Replicator must answer, doing nothing. Specs that
# need one behaviour subclass this and override that single method.
class NoOpReplicator
  include LavinMQ::Clustering::Replication::Replicator

  def register_file(path : String)
  end

  def register_file(file : File)
  end

  def register_file(mfile : MFile)
  end

  def replace_file(path : String)
  end

  def replace_file(mfile : MFile)
  end

  def append(path : String, pos : Int, length : Int)
  end

  def append_value(path : String, value : UInt32 | Int32, offset : Int64)
  end

  def append_bytes(path : String, bytes : Bytes, offset : Int64)
  end

  def delete_file(path : String)
  end

  def delete_dir(path : String)
  end

  def followers : Array(LavinMQ::Clustering::Replication::Follower)
    Array(LavinMQ::Clustering::Replication::Follower).new
  end

  def syncing_followers : Array(LavinMQ::Clustering::Replication::Follower)
    Array(LavinMQ::Clustering::Replication::Follower).new
  end

  def all_followers : Array(LavinMQ::Clustering::Replication::Follower)
    Array(LavinMQ::Clustering::Replication::Follower).new
  end

  def isr_dirty? : Bool
    false
  end

  def flush_isr : Nil
  end

  def wait_for_followers : Nil
  end

  def request_fsync(paths : Enumerable(String)) : Nil
  end

  def request_syncfs : Nil
  end

  def close
  end

  def clear
  end

  def password : String
    ""
  end
end

# Replicating a delete fails, as once leadership is lost
class StaleDeleteReplicator < NoOpReplicator
  def delete_file(path : String)
    raise LavinMQ::Clustering::Coordinator::StaleLeadership.new("Not the leader (spec)")
  end
end

def with_http_server(authenticator : LavinMQ::Auth::Authenticator? = nil,
                     replicator = nil,
                     extra_tls_listener = false,
                     file = __FILE__, line = __LINE__, &)
  with_amqp_server(replicator: replicator, authenticator: authenticator,
    extra_tls_listener: extra_tls_listener, file: file, line: line) do |s|
    h = s.http_server
    addr = h.serve_for_specs("127.0.0.1", ENV.has_key?("NATIVE_PORTS") ? 15672 : 0)
    Fiber.yield
    yield({HTTPSpecHelper.new(addr), s})
    # the HTTP and protocol servers are closed when the outer `with_amqp_server` closes `s`
  end
end

def serve_metrics(amqp_server, &)
  h = LavinMQ::HTTP::MetricsServer.new(spec_runner, amqp_server)
  begin
    addr = h.bind_tcp("127.0.0.1", ENV.has_key?("NATIVE_PORTS") ? 15692 : 0)
    spawn(name: "metrics listen") { h.listen }
    Fiber.yield
    yield HTTPSpecHelper.new(addr)
  ensure
    h.close
  end
end

# Overwrites a value in a file, also seen by a store that has it mapped. Used
# to make message data unreadable, and readable again.
def write_at(path : String, pos : Int, value) : Nil
  File.open(path, "r+") do |f|
    f.seek(pos)
    f.write_bytes(value)
  end
end

def with_metrics_server(file = __FILE__, line = __LINE__, &)
  with_amqp_server(file: file, line: line) do |s|
    serve_metrics(s) do |http|
      yield({http, s})
    end
  end
end

def with_follower_metrics_server(&)
  # Without a broker, the same as on a follower
  serve_metrics(nil) do |http|
    yield http
  end
end

# A runner for what only reads its cluster status and metrics
def spec_runner : LavinMQ::StandaloneRunner
  LavinMQ::StandaloneRunner.new
end

# What a BrokerService that a spec stands in for is made with: it's never bound
def spec_service_args : {LavinMQ::Config, LavinMQ::Runner}
  {LavinMQ::Config.new, spec_runner}
end

# A broker service with lifecycle callbacks and no client listeners.
class SpecService < LavinMQ::BrokerService
  setter on_start : LavinMQ::Clustering::Replication::Replicator? -> Nil
  property on_finish_startup : Proc(Nil)? = nil
  property on_stop : Proc(Nil)? = nil
  property on_forward : Proc(Nil)? = nil
  property on_hold : Proc(Nil)? = nil

  def initialize(&@on_start : LavinMQ::Clustering::Replication::Replicator? -> Nil)
    super(*spec_service_args)
  end

  def forward(leader : LavinMQ::Clustering::Replication::Client::Leader) : Nil
    @on_forward.try &.call
  end

  def hold : Nil
    @on_hold.try &.call
  end

  def start(replicator : LavinMQ::Clustering::Replication::Replicator?, & : ->) : Nil
    @on_start.call(replicator)
    yield
    @on_finish_startup.try &.call
  end

  def stop_broker : Nil
    @on_stop.try &.call
  end

  def close : Nil
  end
end

# A runner with only the replication client's metrics
private class ClientMetricsRunner < LavinMQ::Runner
  def initialize(@client : LavinMQ::Clustering::Replication::Client)
  end

  def run(service : LavinMQ::BrokerService) : Nil
  end

  def shutdown(service : LavinMQ::BrokerService) : Nil
  end

  def write_metrics(writer) : Nil
    @client.write_metrics(writer)
  end
end

def serve_follower_metrics(clustering_client, &)
  h = LavinMQ::HTTP::MetricsServer.new(ClientMetricsRunner.new(clustering_client))
  begin
    addr = h.bind_tcp("127.0.0.1", ENV.has_key?("NATIVE_PORTS") ? 15692 : 0)
    spawn(name: "follower metrics listen") { h.listen }
    Fiber.yield
    yield HTTPSpecHelper.new(addr)
  ensure
    h.close
  end
end

struct HTTPSpecHelper
  def initialize(@addr : Socket::IPAddress)
  end

  getter addr

  def test_headers(headers : NamedTuple)
    hash = Hash(String, String).new(initial_capacity: headers.size)
    headers.each { |k, v| hash[k.to_s] = v }
    test_headers(hash)
  end

  def test_headers(headers = nil)
    req_hdrs = HTTP::Headers{"Content-Type"  => "application/json",
                             "Authorization" => "Basic Z3Vlc3Q6Z3Vlc3Q="} # guest:guest
    req_hdrs.merge!(headers) if headers
    req_hdrs
  end

  def test_uri(path)
    "http://#{@addr}#{path}"
  end

  def get(path, headers = nil)
    HTTP::Client.get(test_uri(path), headers: test_headers(headers))
  end

  def post(path, headers = nil, body = nil)
    HTTP::Client.post(test_uri(path), headers: test_headers(headers), body: body)
  end

  def put(path, headers = nil, body = nil)
    HTTP::Client.put(test_uri(path), headers: test_headers(headers), body: body)
  end

  def delete(path, headers = nil, body = nil)
    HTTP::Client.delete(test_uri(path), headers: test_headers(headers), body: body)
  end

  def exec(request : HTTP::Request)
    HTTP::Client.new(URI.parse "http://#{@addr}").exec(request)
  end
end

# Helper function for creating a queue with ttl and an associated dlq
def create_ttl_and_dl_queues(channel, queue_ttl = 1)
  args = AMQP::Client::Arguments.new
  args["x-message-ttl"] = queue_ttl
  args["x-dead-letter-exchange"] = ""
  args["x-dead-letter-routing-key"] = "dlq"
  q = channel.queue("ttl", args: args)
  dlq = channel.queue("dlq")
  {q, dlq}
end

def exit(status : Int32 | Process::Status = 0) : NoReturn
  raise SpecExit.new(status.is_a?(Int32) ? status : status.exit_code)
end

class SpecExit < Exception
  getter code : Int32

  def initialize(@code)
    super "Exiting with code #{@code}"
  end
end

private SPEC_TIMEOUT = 15.seconds

# A timed out example's fiber keeps running and would report its result a second time
module TimedOutExamples
  @@fibers = Set(Fiber).new
  @@lock = Mutex.new

  def self.add(fiber : Fiber) : Nil
    @@lock.synchronize { @@fibers << fiber }
  end

  def self.includes?(fiber : Fiber) : Bool
    @@lock.synchronize { @@fibers.includes?(fiber) }
  end
end

class Spec::RootContext
  def report(status : Status, full_description, file, line, elapsed = nil, ex = nil)
    return if TimedOutExamples.includes?(Fiber.current)
    previous_def
  end
end

Spec.around_each do |example|
  done = Channel(Exception?).new

  fiber = spawn(name: "Spec: #{example.example.description}") do
    example.run
  rescue e
    done.send(e)
  else
    done.send(nil)
  end

  timeout = SPEC_TIMEOUT
  if example.example.all_tags.includes?("slow")
    timeout *= 4
  end

  select
  when res = done.receive
    raise res if res
  when timeout(timeout)
    TimedOutExamples.add(fiber)
    RoughTime.resume
    _it = example.example
    ex = Spec::AssertionFailed.new("spec timed out after #{timeout}", _it.file, _it.line)
    _it.parent.report(:fail, _it.description, _it.file, _it.line, timeout, ex)
  end
end

# Give every example a fresh Config (so config tweaks don't leak between
# examples) with its own data dir. around_each hooks stack (they don't
# override) and nest in registration order, so this runs *inside* the timeout
# hook above: `example.run` here is the actual example. On a timeout the
# example fiber is abandoned mid-run, so this block never returns and the
# `ensure` cleanup is skipped — leaving the still-running server writing into
# its own abandoned dir instead of colliding with the next example's dir
# (which previously caused "Invalid memory access"). On normal completion the
# dir is removed.
Spec.around_each do |example|
  # A timed out example skips its ensure, and can leave the drains held
  LavinMQ::Persister.drain_gate.try { |gate| release_drain(gate) }
  data_dir = File.tempname("lavinmq", "spec")
  Dir.mkdir_p data_dir
  config = init_config(LavinMQ::Config.new)
  config.data_dir = data_dir
  LavinMQ::Config.instance = config
  begin
    example.run
  ensure
    FileUtils.rm_rf data_dir
  end
end
