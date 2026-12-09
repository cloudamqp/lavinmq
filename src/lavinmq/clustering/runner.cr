require "systemd"
require "../filesystem"
require "./replication/client"
require "./coordinator"
require "./replication/server"
require "../runner"
require "../client_listeners"

# Elects the leader and makes the other nodes follow it. The leader election
# and ISR storage are done by an etcd cluster (EtcdRunner) or by the nodes
# themselves with Raft (RaftRunner), chosen by `[clustering] backend`.
abstract class LavinMQ::Clustering::Runner < LavinMQ::Runner
  Log = LavinMQ::Log.for "clustering.runner"

  def self.create(config : Config, client_listeners : ClientListeners) : Runner
    Log.info { "Clustering backend: #{config.clustering_backend_name}" }
    case config.clustering_backend
    in .etcd?    then EtcdRunner.new(config, client_listeners)
    in .builtin? then RaftRunner.new(config, client_listeners)
    end
  end

  getter id : Int32

  @repli_client = Atomic(Replication::Client?).new(nil)
  # Serializes changes of the replication client, and of where client
  # connections are forwarded. Once elected or stopped, the follower monitor
  # makes no replication client.
  @follow_lock = Mutex.new
  # Set by #stopping and #stop from the shutdown fiber, read by #run's and
  # the HTTP API's fibers
  @stopping = Atomic(Bool).new(false)
  # Stops serving as the leader, see #on_demote
  @demote : (Proc(Nil)? -> Bool)? = nil

  # How long stopping to serve, or a startup that lost leadership, may take
  # before the process exits instead, so a node that isn't the leader anymore
  # never keeps serving
  property demotion_timeout : Time::Span = 60.seconds

  # *id*: this node's unique id, for tracking the ISR. The etcd backend keeps
  # it in .clustering_id, see .clustering_id, the builtin backend in its raft
  # state, see RaftRunner. *client_listeners* are told the leader to forward
  # client connections to.
  def initialize(@config : Config, @id : Int32, @client_listeners : ClientListeners)
    @advertised_uri = Runner.advertised_uri(@config)
    Log.info { "ID: #{@id.to_s(36)}" }
  end

  abstract def coordinator : Coordinator

  # The replication server of the term this node leads, from #run's fiber
  # until it's closed, see #close
  @replicator = Atomic(Replication::Server?).new(nil)

  # The replication server for a term this node leads, which #run yields to
  # the broker. See #close.
  private def new_replicator : Replication::Server
    Replication::Server.new(@config, coordinator, @id).tap { |r| @replicator.set(r) }
  end

  # Bound while the broker of a term this node leads starts, accepted on by
  # #broker_started
  @listener = Atomic(TCPServer?).new(nil)

  # Makes this term's replication server and yields it to the broker's
  # startup. Exits if *lost* fires and the startup doesn't stop. Fenced from
  # the start if *lost* fired before it was stored, as nothing fenced it then.
  private def start_serving(lost : Channel, & : Replication::Server -> _) : Replication::Server
    started = Channel(Nil).new
    spawn(watchdog(started, "Lost leadership while starting to serve, and the startup didn't stop, exiting",
      armed: lost), name: "Startup watchdog")
    execute_shell_command(@config.clustering_on_leader_elected, "leader_elected")
    # Once the replication client stored the checksums it restores
    replicator = new_replicator
    select
    when lost.receive? then replicator.fence
    else
    end
    @listener.set(bind_listener)
    begin
      yield replicator
    ensure
      started.close
      @listener.swap(nil).try &.close # #broker_started didn't take it
    end
    replicator
  end

  private def bind_listener : TCPServer?
    bind = @config.clustering_bind || return
    TCPServer.new(bind, @config.clustering_port)
  rescue ex : Socket::BindError
    abort "Error: #{ex.message}"
  end

  # Accepts followers before clients, so that the leader trusts the PROXY
  # headers of the connections they forward as soon as possible
  def broker_started : Nil
    socket = @listener.swap(nil) || return
    replicator = @replicator.get
    if replicator.nil? || @stopping.get
      socket.close
    else
      spawn(name: "Replication listener") { replicator.listen(socket) }
    end
  end

  # Disconnects the followers and stores the checksums, after the broker's
  # last writes
  def close : Nil
    @replicator.swap(nil).try &.close
  end

  # The URI this node campaigns with, which followers read to find the leader:
  # its replication address, and in the query the client ports it listens on,
  # so followers forward to them even when their own ports differ. Ports given
  # in the configured advertised_uri's query win, for when the leader is reached
  # through other ports than it binds (NAT, container port mappings).
  def self.advertised_uri(config : Config) : String
    uri = URI.parse(config.clustering_advertised_uri_or_default)
    params = uri.query_params
    tls = config.tls_configured?
    {
      "amqp"  => config.amqp_port,
      "amqps" => tls ? config.amqps_port : 0,
      "mqtt"  => config.mqtt_port,
      "mqtts" => tls ? config.mqtts_port : 0,
      "http"  => config.http_port,
      "https" => tls ? config.https_port : 0,
    }.each do |protocol, port|
      params[protocol] = port.to_s if port > 0 && !params.has_key?(protocol)
    end
    uri.query_params = params
    uri.to_s
  end

  # This method is called by the Launcher#run.
  # The block will be yielded when the runner's prerequisites for a leader
  # to start are met, i.e when the current node has been elected leader.
  # The method is blocking.
  abstract def run(& : Replication::Replicator? -> _)

  # A graceful shutdown starts, before client connections are closed, see
  # #shutdown.
  private def stopping : Nil
    @stopping.set(true)
  end

  # Registers how the Launcher stops serving when this node stops being the
  # leader, without exiting: this node then follows the new leader. When
  # leadership is handed over the block gets the handover to call once
  # clients are disconnected, while the followers are still connected (the
  # target has to stay in the ISR). When it was lost, it gets nil. It
  # returns whether it closed the broker: a shutdown under way closes it
  # instead, see #close.
  def on_demote(&block : Proc(Nil)? -> Bool) : Nil
    @demote = block
  end

  # Exits unless *done* is closed within the demotion timeout, counted from
  # when *armed* fires, or right away without it: a node that isn't the
  # leader anymore must never keep serving.
  private def watchdog(done : Channel(Nil), message : String, armed : Channel? = nil) : Nil
    if armed
      select
      when done.receive?
        return
      when armed.receive?
      end
    end
    select
    when done.receive?
    when timeout(@demotion_timeout)
      Log.fatal { message }
      exit 3
    end
  end

  # Stops serving, see #on_demote. Exits if that fails or hangs.
  private def demote(hand_over : Proc(Nil)?) : Nil
    done = Channel(Nil).new
    spawn(watchdog(done, "Stopping to serve took longer than #{@demotion_timeout.total_seconds.to_i}s, exiting"),
      name: "Demotion watchdog")
    begin
      # Nothing more is confirmed. Closed once the broker is, it writes files
      # until then.
      @replicator.get.try &.fence unless hand_over
      broker_closed = if demote = @demote
                        demote.call(hand_over)
                      else
                        hand_over.try &.call
                        true
                      end
      # Else stored by #close, after the shutdown closed the broker
      close if broker_closed
    rescue ex
      Log.fatal(exception: ex) { "Failed to stop serving, exiting" }
      exit 3
    ensure
      done.close
    end
  end

  # Two nodes advertising the same replication address are the same node, even
  # if they advertise different client ports
  private def same_node?(a : String, b : String) : Bool
    a = URI.parse(a)
    b = URI.parse(b)
    a.hostname == b.hostname && (a.port || 5679) == (b.port || 5679)
  end

  # The id in .clustering_id, generated if there's none
  protected def self.clustering_id(config : Config) : Int32
    stored_clustering_id(config) || begin
      id = rand(Int32::MAX)
      FileSystem.mkdir_p config.data_dir
      FileSystem.replace(File.join(config.data_dir, ".clustering_id"), &.print(id.to_s(36)))
      Log.info { "Generated new clustering ID" }
      id
    end
  end

  # The id in .clustering_id, nil if there's none
  protected def self.stored_clustering_id(config : Config) : Int32?
    File.read(File.join(config.data_dir, ".clustering_id")).to_i(36)
  rescue File::NotFoundError
    nil
  end

  # Runs a follower monitor, which replicates from the leader until this node
  # becomes the leader itself
  private def follow_leader(&)
    yield
  rescue ex : Error
    Log.fatal { ex.message }
    exit 36 # 36 for CF (Cluster Follower)
  rescue ex
    Log.fatal(exception: ex) { "Unhandled exception while following leader" }
    exit 36 # 36 for CF (Cluster Follower)
  end

  # Client connections wait until there's a leader to forward them to again.
  # The replication client stays visible to a promotion until it's closed, as
  # that waits for it to stop writing files.
  private def stop_following : Nil
    client = @follow_lock.synchronize do
      @client_listeners.leader = nil
      @repli_client.get
    end || return
    client.close
    @repli_client.compare_and_set(client, nil)
  end

  # The replication client's while following
  def write_metrics(writer) : Nil
    @repli_client.get.try &.write_metrics(writer)
  end

  private def execute_shell_command(command : String, event : String)
    return if command.empty?

    Log.info { "Executing #{event} hook in background: #{command}" }

    spawn name: "#{event} hook" do
      status = Process.run(command, shell: true, output: Process::Redirect::Inherit, error: Process::Redirect::Inherit)
      if status.success?
        Log.info { "#{event} hook completed successfully" }
      else
        Log.warn { "#{event} hook failed with exit code #{status.exit_code}" }
      end
    rescue ex
      Log.error(exception: ex) { "Failed to execute #{event} hook" }
    end
  end

  class Error < Exception; end
end

require "./etcd_runner"
require "./raft_runner"
