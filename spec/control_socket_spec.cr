require "./spec_helper"
require "../src/lavinmq/http/control_socket"

# Expose the local broker's HTTP API as BrokerService does while serving.
private class StatusRunner < LavinMQ::StandaloneRunner
  def initialize(@status : String)
  end

  def cluster_status : String?
    @status
  end
end

private alias Raft = LavinMQ::Clustering::Raft

# Answers lavinmqctl's cluster commands as the leader does
private class AnsweringNode < Raft::Node
  getter asked = Array({Raft::Action, String}).new
  property answer : Raft::JoinResponse | String = Raft::JoinResponse.new(:done)

  def ask_leader(action : Raft::Action, target : String, timeout : Time::Span) : Raft::JoinResponse | String
    @asked << {action, target}
    @answer
  end
end

# A follower of a builtin cluster
private class FollowerRunner < LavinMQ::StandaloneRunner
  include LavinMQ::Clustering::ClusterAdmin
  getter node : Raft::Node

  def initialize(@node : Raft::Node)
  end

  def transfer_leadership(target : String?, & : Raft::Transfer ->) : String?
    "This node is not the leader"
  end
end

private def with_control_api(http_server, path, &)
  socket = LavinMQ::HTTP::ControlSocket.new(path)
  socket.bind!
  socket.api = http_server.handler
  yield
ensure
  socket.try &.close
end

describe "control socket" do
  # Regression test for running multiple instances on one host: the control
  # socket path must be configurable, and both the bind and the no-auth bypass
  # must follow the configured path rather than a hardcoded one.
  it "authenticates connections over the configured control socket as the direct user" do
    config = LavinMQ::Config.instance
    original_path = config.control_unix_path
    socket_path = File.tempname("lavinmqctl-spec", ".sock")
    config.control_unix_path = socket_path
    begin
      with_amqp_server do |s|
        with_control_api(s.http_server, socket_path) do
          client = HTTP::Client.new(UNIXSocket.new(socket_path))
          response = client.get("/api/whoami")
          response.status_code.should eq 200
          response.body.should contain "__direct"
          client.close
        end
      end
    ensure
      config.control_unix_path = original_path
      File.delete?(socket_path)
    end
  end

  it "lets only the owner and its group connect" do
    path = File.tempname("lavinmqctl-spec", ".sock")
    socket = LavinMQ::HTTP::ControlSocket.new(path)
    socket.bind.should be_true
    File.info(path).permissions.value.should eq 0o660
    socket.close
    File.exists?(path).should be_false
  ensure
    socket.try &.close
    File.delete?(path) if path
  end

  it "uses the socket bound at startup even after the config is reloaded" do
    config = LavinMQ::Config.instance
    original_path = config.control_unix_path
    socket_path = File.tempname("lavinmqctl-spec", ".sock")
    config.control_unix_path = socket_path
    begin
      with_amqp_server do |s|
        h = s.http_server # captures socket_path
        with_control_api(h, socket_path) do
          # Simulate a SIGHUP reload that changes the configured path
          config.control_unix_path = File.tempname("lavinmqctl-reloaded", ".sock")
          client = HTTP::Client.new(UNIXSocket.new(socket_path))
          response = client.get("/api/whoami")
          response.status_code.should eq 200
          response.body.should contain "__direct"
          client.close
        end
      end
    ensure
      config.control_unix_path = original_path
      File.delete?(socket_path)
    end
  end

  describe "ControlSocket.prepare" do
    it "does nothing if the path does not exist" do
      path = File.tempname("ctl", ".sock")
      LavinMQ::HTTP::ControlSocket.prepare(path)
      File.exists?(path).should be_false
    end

    it "raises if the path exists but is not a socket" do
      path = File.tempname("ctl", ".sock")
      File.touch(path)
      expect_raises(Exception, /not a socket/) do
        LavinMQ::HTTP::ControlSocket.prepare(path)
      end
      File.exists?(path).should be_true
    ensure
      File.delete?(path) if path
    end

    it "deletes a stale socket no one is listening on" do
      path = File.tempname("ctl", ".sock")
      sock = Socket.unix
      sock.bind(Socket::UNIXAddress.new(path))
      sock.close
      File.info(path, follow_symlinks: false).type.socket?.should be_true
      LavinMQ::HTTP::ControlSocket.prepare(path)
      File.exists?(path).should be_false
    ensure
      File.delete?(path) if path
    end

    it "raises if the socket is in use" do
      path = File.tempname("ctl", ".sock")
      server = UNIXServer.new(path)
      expect_raises(LavinMQ::HTTP::ControlSocketInUseError, /already in use/) do
        LavinMQ::HTTP::ControlSocket.prepare(path)
      end
      File.exists?(path).should be_true
    ensure
      server.try &.close
      File.delete?(path) if path
    end
  end

  it "tells that the node is starting until it serves, and that it's a follower after" do
    socket_path = File.tempname("lavinmqctl-spec", ".sock")
    socket = LavinMQ::HTTP::ControlSocket.new(socket_path)
    socket.bind!
    get = -> do
      client = HTTP::Client.new(UNIXSocket.new(socket_path))
      response = client.get("/api/overview")
      client.close
      {response.status_code, response.body}
    end
    get.call.should eq({503, "This node is a follower and does not handle lavinmqctl commands. \n" \
                             "Connect to the leader with the --uri option."})
    socket.starting
    get.call.should eq({503, "This node is starting and does not handle lavinmqctl commands yet, try again shortly."})
    with_amqp_server do |s|
      socket.api = s.http_server.handler
      get.call[0].should eq 401 # the broker's API, which wants credentials here
    end
    socket.api = nil # stopped serving, e.g. lost leadership
    get.call[1].should start_with "This node is a follower"
  ensure
    socket.try &.close
  end

  describe "ControlSocket#bind" do
    it "skips binding when another node serves the control socket" do
      socket_path = File.tempname("lavinmqctl-spec", ".sock")
      leader = UNIXServer.new(socket_path)
      socket = LavinMQ::HTTP::ControlSocket.new(socket_path)
      socket.bind.should be_false
      expect_raises(LavinMQ::HTTP::ControlSocketInUseError) { socket.bind! }
      socket.close
      File.exists?(socket_path).should be_true # left to the node serving it
    ensure
      leader.try &.close
      File.delete?(socket_path) if socket_path
    end

    it "skips binding instead of raising when the socket can not be prepared" do
      socket_path = File.tempname("lavinmqctl-spec", ".sock")
      File.touch(socket_path) # not a socket: ControlSocket.prepare raises
      LavinMQ::HTTP::ControlSocket.new(socket_path).bind.should be_false
    ensure
      File.delete?(socket_path) if socket_path
    end

    it "answers GET /api/cluster with the given cluster status while there's no API" do
      socket_path = File.tempname("lavinmqctl-spec", ".sock")
      runner = StatusRunner.new(%({"leader":null}))
      socket = LavinMQ::HTTP::ControlSocket.new(socket_path, runner)
      socket.bind.should be_true
      client = HTTP::Client.new(UNIXSocket.new(socket_path))
      response = client.get("/api/cluster")
      response.status_code.should eq 200
      response.body.should eq %({"leader":null})
      client.get("/api/queues").status_code.should eq 503
    ensure
      client.try &.close
      socket.try &.close
      File.delete?(socket_path) if socket_path
    end
  end

  it "runs cluster commands on the leader while there's no API" do
    with_datadir do |dir|
      storage = Raft::Storage.new(dir)
      node = AnsweringNode.new(storage, state: storage.load_or_create(1), address: "127.0.0.1:5679",
        uri: "tcp://127.0.0.1:5679", election_timeout: 1.second, heartbeat_interval: 100.milliseconds)
      socket_path = File.tempname("lavinmqctl-spec", ".sock")
      socket = LavinMQ::HTTP::ControlSocket.new(socket_path, FollowerRunner.new(node))
      socket.bind!
      client = HTTP::Client.new(UNIXSocket.new(socket_path))
      client.delete("/api/cluster/members/#{URI.encode_www_form("node 2:5679")}").status_code.should eq 204

      node.answer = Raft::JoinResponse.new(:done, "127.0.0.1:2")
      response = client.post("/api/cluster/transfer-leadership", body: %({"target":"2"}))
      {response.status_code, response.body}.should eq({202, %({"target":"127.0.0.1:2"})})
      client.post("/api/cluster/transfer-leadership", body: "{}").status_code.should eq 202
      client.post("/api/cluster/transfer-leadership", body: %({"target":null})).status_code.should eq 202
      client.post("/api/cluster/transfer-leadership", body: %({"target":2})).status_code.should eq 400

      node.answer = Raft::JoinResponse.new(:refused, "2 is not a voter")
      response = client.post("/api/cluster/transfer-leadership", body: %({"target":"2"}))
      {response.status_code, response.body}.should eq({409, %({"error":"conflict","reason":"2 is not a voter"})})
      node.answer = "No leader is known, try again"
      response = client.delete("/api/cluster/members/2")
      {response.status_code, response.body}.should eq({503, "No leader is known, try again"})

      socket.starting # becomes the leader
      client.delete("/api/cluster/members/2").body.should start_with "This node is starting"
      node.asked.should eq [
        {Raft::Action::Remove, "node 2:5679"},
        {Raft::Action::Transfer, "2"},
        {Raft::Action::Transfer, ""},
        {Raft::Action::Transfer, ""},
        {Raft::Action::Transfer, "2"},
        {Raft::Action::Remove, "2"},
      ]
    ensure
      client.try &.close
      socket.try &.close
    end
  end
end
