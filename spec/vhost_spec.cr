require "./spec_helper"

describe LavinMQ::VHost do
  it "should be able to create vhosts" do
    with_amqp_server do |s|
      s.vhosts.create("test")
      s.vhosts["test"]?.should_not be_nil
    end
  end

  it "should be able to delete vhosts" do
    with_amqp_server do |s|
      s.vhosts.create("test")
      s.vhosts.delete("test")
      s.vhosts["test"]?.should be_nil
    end
  end

  # Stale pointers can stay on a stack or in the scheduler's run queue. One to
  # the vhost, an exchange or the subscription tree must not keep all queues.
  it "doesn't keep the queues and sessions of a closed vhost reachable" do
    with_amqp_server do |s|
      vhost = s.vhosts.create("closed")
      refs = VHostSpec.declare_queues_and_sessions(vhost, 240)
      exchanges = vhost.exchanges
      tree = vhost.mqtt_subscription_tree.@tree.lock(&.itself)
      vhost.close
      VHostSpec.clear_stack
      wait_for do
        GC.collect
        # Conservative GC: a stale pointer to an old binding set or
        # subscription tree node keeps the queues in it
        refs.count(&.value.nil?) > 400
      end
      # Still referenced
      vhost.closed?.should be_true
      exchanges.sum(&.binding_count).should eq 0
      tree.empty?.should be_true
    end
  end

  it "should be able to persist vhosts" do
    with_amqp_server do |s|
      s.vhosts.create("test")
      restart_server(s)
      s.vhosts["test"]?.should_not be_nil
    end
  end

  it "saves the MQTT default group when the vhost is created" do
    with_amqp_server do |s|
      vhost = s.vhosts.create("test")
      path = File.join(vhost.data_dir, "mqtt_permissions.json")
      original = vhost.mqtt_permission_service.to_json
      JSON.parse(File.read(path)).should eq JSON.parse(original)

      restart_server(s)

      s.vhosts["test"].mqtt_permission_service.to_json.should eq original
    end
  end

  it "keeps a deleted MQTT default group deleted after close and restart" do
    with_amqp_server do |s|
      vhost = s.vhosts.create("test")
      path = File.join(vhost.data_dir, "mqtt_permissions.json")
      vhost.mqtt_permission_service.delete("default")

      restart_server(s)

      JSON.parse(File.read(path)).as_a.should be_empty
      service = s.vhosts["test"].mqtt_permission_service
      service.size.should eq 0
      context = LavinMQ::MQTT::PermissionService::Context.new("guest", "dev")
      service.can_read?(context, "anything").should be_false
      service.can_write?(context, "anything").should be_false
    end
  end

  it "should be able to persist durable exchanges" do
    with_amqp_server do |s|
      s.vhosts.create("test")
      v = s.vhosts["test"]
      v.declare_exchange("e", "direct", true, false)
      restart_server(s)
      s.vhosts["test"].exchange("e").should_not be_nil
    end
  end

  it "should be able to persist durable delayed exchanges when type = x-delayed-message" do
    config = LavinMQ::Config.new
    with_amqp_server do |s|
      # This spec is to verify a fix where a server couldn't start again after a crash if
      # an delayed exchange had been declared by specifiying the type as "x-delayed-message".
      s.vhosts.create("test")
      v = s.vhosts["test"]
      arguments = AMQ::Protocol::Table.new({"x-delayed-type": "direct"})
      v.declare_exchange("e", "x-delayed-message", true, false, arguments: arguments)

      # Start a new server with the same data dir as `Server` without stopping
      # `Server` first, because stopping would compact definitions and therefore "rewrite"
      config.data_dir = s.data_dir
    end
    # the definitions file. This is to simulate a start after a "crash".
    # If this succeeds we assume it worked...?
    LavinMQ::Server.new(config)
  end

  it "should be able to persist durable queues" do
    with_amqp_server do |s|
      s.vhosts.create("test")
      v = s.vhosts["test"]
      v.declare_queue("q", true, false)
      restart_server(s)
      s.vhosts["test"].queue("q").should_not be_nil
    end
  end

  it "should be able to persist bindings" do
    with_amqp_server do |s|
      s.vhosts.create("test")
      v = s.vhosts["test"]
      v.declare_exchange("e", "direct", true, false)
      v.declare_queue("q", true, false)
      s.vhosts["test"].bind_queue("q", "e", "q")
      restart_server(s)
      s.vhosts["test"].exchange("e").bindings_details.first.destination.name.should eq "q"
    end
  end

  it "doesn't restore a deleted exchange's bindings on an exchange redeclared with its name" do
    with_amqp_server do |s|
      s.vhosts.create("test")
      v = s.vhosts["test"]
      v.declare_exchange("e", "direct", true, false)
      v.declare_exchange("e2", "direct", true, false)
      v.declare_queue("q", true, false)
      v.bind_queue("q", "e", "rk")
      v.bind_exchange("e2", "e", "rk")
      v.delete_exchange("e")
      v.declare_exchange("e", "direct", true, false)
      v.bind_queue("q", "e", "new")
      restart_server(s)
      bindings = s.vhosts["test"].exchange("e").bindings_details
      bindings.map { |b| {b.destination.name, b.routing_key} }.should eq [{"q", "new"}]
    end
  end

  it "should not write bind frame to definition file for existing binding" do
    with_amqp_server do |s|
      s.vhosts.create("test")
      v = s.vhosts["test"]
      v.declare_exchange("e", "direct", true, false)
      v.declare_queue("q", true, false)
      s.vhosts["test"].bind_queue("q", "e", "q")
      pos = v.@definitions.not_nil!("definitions not initialized").@definitions_file.pos
      s.vhosts["test"].bind_queue("q", "e", "q")
      v.@definitions.not_nil!("definitions not initialized").@definitions_file.pos.should eq pos
    end
  end

  it "should not write unbind frame to definition file for non-existing binding" do
    with_amqp_server do |s|
      s.vhosts.create("test")
      v = s.vhosts["test"]
      v.declare_exchange("e", "direct", true, false)
      v.declare_queue("q", true, false)
      s.vhosts["test"].bind_queue("q", "e", "q")
      s.vhosts["test"].unbind_queue("q", "e", "q")
      pos = v.@definitions.not_nil!("definitions not initialized").@definitions_file.pos
      s.vhosts["test"].unbind_queue("q", "e", "q")
      v.@definitions.not_nil!("definitions not initialized").@definitions_file.pos.should eq pos
    end
  end

  it "should compact definitions during runtime" do
    with_amqp_server do |s|
      LavinMQ::Config.instance.max_deleted_definitions = 8
      v = s.vhosts.create("test")
      (LavinMQ::Config.instance.max_deleted_definitions - 1).times do
        v.declare_queue("q", true, false)
        v.delete_queue("q")
      end
      file_size = v.@definitions.not_nil!("definitions not initialized").@definitions_file.size
      v.declare_queue("q", true, false)
      v.delete_queue("q")
      v.@definitions.not_nil!("definitions not initialized").@definitions_file.size.should be < file_size
    end
  end

  it "should keep durable mqtt sessions after compaction and restart" do
    with_amqp_server do |s|
      LavinMQ::Config.instance.max_deleted_definitions = 8
      v = s.vhosts["/"]
      v.declare_queue("mqtt.persist", true, false, LavinMQ::AMQP::Table.new({"x-queue-type" => "mqtt"}))
      LavinMQ::Config.instance.max_deleted_definitions.times do
        v.declare_queue("q", true, false)
        v.delete_queue("q")
      end
      restart_server(s)
      session = s.vhosts["/"].session?("mqtt.persist")
      session.should_not be_nil
      s.vhosts["/"].queue?("mqtt.persist").should be_nil
    end
  end

  it "should keep durable mqtt session bindings after compaction and restart" do
    with_amqp_server do |s|
      LavinMQ::Config.instance.max_deleted_definitions = 8
      v = s.vhosts["/"]
      v.declare_queue("mqtt.persist", true, false, LavinMQ::AMQP::Table.new({"x-queue-type" => "mqtt"}))
      v.bind_queue("mqtt.persist", LavinMQ::MQTT::EXCHANGE, "a/b",
        LavinMQ::AMQP::Table.new({LavinMQ::MQTT::QOS_HEADER => 1u8}))
      LavinMQ::Config.instance.max_deleted_definitions.times do
        v.declare_queue("q", true, false)
        v.delete_queue("q")
      end
      restart_server(s)
      bindings = s.vhosts["/"].mqtt_exchange.bindings_details
      bindings.map(&.binding_key.routing_key).should eq ["a/b"]
      bindings.first.arguments.try &.[](LavinMQ::MQTT::QOS_HEADER).should eq 1u8
    end
  end

  it "skips stored definitions that can't be restored and loads the rest" do
    with_amqp_server do |s|
      v = s.vhosts["/"]
      v.declare_exchange("src", "direct", true, false)
      v.declare_exchange("mqtt-x", "x-mqtt-topic", true, false)
      v.declare_queue("q", true, false)
      no_args = LavinMQ::AMQP::Table.new
      delayed_mqtt = LavinMQ::AMQP::Table.new({"x-delayed-type" => "x-mqtt-topic"})
      File.open(File.join(v.data_dir, "definitions.amqp"), "a") do |f|
        f.write_bytes AMQ::Protocol::Frame::Exchange::Declare.new(0_u16, 0_u16, "delayed-mqtt-x",
          "x-delayed-message", false, true, false, false, false, delayed_mqtt)
        f.write_bytes AMQ::Protocol::Frame::Exchange::Bind.new(0_u16, 0_u16, "mqtt-x", "src", "rk", false, no_args)
        f.write_bytes AMQ::Protocol::Frame::Queue::Bind.new(0_u16, 0_u16, "q", "src", "rk", false, no_args)
      end
      restart_server(s)
      v = s.vhosts["/"]
      v.exchange?("delayed-mqtt-x").should be_nil
      v.exchange("src").bindings_details.map(&.destination.name).should eq ["q"]
    end
  end

  describe "auto add permissions" do
    it "should add permission to the user creating the vhost" do
      with_amqp_server do |s|
        username = "test-user"
        user = s.users.create(username, "password", [LavinMQ::Tag::Administrator])
        vhost = "test-vhost"
        s.vhosts.create(vhost, user)
        p = user.permissions[vhost]
        p[:config].should eq /.*/
        p[:read].should eq /.*/
        p[:write].should eq /.*/
      end
    end

    it "should auto add permission to the default user" do
      with_amqp_server do |s|
        vhost = "test-vhost"
        s.vhosts.create(vhost)
        user = s.users.default_user
        p = user.permissions[vhost]
        p[:config].should eq /.*/
        p[:read].should eq /.*/
        p[:write].should eq /.*/
      end
    end
  end

  it "can limit queues" do
    with_amqp_server do |s|
      vhost = s.vhosts["/"]
      vhost.max_queues = 1
      with_channel(s) do |ch|
        ch.queue
        expect_raises(AMQP::Client::Channel::ClosedException, /queue limit/) do
          ch.queue
        end
      end
      vhost.max_queues = -1
      with_channel(s) do |ch|
        ch.queue
      end
    end
  end

  it "can limit connections" do
    with_amqp_server do |s|
      vhost = s.vhosts["/"]
      vhost.max_connections = 1
      with_channel(s) do |_ch|
        expect_raises(AMQP::Client::Connection::ClosedException, /connection limit/) do
          with_channel(s) do |_ch2|
          end
        end
        vhost.max_connections = -1
        with_channel(s) do |_ch3|
        end
      end
    end
  end

  # A closed connection removes itself from the vhost, which must not make
  # the close skip the next one: that one would be served by a closed vhost
  it "closes every connection, also when they're removed while closing" do
    with_amqp_server do |s|
      vhost = s.vhosts["/"]
      conns = Array.new(3) { AMQP::Client.new(port: amqp_port(s)).connect }
      begin
        wait_for { vhost.connections_size == conns.size }
        clients = vhost.connections.map(&.as(LavinMQ::AMQP::Client))
        # Runs when closing yields, like the first one's read loop ending
        spawn { vhost.rm_connection(clients.first) }
        vhost.@connections.close_all("Broker shutdown", vhost.@log)
        clients.reject(&.closed?).map(&.name).should be_empty
      ensure
        conns.each { |c| c.close rescue nil }
      end
    end
  end

  it "closes a connection that's added once it's closed" do
    with_amqp_server do |s|
      with_channel(s) do |_ch|
        client = s.vhosts["/"].connections.first.as(LavinMQ::AMQP::Client)
        closed_vhost = s.vhosts.create("closed")
        closed_vhost.close
        closed_vhost.add_connection(client)
        client.closed?.should be_true
      end
    end
  end

  it "serializes concurrent saves so they don't race on the tmp file" do
    with_amqp_server do |s|
      store = s.vhosts
      # Concurrent vhost create/delete (e.g. under churn) all call save!, which
      # shares one vhosts.json.tmp path. Without serialization two saves race
      # and one's rename finds the tmp already moved by the other.
      failures = Atomic(Int32).new(0)
      WaitGroup.wait do |wg|
        40.times do
          wg.spawn do
            store.save!
          rescue
            failures.add(1)
          end
        end
      end
      failures.get.should eq 0
    end
  end
end

module VHostSpec
  # Not inlined, so that the objects aren't referenced from the caller's stack frame
  @[NoInline]
  def self.declare_queues_and_sessions(vhost, count) : Array(WeakRef(LavinMQ::Queue))
    vhost.declare_exchange("hash", "x-consistent-hash", false, false)
    vhost.declare_exchange("mqtt-topic", "x-mqtt-topic", false, false)
    exchanges = {"amq.direct", "amq.fanout", "amq.topic", "amq.headers", "hash", "mqtt-topic"}
    Array.new(count * 2) do |i|
      if i.even?
        vhost.declare_queue("q#{i}", false, false)
        vhost.bind_queue("q#{i}", exchanges[i // 2 % exchanges.size], "1")
        WeakRef(LavinMQ::Queue).new(vhost.queue("q#{i}"))
      else
        frame = AMQ::Protocol::Frame::Queue::Declare.new(0_u16, 0_u16, "mqtt.s#{i}", false, false, false,
          true, false, LavinMQ::MQTT::Session::ARGUMENTS)
        session = LavinMQ::QueueFactory.make(vhost, frame).as(LavinMQ::MQTT::Session)
        vhost.register_session(session)
        vhost.mqtt_exchange.bind(session, "a/#{i}")
        WeakRef(LavinMQ::Queue).new(session)
      end
    end
  end

  # Overwrites dead -O0 stack frames below sp before GC.collect so stale
  # pointers left by declare_queues_and_sessions or VHost#close to the
  # replaced immutable maps aren't scanned when libgc grows the stack.
  @[NoInline]
  def self.clear_stack : Nil
    buf = uninitialized StaticArray(UInt8, 32_768)
    Intrinsics.memset(buf.to_unsafe.as(Void*), 0_u8, 32_768_u64, true)
  end
end
