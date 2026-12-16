require "../spec_helper.cr"
require "log/spec"

# A connection replaced mid-delivery: its send swaps the session over to the
# replacement, as a takeover does, then fails like the replaced socket.
private class ReplacedClient < LavinMQ::MQTT::Client
  getter closed_reason : String?
  @owner : LavinMQ::MQTT::Session
  @replacement : LavinMQ::MQTT::Client

  def initialize(@owner, @replacement, broker, user)
    addr = Socket::IPAddress.new("127.0.0.1", 1)
    super(MQTT::Protocol::IO.new(IO::Memory.new), LavinMQ::ConnectionInfo.new(addr, addr), user, broker, "swap",
      LavinMQ::MQTT::ProtocolVersion::V3_1_1)
  end

  def send(packet, flush = true)
    @owner.client = @replacement
    raise IO::Error.new("Closed stream")
  end

  def close(reason = "")
    @closed_reason = reason
  end
end

module SessionResumeHelpers
  include MqttHelpers

  # Publishes each payload to `topic` over a throwaway connection, so the client
  # under test is only ever the subscriber.
  def publish_from(server, topic : String, payloads : Enumerable(String), qos = 1u8)
    with_client_io(server) do |io|
      connect(io, client_id: "publisher")
      payloads.each { |payload| publish(io, topic: topic, payload: payload.to_slice, qos: qos) }
      disconnect(io)
    end
  end

  # Owed messages are requeued once a ping is answered, so a new message first means none were owed
  def expect_nothing_owed(server, io, topic = "a/b")
    ping(io)
    read_packet(io).should be_a(MQTT::Protocol::PingResp)
    publish_from(server, topic, ["new"])
    String.new(read_publish(io).payload).should eq "new"
  end

  def read_publishes(io, count : Int) : Array(MQTT::Protocol::Publish)
    Array(MQTT::Protocol::Publish).new(count) { read_publish(io) }
  end

  # Subscribes `client_id` at QoS 1, takes delivery of every payload without
  # acking any, then disconnects - leaving the session offline still owing them.
  # Returns the PUBLISH packets as they were delivered.
  def deliver_unacked(server, payloads : Enumerable(String),
                      topic = "a/b", client_id = "resumer") : Array(MQTT::Protocol::Publish)
    with_client_io(server) do |io|
      connect(io, client_id: client_id)
      subscribe(io, topic_filters: mk_topic_filters({topic, 1u8}))
      publish_from(server, topic, payloads)
      delivered = read_publishes(io, payloads.size)
      disconnect(io)
      delivered
    end
  end
end

module MqttSpecs
  extend MqttHelpers
  extend MqttMatchers
  extend SessionResumeHelpers

  describe "session resume" do
    it "keeps the replacing client when a send to the replaced one fails" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "swap", clean_session: false)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 0u8}))
          vhost = server.vhosts["/"]
          session = vhost.session("mqtt.swap")
          replacement = session.client.should be_a(LavinMQ::MQTT::Client)
          replaced = ReplacedClient.new(session, replacement, vhost.mqtt_broker, server.users["guest"])
          session.client = replaced

          publish_from(server, "a/b", ["first"])
          wait_for { replaced.closed_reason }
          session.client.should be(replacement)

          publish_from(server, "a/b", ["second"])
          read_publishes(io, 2).map { |p| String.new(p.payload) }.should eq ["first", "second"]
          disconnect(io)
        end
      end
    end

    it "resends an unacked qos1 publish with its original packet id [MQTT-4.4.0-1]" do
      with_server do |server|
        sent = deliver_unacked(server, ["1"]).first
        sent.dup?.should be_false

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")

          resent = read_publish(io)
          resent.packet_id.should eq sent.packet_id
          resent.dup?.should be_true
          resent.qos.should eq 1u8
          String.new(resent.payload).should eq "1"

          disconnect(io)
        end
      end
    end

    it "resends unacked publishes in their original order [MQTT-4.6.0-6]" do
      with_server do |server|
        sent = deliver_unacked(server, ["0", "1", "2"])

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")

          resent = read_publishes(io, 3)
          resent.each &.dup?.should be_true
          resent.map(&.packet_id).should eq sent.map(&.packet_id)
          resent.map { |p| String.new(p.payload) }.should eq ["0", "1", "2"]

          disconnect(io)
        end
      end
    end

    it "resends the owed window before delivering anything new" do
      with_server do |server|
        sent = deliver_unacked(server, ["old"]).first
        # Must be offline first: published to a session that has not detached
        # yet, "new" would go to the dying connection and join the window.
        wait_for { server.vhosts["/"].session("mqtt.resumer").client.nil? }
        publish_from(server, "a/b", ["new"])

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")

          resent = read_publish(io)
          resent.packet_id.should eq sent.packet_id
          resent.dup?.should be_true
          String.new(resent.payload).should eq "old"

          fresh = read_publish(io)
          fresh.dup?.should be_false
          String.new(fresh.payload).should eq "new"

          disconnect(io)
        end
      end
    end

    it "resends only the publishes left unacked" do
      with_server do |server|
        second = nil

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
          publish_from(server, "a/b", ["0", "1"])

          first, second = read_publishes(io, 2)
          puback(io, first.packet_id)
          pingpong(io) # the PUBACK lands before the session detaches
          disconnect(io)
        end

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")

          resent = read_publish(io)
          resent.packet_id.should eq second.try &.packet_id
          String.new(resent.payload).should eq "1"
          # Anything else owed was requeued with it, so before a new message
          publish_from(server, "a/b", ["new"])
          String.new(read_publish(io).payload).should eq "new"

          disconnect(io)
        end
      end
    end

    it "resends nothing once the resent publish is acked" do
      with_server do |server|
        deliver_unacked(server, ["1"])

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")
          puback(io, read_publish(io).packet_id)
          pingpong(io)
          disconnect(io)
        end

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")
          expect_nothing_owed(server, io)
          disconnect(io)
        end
      end
    end

    it "keeps the original ids across a second reconnect" do
      with_server do |server|
        sent = deliver_unacked(server, ["0", "1"])

        # Take delivery of the resend but ack none of it, so the window is
        # remembered, delivered and remembered again.
        with_client_io(server) do |io|
          connect(io, client_id: "resumer")
          read_publishes(io, 2)
          disconnect(io)
        end

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")

          resent = read_publishes(io, 2)
          resent.each &.dup?.should be_true
          resent.map(&.packet_id).should eq sent.map(&.packet_id)
          resent.map { |p| String.new(p.payload) }.should eq ["0", "1"]

          disconnect(io)
        end
      end
    end

    it "drops a clean session on disconnect, leaving nothing to resend [MQTT-3.1.2-6]" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "cleaner", clean_session: true)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
          publish_from(server, "a/b", ["1"])

          read_publish(io) # read, never acked: a message is in flight
          server.vhosts["/"].session("mqtt.cleaner").unacked_count.should eq 1
          disconnect(io)
        end

        # The session goes with the connection, in-flight window and all.
        wait_for { !server.vhosts["/"].session_exists?("mqtt.cleaner") }

        with_client_io(server) do |io|
          connect(io, client_id: "cleaner", clean_session: true)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
          expect_nothing_owed(server, io)
          disconnect(io)
        end
      end
    end

    it "keeps owing the window while the session is offline" do
      with_server do |server|
        deliver_unacked(server, ["1"])

        session = server.vhosts["/"].session("mqtt.resumer")
        wait_for { session.client.nil? }

        # Requeued on detach, so still ready and still counted - only the packet
        # id is held aside for the resend.
        session.message_count.should eq 1
        session.unacked_count.should eq 0
        session.redeliver_count.should eq 0
        session.in_use?.should be_true

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")
          read_publish(io)
          # Counted after the yielding send, so the client can have the packet
          # before the session has counted it.
          wait_for { session.redeliver_count == 1 }
          disconnect(io)
        end
      end
    end

    # The two paths that can drop a message the session still owes, taking the
    # remembered packet id with it.
    it "forgets an owed id when the session is purged" do
      with_server do |server|
        deliver_unacked(server, ["1"])

        session = server.vhosts["/"].session("mqtt.resumer")
        wait_for { session.client.nil? }

        session.purge.should eq 1
        session.@packet_ids.@resends.should be_empty

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")
          expect_nothing_owed(server, io)
          disconnect(io)
        end
      end
    end

    it "delivers nothing from a session with a message that can't be read, until it's deleted" do
      with_server do |server|
        deliver_unacked(server, ["1"])

        session = server.vhosts["/"].session("mqtt.resumer")
        wait_for { session.client.nil? }
        store = session.@msg_store.should_not(be_nil)
        sp = session.@packet_ids.@resends.keys.first
        # The body size of the owed message, which is the last thing before its body
        File.open(store.@segments[sp.segment].path, "r+") do |f|
          f.seek(sp.position + sp.bytesize - "1".bytesize - sizeof(UInt64))
          f.write_bytes(UInt64::MAX)
        end

        # The client isn't disconnected, it would only reconnect to the same message
        with_client_io(server) do |io|
          connect(io, client_id: "resumer")
          wait_for { session.@paused.value }
          # A limit can't drop the message either
          defs = {"max-length" => JSON::Any.new(1_i64)} of String => JSON::Any
          server.vhosts["/"].add_policy("ml", "^mqtt\\.", "queues", defs, 10_i8, apply: false)
          server.vhosts["/"].apply_policies
          # Not stored, it would be lost with the rest when the session is deleted
          count = session.message_count
          publish_from(server, "a/b", ["2"])
          expect_no_packet(io)
          session.client.should_not be_nil
          session.closed?.should be_false
          session.message_count.should eq count
          # Shown as paused, so it doesn't look like a running session that is stuck
          session.state.should eq LavinMQ::QueueState::Failed
          session.state_match?([LavinMQ::QueueState::Failed]).should be_true
          session.state.should eq LavinMQ::QueueState::Failed
          # Resuming is refused, the message still can't be read
          expect_raises(LavinMQ::Error::PreconditionFailed, /can't be resumed/) { session.resume! }
          session.state.should eq LavinMQ::QueueState::Failed
          expect_no_packet(io)

          expect_raises(LavinMQ::Error::PreconditionFailed, /can't be read/) { session.purge }
          session.state.should eq LavinMQ::QueueState::Failed
          disconnect(io)
        end

        # Deleted, the client starts over with a new session
        session.delete
        with_client_io(server) do |io|
          connack = connect(io, client_id: "resumer")
          connack.as(MQTT::Protocol::Connack).session_present?.should be_false
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
          publish_from(server, "a/b", ["3"])
          read_publish(io).payload.should eq "3".to_slice
          disconnect(io)
        end
      end
    end

    it "stores a publish whose max-length drop is the first to reach a message that can't be read" do
      with_server do |server|
        deliver_unacked(server, ["1"])
        session = server.vhosts["/"].session("mqtt.resumer")
        wait_for { session.client.nil? }
        store = session.@msg_store.should_not(be_nil)
        sp = session.@packet_ids.@resends.keys.first
        File.open(store.@segments[sp.segment].path, "r+") do |f|
          f.seek(sp.position + sp.bytesize - "1".bytesize - sizeof(UInt64))
          f.write_bytes(UInt64::MAX)
        end
        defs = {"max-length" => JSON::Any.new(1_i64)} of String => JSON::Any
        server.vhosts["/"].add_policy("ml", "^mqtt\\.", "queues", defs, 10_i8, apply: false)
        server.vhosts["/"].apply_policies

        # The publisher gets its PUBACK, and isn't disconnected
        publish_from(server, "a/b", ["2"])
        session.closed?.should be_false
        session.state.should eq LavinMQ::QueueState::Failed
        session.message_count.should be > 0
      end
    end

    it "pauses on a store error, without disconnecting the client, until it's resumed" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "resumer")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
          session = server.vhosts["/"].session("mqtt.resumer")
          publish_from(server, "a/b", ["1"])
          first = read_publish(io)
          LavinMQ::MQTT::SessionMessageStore.fail_next_delete = true
          puback(io, first.packet_id)
          wait_for { session.state.paused? }
          session.paused_reason.should eq "store_error"
          session.closed?.should be_false
          session.client.should_not be_nil

          publish_from(server, "a/b", ["2"])
          expect_no_packet(io)
          session.message_count.should eq 1

          session.resume!
          session.state.should eq LavinMQ::QueueState::Running
          second = read_publish(io)
          second.payload.should eq "2".to_slice
          puback(io, second.packet_id)
          wait_for { session.message_count == 0 && session.unacked_count == 0 }
          disconnect(io)
        end
      end
    ensure
      LavinMQ::MQTT::SessionMessageStore.fail_next_delete = false
    end

    it "pauses on an ack whose ack file can't be opened, without disconnecting the client" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "resumer")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
          session = server.vhosts["/"].session("mqtt.resumer")
          publish_from(server, "a/b", ["1"])
          first = read_publish(io)
          # As when the broker is out of file descriptors
          acks = File.join(session.@msg_store.should_not(be_nil).@msg_dir, "acks.0000000001")
          Dir.mkdir(acks)
          puback(io, first.packet_id)
          wait_for { session.state.paused? }
          session.paused_reason.should eq "store_error"
          session.client.should_not be_nil
          Dir.delete(acks)
          session.resume!
          publish_from(server, "a/b", ["2"])
          read_publish(io).payload.should eq "2".to_slice
          disconnect(io)
        end
      end
    end

    it "logs one error, not one per ack, also while paused by an operator" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "resumer")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
          session = server.vhosts["/"].session("mqtt.resumer")
          publish_from(server, "a/b", ["1", "2", "3"])
          pubs = Array.new(3) { read_publish(io) }
          session.pause!
          Dir.mkdir(File.join(session.@msg_store.should_not(be_nil).@msg_dir, "acks.0000000001"))
          Log.capture("lmq.mqtt.session", :error) do |logs|
            pubs.each { |pub| puback(io, pub.packet_id) }
            wait_for { session.unacked_count == 0 }
            session.state.paused?.should be_true
            logs.next(:error, /Paused due to a temporary message store error/).empty
          end
          disconnect(io)
        end
      end
    end

    it "enforces max-length before it resumes, and logs and stays paused if that fails again" do
      with_server do |server|
        deliver_unacked(server, [] of String)
        session = server.vhosts["/"].session("mqtt.resumer")
        publish_from(server, "a/b", ["1", "2", "3", "4"])
        LavinMQ::MQTT::SessionMessageStore.fail_next_delete = true
        defs = {"max-length" => JSON::Any.new(1_i64)} of String => JSON::Any
        server.vhosts["/"].add_policy("ml", "^mqtt\\.", "queues", defs, 10_i8, apply: false)
        server.vhosts["/"].apply_policies
        session.paused_reason.should eq "store_error"
        session.message_count.should be > 1

        # The limit fails again: still paused, nothing is delivered that it would drop
        LavinMQ::MQTT::SessionMessageStore.fail_next_delete = true
        Log.capture("lmq.mqtt.session", :error) do |logs|
          session.resume!
          logs.next(:error, /Paused due to a temporary message store error/).empty
        end
        session.paused_reason.should eq "store_error"
        session.message_count.should be > 1

        session.resume!
        session.state.should eq LavinMQ::QueueState::Running
        session.message_count.should eq 1
      end
    ensure
      LavinMQ::MQTT::SessionMessageStore.fail_next_delete = false
    end

    it "applies max-length while paused by an operator" do
      with_server do |server|
        deliver_unacked(server, [] of String)
        session = server.vhosts["/"].session("mqtt.resumer")
        session.pause!
        defs = {"max-length" => JSON::Any.new(1_i64)} of String => JSON::Any
        server.vhosts["/"].add_policy("ml", "^mqtt\\.", "queues", defs, 10_i8, apply: false)
        server.vhosts["/"].apply_policies
        publish_from(server, "a/b", ["1", "2", "3"])
        session.message_count.should eq 1
      end
    end

    it "keeps a pause by an operator over a restart of the broker" do
      with_server(clean_dir: false) do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "resumer")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
          session = server.vhosts["/"].session("mqtt.resumer")
          session.pause!
          session.state.should eq LavinMQ::QueueState::Paused
          session.paused_reason.should eq "operator"
          publish_from(server, "a/b", ["1"])
          expect_no_packet(io)
          session.message_count.should eq 1
          disconnect(io)
        end
      end
      with_server do |server|
        session = server.vhosts["/"].session("mqtt.resumer")
        session.state.should eq LavinMQ::QueueState::Paused
        with_client_io(server) do |io|
          connect(io, client_id: "resumer")
          expect_no_packet(io)
          session.resume!
          session.state.should eq LavinMQ::QueueState::Running
          session.paused_reason.should be_nil
          File.exists?(session.@paused_file).should be_false
          read_publish(io).payload.should eq "1".to_slice
          disconnect(io)
        end
      end
    end

    it "forgets an owed id when a max-length policy drops its message" do
      with_server do |server|
        deliver_unacked(server, ["1"])

        vhost = server.vhosts["/"]
        session = vhost.session("mqtt.resumer")
        wait_for { session.client.nil? }
        session.message_count.should eq 1

        defs = {"max-length" => JSON::Any.new(0_i64)} of String => JSON::Any
        vhost.add_policy("ml", "^mqtt\\.", "queues", defs, 10_i8, apply: false)
        vhost.apply_policies

        session.message_count.should eq 0
        session.@packet_ids.@resends.should be_empty
      end
    end

    it "does not resend under packet id 0 [MQTT-2.3.1-1]" do
      with_server do |server|
        deliver_unacked(server, ["1"])

        session = server.vhosts["/"].session("mqtt.resumer")
        wait_for { session.client.nil? }

        # Planted, as `next_id` never hands out 0. Guards the zero check in
        # `delivery_id`: reissued from memory, the client would reject the
        # illegal id and get it again on every reconnect.
        sp = session.@packet_ids.@resends.keys.first
        session.@packet_ids.@resends[sp] = 0u16

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")

          resent = read_publish(io)
          resent.packet_id.should_not eq 0u16
          String.new(resent.payload).should eq "1"

          disconnect(io)
        end
      end
    end

    it "keeps the ids of the messages a partial purge left behind" do
      with_server do |server|
        sent = deliver_unacked(server, ["0", "1", "2"])

        session = server.vhosts["/"].session("mqtt.resumer")
        wait_for { session.client.nil? }
        # A purge takes the requeued messages first, in delivery order, so "0"
        # goes and the two the client still holds ids for stay.
        session.purge(1).should eq 1
        session.@packet_ids.@resends.size.should eq 2

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")

          resent = read_publishes(io, 2)
          resent.map(&.packet_id).should eq sent[1..].map(&.packet_id)
          resent.map { |p| String.new(p.payload) }.should eq ["1", "2"]

          disconnect(io)
        end
      end
    end

    it "forgets the ids of every owed message a purge deletes" do
      with_server do |server|
        deliver_unacked(server, ["0", "1", "2"])

        session = server.vhosts["/"].session("mqtt.resumer")
        wait_for { session.client.nil? }
        publish_from(server, "a/b", ["3", "4"])
        wait_for { session.message_count == 5 }

        # The three owed messages are requeued, and a purge takes those first, so
        # this deletes every message an id is remembered for and leaves the two
        # that were published while the session was offline.
        session.purge(3).should eq 3
        session.message_count.should eq 2
        session.@packet_ids.@resends.should be_empty
      end
    end

    # Two remembered sps mapped to one id, which the store cannot produce on its
    # own - `@requeued` is sp-sorted and drains before any new message.
    it "passes over a remembered id that is already in flight" do
      with_server do |server|
        sent = deliver_unacked(server, ["0", "1"])
        first_id = sent.first.packet_id.should_not be_nil

        session = server.vhosts["/"].session("mqtt.resumer")
        wait_for { session.client.nil? }

        # Point the second message at the first one's id. Resends go out in sp
        # order, so the first delivery books that id and the second one arrives
        # to find it taken.
        second_sp = session.@packet_ids.@resends.keys.last
        session.@packet_ids.@resends[second_sp] = first_id

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")

          resent = read_publishes(io, 2)
          resent.map { |p| String.new(p.payload) }.should eq ["0", "1"]
          resent.first.packet_id.should eq first_id
          # Both still booked, under different ids. `wait_for` because
          # `@unacked[id] = sp` is written after the yielding send.
          resent.last.packet_id.should_not eq first_id
          wait_for { session.@packet_ids.@entries.size == 2 }

          disconnect(io)
        end
      end
    end

    it "counts the resent window against the inflight limit" do
      LavinMQ::Config.instance.max_inflight_messages = 3u16
      with_server do |server|
        sent = [] of UInt16?

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}))
          publish_from(server, "a/b", ["0", "1", "2", "3"])

          sent = read_publishes(io, 3).map &.packet_id
          expect_no_packet(io)
          disconnect(io)
        end

        with_client_io(server) do |io|
          connect(io, client_id: "resumer")

          resent = read_publishes(io, 3)
          resent.each &.dup?.should be_true
          resent.map(&.packet_id).should eq sent
          # The window is still full, so the fourth message stays in the store.
          expect_no_packet(io)

          # Acking one frees a slot, and the fourth is delivered with a fresh id.
          puback(io, resent.first.packet_id)
          fourth = read_publish(io)
          String.new(fourth.payload).should eq "3"
          sent.should_not contain fourth.packet_id

          disconnect(io)
        end
      end
    ensure
      LavinMQ::Config.instance.max_inflight_messages = UInt16::MAX
    end
  end
end

# Reads from the socket, fails every write with an error that is not an
# IO::Error, like the OpenSSL::SSL::Error a TLS socket raises
private class NonIOErrorWriteIO < IO
  class Error < Exception; end

  def initialize(@io : IO)
  end

  def read(slice : Bytes)
    @io.read(slice)
  end

  def write(slice : Bytes) : Nil
    raise Error.new("write failed")
  end

  def close
    @io.close
  end

  def closed?
    @io.closed?
  end
end

module MqttSpecs
  extend MqttHelpers
  extend MqttMatchers

  # A durable subscriber that is offline, so messages are stored for it
  def self.offline_subscriber(server, topic = "a/b", qos = 1u8)
    with_client_io(server) do |io|
      connect(io, client_id: "sub", clean_session: false)
      subscribe(io, topic_filters: mk_topic_filters({topic, qos}))
      disconnect(io)
    end
  end

  describe "inbound QoS 2 across a broker restart" do
    it "does not route a PUBLISH re-sent after a restart again [MQTT-4.3.3-2]" do
      with_server(clean_dir: false) do |server|
        offline_subscriber(server)
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16)
          disconnect(io)
        end
      end
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16, dup: true)
          pubrel(io, 7u16)
          read_packet(io).should be_a(MQTT::Protocol::PubComp)
          disconnect(io)
        end
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          read_publish(io).payload.should eq "1".to_slice
          expect_no_packet(io)
        end
      end
    end

    # Invariant guard: passes before the log exists, protects the release path
    it "routes a reused packet id after a restart once it was released" do
      with_server(clean_dir: false) do |server|
        offline_subscriber(server)
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          publish_qos2(io, 7u16, topic: "a/b", payload: "1".to_slice)
          disconnect(io)
        end
      end
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          publish_qos2(io, 7u16, topic: "a/b", payload: "2".to_slice)
          disconnect(io)
        end
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          Array.new(2) { String.new(read_publish(io).payload) }.should eq ["1", "2"]
        end
      end
    end

    # A process crash after the routing keeps both writes, so the window for
    # a duplicate is the routing itself, not a drain
    it "records the packet id as it routes, and makes both durable in the PUBREC's drain" do
      with_server do |server|
        offline_subscriber(server)
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          with_drain_held do |gate|
            publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16, expect_response: false)
            pingpong(io) # routed
            log = client_session(server, "pub").@journal.should_not(be_nil)
            log.held?(7u16).should be_true
            expect_no_packet(io) # no PUBREC before either is durable
            step_drain(gate)
            read_packet(io).as(MQTT::Protocol::PubRec).packet_id.should eq 7u16
            last_sync = server.persister.last_sync.should_not be_nil
            last_sync.paths.should contain log.@path
            last_sync.paths.any?(&.ends_with?("msgs.0000000001")).should be_true
          end
        end
      end
    end

    it "routes a re-send after a restart of a PUBLISH refused during the disk alarm" do
      with_server(clean_dir: false) do |server|
        offline_subscriber(server)
        # Keeps the stats loop from starting flow again
        LavinMQ::Config.instance.free_disk_min = Int64::MAX
        server.flow(false)
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16, expect_response: false)
          io.should be_closed
        end
      ensure
        LavinMQ::Config.instance.free_disk_min = 0
      end
      # A record written before the routing would survive this and dedupe the re-send
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16, dup: true)
          pubrel(io, 7u16)
          read_packet(io).should be_a(MQTT::Protocol::PubComp)
          disconnect(io)
        end
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          String.new(read_publish(io).payload).should eq "1"
        end
      end
    end

    it "closes the connection when an acknowledgement fails with a non-IO error" do
      with_server do |server|
        offline_subscriber(server)
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          with_drain_held do |gate|
            publish(io, topic: "a/b", payload: "1".to_slice, qos: 1u8, packet_id: 1u16, expect_response: false)
            publish(io, topic: "a/b", payload: "2".to_slice, qos: 2u8, packet_id: 7u16, expect_response: false)
            pingpong(io) # both routed and recorded
            client = client_session(server, "pub").client.should_not be_nil
            pointerof(client.@io).value = MQTT::Protocol::IO.new(NonIOErrorWriteIO.new(client.@io.io))
            release_drain(gate)
          end
          io.should be_closed
        end
      end
    end

    it "keeps a held packet id over a takeover before its PUBREC" do
      with_server(clean_dir: false) do |server|
        offline_subscriber(server)
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          with_drain_held do |gate|
            publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16, expect_response: false)
            pingpong(io) # routed and recorded
            with_client_io(server) do |io2|
              connect(io2, client_id: "pub", clean_session: false) # takeover
              release_drain(gate)
              log = client_session(server, "pub").@journal.should_not(be_nil)
              log.held?(7u16).should be_true
              # The PUBREC is the old connection's; the new one gets nothing
              expect_no_packet(io2)
              disconnect(io2)
            end
          end
        end
      end
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16, dup: true)
          pubrel(io, 7u16)
          read_packet(io).should be_a(MQTT::Protocol::PubComp)
          disconnect(io)
        end
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          read_publish(io).payload.should eq "1".to_slice
          expect_no_packet(io)
        end
      end
    end

    it "creates no log for a durable session that only uses QoS 0 and 1" do
      with_server do |server|
        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "sub", clean_session: false)
          subscribe(sub_io, topic_filters: mk_topic_filters({"a/b", 1u8}))
          with_client_io(server) do |pub_io|
            connect(pub_io, client_id: "pub", clean_session: false)
            publish(pub_io, topic: "a/b", payload: "0".to_slice, qos: 0u8, expect_response: false)
            publish(pub_io, topic: "a/b", payload: "1".to_slice, qos: 1u8, packet_id: 1u16)
            disconnect(pub_io)
          end
          read_publish(sub_io)
          pub = read_publish(sub_io)
          puback(sub_io, pub.packet_id.should_not be_nil)
          pingpong(sub_io)
          File.exists?(server.vhosts["/"].session("mqtt.sub").@journal_path).should be_false
          # The publisher's session never became a queue, so it has no files
          server.vhosts["/"].session?("mqtt.pub").should be_nil
        end
      end
    end

    it "costs one drain for a pipelined burst of QoS 2 publishes" do
      with_server do |server|
        offline_subscriber(server)
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          with_drain_held do |gate|
            (1u16..3u16).each do |id|
              publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: id, expect_response: false)
            end
            pingpong(io) # all three are routed and recorded
            client_session(server, "pub").@journal.should_not(be_nil).size.should eq 3
            step_drain(gate)
            Array.new(3) { read_packet(io).as(MQTT::Protocol::PubRec).packet_id }.should eq [1u16, 2u16, 3u16]
          end
        end
      end
    end

    it "completes the handshake with sync disabled" do
      LavinMQ::Config.instance.sync = false
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          publish_qos2(io, 7u16, topic: "a/b")
        end
      end
    ensure
      LavinMQ::Config.instance.sync = true
    end
  end

  # Delivers `count` QoS 2 messages to a connected "sub", completing all but
  # the last, so the last one goes out under a packet id other than 1.
  def self.deliver_with_id_past_one(server, io, count = 3)
    subscribe(io, topic_filters: mk_topic_filters({"a/b", 2u8}))
    with_client_io(server) do |pub_io|
      connect(pub_io, client_id: "pub")
      count.times { |i| publish_qos2(pub_io, (i + 1).to_u16, topic: "a/b", payload: i.to_s.to_slice) }
      disconnect(pub_io)
    end
    # All of them first: the session sends ahead of our acknowledgements
    pubs = Array.new(count) { read_publish(io) }
    pubs[0...-1].each do |pub|
      pubrec(io, pub.packet_id.should_not be_nil)
      read_packet(io).should be_a(MQTT::Protocol::PubRel)
      pubcomp(io, pub.packet_id.should_not be_nil)
    end
    pingpong(io) # the PUBCOMPs are handled before a restart can close the session
    pubs.last
  end

  describe "outbound QoS 2 across a broker restart" do
    it "re-sends an unacknowledged PUBLISH under its original id with DUP [MQTT-4.4.0-1]" do
      sent = nil
      with_server(clean_dir: false) do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          sent = deliver_with_id_past_one(server, io)
          disconnect(io)
        end
      end
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          resent = read_publish(io)
          original = sent.should_not be_nil
          resent.packet_id.should eq original.packet_id
          resent.dup?.should be_true
          resent.payload.should eq original.payload
        end
      end
    end

    it "re-sends the PUBREL owed after PUBREC, and not the message" do
      id = 0u16
      with_server(clean_dir: false) do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          id = deliver_with_id_past_one(server, io).packet_id.should_not be_nil
          pubrec(io, id)
          read_packet(io).should be_a(MQTT::Protocol::PubRel)
          disconnect(io)
        end
      end
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          read_packet(io).as(MQTT::Protocol::PubRel).packet_id.should eq id
          expect_no_packet(io)
        end
      end
    end

    # Invariant guard: passes before the log exists, protects the PUBCOMP record
    it "re-sends nothing after PUBCOMP" do
      with_server(clean_dir: false) do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          pub = deliver_with_id_past_one(server, io)
          pubrec(io, pub.packet_id.should_not be_nil)
          read_packet(io).should be_a(MQTT::Protocol::PubRel)
          pubcomp(io, pub.packet_id.should_not be_nil)
          pingpong(io)
          disconnect(io)
        end
      end
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          expect_no_packet(io)
        end
      end
    end

    it "sends a batch of QoS 2 PUBLISHes after one drain" do
      with_server do |server|
        offline_subscriber(server, qos: 2u8)
        session = server.vhosts["/"].session("mqtt.sub")
        with_drain_held do |gate|
          with_client_io(server) do |pub_io|
            connect(pub_io, client_id: "pub")
            3.times { |i| publish(pub_io, topic: "a/b", qos: 2u8, packet_id: (i + 1).to_u16, expect_response: false) }
            pingpong(pub_io)
          end
          with_client_io(server) do |sub_io|
            connect(sub_io, client_id: "sub", clean_session: false)
            wait_for { session.@packet_ids.in_window == 3 } # all recorded, one wait
            expect_no_packet(sub_io)
            step_drain(gate)
            3.times { read_publish(sub_io).qos.should eq 2u8 }
          end
        end
      end
    end

    it "keeps publish order across a batch that a QoS 1 message ends" do
      with_server do |server|
        offline_subscriber(server, qos: 2u8)
        with_client_io(server) do |pub_io|
          connect(pub_io, client_id: "pub")
          [2u8, 1u8, 2u8].each_with_index do |qos, i|
            publish(pub_io, topic: "a/b", payload: i.to_s.to_slice, qos: qos, packet_id: (i + 1).to_u16, expect_response: false)
          end
          pingpong(pub_io)
        end
        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "sub", clean_session: false)
          pubs = Array.new(3) { read_publish(sub_io) }
          pubs.map { |p| {String.new(p.payload), p.qos, p.dup?} }.should eq [{"0", 2u8, false}, {"1", 1u8, false}, {"2", 2u8, false}]
        end
      end
    end

    it "keeps re-sends under their original ids within max_inflight_messages" do
      with_server do |server|
        offline_subscriber(server, qos: 2u8)
        with_client_io(server) do |pub_io|
          connect(pub_io, client_id: "pub")
          5.times { |i| publish(pub_io, topic: "a/b", qos: 2u8, packet_id: (i + 1).to_u16, expect_response: false) }
          pingpong(pub_io)
        end
        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "sub", clean_session: false)
          5.times { read_publish(sub_io) }
          disconnect(sub_io)
        end
        LavinMQ::Config.instance.max_inflight_messages = 2u16
        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "sub", clean_session: false)
          2.times { read_publish(sub_io).dup?.should be_true }
          expect_no_packet(sub_io)
        end
      ensure
        LavinMQ::Config.instance.max_inflight_messages = UInt16::MAX
      end
    end

    it "sends a QoS 2 PUBLISH only once its packet id is durable" do
      with_server do |server|
        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "sub", clean_session: false)
          subscribe(sub_io, topic_filters: mk_topic_filters({"a/b", 2u8}))
          with_client_io(server) do |pub_io|
            connect(pub_io, client_id: "pub")
            with_drain_held do |gate|
              publish(pub_io, topic: "a/b", qos: 2u8, packet_id: 1u16, expect_response: false)
              ping(sub_io)
              read_packet(sub_io).should be_a(MQTT::Protocol::PingResp)
              expect_no_packet(sub_io)
              release_drain(gate)
              read_publish(sub_io).qos.should eq 2u8
            end
          end
        end
      end
    end

    it "re-sends under the recorded packet id when the send fails" do
      with_server do |server|
        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "sub", clean_session: false)
          subscribe(sub_io, topic_filters: mk_topic_filters({"a/b", 2u8}))
          client = server.vhosts["/"].session("mqtt.sub").client.should_not be_nil
          with_client_io(server) do |pub_io|
            connect(pub_io, client_id: "pub")
            with_drain_held do |gate|
              publish(pub_io, topic: "a/b", qos: 2u8, packet_id: 1u16, expect_response: false)
              ping(sub_io)
              read_packet(sub_io).should be_a(MQTT::Protocol::PingResp)
              # The PUBLISH_SENT record is written and waiting, so the send
              # fails after the client may already hold the id
              pointerof(client.@io).value = MQTT::Protocol::IO.new(NonIOErrorWriteIO.new(client.@io.io))
              release_drain(gate)
            end
          end
          sub_io.should be_closed
        end
        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "sub", clean_session: false)
          resent = read_publish(sub_io)
          resent.packet_id.should eq 1u16
          resent.dup?.should be_true
          disconnect(sub_io)
        end
      end
    end

    it "syncs the ack file of the PUBREC'd message before the PUBREL" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          pub = deliver_with_id_past_one(server, io, count: 1)
          pubrec(io, pub.packet_id.should_not be_nil)
          read_packet(io).should be_a(MQTT::Protocol::PubRel)
          last_sync = server.persister.last_sync.should_not be_nil
          last_sync.paths.any?(&.ends_with?("acks.0000000001")).should be_true
        end
      end
    end

    # Its packet id record is synced before the send, so on power loss the
    # message must not be the part that is lost
    it "syncs a retained message replayed at QoS 2 with its packet id record" do
      with_server do |server|
        with_client_io(server) do |pub_io|
          connect(pub_io, client_id: "pub")
          publish(pub_io, topic: "a/b", payload: "retained".to_slice, qos: 1u8, retain: true)
        end
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2u8}))
          read_publish(io).qos.should eq 2u8
          last_sync = server.persister.last_sync.should_not be_nil
          last_sync.paths.any?(&.ends_with?("qos2")).should be_true
          last_sync.paths.any?(&.ends_with?("msgs.0000000001")).should be_true
        end
      end
    end

    it "waits for the packet id record again when re-sending after a takeover" do
      # The first record may not be durable, so the re-send must not skip it.
      # Also guards the requeue `client=` does while the deliver_loop waits:
      # the PUBLISH must go out once, on the new connection.
      with_server do |server|
        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "sub", clean_session: false)
          subscribe(sub_io, topic_filters: mk_topic_filters({"a/b", 2u8}))
          session = server.vhosts["/"].session("mqtt.sub")
          with_drain_held do |gate|
            with_client_io(server) do |pub_io|
              connect(pub_io, client_id: "pub")
              publish(pub_io, topic: "a/b", qos: 2u8, packet_id: 1u16, expect_response: false)
            end
            wait_for { session.@packet_ids.in_window == 1 } # the deliver_loop waits
            with_client_io(server) do |io2|
              connect(io2, client_id: "sub", clean_session: false) # takeover
              step_drain(gate)
              wait_for { session.@packet_ids.in_window == 1 } # reserved again
              expect_no_packet(io2)
              release_drain(gate)
              resent = read_publish(io2)
              {resent.packet_id, resent.dup?}.should eq({1u16, true})
              expect_no_packet(io2)
            end
          end
        end
      end
    end
    it "recovers the same packet id held inbound and outbound independently" do
      with_server(clean_dir: false) do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "both", clean_session: false)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2u8}))
          session = server.vhosts["/"].session("mqtt.both")
          ids = session.@packet_ids
          pointerof(ids.@count).value = 4u16
          publish(io, topic: "a/b", payload: "x".to_slice, qos: 2u8, packet_id: 5u16, expect_response: false)
          packets = {read_packet(io), read_packet(io)}
          packets.count(&.is_a?(MQTT::Protocol::PubRec)).should eq 1
          packets.find(&.is_a?(MQTT::Protocol::Publish)).as(MQTT::Protocol::Publish).packet_id.should eq 5u16
          disconnect(io)
        end
      end
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "both", clean_session: false)
          resent = read_publish(io)
          {resent.packet_id, resent.dup?}.should eq({5u16, true})
          publish(io, topic: "a/b", payload: "x".to_slice, qos: 2u8, packet_id: 5u16, dup: true)
          pubrel(io, 5u16)
          read_packet(io).should be_a(MQTT::Protocol::PubComp)
          expect_no_packet(io) # not routed a second time
        end
      end
    end
  end
end

require "../../../src/lavinmq/clustering/server"
require "../../../src/lavinmq/clustering/client"

module MqttSpecs
  # The journal came from a different host boot. Keep a valid header so
  # this exercises recovery of a reordered disk image, not corruption.
  def self.change_writer(path : String)
    bytes = File.read(path).to_slice.dup
    bytes[4] ^= 1u8
    IO::ByteFormat::SystemEndian.encode(Digest::CRC32.checksum(bytes[0, 12]), bytes[12, 4])
    File.write(path, bytes)
  end

  describe "QoS 2 recovery evidence" do
    it "keeps only proven receipts after power loss, including across a second restart" do
      path = ""
      with_server(clean_dir: false) do |server|
        offline_subscriber(server)
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          publish(io, topic: "a/b", qos: 2u8, packet_id: 1u16)
          session = client_session(server, "pub")
          session.@msg_store.should be_nil
          path = session.@journal_path
          # Model a second receipt reaching disk ahead of its destination.
          # The actual body is deliberately absent in this image.
          session.@msg_store_lock.synchronize { session.@journal.should_not(be_nil).receive(2u16) }
          disconnect(io)
        end
      end
      change_writer(path)
      with_server(clean_dir: false) do |server|
        session = client_session(server, "pub")
        session.held?(1u16).should be_true
        session.held?(2u16).should be_false
      end
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          publish_qos2(io, 1u16, topic: "a/b", dup: true)
          publish_qos2(io, 2u16, topic: "a/b", dup: true)
          client_session(server, "sub").message_count.should eq 2
        end
      end
    end

    it "keeps the previous boot's proven receipt separate from reuse of its id" do
      path = ""
      with_server(clean_dir: false) do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          publish_qos2(io, 7u16, topic: "a/b")
          session = client_session(server, "pub")
          path = session.@journal_path
          session.@msg_store_lock.synchronize { session.@journal.should_not(be_nil).receive(7u16) }
        end
      end
      change_writer(path)
      with_server do |server|
        client_session(server, "pub").held?(7u16).should be_false
      end
    end

    it "isolates an unsupported journal without rewriting it or delivering a guessed phase" do
      path = ""
      with_server(clean_dir: false) do |server|
        offline_subscriber(server)
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          publish(io, topic: "a/b", qos: 2u8, packet_id: 1u16)
          path = client_session(server, "pub").@journal_path
        end
      end
      File.write(path, "unsupported journal schema")
      with_server do |server|
        client_session(server, "pub").state.failed?.should be_true
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          read_publish(io).qos.should eq 1
        end
        File.read(path).should eq "unsupported journal schema"
      end
    end

    it "compacts both directions and recovers after a partial final append" do
      with_server do |server|
        path = File.join(server.vhosts["/"].data_dir, "test-journal")
        log = LavinMQ::MQTT::QoS2Journal.new(path, server.persister, nil)
        log.open { fail "Unexpected binding" }
        position = LavinMQ::SegmentPosition.new(3u32, 99u32, 32u32)
        log.sent(8u16, position)
        log.confirm(log.receive(8u16))
        (LavinMQ::MQTT::QoS2Journal::CAPACITY // 32).times do
          log.receive(5u16)
          log.release(5u16)
        end
        log.close
        File.size(path).should be < 1024
        File.open(path, "a", &.write_bytes(21u32))
        log = LavinMQ::MQTT::QoS2Journal.new(path, server.persister, nil)
        bindings = Hash(UInt16, LavinMQ::SegmentPosition).new
        log.open { |id, sp| bindings[id] = sp }
        bindings.should eq({8u16 => position})
        log.held?(8u16).should be_true
        log.held?(5u16).should be_false
        log.close
      end
    end

    it "resumes both directions from the follower, even without the final receipt marker" do
      config = LavinMQ::Config.instance
      follower = config.dup
      follower.data_dir = File.tempname
      follower.metrics_http_port = -1
      Dir.mkdir(follower.data_dir)
      replica = LavinMQ::Clustering::Server.new(config, NullCoordinator.new, 0)
      listener = TCPServer.new("localhost", 0)
      port = listener.local_address.port
      spawn replica.listen(listener)
      path = ""
      with_server(clean_dir: false, replicator: replica) do |server|
        offline_subscriber(server, qos: 2u8)
        client = LavinMQ::Clustering::Client.new(follower, 1, replica.password, proxy: false)
        done = Channel(Nil).new
        spawn do
          client.follow("localhost", port)
        ensure
          done.close
        end
        begin
          wait_for { replica.followers.first?.try &.synced? }
          with_client_io(server) do |io|
            connect(io, client_id: "pub", clean_session: false)
            publish(io, topic: "a/b", qos: 2u8, packet_id: 7u16)
            path = client_session(server, "pub").@journal_path.sub(config.data_dir, follower.data_dir)
          end
          with_client_io(server) do |io|
            connect(io, client_id: "sub", clean_session: false)
            pubrec(io, read_publish(io).packet_id.should_not(be_nil))
            read_packet(io).should be_a(MQTT::Protocol::PubRel)
          end
        ensure
          client.close
          done.receive?
        end
      end
      # Cut the ordered stream after Received and before DurableThrough.
      File.open(path, "r+") { |f| f.truncate(2 * LavinMQ::MQTT::QoS2Journal::WIDTH) }
      change_writer(path)
      with_server(config: follower) do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          publish_qos2(io, 7u16, topic: "a/b", dup: true)
        end
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          read_packet(io).as(MQTT::Protocol::PubRel).packet_id.should eq 1
          pubcomp(io, 1u16)
          expect_no_packet(io)
        end
      end
    ensure
      replica.try &.close
    end
  end
end

module MqttSpecs
  describe "QoS 2 session shutdown" do
    it "removes a session from the definitions when removing its files fails" do
      # Root unlinks regardless of the directory's mode
      pending!("needs a non-root user") if LibC.getuid.zero?
      dir = ""
      with_server do |server|
        vhost = server.vhosts["/"]
        # A publish-only session: a packet id log and no message store
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16)
          disconnect(io)
        end
        dir = vhost.session("mqtt.pub").@data_dir
        # Its files can't be unlinked, as on a disk error
        File.chmod(dir, 0o555)
        # A clean CONNECT deletes the session
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: true, expect_response: false)
          read_packet(io) rescue nil
        end
        wait_for { vhost.session?("mqtt.pub").nil? }
        File.chmod(dir, 0o755)
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          suback = subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8})).as(MQTT::Protocol::SubAck)
          suback.return_codes.should eq [MQTT::Protocol::SubAck::ReturnCode::QoS1]
        end
      end
    ensure
      dir.try { |d| File.chmod(d, 0o755) if Dir.exists?(d) }
    end

    it "delivers no message of a deleted session whose files could not be removed to its replacement" do
      # Root unlinks regardless of the directory's mode
      pending!("needs a non-root user") if LibC.getuid.zero?
      dir = ""
      with_server do |server|
        vhost = server.vhosts["/"]
        offline_subscriber(server)
        with_client_io(server) do |io|
          connect(io, client_id: "pub")
          publish(io, topic: "a/b", payload: "stale".to_slice, qos: 1u8)
          disconnect(io)
        end
        dir = vhost.session("mqtt.sub").@data_dir
        File.chmod(dir, 0o555)
        # A clean CONNECT deletes the session
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: true, expect_response: false)
          read_packet(io) rescue nil
        end
        wait_for { vhost.session?("mqtt.sub").nil? }
        # Still failing: its replacement can't become a queue
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8}), expect_response: false)
          packet = read_packet(io) rescue nil
          packet.should_not be_a(MQTT::Protocol::Publish)
          packet.should_not be_a(MQTT::Protocol::SubAck)
        end
        File.chmod(dir, 0o755)
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 1u8})).should be_a(MQTT::Protocol::SubAck)
          expect_no_packet(io)
        end
      end
    ensure
      dir.try { |d| File.chmod(d, 0o755) if Dir.exists?(d) }
    end

    it "deletes a session whose PUBLISH waits to be durable" do
      # By identity, not by count: other specs' loops may die meanwhile
      deliver_loops = -> do
        loops = Set(Fiber).new
        Fiber.each { |f| loops << f if f.name == "Session#deliver_loop" && !f.dead? }
        loops
      end
      with_server do |server|
        with_client_io(server) do |sub_io|
          before = deliver_loops.call
          connect(sub_io, client_id: "sub", clean_session: false)
          subscribe(sub_io, topic_filters: mk_topic_filters({"a/b", 2u8}))
          session = server.vhosts["/"].session("mqtt.sub")

          loop_fiber = nil
          with_drain_held do |gate|
            with_client_io(server) do |pub_io|
              connect(pub_io, client_id: "pub")
              publish(pub_io, topic: "a/b", qos: 2u8, packet_id: 1u16, expect_response: false)
              disconnect(pub_io)
            end
            wait_for { session.@packet_ids.in_window == 1 } # the deliver_loop waits
            started = deliver_loops.call - before
            started.size.should eq 1
            loop_fiber = started.first
            server.vhosts["/"].delete_queue("mqtt.sub")
            release_drain(gate)
          end
          fiber = loop_fiber.should_not be_nil
          wait_for { fiber.dead? }
        end
        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "sub", clean_session: false)
          subscribe(sub_io, topic_filters: mk_topic_filters({"a/b", 2u8}))
          with_client_io(server) do |pub_io|
            connect(pub_io, client_id: "pub")
            publish_qos2(pub_io, 2u16, topic: "a/b", payload: "2".to_slice)
          end
          pub = read_publish(sub_io)
          {pub.qos, String.new(pub.payload)}.should eq({2u8, "2"})
        end
      end
    end

    it "stops delivering QoS 2 once the persister has stopped" do
      with_server do |server|
        offline_subscriber(server, qos: 2u8)
        session = server.vhosts["/"].session("mqtt.sub")
        server.persister.close
        with_client_io(server) do |pub_io|
          connect(pub_io, client_id: "pub")
          3.times { |i| publish(pub_io, topic: "a/b", qos: 2u8, packet_id: (i + 1).to_u16, expect_response: false) }
          pingpong(pub_io)
        end
        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "sub", clean_session: false)
          wait_for { session.state.paused? }
          expect_no_packet(sub_io)
          # One batch of all three, and requeued messages are not recorded again
          session.@packet_ids.in_window.should eq 3
        end
      end
    end
  end
end

module MqttSpecs
  describe "QoS 2 interrupted exchanges" do
    it "resumes an unconfirmed receipt from the page cache after a process crash" do
      image = LavinMQ::Config.instance.dup
      image.data_dir = File.tempname
      with_server do |server|
        offline_subscriber(server)
        with_client_io(server) do |pub|
          connect(pub, client_id: "pub", clean_session: false)
          with_drain_held do
            publish(pub, topic: "a/b", qos: 2u8, packet_id: 7u16, expect_response: false)
            pingpong(pub)
            # Copy the live files with the mmap padding intact, before either
            # a successful drain or a graceful shutdown can change the image.
            FileUtils.cp_r(LavinMQ::Config.instance.data_dir, image.data_dir)
          end
        end
      end
      with_server(config: image) do |server|
        with_client_io(server) do |pub|
          connect(pub, client_id: "pub")
          publish_qos2(pub, 7u16, topic: "a/b", dup: true)
          client_session(server, "sub").message_count.should eq 1
        end
      end
    end

    it "leaves an unrecordable outbound delivery queued and retries on resume" do
      with_server do |server|
        offline_subscriber(server, qos: 2u8)
        session = client_session(server, "sub")
        Dir.mkdir(session.@journal_path)
        with_client_io(server) do |pub|
          connect(pub, client_id: "pub")
          publish_qos2(pub, 2u16, topic: "a/b")
        end
        with_client_io(server) do |io|
          connect(io, client_id: "sub")
          wait_for { session.state.paused? }
          pingpong(io)
          session.message_count.should eq 1
          Dir.delete(session.@journal_path)
          session.resume!
          packet = read_publish(io)
          packet.dup?.should be_false
          packet.qos.should eq 2
        end
      end
    end

    it "withholds PUBREC on a failed destination even if its grant is QoS 1" do
      with_server do |server|
        offline_subscriber(server)
        session = client_session(server, "sub")
        session.@msg_store.should_not(be_nil).@failed.set(true)
        with_client_io(server) do |pub|
          connect(pub, client_id: "pub")
          publish(pub, topic: "a/b", qos: 2u8, packet_id: 2u16, expect_response: false)
          pub.should be_closed
        end
        client_session(server, "pub").held?(2u16).should be_false
        session.@msg_store.should_not(be_nil).@failed.set(false)
        with_client_io(server) do |pub|
          connect(pub, client_id: "pub")
          publish_qos2(pub, 2u16, topic: "a/b", dup: true)
          session.message_count.should eq 1
        end
      end
    end
  end
end
