require "../spec_helper"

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

  # The log is created by its first record. While open its file is
  # capacity-sized, so this is the logical size.
  def self.log_size(log : LavinMQ::MQTT::PacketIdLog) : Int64
    log.@mfile.try(&.size) || 0i64
  end

  # A durable subscriber that is offline, so messages are stored for it
  def self.offline_subscriber(server, topic = "a/b", qos = 1u8)
    with_client_io(server) do |io|
      connect(io, client_id: "sub", clean_session: false)
      subscribe(io, topic_filters: mk_topic_filters({topic, qos}))
      disconnect(io)
    end
  end

  it "resumes PUBREL and suppresses publisher retries after promoting a mixed QoS follower" do
    config = LavinMQ::Config.instance
    size = config.segment_size
    config.segment_size = 512
    with_datadir do |dir|
      follower = config.dup
      follower.data_dir = dir
      follower.metrics_http_port = -1
      replica = LavinMQ::Clustering::Server.new(config, NullCoordinator.new, 0)
      listener = TCPServer.new("localhost", 0)
      port = listener.local_address.port
      spawn replica.listen(listener)
      with_server(replicator: replica) do |server|
        offline_subscriber(server, qos: 2u8)
        with_client_io(server) do |pub|
          connect(pub, client_id: "pub")
          publish(pub, topic: "a/b", qos: 2u8, packet_id: 7u16)
          disconnect(pub)
        end
        wait_for { server.vhosts["/"].session("mqtt.pub").client.nil? }
        client = LavinMQ::Clustering::Client.new(follower, 1, replica.password, proxy: false)
        spawn client.follow("localhost", port)
        wait_for { replica.followers.any?(&.synced?) }
        with_client_io(server) do |pub|
          connect(pub, client_id: "pub")
          publish(pub, topic: "a/b", qos: 2u8, packet_id: 7u16, dup: true)
          publish(pub, topic: "a/b", qos: 1u8, packet_id: 8u16)
          publish(pub, topic: "a/b", qos: 1u8, packet_id: 9u16, payload: ("x" * 512).to_slice)
          publish_qos2(pub, 10u16, topic: "other")
        end
        with_client_io(server) do |sub|
          connect(sub, client_id: "sub")
          first, second, last = Array.new(3) { read_publish(sub) }
          {first.qos, second.qos, last.qos}.should eq({2, 1, 1})
          first.packet_id.should eq 1
          pubrec(sub, 1u16)
          puback(sub, second.packet_id)
          read_packet(sub).as(MQTT::Protocol::PubRel).packet_id.should eq 1
          puback(sub, last.packet_id)
          pingpong(sub)
          server.persister.sync_marked
          replica.wait_for_followers
        end
      ensure
        client.try &.close
        replica.close
      end
      with_server(config: follower) do |server|
        with_client_io(server) do |pub|
          connect(pub, client_id: "pub")
          publish_qos2(pub, 7u16, topic: "a/b", dup: true)
        end
        with_client_io(server) do |sub|
          connect(sub, client_id: "sub")
          read_packet(sub).as(MQTT::Protocol::PubRel).packet_id.should eq 1
          pubcomp(sub, 1u16)
          expect_no_packet(sub)
        end
      end
    end
  ensure
    config.segment_size = size if config && size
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

    it "syncs routed data before confirming the id and waits for both before PUBREC" do
      with_server do |server|
        offline_subscriber(server)
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          session = client_session(server, "pub")
          log = session.@packet_id_log.should_not be_nil
          with_drain_held do |gate|
            publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16, expect_response: false)
            pingpong(io) # routed
            log_size(log).should eq 0
            expect_no_packet(io) # no PUBREC before either is durable
            step_drain(gate)
            expect_no_packet(io) # the id still needs its confirmation
            routed = server.persister.last_sync.should_not be_nil
            routed.paths.should_not contain log.@path
            routed.paths.any?(&.ends_with?("msgs.0000000001")).should be_true
            step_drain(gate)
            read_packet(io).as(MQTT::Protocol::PubRec).packet_id.should eq 7u16
            receipt = server.persister.last_sync.should_not be_nil
            receipt.paths.should contain log.@path
            receipt.paths.should contain File.dirname(log.@path)
            receipt.paths.any?(&.ends_with?("msgs.0000000001")).should be_false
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

    it "records a held packet id when the publisher disconnects before its PUBREC" do
      with_server(clean_dir: false) do |server|
        offline_subscriber(server)
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          session = client_session(server, "pub")
          log = session.@packet_id_log.should_not be_nil
          with_drain_held do |gate|
            publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16, expect_response: false)
            pingpong(io) # the PUBLISH is routed
            disconnect(io)
            wait_for { session.client.nil? }
            log.@mfile.should be_nil
            release_drain(gate)
          end
          wait_for { server.persister.last_sync.try &.paths.includes?(log.@path) }
        end
      end
      with_server do |server|
        log = server.vhosts["/"].session("mqtt.pub").@packet_id_log.should_not be_nil
        log.@mfile.should_not(be_nil).closed?.should be_true
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16, dup: true)
          log.@mfile.should_not(be_nil).closed?.should be_true
          pubrel(io, 7u16)
          read_packet(io).should be_a(MQTT::Protocol::PubComp)
          log.@mfile.should_not(be_nil).closed?.should be_false
          disconnect(io)
        end
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          read_publish(io).payload.should eq "1".to_slice
          expect_no_packet(io)
        end
      end
    end

    it "closes the connection when an acknowledgement fails with a non-IO error" do
      with_server do |server|
        offline_subscriber(server)
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          session = client_session(server, "pub")
          session.@packet_id_log.should_not be_nil
          client = session.client.should_not be_nil
          with_drain_held do |gate|
            publish(io, topic: "a/b", payload: "1".to_slice, qos: 1u8, packet_id: 1u16, expect_response: false)
            publish(io, topic: "a/b", payload: "2".to_slice, qos: 2u8, packet_id: 7u16, expect_response: false)
            pingpong(io) # both routed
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
          session = client_session(server, "pub")
          log = session.@packet_id_log.should_not be_nil
          with_drain_held do |gate|
            publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16, expect_response: false)
            pingpong(io) # routed
            with_client_io(server) do |io2|
              connect(io2, client_id: "pub", clean_session: false) # takeover
              release_drain(gate)
              wait_for { server.persister.last_sync.try &.paths.includes?(log.@path) }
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

    it "waits for the receipt when two connections share the first drain" do
      with_server do |server|
        offline_subscriber(server)
        with_client_io(server) do |old|
          connect(old, client_id: "pub", clean_session: false)
          with_drain_held do |gate|
            publish(old, topic: "a/b", qos: 2u8, packet_id: 7u16, expect_response: false)
            pingpong(old)
            with_client_io(server) do |io|
              connect(io, client_id: "pub", clean_session: false)
              publish(io, topic: "a/b", qos: 2u8, packet_id: 7u16, dup: true, expect_response: false)
              pingpong(io)
              # Schedule the old writer first. It writes the receipt,
              # but its second sync is still blocked by the gate.
              session = client_session(server, "pub")
              log = session.@packet_id_log.should_not be_nil
              client = session.client.should_not be_nil
              client.@pending_acks.lock do
                step_drain(gate)
                wait_for { log_size(log) == 4 + 4 }
              end
              expect_no_packet(io)
              release_drain(gate)
              read_packet(io).as(MQTT::Protocol::PubRec).packet_id.should eq 7u16
              pubrel(io, 7u16)
              read_packet(io).should be_a(MQTT::Protocol::PubComp)
              publish_qos2(io, 7u16, topic: "a/b")
              server.vhosts["/"].session("mqtt.sub").message_count.should eq 2
            end
          end
        end
      end
    end

    it "keeps a recorded id if the broker stops before PUBREC" do
      gate = ::Channel(Nil).new
      io = nil
      begin
        with_server(clean_dir: false) do |server|
          offline_subscriber(server)
          pub_io = io = with_client_io(server)
          connect(pub_io, client_id: "pub", clean_session: false)
          log = client_session(server, "pub").@packet_id_log.should_not be_nil
          LavinMQ::Persister.drain_gate = gate
          publish(pub_io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16, expect_response: false)
          pingpong(pub_io)
          step_drain(gate)
          wait_for { log_size(log) == 4 + 4 }
          expect_no_packet(pub_io)
        end
      ensure
        release_drain(gate)
        io.try &.close
      end
      with_server do |server|
        with_client_io(server) do |publisher|
          connect(publisher, client_id: "pub", clean_session: false)
          publish(publisher, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16, dup: true)
          server.persister.last_sync.should_not(be_nil).syncfs.should be_true
          pubrel(publisher, 7u16)
          read_packet(publisher).should be_a(MQTT::Protocol::PubComp)
        end
        with_client_io(server) do |sub|
          connect(sub, client_id: "sub", clean_session: false)
          read_publish(sub).payload.should eq "1".to_slice
          expect_no_packet(sub)
        end
      end
    end

    it "routes a retry after the unsynced destination write is lost on the same boot" do
      gate = ::Channel(Nil).new
      io = nil
      path = ""
      before = ""
      begin
        with_server(clean_dir: false) do |server|
          offline_subscriber(server)
          pub_io = io = with_client_io(server)
          connect(pub_io, client_id: "pub", clean_session: false)
          publish_qos2(pub_io, 7u16, topic: "a/b", payload: "before".to_slice)
          session = server.vhosts["/"].session("mqtt.sub")
          path = File.join(session.@data_dir, "msgs.0000000001")
          before = File.read(path)
          LavinMQ::Persister.drain_gate = gate
          publish(pub_io, topic: "a/b", payload: "target".to_slice, qos: 2u8, packet_id: 7u16, expect_response: false)
          pingpong(pub_io)
          session.message_count.should eq 2
        end
      ensure
        release_drain(gate)
        io.try &.close
      end
      # Roll back only the subscriber segment. Preserve the publisher log.
      File.write(path, before)
      with_server do |server|
        server.vhosts["/"].session("mqtt.sub").message_count.should eq 1
        with_client_io(server) do |publisher|
          connect(publisher, client_id: "pub", clean_session: false)
          publish_qos2(publisher, 7u16, topic: "a/b", payload: "target".to_slice, dup: true)
          publish_qos2(publisher, 7u16, topic: "a/b", payload: "after".to_slice)
        end
        with_client_io(server) do |sub|
          connect(sub, client_id: "sub", clean_session: false)
          Array.new(3) { String.new(read_publish(sub).payload) }.should eq ["before", "target", "after"]
          expect_no_packet(sub)
        end
      end
    end

    it "does not log an unconfirmed packet id when the session closes" do
      with_server do |server|
        offline_subscriber(server)
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          session = client_session(server, "pub")
          log = session.@packet_id_log.should_not be_nil
          with_drain_held do
            publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16, expect_response: false)
            pingpong(io) # routed, the PUBREC waits for the drain
            session.close
            File.exists?(log.@path).should be_false
          end
        end
      end
    end

    it "creates no log for deliveries at QoS 0 or a publisher at QoS 1" do
      with_server do |server|
        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "sub", clean_session: false)
          subscribe(sub_io, topic_filters: mk_topic_filters({"a/b", 0u8}))
          with_client_io(server) do |pub_io|
            connect(pub_io, client_id: "pub", clean_session: false)
            publish(pub_io, topic: "a/b", payload: "0".to_slice, qos: 0u8, expect_response: false)
            publish(pub_io, topic: "a/b", payload: "1".to_slice, qos: 1u8, packet_id: 1u16)
            disconnect(pub_io)
          end
          read_publish(sub_io)
          read_publish(sub_io).qos.should eq 0u8
          pingpong(sub_io)
          log = server.vhosts["/"].session("mqtt.sub").@packet_id_log.should_not be_nil
          File.exists?(log.@path).should be_false
          # The publisher's session never became a queue, so it has no files
          server.vhosts["/"].session?("mqtt.pub").should be_nil
        end
      end
    end

    it "shares both drains across a pipelined burst of durable QoS 2 publishes" do
      with_server do |server|
        offline_subscriber(server)
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          log = client_session(server, "pub").@packet_id_log.should_not be_nil
          with_drain_held do |gate|
            (1u16..3u16).each do |id|
              publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: id, expect_response: false)
            end
            pingpong(io) # all three are routed
            log_size(log).should eq 0
            step_drain(gate)
            wait_for { log_size(log) == 4 + 3 * 4 }
            expect_no_packet(io)
            step_drain(gate)
            Array.new(3) { read_packet(io).as(MQTT::Protocol::PubRec).packet_id }.should eq [1u16, 2u16, 3u16]
          end
        end
      end
    end

    it "does not release a later PUBREC when its routing shares the earlier receipt's sync" do
      with_server do |server|
        offline_subscriber(server)
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          log = client_session(server, "pub").@packet_id_log.should_not be_nil
          with_drain_held do |gate|
            publish(io, topic: "a/b", qos: 2u8, packet_id: 7u16, expect_response: false)
            pingpong(io)
            step_drain(gate)
            wait_for { log_size(log) == 4 + 4 }
            publish(io, topic: "a/b", qos: 2u8, packet_id: 8u16, expect_response: false)
            pingpong(io)
            step_drain(gate)
            read_packet(io).as(MQTT::Protocol::PubRec).packet_id.should eq 7u16
            expect_no_packet(io)
            step_drain(gate)
            read_packet(io).as(MQTT::Protocol::PubRec).packet_id.should eq 8u16
          end
        end
      end
    end

    it "retries a failed confirmation without routing the message again" do
      with_server do |server|
        offline_subscriber(server)
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          log = client_session(server, "pub").@packet_id_log.should_not be_nil
          with_drain_held do |gate|
            publish(io, topic: "a/b", qos: 2u8, packet_id: 7u16, expect_response: false)
            pingpong(io)
            # Routing succeeded, but the receipt write fails.
            pointerof(log.@closed).value = true
            release_drain(gate)
            io.should be_closed
            pointerof(log.@closed).value = false
          end
        end
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          publish_qos2(io, 7u16, topic: "a/b", dup: true)
          server.vhosts["/"].session("mqtt.sub").message_count.should eq 1
        end
      end
    end

    it "records a release and a reuse of the same packet id in order" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          # Its first QoS 2 PUBLISH makes the durable session a queue
          publish(io, topic: "a/b", qos: 2u8, packet_id: 1u16)
          pubrel(io, 1u16)
          read_packet(io).should be_a(MQTT::Protocol::PubComp)
          publish(io, topic: "a/b", qos: 2u8, packet_id: 7u16)
          pubrel(io, 7u16)
          read_packet(io).should be_a(MQTT::Protocol::PubComp)
          publish(io, topic: "a/b", qos: 2u8, packet_id: 7u16)
          disconnect(io)
        end
        log = server.vhosts["/"].session("mqtt.pub").@packet_id_log.should_not be_nil
        # A copy, as loading resizes the file the live log still maps
        copy = File.tempname("packet_ids")
        File.copy(log.@path, copy)
        reloaded = LavinMQ::MQTT::PacketIdLog.new(copy, nil, nil)
        reloaded.awaiting_pubrel.should eq Set{7u16}
        reloaded.close
        File.delete?(copy)
      end
    end

    it "closes a session whose packet id log cannot be loaded, and loads the rest" do
      path = ""
      with_server(clean_dir: false) do |server|
        offline_subscriber(server)
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16)
          disconnect(io)
        end
        path = server.vhosts["/"].session("mqtt.pub").@packet_id_log.should_not(be_nil).@path
      end
      # Unreadable as a log
      File.delete(path)
      Dir.mkdir(path)
      with_server do |server|
        vhost = server.vhosts["/"]
        vhost.session("mqtt.pub").closed?.should be_true
        vhost.session("mqtt.sub").closed?.should be_false
        with_client_io(server) do |io|
          connack = connect(io, client_id: "pub", clean_session: false).as(MQTT::Protocol::Connack)
          connack.return_code.should eq MQTT::Protocol::Connack::ReturnCode::ServerUnavailable
        end
        # A clean CONNECT replaces it
        with_client_io(server) do |io|
          connack = connect(io, client_id: "pub", clean_session: true).as(MQTT::Protocol::Connack)
          connack.return_code.should eq MQTT::Protocol::Connack::ReturnCode::Accepted
          disconnect(io)
        end
      end
    end

    it "closes a session whose packet id log has an unknown schema version, keeping the log" do
      path = ""
      with_server(clean_dir: false) do |server|
        offline_subscriber(server)
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16)
          disconnect(io)
        end
        path = server.vhosts["/"].session("mqtt.pub").@packet_id_log.should_not(be_nil).@path
      end
      # As a newer version would write it
      File.open(path, "r+") { |f| f.write_bytes(LavinMQ::MQTT::PacketIdLog::SCHEMA_VERSION + 1) }
      before = File.read(path)
      with_server do |server|
        server.vhosts["/"].session("mqtt.pub").closed?.should be_true
        File.read(path).should eq before
      end
    end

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

    it "pauses the session, keeping the subscriber connected, when an outbound packet id cannot be recorded" do
      with_server do |server|
        offline_subscriber(server, qos: 2u8)
        session = server.vhosts["/"].session("mqtt.sub")
        log = session.@packet_id_log.should_not be_nil
        with_client_io(server) do |pub_io|
          connect(pub_io, client_id: "pub")
          publish(pub_io, topic: "a/b", qos: 2u8, packet_id: 1u16, expect_response: false)
          pingpong(pub_io)
        end
        # Makes the next append raise, as a disk error would
        pointerof(log.@closed).value = true
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          wait_for { session.state.paused? }
          expect_no_packet(io)
          io.should_not be_closed
          session.message_count.should eq 1
        end
      end
    end

    it "fails a session whose message store can't be loaded, owing no PUBREL" do
      dir = ""
      with_server(clean_dir: false) do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2u8}))
          with_client_io(server) do |pub_io|
            connect(pub_io, client_id: "pub")
            publish(pub_io, topic: "a/b", qos: 2u8, packet_id: 1u16, expect_response: false)
          end
          # Sent and recorded, never PUBREC'd
          read_publish(io)
          disconnect(io)
        end
        dir = server.vhosts["/"].session("mqtt.sub").@data_dir
      end
      # An unknown schema version fails the store
      File.open(File.join(dir, "msgs.0000000001"), "r+") { |f| f.write_bytes(UInt32::MAX) }
      with_server do |server|
        server.vhosts["/"].session("mqtt.sub").state.should eq LavinMQ::QueueState::Failed
        with_client_io(server) do |io|
          connack = connect(io, client_id: "sub", clean_session: false).as(MQTT::Protocol::Connack)
          connack.return_code.should eq MQTT::Protocol::Connack::ReturnCode::Accepted
          # No PUBREL for a message the store never loaded, and nothing delivered
          expect_no_packet(io)
        end
      end
    end

    it "keeps a packet id held when its PUBREL cannot be recorded" do
      with_server do |server|
        offline_subscriber(server)
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16)
          session = server.vhosts["/"].session("mqtt.pub")
          log = session.@packet_id_log.should_not be_nil
          # Makes the next append raise, as a disk error would
          pointerof(log.@closed).value = true
          pubrel(io, 7u16)
          io.should be_closed
          # Memory still agrees with the log, which holds the id
          log.awaiting_pubrel.should contain 7u16
          session.@awaiting_pubrel.has_key?(7u16).should be_true
        end
      end
    end

    it "closes the connection when the packet id log cannot be written" do
      with_server do |server|
        offline_subscriber(server)
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          # Registered first, which removes a directory left by a deleted
          # session, and so would remove the one planted below
          subscribe(io, topic_filters: mk_topic_filters({"other", 0u8}))
          # In the way of the file the first record creates
          log = client_session(server, "pub").@packet_id_log.should_not be_nil
          Dir.mkdir_p(log.@path)
          publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16, expect_response: false)
          io.should be_closed
        end
      end
    end

    it "records a held packet id on its re-send when the first record failed" do
      with_server(clean_dir: false) do |server|
        offline_subscriber(server)
        log = nil
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          subscribe(io, topic_filters: mk_topic_filters({"other", 0u8}))
          log = client_session(server, "pub").@packet_id_log.should_not be_nil
          Dir.mkdir_p(log.@path)
          # Routed, then its record fails
          publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16, expect_response: false)
          io.should be_closed
        end
        log = log.should_not be_nil
        # Still failing: no PUBREC for an id that isn't recorded
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16, dup: true, expect_response: false)
          io.should be_closed
        end
        Dir.delete(log.@path)
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16, dup: true)
          log.awaiting_pubrel.should contain 7u16
          disconnect(io)
        end
      end
      # The PUBREC was lost, and the client re-sends after a restart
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
          expect_no_packet(io)
        end
      end
    end

    # Invariant guard: passes before the log exists, protects the sync = false path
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

    it "never treats a no-sync receipt as proof of durable routing" do
      with_server(clean_dir: false) do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          LavinMQ::Config.instance.sync = false
          publish(io, topic: "a/b", qos: 2u8, packet_id: 7u16)
          publish(io, topic: "a/b", qos: 2u8, packet_id: 8u16)
          LavinMQ::Config.instance.sync = true
          publish(io, topic: "a/b", qos: 2u8, packet_id: 8u16, dup: true)
          server.persister.syncs[-2].syncfs.should be_true
          disconnect(io)
        end
      end
      with_server do |server|
        server.vhosts["/"].session("mqtt.pub").@awaiting_pubrel.keys.should eq [8u16]
      end
    ensure
      LavinMQ::Config.instance.sync = true
    end

    it "keeps no log for a clean session" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: true)
          publish(io, topic: "a/b", qos: 2u8, packet_id: 7u16)
          client_session(server, "pub").@packet_id_log.should be_nil
        end
      end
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

  it "resumes only unacknowledged QoS 1 deliveries with the same id and DUP [MQTT-4.4.0-1]" do
    with_server(clean_dir: false) do |server|
      offline_subscriber(server)
      with_client_io(server) do |io|
        connect(io, client_id: "pub")
        2.times { |i| publish(io, topic: "a/b", payload: i.to_s.to_slice, qos: 1u8, packet_id: (i + 1).to_u16) }
      end
      with_client_io(server) do |io|
        connect(io, client_id: "sub", clean_session: false)
        puback(io, read_publish(io).packet_id.should_not be_nil)
        read_publish(io).packet_id.should eq 2u16
        pingpong(io)
      end
    end
    with_server(clean_dir: false) do |server|
      with_client_io(server) do |io|
        connect(io, client_id: "sub", clean_session: false)
        resent = read_publish(io)
        resent.payload.should eq "1".to_slice
        resent.packet_id.should eq 2u16
        resent.dup?.should be_true
        puback(io, 2u16)
        pingpong(io)
      end
    end
    with_server do |server|
      with_client_io(server) do |io|
        connect(io, client_id: "sub", clean_session: false)
        pingpong(io) # no stray PUBREL for a settled QoS 1 id
        log = server.vhosts["/"].session("mqtt.sub").@packet_id_log.should_not be_nil
        log.publish_sent.should be_empty
        # A persistent QoS 1 subscriber needs no separate packet id file.
        File.exists?(log.@path).should be_false
      end
    end
  end

  it "keeps the QoS 1 delivery record bounded across repeated reconnects" do
    with_server do |server|
      offline_subscriber(server)
      with_client_io(server) do |io|
        connect(io, client_id: "pub")
        publish(io, topic: "a/b", qos: 1u8, packet_id: 1u16)
      end
      session = server.vhosts["/"].session("mqtt.sub")
      3.times do |i|
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          msg = read_publish(io)
          msg.packet_id.should eq 1u16
          msg.dup?.should eq(i > 0)
          session.@msg_store.should_not(be_nil).@acks[1u32].size.should eq 8
          disconnect(io)
        end
      end
    end
  end

  it "discards a torn final QoS 1 reservation before appending the next one" do
    path = ""
    with_server(clean_dir: false) do |server|
      offline_subscriber(server)
      with_client_io(server) do |pub|
        connect(pub, client_id: "pub")
        2.times { |i| publish(pub, topic: "a/b", payload: i.to_s.to_slice, qos: 1u8) }
      end
      with_client_io(server) do |sub|
        connect(sub, client_id: "sub")
        2.times { read_publish(sub) }
        path = File.join(client_session(server, "sub").@data_dir, "acks.0000000001")
      end
    end
    # Crash between the two words of the second reservation. It could
    # not have been confirmed, so only the first one is a retry.
    File.open(path, "r+", &.truncate(12))
    with_server(clean_dir: false) do |server|
      with_client_io(server) do |sub|
        connect(sub, client_id: "sub")
        read_publish(sub).dup?.should be_true
        read_publish(sub).dup?.should be_false
      end
    end
    with_server do |server|
      with_client_io(server) do |sub|
        connect(sub, client_id: "sub")
        2.times do |i|
          msg = read_publish(sub)
          msg.dup?.should be_true
          msg.packet_id.should eq i + 1
        end
      end
    end
  end

  it "does not attach an orphaned delivery id to a new message at the same position" do
    dir = ""
    with_server(clean_dir: false) do |server|
      offline_subscriber(server)
      with_client_io(server) do |pub|
        connect(pub, client_id: "pub")
        publish(pub, topic: "a/b", qos: 1u8)
      end
      with_client_io(server) do |sub|
        connect(sub, client_id: "sub")
        read_publish(sub)
        dir = client_session(server, "sub").@data_dir
      end
    end
    # The ack file reached disk but the original message did not.
    File.open(File.join(dir, "msgs.0000000001"), "r+", &.truncate(4))
    with_server(clean_dir: false) do |server|
      with_client_io(server) do |pub|
        connect(pub, client_id: "pub")
        publish(pub, topic: "a/b", qos: 1u8, payload: "fresh".to_slice)
      end
    end
    with_server do |server|
      with_client_io(server) do |sub|
        connect(sub, client_id: "sub")
        msg = read_publish(sub)
        msg.payload.should eq "fresh".to_slice
        msg.dup?.should be_false
      end
    end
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
        log = server.vhosts["/"].session("mqtt.sub").@packet_id_log.should_not be_nil
        with_drain_held do |gate|
          with_client_io(server) do |pub_io|
            connect(pub_io, client_id: "pub")
            3.times { |i| publish(pub_io, topic: "a/b", qos: 2u8, packet_id: (i + 1).to_u16, expect_response: false) }
            pingpong(pub_io)
          end
          with_client_io(server) do |sub_io|
            connect(sub_io, client_id: "sub", clean_session: false)
            wait_for { log_size(log) == 4 + 3 * 12 } # all recorded, one wait
            expect_no_packet(sub_io)
            step_drain(gate)
            3.times { read_publish(sub_io).qos.should eq 2u8 }
          end
        end
      end
    end

    it "keeps publish order in a mixed QoS 1 and 2 batch" do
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
          publish_qos2(pub_io, 7u16, topic: "a/b", payload: "retained".to_slice, retain: true)
        end
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2u8}))
          read_publish(io).qos.should eq 2u8
          last_sync = server.persister.last_sync.should_not be_nil
          last_sync.paths.any?(&.ends_with?("packet_ids.log")).should be_true
          last_sync.paths.any?(&.ends_with?("msgs.0000000001")).should be_true
        end
      end
    end

    it "makes the final ack durable before PUBREL even when the segment is retired" do
      segment_size = LavinMQ::Config.instance.segment_size
      LavinMQ::Config.instance.segment_size = 64 # one message per segment
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2u8}))
          msg_dir = server.vhosts["/"].session("mqtt.sub").@data_dir
          with_client_io(server) do |pub_io|
            connect(pub_io, client_id: "pub")
            2.times { |i| publish_qos2(pub_io, (i + 1).to_u16, topic: "a/b") }
          end
          first = read_publish(io)
          read_publish(io)
          server.persister.sync
          with_drain_held do |gate|
            id = first.packet_id.should_not be_nil
            pubrec(io, id)
            ping(io)
            read_packet(io).should be_a(MQTT::Protocol::PingResp)
            expect_no_packet(io)
            File.exists?(File.join(msg_dir, "msgs.0000000001")).should be_true
            step_drain(gate)
            read_packet(io).should(be_a(MQTT::Protocol::PubRel)).packet_id.should eq id
            paths = server.persister.last_sync.should_not(be_nil).paths
            paths.should contain File.join(msg_dir, "acks.0000000001")
            paths.should contain msg_dir
          end
          server.persister.sync_marked
          File.exists?(File.join(msg_dir, "msgs.0000000001")).should be_false
          File.exists?(File.join(msg_dir, "acks.0000000001")).should be_false
        end
      end
    ensure
      LavinMQ::Config.instance.segment_size = segment_size.should_not be_nil
    end

    it "holds an already reserved delivery when paused during the sync" do
      with_server do |server|
        with_client_io(server) do |sub|
          connect(sub, client_id: "sub")
          subscribe(sub, topic_filters: mk_topic_filters({"a/b", 2}))
          session = server.vhosts["/"].session("mqtt.sub")
          log = session.@packet_id_log.should_not be_nil
          with_drain_held do |gate|
            with_client_io(server) do |pub|
              connect(pub, client_id: "pub")
              publish(pub, topic: "a/b", qos: 2u8, packet_id: 1u16, expect_response: false)
              wait_for { log_size(log) > 4 }
              session.pause!
              release_drain(gate)
              read_packet(pub).should be_a(MQTT::Protocol::PubRec)
              expect_no_packet(sub)
              session.resume!
              id = read_publish(sub).packet_id.should_not be_nil
              pubrec(sub, id)
              read_packet(sub).as(MQTT::Protocol::PubRel).packet_id.should eq id
              pubcomp(sub, id)
              expect_no_packet(sub)
            end
          end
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
          log = server.vhosts["/"].session("mqtt.sub").@packet_id_log.should_not be_nil
          with_drain_held do |gate|
            with_client_io(server) do |pub_io|
              connect(pub_io, client_id: "pub")
              publish(pub_io, topic: "a/b", qos: 2u8, packet_id: 1u16, expect_response: false)
            end
            wait_for { log_size(log) == 4 + 12 } # the deliver_loop waits
            with_client_io(server) do |io2|
              connect(io2, client_id: "sub", clean_session: false) # takeover
              step_drain(gate)
              wait_for { log_size(log) == 4 + 2 * 12 } # recorded again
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

    # Invariant guard: passes on the unfixed code, protects the delete of a
    # session whose deliver_loop waits for its packet id to be durable
    it "deletes a session whose PUBLISH waits to be durable" do
      # By identity, not by count: other specs' loops may die meanwhile
      deliver_loops = -> do
        loops = Set(Fiber).new
        Fiber.each { |f| loops << f if f.name == "Session#deliver_loop" && !f.dead? }
        loops
      end
      with_server do |server|
        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "sub", clean_session: false)
          subscribe(sub_io, topic_filters: mk_topic_filters({"a/b", 2u8}))
          session = server.vhosts["/"].session("mqtt.sub")
          log = session.@packet_id_log.should_not be_nil
          session.@deliver_loop_started.should be_false
          before = deliver_loops.call
          loop_fiber = nil
          with_drain_held do |gate|
            with_client_io(server) do |pub_io|
              connect(pub_io, client_id: "pub")
              publish(pub_io, topic: "a/b", qos: 2u8, packet_id: 1u16, expect_response: false)
              disconnect(pub_io)
            end
            wait_for { log_size(log) == 4 + 12 } # the deliver_loop waits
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

    it "ignores a PUBREC handled after its session closed" do
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2u8}))
          with_client_io(server) do |pub_io|
            connect(pub_io, client_id: "pub")
            publish_qos2(pub_io, 1u16, topic: "a/b", payload: "1".to_slice)
          end
          id = read_publish(io).packet_id.should_not be_nil
          session = server.vhosts["/"].session("mqtt.sub")
          # What a read fiber still handling the PUBREC sees once a delete
          # over the HTTP API has closed the store
          session.close
          session.pubrec(MQTT::Protocol::PubRec.new(id)).should be_false
        end
      end
    end

    it "stops delivering QoS 2 once the persister has stopped" do
      with_server do |server|
        offline_subscriber(server, qos: 2u8)
        log = server.vhosts["/"].session("mqtt.sub").@packet_id_log.should_not be_nil
        server.persister.close
        with_client_io(server) do |pub_io|
          connect(pub_io, client_id: "pub")
          3.times { |i| publish(pub_io, topic: "a/b", qos: 2u8, packet_id: (i + 1).to_u16, expect_response: false) }
          pingpong(pub_io)
        end
        with_client_io(server) do |sub_io|
          connect(sub_io, client_id: "sub", clean_session: false)
          wait_for { log_size(log) >= 4 + 12 }
          expect_no_packet(sub_io)
          # One batch of all three, and requeued messages are not recorded again
          log_size(log).should eq 4 + 3 * 12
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
          pointerof(ids.@last_id).value = 4u16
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

  describe "inbound QoS 2 after loss of the page cache" do
    it "does not route a retry twice when PUBREC was lost before a reboot [MQTT-4.3.3-2]" do
      with_server(clean_dir: false) do |server|
        offline_subscriber(server)
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16)
          disconnect(io) # The broker sent PUBREC, but the client never processed it.
        end
      end
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16, dup: true)
          pubrel(io, 7u16)
          read_packet(io).should be_a(MQTT::Protocol::PubComp)
          publish_qos2(io, 7u16, topic: "a/b", payload: "2".to_slice)
          disconnect(io)
        end
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          Array.new(2) { String.new(read_publish(io).payload) }.should eq ["1", "2"]
          expect_no_packet(io)
        end
      end
    end

    it "keeps a confirmed id across multiple restarts and releases it on PUBREL" do
      with_server(clean_dir: false) do |server|
        offline_subscriber(server)
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16)
          publish_qos2(io, 8u16, topic: "a/b", payload: "2".to_slice)
          disconnect(io)
        end
      end
      with_server(clean_dir: false) do |server|
        server.vhosts["/"].session("mqtt.pub").@awaiting_pubrel.keys.should eq [7u16]
      end
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          publish_qos2(io, 7u16, topic: "a/b", payload: "1".to_slice, dup: true)
          publish_qos2(io, 8u16, topic: "a/b", payload: "3".to_slice, dup: true)
        end
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          Array.new(3) { String.new(read_publish(io).payload) }.should eq ["1", "2", "3"]
          expect_no_packet(io)
        end
      end
    end

    it "keeps the outbound packet ids, which wait for their drain before the send" do
      with_server(clean_dir: false) do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2u8}))
          # Inbound and outbound confirmations survive independently.
          publish(io, topic: "c/d", payload: "0".to_slice, qos: 2u8, packet_id: 9u16)
          with_client_io(server) do |pub_io|
            connect(pub_io, client_id: "pub")
            publish(pub_io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 1u16, expect_response: false)
          end
          read_publish(io)
          disconnect(io)
        end
      end
      with_server do |server|
        server.vhosts["/"].session("mqtt.sub").@awaiting_pubrel.keys.should eq [9u16]
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          read_publish(io).dup?.should be_true
          disconnect(io)
        end
      end
    end
  end
end
