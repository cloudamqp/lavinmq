require "../spec_helper"

# TLS writes can raise errors outside IO::Error.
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

  # The log extends to its capacity while open.
  def self.log_size(log : LavinMQ::MQTT::PacketIdLog) : Int64
    log.@mfile.try(&.size) || 0i64
  end

  def self.offline_subscriber(server, topic = "a/b", qos = 1u8)
    with_client_io(server) do |io|
      connect(io, client_id: "sub", clean_session: false)
      subscribe(io, topic_filters: mk_topic_filters({topic, qos}))
      disconnect(io)
    end
  end

  describe "inbound QoS 2 across a broker restart" do
    {true, false}.each do |sync|
      it "deduplicates a retry after an orderly restart with sync=#{sync} [MQTT-4.3.3-2]" do
        LavinMQ::Config.instance.sync = sync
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
      ensure
        LavinMQ::Config.instance.sync = true
      end
    end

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
            pingpong(io)
            log_size(log).should eq 0
            expect_no_packet(io)
            step_drain(gate)
            wait_for { server.persister.last_sync }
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
        # Keep the stats loop from restoring flow.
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
            pingpong(io)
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

    it "confirms a QoS 2 PUBLISH while the shovels stop at shutdown" do
      with_server do |server|
        config = JSON.parse(%({"src-uri": "amqp://127.0.0.1:1", "src-queue": "q", "dest-uri": "amqp://127.0.0.1:1", "dest-queue": "q"}))
        shovel = server.vhosts.create("shovels").shovels.create("shovel", config)
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          closed = Channel(Nil).new
          shovel.@stop_lock.synchronize do
            spawn do
              server.close
              closed.close
            end
            wait_for { shovel.state.terminated? }
            publish(io, topic: "a/b", qos: 2u8, packet_id: 7u16, expect_response: false)
            read_packet(io).as(MQTT::Protocol::PubRec).packet_id.should eq 7u16
          end
          closed.receive?
        end
      end
    end

    it "records a packet id received after the persister stopped" do
      with_server(clean_dir: false) do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          session = client_session(server, "pub")
          server.persister.close
          publish(io, topic: "a/b", qos: 2u8, packet_id: 7u16, expect_response: false)
          pingpong(io)
          disconnect(io)
          wait_for { session.client.nil? }
        end
      end
      with_server do |server|
        log = server.vhosts["/"].session("mqtt.pub").@packet_id_log.should_not be_nil
        log.awaiting_pubrel.should eq Set{7u16}
      end
    end

    {true, false}.each do |connected|
      it "records the packet ids left when the ack writer stops with the persister, publisher #{connected ? "connected" : "disconnected"}" do
        with_server(clean_dir: false) do |server|
          with_client_io(server) do |io|
            connect(io, client_id: "pub", clean_session: false)
            session = client_session(server, "pub")
            client = session.client.should_not be_nil
            log = session.@packet_id_log.should_not be_nil
            with_drain_held do |gate|
              publish(io, topic: "a/b", qos: 2u8, packet_id: 7u16, expect_response: false)
              pingpong(io)
              step_drain(gate)
              wait_for { log_size(log) == 4 + 4 }
              # Holds the writer in the PUBREC for 7, so 8 is confirmed and 9 is not when it goes on
              client.@lock.synchronize do
                step_drain(gate)
                publish(io, topic: "a/b", qos: 2u8, packet_id: 8u16, expect_response: false)
                wait_for { client.@ack_seq == 2 }
                syncs = server.persister.syncs.size
                step_drain(gate)
                wait_for { server.persister.syncs.size > syncs }
                publish(io, topic: "a/b", qos: 2u8, packet_id: 9u16, expect_response: false)
                wait_for { client.@ack_seq == 3 }
                unless connected
                  disconnect(io)
                  io.should be_closed
                end
                server.persister.close
              end
              wait_for { session.client.nil? && session.@awaiting_pubrel[8u16]? == 0u32 }
              wait_for { session.@awaiting_pubrel[9u16]? == 0u32 }
            end
          end
        end
        with_server do |server|
          log = server.vhosts["/"].session("mqtt.pub").@packet_id_log.should_not be_nil
          log.awaiting_pubrel.should eq Set{7u16, 8u16, 9u16}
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
            pingpong(io)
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
            pingpong(io)
            with_client_io(server) do |io2|
              connect(io2, client_id: "pub", clean_session: false)
              release_drain(gate)
              wait_for { server.persister.last_sync.try &.paths.includes?(log.@path) }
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
              # Let the old writer log the receipt while its second sync waits.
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
      log_path = ""
      log = ""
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
          log_path = File.join(client_session(server, "pub").@data_dir, "packet_ids.log")
          log = File.read(log_path)
        end
      ensure
        release_drain(gate)
        io.try &.close
      end
      # A power loss, not the shutdown: roll back the subscriber segment and keep the publisher log as it was.
      File.write(path, before)
      File.write(log_path, log)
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
            pingpong(io)
            session.close
            File.exists?(log.@path).should be_false
          end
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
          log = server.vhosts["/"].session("mqtt.sub").@packet_id_log.should_not be_nil
          File.exists?(log.@path).should be_false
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
            pingpong(io)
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
        # Load a copy because recovery resizes the mapped log.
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
      File.open(path, "r+") { |f| f.write_bytes(LavinMQ::MQTT::PacketIdLog::SCHEMA_VERSION + 1) }
      before = File.read(path)
      with_server do |server|
        server.vhosts["/"].session("mqtt.pub").closed?.should be_true
        File.read(path).should eq before
      end
    end

    it "removes a session from the definitions when removing its files fails" do
      pending!("needs a non-root user") if LibC.getuid.zero?
      dir = ""
      with_server do |server|
        vhost = server.vhosts["/"]
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16)
          disconnect(io)
        end
        dir = vhost.session("mqtt.pub").@data_dir
        File.chmod(dir, 0o555)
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
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: true, expect_response: false)
          read_packet(io) rescue nil
        end
        wait_for { vhost.session?("mqtt.sub").nil? }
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
          read_publish(io)
          disconnect(io)
        end
        dir = server.vhosts["/"].session("mqtt.sub").@data_dir
      end
      File.open(File.join(dir, "msgs.0000000001"), "r+") { |f| f.write_bytes(UInt32::MAX) }
      with_server do |server|
        server.vhosts["/"].session("mqtt.sub").state.should eq LavinMQ::QueueState::Failed
        with_client_io(server) do |io|
          connack = connect(io, client_id: "sub", clean_session: false).as(MQTT::Protocol::Connack)
          connack.return_code.should eq MQTT::Protocol::Connack::ReturnCode::Accepted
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
          pointerof(log.@closed).value = true
          pubrel(io, 7u16)
          io.should be_closed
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
          # Register first so session cleanup cannot remove the test directory.
          subscribe(io, topic_filters: mk_topic_filters({"other", 0u8}))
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
          publish(io, topic: "a/b", payload: "1".to_slice, qos: 2u8, packet_id: 7u16, expect_response: false)
          io.should be_closed
        end
        log = log.should_not be_nil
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

  def self.deliver_with_id_past_one(server, io, count = 3)
    subscribe(io, topic_filters: mk_topic_filters({"a/b", 2u8}))
    with_client_io(server) do |pub_io|
      connect(pub_io, client_id: "pub")
      count.times { |i| publish_qos2(pub_io, (i + 1).to_u16, topic: "a/b", payload: i.to_s.to_slice) }
      disconnect(pub_io)
    end
    pubs = Array.new(count) { read_publish(io) }
    pubs[0...-1].each do |pub|
      pubrec(io, pub.packet_id.should_not be_nil)
      read_packet(io).should be_a(MQTT::Protocol::PubRel)
      pubcomp(io, pub.packet_id.should_not be_nil)
    end
    pingpong(io) # Let the broker process all PUBCOMPs before restart.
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
            wait_for { log_size(log) == 4 + 3 * 12 }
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

    it "syncs a retained message replayed at QoS 2 with its packet id record" do
      with_server do |server|
        with_client_io(server) do |pub_io|
          connect(pub_io, client_id: "pub")
          publish_qos2(pub_io, 1u16, topic: "a/b", payload: "retained".to_slice, retain: true)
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

    it "syncs the data dir before the PUBREL when the PUBREC deleted the segment" do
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
          with_drain_held do |gate|
            id = first.packet_id.should_not be_nil
            pubrec(io, id)
            pingpong(io)
            expect_no_packet(io)
            File.exists?(File.join(msg_dir, "acks.0000000001")).should be_true
            step_drain(gate)
            read_packet(io).should(be_a(MQTT::Protocol::PubRel)).packet_id.should eq id
            server.persister.last_sync.should_not(be_nil).paths.should contain msg_dir
          end
          server.persister.sync_marked
          File.exists?(File.join(msg_dir, "msgs.0000000001")).should be_false
          File.exists?(File.join(msg_dir, "acks.0000000001")).should be_false
        end
      end
    ensure
      LavinMQ::Config.instance.segment_size = segment_size.should_not be_nil
    end

    it "syncs the data dir before the PUBREL when a new segment deleted the PUBREC'd one" do
      segment_size = LavinMQ::Config.instance.segment_size
      LavinMQ::Config.instance.segment_size = 128 # two small messages per segment
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          subscribe(io, topic_filters: mk_topic_filters({"a/b", 2u8}))
          msg_dir = server.vhosts["/"].session("mqtt.sub").@data_dir
          acks = File.join(msg_dir, "acks.0000000001")
          with_client_io(server) do |pub_io|
            connect(pub_io, client_id: "pub")
            2.times { |i| publish_qos2(pub_io, (i + 1).to_u16, topic: "a/b") }
            first = read_publish(io).packet_id.should_not be_nil
            last = read_publish(io).packet_id.should_not be_nil
            pubrec(io, first)
            read_packet(io).should be_a(MQTT::Protocol::PubRel)
            pubcomp(io, first)
            pingpong(io)
            server.persister.sync_marked
            with_drain_held do |gate|
              pubrec(io, last)
              pingpong(io)
              publish(pub_io, topic: "a/b", qos: 0u8, payload: Bytes.new(100, 65u8))
              pingpong(pub_io)
              File.exists?(File.join(msg_dir, "msgs.0000000002")).should be_true
              File.exists?(acks).should be_true
              synced = server.persister.syncs.size
              step_drain(gate)
              packets = Array(MQTT::Protocol::Packet?).new(2) { read_packet(io) }
              packets.count(&.is_a?(MQTT::Protocol::PubRel)).should eq 1
              server.persister.syncs[synced..].any?(&.paths.includes?(msg_dir)).should be_true
            end
            server.persister.sync_marked
            File.exists?(acks).should be_false
          end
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
            wait_for { log_size(log) == 4 + 12 }
            with_client_io(server) do |io2|
              connect(io2, client_id: "sub", clean_session: false)
              step_drain(gate)
              wait_for { log_size(log) == 4 + 2 * 12 }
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

    it "deletes a session whose PUBLISH waits to be durable" do
      # Other specs' fibers can exit during this test.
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
            wait_for { log_size(log) == 4 + 12 }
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
          expect_no_packet(io)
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
          disconnect(io) # Simulate a lost PUBREC.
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

    it "records a routed PUBLISH that the shutdown left without a PUBREC" do
      with_drain_held do
        with_server(clean_dir: false) do |server|
          offline_subscriber(server)
          with_client_io(server) do |io|
            connect(io, client_id: "pub", clean_session: false)
            publish(io, expect_response: false, topic: "a/b", qos: 2u8, packet_id: 7u16)
            pingpong(io)
          end
        end
      end
      with_server do |server|
        with_client_io(server) do |io|
          connect(io, client_id: "pub", clean_session: false)
          publish_qos2(io, 7u16, topic: "a/b", dup: true)
        end
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: false)
          read_publish(io)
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
