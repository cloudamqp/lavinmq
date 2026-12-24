require "../spec_helper"
require "lz4"

private def read_filename(io) : String
  size = io.read_bytes Int32, IO::ByteFormat::LittleEndian
  io.read_string(size)
end

private def read_data_size(io) : Int64
  io.read_bytes Int64, IO::ByteFormat::LittleEndian
end

private def negotiate(follower, client_socket, header) : Nil
  password = "foo"
  client_socket.write header
  if header == LavinMQ::Clustering::StartV3
    spawn(name: "answer challenge") { answer_challenge(client_socket, password) }
  else
    client_socket.write_bytes password.bytesize.to_u8, IO::ByteFormat::LittleEndian
    client_socket.write password.to_slice
    client_socket.write_bytes 1, IO::ByteFormat::LittleEndian # id
  end
  follower.authenticate!(password)
  follower.accept!
  client_socket.read_byte.should eq 0u8
  if header == LavinMQ::Clustering::StartV3
    leader_proof = Bytes.new(LavinMQ::Clustering::MAC_SIZE)
    client_socket.read_fully(leader_proof)
    leader_proof.should eq LavinMQ::Clustering.challenge_response(password, :leader, *ANSWERED_NONCES.pop)
    client_socket.read_byte.should eq 0u8
  end
end

# The nonces of each answered challenge, leader's first
private ANSWERED_NONCES = [] of Tuple(Bytes, Bytes)

private def answer_challenge(client_socket, password, id = 1) : Nil
  header = Bytes.new(8)
  client_socket.read_fully(header)
  header.should eq LavinMQ::Clustering::StartV3
  leader_nonce = Bytes.new(LavinMQ::Clustering::NONCE_SIZE)
  client_socket.read_fully(leader_nonce)
  nonce = Random::Secure.random_bytes(LavinMQ::Clustering::NONCE_SIZE)
  ANSWERED_NONCES << {leader_nonce, nonce}
  client_socket.write nonce
  client_socket.write LavinMQ::Clustering.challenge_response(password, :follower, leader_nonce, nonce)
  client_socket.write_bytes id, IO::ByteFormat::LittleEndian
end

module FollowerSpec
  # FakeFileIndex and FakeSocket live in spec/support/fake_follower.cr so the
  # clustering server spec can reuse them.

  describe LavinMQ::Clustering::Replication::Follower do
    describe "#authenticate!" do
      it "should raise InvalidStartHeaderError on invalid start header" do
        with_datadir do |data_dir|
          follower_socket, client_socket = FakeSocket.pair
          file_index = FakeFileIndex.new(data_dir)
          follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, file_index)

          invalid_start = Bytes[0, 1, 2, 3, 4, 5, 6, 7]
          client_socket.write invalid_start

          expect_raises(LavinMQ::Clustering::InvalidStartHeaderError) do
            follower.authenticate!("foo")
          end
        ensure
          follower_socket.try &.close
          client_socket.try &.close
        end
      end

      it "should raise AuthenticationError and send 1 on wrong password" do
        with_datadir do |data_dir|
          follower_socket, client_socket = FakeSocket.pair
          file_index = FakeFileIndex.new(data_dir)
          follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, file_index)

          password = "foo"
          client_socket.write LavinMQ::Clustering::Start
          client_socket.write_bytes password.bytesize.to_u8, IO::ByteFormat::LittleEndian
          client_socket.write password.to_slice

          expect_raises(LavinMQ::Clustering::AuthenticationError) do
            follower.authenticate!("bar")
          end

          response = client_socket.read_bytes UInt8, IO::ByteFormat::LittleEndian
          response.should eq 1u8
        ensure
          follower_socket.try &.close
          client_socket.try &.close
        end
      end

      it "sends 0 only once accepted" do
        with_datadir do |data_dir|
          follower_socket, client_socket = FakeSocket.pair
          file_index = FakeFileIndex.new(data_dir)
          follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, file_index)

          password = "foo"
          client_socket.write LavinMQ::Clustering::Start
          client_socket.write_bytes password.bytesize.to_u8, IO::ByteFormat::LittleEndian
          client_socket.write password.to_slice
          client_socket.write_bytes 1, IO::ByteFormat::LittleEndian # id

          follower.authenticate!("foo")
          # The leader trusts the follower's address first, see Server
          client_socket.read_timeout = 50.milliseconds
          expect_raises(IO::TimeoutError) { client_socket.read_byte }
          client_socket.read_timeout = nil

          follower.accept!
          response = client_socket.read_byte
          response.should eq 0u8
        ensure
          follower_socket.try &.close
          client_socket.try &.close
        end
      end
    end
  end

  describe "#full_sync" do
    it "should send file list" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        client_lz4 = Compress::LZ4::Reader.new(client_socket)
        file_index = FakeFileIndex.new(data_dir)
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, file_index)

        spawn { follower.full_sync }

        file_list = Hash(String, Bytes).new
        done = Channel(Nil).new
        spawn do
          loop do
            len = client_lz4.read_bytes Int32, IO::ByteFormat::LittleEndian
            break if len == 0
            hash = Bytes.new(20)
            path = client_lz4.read_string len
            client_lz4.read_fully hash
            file_list[path] = hash
          end
          client_socket.write_bytes 0, IO::ByteFormat::LittleEndian # don't request any files
          Fiber.yield
          done.send nil
        end

        select
        when done.receive
        when timeout(1.second)
          fail "timeout reading file list"
        end

        file_list.should eq file_index.@files_with_hash
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end

    # A syncing follower isn't in the ISR, so the aggressive streaming-phase
    # write timeout must not apply during the bulk transfer — otherwise a
    # follower that's merely slow at hashing or persisting files gets dropped
    # mid-sync. full_sync relaxes it; ack_loop tightens it again.
    it "relaxes the write timeout during full_sync and restores it for ack_loop" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        client_lz4 = Compress::LZ4::Reader.new(client_socket)
        file_index = FakeFileIndex.new(data_dir)
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, file_index)
        follower_socket.write_timeout.should eq 3.seconds # initialize default

        done = Channel(Nil).new
        spawn do
          follower.full_sync
          done.send nil
        end

        # Drain the file list and request no files so full_sync completes.
        loop do
          len = client_lz4.read_bytes Int32, IO::ByteFormat::LittleEndian
          break if len == 0
          hash = Bytes.new(20)
          client_lz4.read_string len
          client_lz4.read_fully hash
        end
        client_socket.write_bytes 0, IO::ByteFormat::LittleEndian # request no files

        select
        when done.receive
        when timeout(2.seconds)
          fail "full_sync did not complete"
        end
        follower_socket.write_timeout.should eq LavinMQ::Clustering::Replication::Follower::SYNC_WRITE_TIMEOUT

        spawn { follower.ack_loop }
        # ack_loop tightens the write timeout to ACK_TIMEOUT when it starts.
        10.times do
          break if follower_socket.write_timeout == LavinMQ::Clustering::Replication::Follower::ACK_TIMEOUT
          sleep 20.milliseconds
        end
        follower_socket.write_timeout.should eq LavinMQ::Clustering::Replication::Follower::ACK_TIMEOUT
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end
  end

  describe "#stream changes" do
    it "delivers and acks outstanding data, then shuts down cleanly" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        file_index = FakeFileIndex.new(data_dir)
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, file_index)

        # Fiber to drain client socket so follower doesn't block on write/flush
        spawn do
          buf = uninitialized UInt8[4096]
          loop do
            client_socket.read(buf.to_slice)
          end
        rescue IO::Error
          # socket closed
        end

        spawn { follower.ack_loop }
        10.times do
          follower.append("#{data_dir}/file", "hello world".to_slice)
        end
        target = follower.lag_in_bytes

        # Ack the outstanding bytes and wait until the follower has registered
        # them, so the lag-0 assertion is deterministic (close no longer flushes
        # or waits for acks itself).
        client_socket.write_bytes target, IO::ByteFormat::LittleEndian
        confirmed = Channel(Bool).new
        spawn { confirmed.send follower.wait_for_confirm }
        select
        when confirmed.receive
        when timeout(2.seconds)
          fail "follower never acked outstanding data"
        end
        follower.lag_in_bytes.should eq 0

        # A clean shutdown closes the socket and marks the follower dead.
        follower.close
        follower.dead?.should be_true
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end
  end

  describe "#replace" do
    it "writes filename, file size, and file contents to the LZ4 stream" do
      with_datadir do |data_dir|
        File.write File.join(data_dir, "file1"), "foo"

        follower_socket, client_socket = FakeSocket.pair
        file_index = FakeFileIndex.new(data_dir)
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, file_index)

        # close no longer flushes buffered data, so drive the flush via ack_loop
        # + request_flush (see the #request_flush test) to read it off the wire.
        spawn { follower.ack_loop }
        lag = follower.replace("file1")
        follower.request_flush

        client_lz4 = Compress::LZ4::Reader.new(client_socket)
        read_filename(client_lz4).should eq "file1"
        data_size = read_data_size(client_lz4)
        data_size.should eq 3i64
        buf = Bytes.new(data_size)
        client_lz4.read_fully(buf)
        String.new(buf).should eq "foo"

        lag.should eq(sizeof(Int32) + "file1".bytesize + sizeof(Int64) + 3)
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end

    it "captures the file size at call time so later appends do not bleed into the stream" do
      with_datadir do |data_dir|
        File.write File.join(data_dir, "file1"), "foo"

        follower_socket, client_socket = FakeSocket.pair
        file_index = FakeFileIndex.new(data_dir)
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, file_index)

        # Drain the client side so the synchronous replace doesn't block on LZ4 writes
        spawn do
          buf = uninitialized UInt8[4096]
          loop { client_socket.read(buf.to_slice) }
        rescue IO::Error
        end

        lag = follower.replace("file1")
        File.write File.join(data_dir, "file1"), "appended-after-replace", mode: "a"
        lag.should eq(sizeof(Int32) + "file1".bytesize + sizeof(Int64) + 3)
        follower.close
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end
  end

  describe "#append" do
    it "writes filename and Bytes payload with a negative size header" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        file_index = FakeFileIndex.new(data_dir)
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, file_index)

        spawn { follower.ack_loop }
        lag = follower.append("bar", "foo".to_slice)
        follower.request_flush

        client_lz4 = Compress::LZ4::Reader.new(client_socket)
        read_filename(client_lz4).should eq "bar"
        data_size = read_data_size(client_lz4)
        data_size.should eq(-3i64)
        buf = Bytes.new(-data_size)
        client_lz4.read_fully(buf)
        String.new(buf).should eq "foo"

        lag.should eq(sizeof(Int32) + "bar".bytesize + sizeof(Int64) + 3)
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end

    it "writes Int32 value little-endian with a -4 size header" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        file_index = FakeFileIndex.new(data_dir)
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, file_index)

        spawn { follower.ack_loop }
        lag = follower.append("file1", 123i32)
        follower.request_flush

        client_lz4 = Compress::LZ4::Reader.new(client_socket)
        read_filename(client_lz4).should eq "file1"
        read_data_size(client_lz4).should eq(-4i64)
        client_lz4.read_bytes(Int32, IO::ByteFormat::LittleEndian).should eq 123i32

        lag.should eq(sizeof(Int32) + "file1".bytesize + sizeof(Int64) + sizeof(Int32))
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end

    it "writes UInt32 value little-endian with a -4 size header" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        file_index = FakeFileIndex.new(data_dir)
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, file_index)

        spawn { follower.ack_loop }
        lag = follower.append("file1", 123u32)
        follower.request_flush

        client_lz4 = Compress::LZ4::Reader.new(client_socket)
        read_filename(client_lz4).should eq "file1"
        read_data_size(client_lz4).should eq(-4i64)
        client_lz4.read_bytes(UInt32, IO::ByteFormat::LittleEndian).should eq 123u32

        lag.should eq(sizeof(Int32) + "file1".bytesize + sizeof(Int64) + sizeof(UInt32))
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end
  end

  describe "#wait_for_confirm" do
    it "blocks until the follower has acked the bytes sent so far" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        file_index = FakeFileIndex.new(data_dir)
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, file_index)

        # Drain the client side so synchronous appends don't block on LZ4 writes
        client_lz4 = Compress::LZ4::Reader.new(client_socket)
        spawn do
          buf = uninitialized UInt8[4096]
          loop { client_lz4.read(buf.to_slice) }
        rescue IO::Error
        end

        follower.append("#{data_dir}/file", "hello world".to_slice)
        target = follower.lag_in_bytes
        spawn { follower.ack_loop }

        confirmed = Channel(Nil).new
        spawn do
          follower.wait_for_confirm
          confirmed.send nil
        end

        # Should not return before the follower has acked the target bytes
        select
        when confirmed.receive
          fail "wait_for_confirm returned before follower acked"
        when timeout(50.milliseconds)
        end

        # Ack the bytes; wait_for_confirm should now return
        client_socket.write_bytes target, IO::ByteFormat::LittleEndian
        select
        when confirmed.receive
        when timeout(2.seconds)
          fail "wait_for_confirm did not return after ack"
        end

        follower.lag_in_bytes.should eq 0
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end

    it "unblocks all concurrent waiters when the follower acks" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        file_index = FakeFileIndex.new(data_dir)
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, file_index)

        # Drain the client side so synchronous appends don't block on LZ4 writes
        spawn do
          buf = uninitialized UInt8[4096]
          loop { client_socket.read(buf.to_slice) }
        rescue IO::Error
        end

        follower.append("#{data_dir}/file", "hello world".to_slice)
        target = follower.lag_in_bytes
        spawn { follower.ack_loop }

        # The publish confirm loop and definition fences can wait
        # concurrently; a single ack must unblock every waiter whose target
        # it reaches, not just one.
        confirmed = Channel(Bool).new
        3.times { spawn { confirmed.send follower.wait_for_confirm } }
        sleep 100.milliseconds # let all waiters block on the ack notification

        client_socket.write_bytes target, IO::ByteFormat::LittleEndian
        3.times do
          select
          when result = confirmed.receive
            result.should be_true
          when timeout(2.seconds)
            fail "a concurrent wait_for_confirm waiter never unblocked"
          end
        end
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end

    it "disconnects a connected follower that stops acking, unblocking the waiter" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        file_index = FakeFileIndex.new(data_dir)
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, file_index)

        # Drain the client side so the flush doesn't block, but never send an ack
        spawn do
          buf = uninitialized UInt8[4096]
          loop { client_socket.read(buf.to_slice) }
        rescue IO::Error
        end

        follower.append("#{data_dir}/file", "hello world".to_slice)
        # Short ack deadline: the follower stays connected but never acks, so
        # ack_loop should give up and disconnect, closing @ack_notify.
        spawn { follower.ack_loop(50.milliseconds) }

        confirmed = Channel(Bool).new
        spawn { confirmed.send follower.wait_for_confirm }

        select
        when result = confirmed.receive
          result.should be_false # follower was disconnected before acking
        when timeout(2.seconds)
          fail "wait_for_confirm did not return after follower was dropped"
        end
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end

    it "uses sync_timeout while catching up and tightens to ack_timeout after" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        file_index = FakeFileIndex.new(data_dir)
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, file_index)
        follower.mark_catching_up!

        spawn do
          buf = uninitialized UInt8[4096]
          loop { client_socket.read(buf.to_slice) }
        rescue IO::Error
        end

        follower.append("#{data_dir}/file", "hello world".to_slice)
        spawn { follower.ack_loop(ack_timeout: 100.milliseconds, fallback_flush_interval: 20.milliseconds, sync_timeout: 2.seconds) }

        # Still alive well past ack_timeout while CatchingUp
        sleep 250.milliseconds
        follower.dead?.should be_false
        follower_socket.write_timeout.should eq 2.seconds

        # Transitioning out of CatchingUp tightens write_timeout and evicts on ack_timeout
        follower.mark_joining!
        wait_for { follower_socket.write_timeout == 100.milliseconds }
        wait_for(2.seconds) { follower.dead? }
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end

    # ack_loop flushes on each read timeout, before anything started the LZ4
    # frame here, which liblz4 1.11 refused before lz4.cr handled it
    it "keeps a follower that is idle before anything is written to it" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        file_index = FakeFileIndex.new(data_dir)
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, file_index)
        spawn { follower.ack_loop(50.milliseconds) }
        sleep 250.milliseconds # a couple of read timeouts
        follower.dead?.should be_false
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end

    it "does not disconnect a follower that was idle longer than the ack deadline" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        file_index = FakeFileIndex.new(data_dir)
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, file_index)

        spawn do
          buf = uninitialized UInt8[4096]
          loop { client_socket.read(buf.to_slice) }
        rescue IO::Error
        end

        # A real follower's full_sync writes before ack_loop runs
        follower.append("#{data_dir}/file", "first".to_slice)
        spawn { follower.ack_loop(50.milliseconds) }
        client_socket.write_bytes follower.lag_in_bytes, IO::ByteFormat::LittleEndian
        wait_for { follower.lag_in_bytes.zero? }

        # Stay idle (no outstanding data) for well over the ack deadline: the
        # deadline must not start ticking until data is actually outstanding.
        sleep 200.milliseconds

        # Now publish; a healthy follower acking promptly must NOT be dropped.
        follower.append("#{data_dir}/file", "hello world".to_slice)
        target = follower.lag_in_bytes
        confirmed = Channel(Bool).new
        spawn { confirmed.send follower.wait_for_confirm }
        client_socket.write_bytes target, IO::ByteFormat::LittleEndian

        select
        when result = confirmed.receive
          result.should be_true # follower stayed connected and acked
        when timeout(2.seconds)
          fail "wait_for_confirm did not return"
        end
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end

    # Regression: the publish-confirm loop runs on an isolated execution
    # context, but the follower socket's fd belongs to the default context's
    # event loop (ack_loop keeps a read pending on it). wait_for_confirm used
    # to flush the socket from the calling fiber; when the flush blocked, the
    # cross-context fd handover raised RuntimeError, killing the confirm loop
    # and hanging every publish confirm forever. The flush must instead be
    # delegated to a follower-owned fiber on the default context.
    it "never writes the socket from the calling fiber, so an isolated execution context can wait safely" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        file_index = FakeFileIndex.new(data_dir)
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, file_index)

        # Outstanding data pending inside the LZ4 writer (well below its
        # block size, so the append itself doesn't touch the socket); any
        # flush must now write to the socket.
        follower.append("#{data_dir}/file", Bytes.new(1024))

        # Fill the socket buffers until a write times out, so a later flush of the pending LZ4 data blocks
        follower_socket.write_timeout = 200.milliseconds
        filled = Channel(Nil).new(1)
        spawn(name: "socket filler") do
          junk = Bytes.new(65536)
          loop { follower_socket.write junk }
        rescue IO::TimeoutError
          filled.send nil
        rescue IO::Error
          # socket closed at spec end
        end
        select
        when filled.receive
        when timeout(10.seconds)
          fail "socket buffers never filled"
        end

        # ack_loop on the default context keeps a read pending on the fd, and its ack timeout bounds its writes
        spawn { follower.ack_loop(200.milliseconds) }
        sleep 20.milliseconds

        result = Channel(Bool | Exception).new(1)
        Fiber::ExecutionContext::Isolated.new("confirm from isolated EC") do
          result.send follower.wait_for_confirm
        rescue ex
          result.send ex
        end

        # ack_loop gives up and unblocks the waiter with false, where the old direct flush raised RuntimeError
        select
        when r = result.receive
          r.should be_false # never acked — and no cross-context IO error raised
        when timeout(10.seconds)
          fail "wait_for_confirm never returned from the isolated execution context"
        end
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end

    it "returns when the follower disconnects before acking" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        file_index = FakeFileIndex.new(data_dir)
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, file_index)

        spawn do
          buf = uninitialized UInt8[4096]
          loop { client_socket.read(buf.to_slice) }
        rescue IO::Error
        end

        follower.append("#{data_dir}/file", "hello world".to_slice)
        spawn { follower.ack_loop }

        confirmed = Channel(Nil).new
        spawn do
          follower.wait_for_confirm # never acked
          confirmed.send nil
        end

        # Closing the socket ends ack_loop, which must unblock the waiter
        client_socket.close
        select
        when confirmed.receive
        when timeout(2.seconds)
          fail "wait_for_confirm did not return after follower disconnected"
        end
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end
  end

  describe "#request_flush" do
    # Regression: @flush_requested was a Channel(Nil), and receive? returns
    # nil both for a delivered message and for a closed channel, so
    # flush_loop exited on the first request without ever flushing — every
    # confirm then waited for ack_loop's 100ms fallback flush instead.
    it "pushes buffered bytes to the follower without waiting for the ack-loop fallback flush" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        file_index = FakeFileIndex.new(data_dir)
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, file_index)

        # A fallback flush far out, so bytes arriving at all prove flush_loop sent them
        spawn { follower.ack_loop(fallback_flush_interval: 1.minute) }

        # A small append stays in the LZ4 writer's buffer (auto_flush is
        # off); only a flush moves it to the socket.
        follower.append("#{data_dir}/file", "hello world".to_slice)

        received = Channel(String).new(1)
        spawn do
          client_lz4 = Compress::LZ4::Reader.new(client_socket)
          read_filename(client_lz4)
          size = read_data_size(client_lz4)
          buf = Bytes.new(size.abs)
          client_lz4.read_fully(buf)
          received.send String.new(buf)
        rescue IO::Error
          # socket closed at spec end
        end

        follower.request_flush
        select
        when payload = received.receive
          payload.should eq "hello world"
        when timeout(10.seconds)
          fail "request_flush did not flush buffered bytes to the follower"
        end
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end
  end

  describe "#close" do
    # Regression: a follower whose join failed after mark_synced! (e.g. the
    # ISR commit raised) never runs ack_loop, so ack_loop's ensure never
    # closes @ack_notify. close() must mark it dead and unblock waiters
    # itself, or a publish confirm waiting on it would hang forever.
    it "marks a follower whose ack_loop never ran as dead and unblocks waiters" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        file_index = FakeFileIndex.new(data_dir)
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, file_index)

        # Drain the client side so close's final flush doesn't block
        spawn do
          buf = uninitialized UInt8[4096]
          loop { client_socket.read(buf.to_slice) }
        rescue IO::Error
        end

        follower.append("#{data_dir}/file", "hello world".to_slice)

        confirmed = Channel(Bool).new(1)
        spawn { confirmed.send follower.wait_for_confirm }
        sleep 50.milliseconds # let the waiter block on the ack notification

        follower.close
        select
        when result = confirmed.receive
          result.should be_false
        when timeout(2.seconds)
          fail "wait_for_confirm was not unblocked by close"
        end
        follower.dead?.should be_true
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end

    # Regression: when a follower stopped reading (e.g. slow hashing during
    # full_sync) the send buffer fills. close() used to call @lz4.close first,
    # whose flush re-blocked on the full buffer until the write timeout and
    # raised — skipping @socket.close, so the socket stayed open. The follower
    # then never saw a disconnect and never reconnected. close must always
    # close the socket.
    it "closes the socket even when the send buffer is full" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        file_index = FakeFileIndex.new(data_dir)
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, file_index)
        # Fail a blocked write fast instead of after the production timeout.
        follower_socket.write_timeout = 200.milliseconds

        # Buffered data that a (now removed) flush-on-close would try to send.
        follower.append("#{data_dir}/file", "hello world".to_slice)

        # Fill the socket send buffer; the client never reads, so any further
        # write blocks until the write timeout.
        junk = Bytes.new(65536)
        begin
          loop { follower_socket.write junk }
        rescue IO::TimeoutError
        end

        follower.close
        follower_socket.closed?.should be_true
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end
  end

  describe "#already_synced" do
    it "counts appends below the captured baseline as fully synced" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        file_index = FakeFileIndex.new(data_dir)
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, file_index)

        follower.capture_synced_baseline({"file1" => 10i64})
        follower.already_synced("file1", 0i64, 5i64).should eq 5
        follower.already_synced("file1", 9i64, 1i64).should eq 1
        # A path absent from the baseline is always delivered in full
        follower.already_synced("other", 0i64, 4i64).should eq 0
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end

    it "returns the synced head size for an append straddling the baseline" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        file_index = FakeFileIndex.new(data_dir)
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, file_index)

        # The cut landed mid-record: full_sync delivered bytes [0, 10), the
        # record spans [6, 14) — the follower already has its first 4 bytes.
        follower.capture_synced_baseline({"file1" => 10i64})
        follower.already_synced("file1", 6i64, 8i64).should eq 4
        # A straddle doesn't drop the entry; the next append (at the record's
        # end) does.
        follower.@synced_baseline.has_key?("file1").should be_true
        follower.already_synced("file1", 14i64, 4i64).should eq 0
        follower.@synced_baseline.has_key?("file1").should be_false
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end

    it "drops a file's entry once an append reaches its baseline" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        file_index = FakeFileIndex.new(data_dir)
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, file_index)

        follower.capture_synced_baseline({"file1" => 10i64, "file2" => 20i64})
        # Caught up with file1: nothing already synced, and the entry is dropped
        follower.already_synced("file1", 10i64, 4i64).should eq 0
        follower.@synced_baseline.has_key?("file1").should be_false
        follower.@synced_baseline.has_key?("file2").should be_true
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end

    it "resets to a fresh empty hash once the last file catches up" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        file_index = FakeFileIndex.new(data_dir)
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, file_index)

        baseline = {"file1" => 10i64}
        follower.capture_synced_baseline(baseline)
        follower.already_synced("file1", 10i64, 4i64).should eq 0
        follower.@synced_baseline.empty?.should be_true
        # A fresh hash, not the captured one emptied in place
        follower.@synced_baseline.should_not be(baseline)
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end
  end

  describe "protocol version" do
    it "negotiates version 3 from a version 3 header, with a challenge" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, FakeFileIndex.new(data_dir))
        negotiate(follower, client_socket, LavinMQ::Clustering::StartV3)
        follower.protocol_version.should eq 3
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end

    # As 2.11.0-rc.1 followers connect
    it "negotiates version 2 from a version 2 header, with the password" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, FakeFileIndex.new(data_dir))
        negotiate(follower, client_socket, LavinMQ::Clustering::StartV2)
        follower.protocol_version.should eq 2
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end

    it "rejects a version 3 challenge response made with another password" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, FakeFileIndex.new(data_dir))
        client_socket.write LavinMQ::Clustering::StartV3
        spawn(name: "answer challenge") { answer_challenge(client_socket, "bar") }
        expect_raises(LavinMQ::Clustering::AuthenticationError) do
          follower.authenticate!("foo")
        end
        client_socket.read_byte.should eq 1u8
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end

    it "accepts a version 1 header" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, FakeFileIndex.new(data_dir))
        negotiate(follower, client_socket, LavinMQ::Clustering::Start)
        follower.protocol_version.should eq 1
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end

    it "replies with its own header to an unknown one" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, FakeFileIndex.new(data_dir))
        client_socket.write Bytes['R'.ord, 'E'.ord, 'P'.ord, 'L'.ord, 'I'.ord, 4, 0, 0]
        expect_raises(LavinMQ::Clustering::InvalidStartHeaderError) do
          follower.authenticate!("foo")
        end
        header = Bytes.new(8)
        client_socket.read_fully(header)
        header.should eq LavinMQ::Clustering::StartV3
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end
  end

  describe "#request_fsync" do
    it "writes fsync request records, counted as sent bytes" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, FakeFileIndex.new(data_dir))
        negotiate(follower, client_socket, LavinMQ::Clustering::StartV2)
        spawn { follower.ack_loop }

        follower.request_fsync({"vhost/queue/msgs.0000000001", "vhost/queue"})
        follower.request_syncfs
        follower.sent_bytes.should eq(
          (sizeof(Int32) + 1 + "vhost/queue/msgs.0000000001".bytesize + sizeof(Int64)) +
          (sizeof(Int32) + 1 + "vhost/queue".bytesize + sizeof(Int64)) +
          (sizeof(Int32) + 1 + sizeof(Int64)))

        client_lz4 = Compress::LZ4::Reader.new(client_socket)
        read_filename(client_lz4).should eq "$vhost/queue/msgs.0000000001"
        read_data_size(client_lz4).should eq 0i64
        read_filename(client_lz4).should eq "$vhost/queue"
        read_data_size(client_lz4).should eq 0i64
        read_filename(client_lz4).should eq "$"
        read_data_size(client_lz4).should eq 0i64
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end

    # The follower acks cumulative byte counts, so a request counted as sent
    # before an append must also be written before it; otherwise the append's
    # ack could satisfy a confirm waiting for the unprocessed request.
    it "writes a pending request ahead of records sent after it" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, FakeFileIndex.new(data_dir))
        negotiate(follower, client_socket, LavinMQ::Clustering::StartV2)

        follower.request_fsync({"file"})
        follower.append("other", "data".to_slice)
        spawn { follower.ack_loop }
        follower.request_flush

        client_lz4 = Compress::LZ4::Reader.new(client_socket)
        read_filename(client_lz4).should eq "$file"
        read_data_size(client_lz4).should eq 0i64
        read_filename(client_lz4).should eq "other"
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end

    it "sends nothing to a version 1 follower, which syncs before every ack" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, FakeFileIndex.new(data_dir))
        negotiate(follower, client_socket, LavinMQ::Clustering::Start)

        follower.request_fsync({"file"})
        follower.request_syncfs
        follower.sent_bytes.should eq 0
        follower.delete("other")
        spawn { follower.ack_loop }
        follower.request_flush

        client_lz4 = Compress::LZ4::Reader.new(client_socket)
        read_filename(client_lz4).should eq "other"
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end
  end

  describe "#delete" do
    it "writes filename and a zero size marker" do
      with_datadir do |data_dir|
        follower_socket, client_socket = FakeSocket.pair
        file_index = FakeFileIndex.new(data_dir)
        follower = LavinMQ::Clustering::Replication::Follower.new(follower_socket, data_dir, file_index)

        spawn { follower.ack_loop }
        lag = follower.delete("file1")
        follower.request_flush

        client_lz4 = Compress::LZ4::Reader.new(client_socket)
        read_filename(client_lz4).should eq "file1"
        read_data_size(client_lz4).should eq 0i64

        lag.should eq(sizeof(Int32) + "file1".bytesize + sizeof(Int64))
      ensure
        follower_socket.try &.close
        client_socket.try &.close
      end
    end
  end
end
