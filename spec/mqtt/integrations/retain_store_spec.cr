require "../spec_helper"

# Counts this process's open file descriptors that point at a *.msg file in dir
def open_msg_fds(dir : String) : Int32
  path = File.realpath(dir)
  {% if flag?(:linux) %}
    Dir.children("/proc/self/fd").count do |fd|
      target = File.readlink(File.join("/proc/self/fd", fd)) rescue nil
      !target.nil? && target.starts_with?(path) && target.ends_with?(".msg")
    end
  {% else %}
    output = `lsof -nP -p #{Process.pid}`
    output.lines.count do |line|
      line.includes?(path) && line.ends_with?(".msg")
    end
  {% end %}
end

module MqttSpecs
  extend MqttHelpers
  alias IndexTree = LavinMQ::MQTT::TopicTree(String)

  private class IndexRecordingReplicator < NoOpReplicator
    getter appends = Array(Tuple(Bytes, Int64)).new
    getter replaced = Array(String).new
    getter events = Array(Tuple(Symbol, Bytes, Int64)).new

    def append_bytes(path : String, bytes : Bytes, offset : Int64)
      if path.ends_with?("/index")
        @appends << {bytes.dup, offset}
        @events << {:append, bytes.dup, offset}
      end
    end

    def replace_file(path : String)
      if path.ends_with?("/index")
        @replaced << path
        @events << {:replace, File.read(path).to_slice, 0_i64}
      end
    end
  end

  context "retain_store" do
    after_each do
      # Clear out the retain_store directory
      FileUtils.rm_rf("tmp/retain_store")
    end

    describe "retain" do
      it "adds to index and writes msg file" do
        index = IndexTree.new
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil, index)
        store.retain(publish_packet(topic: "a", payload: "body".to_slice, retain: true))

        index.size.should eq(1)
        index.@leafs.has_key?("a").should be_true

        entry = index["a"]?.should be_a String
        File.exists?(File.join("tmp/retain_store", entry)).should be_true
      ensure
        store.try &.close
      end

      it "empty body deletes" do
        index = IndexTree.new
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil, index)

        store.retain(publish_packet(topic: "a", payload: "body".to_slice, retain: true))
        index.size.should eq(1)
        entry = index["a"]?.should be_a String

        store.retain(publish_packet(topic: "a", payload: Bytes.empty, retain: true))
        index.size.should eq(0)
        File.exists?(File.join("tmp/retain_store", entry)).should be_false
      ensure
        store.try &.close
      end
    end

    describe "index compaction" do
      it "starts and stops with the index as it is when it can't be written, as on a full disk" do
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil, IndexTree.new)
        store.retain(publish_packet(topic: "a", payload: "body".to_slice, retain: true))
        store.retain(publish_packet(topic: "b", payload: "body".to_slice, retain: true))
        # Clearing a topic leaves its line in the index, so closing and starting compact it
        store.retain(publish_packet(topic: "b", payload: Bytes.empty, retain: true))
        # The compacted index can't be created
        Dir.mkdir("tmp/retain_store/index.tmp")
        store.close

        index = IndexTree.new
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil, index)
        index["a"]?.should be_a String
        index["b"]?.should be_nil
        store.retain(publish_packet(topic: "c", payload: "body".to_slice, retain: true))
        store.close

        Dir.delete("tmp/retain_store/index.tmp")
        index = IndexTree.new
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil, index)
        index.size.should eq 2
      ensure
        store.try &.close
      end

      it "ends a torn last line when the index can't be compacted" do
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil, IndexTree.new)
        store.retain(publish_packet(topic: "a", payload: "body".to_slice, retain: true))
        store.close
        # A crash left the last line without its newline
        File.write("tmp/retain_store/index", "a")
        Dir.mkdir("tmp/retain_store/index.tmp")

        replicator = IndexRecordingReplicator.new

        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", replicator, IndexTree.new)
        # While the disk is full, retaining fails without poisoning the write
        # buffer or clearing the torn state
        if File.exists?("/dev/full")
          File.open("/dev/full", "w") { |full| store.@index_file.reopen(full) }
          expect_raises(IO::Error) do
            store.retain(publish_packet(topic: "b", payload: "body".to_slice, retain: true))
          end
          File.open("tmp/retain_store/index", "a+") { |real| store.@index_file.reopen(real) }
        end

        store.retain(publish_packet(topic: "c", payload: "body".to_slice, retain: true))
        store.retain(publish_packet(topic: "d", payload: "body".to_slice, retain: true))
        store.close

        # Replicated appends must match what's on disk byte-for-byte
        replicated = IO::Memory.new
        replicated.write "a".to_slice
        replicator.appends.each do |bytes, offset|
          offset.should eq replicated.size
          replicated.write bytes
        end
        replicated.to_s.should eq File.read("tmp/retain_store/index")

        Dir.delete("tmp/retain_store/index.tmp")
        index = IndexTree.new
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil, index)
        index["a"]?.should be_a String
        index["b"]?.should be_nil
        index["c"]?.should be_a String
        index["d"]?.should be_a String
      ensure
        store.try &.close
      end

      it "closes cleanly after an index write fails on a full disk" do
        pending! "needs /dev/full" unless File.exists?("/dev/full")
        # Exercise both the initial index file and one replaced by compaction
        {false, true}.each do |compacted|
          FileUtils.rm_rf("tmp/retain_store")
          replicator = IndexRecordingReplicator.new

          store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", replicator, IndexTree.new)
          store.retain(publish_packet(topic: "a", payload: "body".to_slice, retain: true))
          store.retain(publish_packet(topic: "b", payload: "body".to_slice, retain: true))
          store.retain(publish_packet(topic: "b", payload: Bytes.empty, retain: true))
          if compacted
            # Simulate a crash with a dirty index so startup compacts and
            # replaces @index_file with the compacted handle
            store.@index_file.close
            store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", replicator, IndexTree.new)
            replicator.replaced.size.should eq 1
            replicator.replaced.clear
            store.retain(publish_packet(topic: "b", payload: "body".to_slice, retain: true))
            store.retain(publish_packet(topic: "b", payload: Bytes.empty, retain: true))
          end

          File.open("/dev/full", "w") { |full| store.@index_file.reopen(full) }
          expect_raises(IO::Error) do
            store.retain(publish_packet(topic: "c", payload: "body".to_slice, retain: true))
          end

          # Compaction succeeds and replaces the index even though the old handle
          # points at /dev/full; close must not fail re-flushing the old buffer
          store.close
          replicator.replaced.size.should eq 1

          # Also verify close when compaction itself can't run after a failed write
          store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil, IndexTree.new)
          Dir.mkdir("tmp/retain_store/index.tmp")
          File.open("/dev/full", "w") { |full| store.@index_file.reopen(full) }
          expect_raises(IO::Error) do
            store.retain(publish_packet(topic: "d", payload: "body".to_slice, retain: true))
          end
          store.close
        ensure
          store.try &.close
        end
      end

      it "rolls back a partial index write so the next retained topic isn't lost" do
        rlimit_fsize = 1 # RLIMIT_FSIZE on Linux/BSD/macOS
        # Exercise both the initial index file ("a+") and a compacted one ("w")
        {false, true}.each do |compacted|
          FileUtils.rm_rf("tmp/retain_store")
          replicator = IndexRecordingReplicator.new

          store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", replicator, IndexTree.new)
          store.retain(publish_packet(topic: "a", payload: "body".to_slice, retain: true))
          if compacted
            store.retain(publish_packet(topic: "x", payload: "body".to_slice, retain: true))
            store.retain(publish_packet(topic: "x", payload: Bytes.empty, retain: true))
            store.@index_file.close
            store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", replicator, IndexTree.new)
            replicator.replaced.size.should eq 1
            replicator.replaced.clear
            replicator.appends.clear
          end

          # Lower RLIMIT_FSIZE to 3 bytes so writing "b\n" after "a\n" writes "b" then fails with EFBIG
          replicator.events.clear
          rlimit = uninitialized LibC::Rlimit
          raise RuntimeError.from_errno("getrlimit") unless LibC.getrlimit(rlimit_fsize, pointerof(rlimit)) == 0
          original_limit = rlimit.rlim_cur
          Signal::XFSZ.ignore
          rlimit.rlim_cur = typeof(original_limit).new(3)
          raise RuntimeError.from_errno("setrlimit") unless LibC.setrlimit(rlimit_fsize, pointerof(rlimit)) == 0
          begin
            expect_raises(IO::Error) do
              store.retain(publish_packet(topic: "b", payload: "body".to_slice, retain: true))
            end
          ensure
            rlimit.rlim_cur = original_limit
            LibC.setrlimit(rlimit_fsize, pointerof(rlimit))
            Signal::XFSZ.reset
          end

          File.read("tmp/retain_store/index").should eq "a\n"

          store.retain(publish_packet(topic: "c", payload: "body".to_slice, retain: true))
          store.close

          File.read("tmp/retain_store/index").should eq "a\nc\n"
          replicated = IO::Memory.new
          replicated.write "a\n".to_slice if compacted
          replicator.appends.each do |bytes, offset|
            offset.should eq replicated.size
            replicated.write bytes
          end
          replicated.to_s.should eq "a\nc\n"

          # A follower that joined between the partial write ("a\nb") and its
          # rollback has a stale baseline at offset 3; replace_file must reset it
          follower_buf = IO::Memory.new
          follower_buf.write("a\nb".to_slice)
          baseline : Int64? = 3_i64
          replicator.events.each do |kind, bytes, offset|
            case kind
            when :replace
              follower_buf.clear
              follower_buf.write(bytes)
              baseline = nil
            when :append
              skip = if b = baseline
                       if offset + bytes.size <= b
                         bytes.size.to_i64
                       elsif offset < b
                         b - offset
                       else
                         baseline = nil
                         0_i64
                       end
                     else
                       0_i64
                     end
              follower_buf.write(bytes[skip..]) if skip < bytes.size
            end
          end
          replicator.replaced.size.should eq 1
          follower_buf.to_s.should eq "a\nc\n"

          index = IndexTree.new
          store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil, index)
          index["a"]?.should be_a String
          index["b"]?.should be_nil
          index["c"]?.should be_a String
        ensure
          store.try &.close
        end
      end

      it "removes the compacted index it couldn't write, as on a full disk" do
        pending! "needs /dev/full" unless File.exists?("/dev/full")
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil, IndexTree.new)
        store.retain(publish_packet(topic: "a", payload: "body".to_slice, retain: true))
        store.retain(publish_packet(topic: "b", payload: "body".to_slice, retain: true))
        store.retain(publish_packet(topic: "a", payload: Bytes.empty, retain: true))
        # Writing the compacted index fails with ENOSPC when it's flushed
        File.symlink("/dev/full", "tmp/retain_store/index.tmp")
        store.close
        File.symlink?("tmp/retain_store/index.tmp").should be_false

        index = IndexTree.new
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil, index)
        index["a"]?.should be_nil
        index["b"]?.should be_a String
      ensure
        store.try &.close
      end
    end

    describe "each" do
      it "can be called multiple times" do
        index = IndexTree.new
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil, index)
        store.retain(publish_packet(topic: "a", payload: "body".to_slice, retain: true))
        10.times do
          store.each("a") do |_topic, body_io, body_bytesize|
            body = Bytes.new(body_bytesize)
            body_io.read(body)
            body.should eq "body".to_slice
          end
        end
      ensure
        store.try &.close
      end

      it "calls block with correct arguments" do
        index = IndexTree.new
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil, index)
        store.retain(publish_packet(topic: "a", payload: "body".to_slice, retain: true))
        store.retain(publish_packet(topic: "b", payload: "body".to_slice, retain: true))

        called = [] of Tuple(String, Bytes)
        store.each("a") do |topic, body_io, body_bytesize|
          body = Bytes.new(body_bytesize)
          body_io.read(body)
          called << {topic, body}
        end

        called.size.should eq(1)
        called[0][0].should eq("a")
        String.new(called[0][1]).should eq("body")
      ensure
        store.try &.close
      end

      it "'a/#' matches the retained message on the parent topic 'a'" do
        index = IndexTree.new
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil, index)
        store.retain(publish_packet(topic: "sport", payload: "body".to_slice, retain: true))
        store.retain(publish_packet(topic: "sport/tennis", payload: "body".to_slice, retain: true))

        topics = Array(String).new
        store.each("sport/#") { |topic, _io, _size| topics << topic }

        topics.sort.should eq ["sport", "sport/tennis"]
      ensure
        store.try &.close
      end

      it "'#' and '+/y' do not match retained messages on '$' topics" do
        index = IndexTree.new
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil, index)
        store.retain(publish_packet(topic: "$x/y", payload: "body".to_slice, retain: true))

        topics = Array(String).new
        store.each("#") { |topic, _io, _size| topics << topic }
        store.each("+/y") { |topic, _io, _size| topics << topic }
        topics.should be_empty

        store.each("$x/#") { |topic, _io, _size| topics << topic }
        store.each("$x/+") { |topic, _io, _size| topics << topic }
        topics.should eq ["$x/y", "$x/y"]
      ensure
        store.try &.close
      end

      it "does not mix up non-ASCII topics" do
        index = IndexTree.new
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil, index)
        store.retain(publish_packet(topic: "é/1", payload: "one".to_slice, retain: true))
        store.retain(publish_packet(topic: "é/2", payload: "two".to_slice, retain: true))
        store.retain(publish_packet(topic: "é/3", payload: "three".to_slice, retain: true))

        index.size.should eq(3)

        called = Array(Tuple(String, String)).new
        {"é/1", "é/2", "é/3"}.each do |topic_filter|
          store.each(topic_filter) do |topic, body_io, body_bytesize|
            body = Bytes.new(body_bytesize)
            body_io.read(body)
            called << {topic, String.new(body)}
          end
        end

        called.should eq [{"é/1", "one"}, {"é/2", "two"}, {"é/3", "three"}]
      ensure
        store.try &.close
      end

      it "handles multiple subscriptions" do
        index = IndexTree.new
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil, index)
        store.retain(publish_packet(topic: "a", payload: "body".to_slice, retain: true))
        store.retain(publish_packet(topic: "b", payload: "body".to_slice, retain: true))

        called = [] of Tuple(String, Bytes)
        store.each("a") do |topic, body_io, body_bytesize|
          body = Bytes.new(body_bytesize)
          body_io.read(body)
          called << {topic, body}
        end
        store.each("b") do |topic, body_io, body_bytesize|
          body = Bytes.new(body_bytesize)
          body_io.read(body)
          called << {topic, body}
        end

        called.size.should eq(2)
        called[0][0].should eq("a")
        String.new(called[0][1]).should eq("body")
        called[1][0].should eq("b")
        String.new(called[1][1]).should eq("body")
      ensure
        store.try &.close
      end
    end

    describe "file descriptors" do
      it "does not keep an open file per retained topic" do
        index = IndexTree.new
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil, index)
        50.times do |i|
          store.retain(publish_packet(topic: "t/#{i}", payload: "body".to_slice, retain: true))
        end
        read = 0
        store.each("t/#") do |_topic, _io, _size|
          read += 1
        end
        read.should eq 50
        open_msg_fds("tmp/retain_store").should eq 0
      ensure
        store.try &.close
      end
    end

    describe "restore_index" do
      it "restores the index from a file" do
        index = IndexTree.new
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil, index)

        store.retain(publish_packet(topic: "a", payload: "body".to_slice, retain: true))
        store.close

        new_index = IndexTree.new
        LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil, new_index)

        new_index.size.should eq(1)
        new_index.@leafs.has_key?("a").should be_true
      end

      it "drops topics longer than 255 bytes and their msg files on restore" do
        dir = "tmp/retain_store"
        Dir.mkdir_p dir
        long_topic = "a/" + "b" * 300
        long_file = Digest::MD5.hexdigest(long_topic) + ".msg"
        File.write(File.join(dir, "index"), "#{long_topic}\nok/topic\n")
        File.write(File.join(dir, long_file), "poison")
        File.write(File.join(dir, Digest::MD5.hexdigest("ok/topic") + ".msg"), "body")

        index = IndexTree.new
        store = LavinMQ::MQTT::RetainStore.new(dir, nil, index)

        index.size.should eq(1)
        topics = Array(String).new
        store.each("#") { |topic, _io, _size| topics << topic }
        topics.should eq ["ok/topic"]
        File.exists?(File.join(dir, long_file)).should be_false
      ensure
        store.try &.close
      end
    end

    it "survives a restart" do
      index = IndexTree.new
      store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil, index)

      store.retain(publish_packet(topic: "topic", payload: "body".to_slice, retain: true))
      store.close

      # Reopen
      index = IndexTree.new
      store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil, index)
      store.each("topic") do |topic, body_io, body_bytesize|
        body = Bytes.new(body_bytesize)
        body_io.read(body)
        body.should eq "body".to_slice
        topic.should eq "topic"
      end
    end

    it "does not rewrite a compact index on start or close" do
      store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil)
      store.retain(publish_packet(topic: "topic", payload: "body".to_slice, retain: true))
      index_path = "tmp/retain_store/index"
      before = File.info(index_path)
      sleep 10.milliseconds # so a rewrite would move the mtime
      # An added topic was appended, so the index is compact
      store.close
      LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil).close
      File.info(index_path).modification_time.should eq before.modification_time
      File.read(index_path).should eq "topic\n"
    end

    it "compacts an index whose last line a crash left without its newline" do
      store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil)
      store.retain(publish_packet(topic: "topic1", payload: "body".to_slice, retain: true))
      store.close
      index_path = "tmp/retain_store/index"
      File.write(index_path, "topic1") # a torn append
      store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil)
      store.retain(publish_packet(topic: "topic2", payload: "body".to_slice, retain: true))
      store.@index_file.close # a crash, no compaction on close
      store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil)
      File.read(index_path).should eq "topic1\ntopic2\n"
      store.close
    end

    it "subscribing to topic with retained message does not crash" do
      with_server(clean_dir: false) do |server|
        # First, publish a retained message
        with_client_io(server) do |io|
          connect(io, client_id: "publisher", clean_session: true)
          large_payload = "retained_message_" + ("x" * 8192)
          publish(io, topic: "test/retain", payload: large_payload.to_slice, qos: 1u8, retain: true)
          disconnect(io)
        end
        with_client_io(server) do |io|
          connect(io, client_id: "subscriber", clean_session: true)
          subscribe(io, topic_filters: [subtopic("test/retain")], expect_response: false)

          # Should receive the retained message without crashing. The broker
          # may send it before the SubAck (MQTT 3.1.1, 3.8.4)
          packets = Array.new(2) { read_packet(io) }
          packets.count(&.is_a?(MQTT::Protocol::SubAck)).should eq 1
          pub = packets.find!(&.is_a?(MQTT::Protocol::Publish)).as(MQTT::Protocol::Publish)
          pub.topic.should eq("test/retain")
          pub.retain?.should be_true
          String.new(pub.payload).should start_with("retained_message_")

          disconnect(io)
        end
      end

      with_server do |server|
        # First, publish a retained message
        with_client_io(server) do |io|
          connect(io, client_id: "publisher", clean_session: true)
          large_payload = "retained_message_" + ("x" * 8192)
          publish(io, topic: "test/retain", payload: large_payload.to_slice, qos: 1u8, retain: true)
          disconnect(io)
        end
        with_client_io(server) do |io|
          connect(io, client_id: "subscriber", clean_session: true)
          subscribe(io, topic_filters: [subtopic("test/retain")], expect_response: false)

          # Should receive the retained message without crashing. The broker
          # may send it before the SubAck (MQTT 3.1.1, 3.8.4)
          packets = Array.new(2) { read_packet(io) }
          packets.count(&.is_a?(MQTT::Protocol::SubAck)).should eq 1
          pub = packets.find!(&.is_a?(MQTT::Protocol::Publish)).as(MQTT::Protocol::Publish)
          pub.topic.should eq("test/retain")
          pub.retain?.should be_true
          String.new(pub.payload).should start_with("retained_message_")

          disconnect(io)
        end
      end
    end
  end
end
