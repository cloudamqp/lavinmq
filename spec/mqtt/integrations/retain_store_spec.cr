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

      it "replaces the QoS even for identical bytes and removes it on clear" do
        dir = "tmp/retain_store"
        path = File.join(dir, Digest::MD5.hexdigest("a") + ".msg")
        store = LavinMQ::MQTT::RetainStore.new(dir, nil)
        payload = Bytes[0, 255, 10, 0]
        {2u8, 1u8, 0u8, 2u8}.each do |qos|
          store.retain(publish_packet(topic: "a", payload: payload, retain: true, qos: qos))
          File.read(path).to_slice.should eq payload
          File.exists?("#{path}.qos.msg").should eq(qos > 0)
          store.close
          store = LavinMQ::MQTT::RetainStore.new(dir, nil)
          levels = [] of UInt8
          store.each("a") { |_, _, _, level| levels << level }
          levels.should eq [qos]
        end
        store.retain(publish_packet(topic: "a", payload: Bytes.empty, retain: true, qos: 2u8))
        Dir.children(dir).should eq ["index"]
      ensure
        store.try &.close
      end

      { {".tmp", 1u8}, {".qos.msg.tmp", 0u8} }.each do |suffix, previous|
        it "keeps the previous message if staging #{suffix} fails" do
          dir = "tmp/retain_store"
          path = File.join(dir, Digest::MD5.hexdigest("a") + ".msg")
          store = LavinMQ::MQTT::RetainStore.new(dir, nil)
          store.retain(publish_packet(topic: "a", payload: "old".to_slice, qos: previous, retain: true))
          Dir.mkdir(path + suffix)
          expect_raises(IO::Error) do
            store.retain(publish_packet(topic: "a", payload: "new".to_slice, qos: 2u8, retain: true))
          end
          File.file?("#{path}.tmp").should be_false
          store.close
          store = LavinMQ::MQTT::RetainStore.new(dir, nil)
          seen = [] of Tuple(String, UInt8)
          store.each("a") { |_, io, size, qos| seen << {io.read_string(size), qos} }
          seen.should eq [{"old", previous}]
        ensure
          store.try &.close
        end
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
      it "uses QoS 0 for missing, damaged or stale metadata and preserves the raw payload" do
        dir = "tmp/retain_store"
        path = File.join(dir, Digest::MD5.hexdigest("a") + ".msg")
        store = LavinMQ::MQTT::RetainStore.new(dir, nil)
        store.retain(publish_packet(topic: "a", payload: "old".to_slice, qos: 2u8, retain: true))
        store.close
        meta = "#{path}.qos.msg"
        record = File.read(meta).to_slice
        changed = record.dup
        changed[0] = 1u8
        {nil, record[0, 1], changed, record}.each do |data|
          data ? File.write(meta, data) : File.delete(meta)
          # An old broker can replace just the payload.
          File.write(path, "new") if data == record
          store = LavinMQ::MQTT::RetainStore.new(dir, nil)
          seen = [] of Tuple(String, UInt8)
          store.each("a") { |_, io, size, qos| seen << {io.read_string(size), qos} }
          seen.should eq [{File.read(path), 0u8}]
          store.close
        end
      end

      it "discards stale QoS after an older broker replaces identical bytes" do
        dir = "tmp/retain_store"
        path = File.join(dir, Digest::MD5.hexdigest("a") + ".msg")
        store = LavinMQ::MQTT::RetainStore.new(dir, nil)
        store.retain(publish_packet(topic: "a", payload: "same".to_slice, retain: true, qos: 2u8))
        store.close
        # The old store removes *.msg files without an index entry on open.
        Dir.glob(File.join(dir, "*.msg")) { |file| File.delete(file) unless file == path }
        File.write(path, "same")
        store = LavinMQ::MQTT::RetainStore.new(dir, nil)
        levels = [] of UInt8
        store.each("a") { |_, _, _, qos| levels << qos }
        levels.should eq [0u8]
      ensure
        store.try &.close
      end

      it "cleans up orphaned QoS and staging files after an interrupted replacement" do
        dir = "tmp/retain_store"
        path = File.join(dir, Digest::MD5.hexdigest("a") + ".msg")
        Dir.mkdir_p(dir)
        {".qos.msg", ".tmp", ".qos.msg.tmp", ".backup"}.each { |suffix| File.write(path + suffix, "data") }
        LavinMQ::MQTT::RetainStore.new(dir, nil).close
        Dir.children(dir).sort.should eq [File.basename(path) + ".backup", "index"].sort
      end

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
