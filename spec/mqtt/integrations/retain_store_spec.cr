require "../spec_helper"
require "digest/md5"
require "digest/sha1"

# Counts this process's open file descriptors that point at a *.msg file in dir
def open_msg_fds(dir : String) : Int32
  path = File.realpath(dir)
  {% if flag?(:linux) %}
    Dir.children("/proc/self/fd").count do |fd|
      target = File.readlink(File.join("/proc/self/fd", fd)) rescue nil
      !target.nil? && target.starts_with?(path) && target.ends_with?(LavinMQ::MQTT::RetainStore::MESSAGE_FILE_SUFFIX)
    end
  {% else %}
    output = `lsof -nP -p #{Process.pid}`
    output.lines.count do |line|
      line.includes?(path) && line.ends_with?(LavinMQ::MQTT::RetainStore::MESSAGE_FILE_SUFFIX)
    end
  {% end %}
end

private def retain_dir : String
  File.join(LavinMQ::Config.instance.data_dir, "retain_store")
end

module MqttSpecs
  extend MqttHelpers
  alias IndexTree = LavinMQ::MQTT::TopicTree(String)

  context "retain_store" do
    describe "retain" do
      it "adds to index and writes msg file" do
        index = IndexTree.new
        store = LavinMQ::MQTT::RetainStore.new(retain_dir, nil, index)
        store.retain(publish_packet(topic: "a", payload: "body".to_slice, retain: true))

        index.size.should eq(1)
        index.@leafs.has_key?("a").should be_true

        entry = index["a"]?.should be_a String
        entry.should eq Digest::SHA1.hexdigest("a") + ".msg2"
        File.exists?(File.join(retain_dir, entry)).should be_true
      ensure
        store.try &.close
      end

      it "preserves the payload and QoS together when replacing a legacy message" do
        dir = retain_dir
        Dir.mkdir_p(dir)
        File.write(File.join(dir, "index"), "a\n")
        payload = Bytes[2, 0, 255, 10, 0]
        File.write(File.join(dir, Digest::MD5.hexdigest("a") + ".msg"), payload)
        store = LavinMQ::MQTT::RetainStore.new(dir, nil)
        {nil, 2u8, 1u8, 0u8, 2u8}.each do |qos|
          if qos
            store.retain(publish_packet(topic: "a", payload: payload, retain: true, qos: qos))
            store.close
            store = LavinMQ::MQTT::RetainStore.new(dir, nil)
          end
          seen = [] of Tuple(Bytes, UInt8)
          store.each("a") { |_, io, size, level| seen << {io.read_string(size).to_slice, level} }
          seen.should eq [{payload, qos || 0u8}]
        end
        store.retain(publish_packet(topic: "a", payload: Bytes.empty, retain: true, qos: 2u8))
        Dir.children(dir).should eq ["index"]
      ensure
        store.try &.close
      end

      it "recovers the committed replacement if cleanup was interrupted" do
        dir = retain_dir
        store = LavinMQ::MQTT::RetainStore.new(dir, nil)
        store.retain(publish_packet(topic: "a", payload: "new".to_slice, retain: true, qos: 2u8))
        store.close
        legacy_path = File.join(dir, Digest::MD5.hexdigest("a") + ".msg")
        tmp_path = File.join(dir, Digest::SHA1.hexdigest("a") + ".msg2.tmp")
        File.write(legacy_path, "old")
        File.write(tmp_path, "incomplete")
        File.open(File.join(dir, "index"), "a", &.puts("a"))
        store = LavinMQ::MQTT::RetainStore.new(dir, nil)
        seen = [] of Tuple(String, UInt8)
        store.each("a") { |_, io, size, qos| seen << {io.read_string(size), qos} }
        seen.should eq [{"new", 2u8}]
        File.exists?(legacy_path).should be_false
        File.exists?(tmp_path).should be_false
      ensure
        store.try &.close
      end

      it "allows a retry after the first QoS 2 index append fails" do
        dir = retain_dir
        index = IndexTree.new
        store = LavinMQ::MQTT::RetainStore.new(dir, nil, index)
        packet = publish_packet(topic: "a", payload: "value".to_slice, qos: 2u8, retain: true)
        store.@index_file.close
        expect_raises(IO::Error) { store.retain(packet) }
        index.empty?.should be_true
        pointerof(store.@index_file).value = File.new(File.join(dir, "index"), "a+")
        store.retain(packet)
        store.close
        store = LavinMQ::MQTT::RetainStore.new(dir, nil)
        seen = [] of Tuple(String, UInt8)
        store.each("a") { |_, io, size, qos| seen << {io.read_string(size), qos} }
        seen.should eq [{"value", 2u8}]
      ensure
        store.try &.close
      end

      it "can retry a failed retained QoS 2 clear without resurrecting the message" do
        dir = retain_dir
        index = IndexTree.new
        store = LavinMQ::MQTT::RetainStore.new(dir, nil, index)
        store.retain(publish_packet(topic: "a", payload: "old".to_slice, retain: true, qos: 2u8))
        path = File.join(dir, index["a"]?.should be_a String)
        File.rename(path, path + ".saved")
        Dir.mkdir(path)
        clear = publish_packet(topic: "a", payload: Bytes.empty, retain: true, qos: 2u8)
        expect_raises(IO::Error) { store.retain(clear) }
        Dir.delete(path)
        File.rename(path + ".saved", path)
        store.retain(clear)
        store.@index_file.close
        store = LavinMQ::MQTT::RetainStore.new(dir, nil)
        store.each("a") { fail "cleared message returned after restart" }
        File.exists?(path).should be_false
      ensure
        store.try &.close
      end

      it "empty body deletes" do
        index = IndexTree.new
        store = LavinMQ::MQTT::RetainStore.new(retain_dir, nil, index)

        store.retain(publish_packet(topic: "a", payload: "body".to_slice, retain: true))
        index.size.should eq(1)
        entry = index["a"]?.should be_a String

        store.retain(publish_packet(topic: "a", payload: Bytes.empty, retain: true))
        index.size.should eq(0)
        File.exists?(File.join(retain_dir, entry)).should be_false
      ensure
        store.try &.close
      end
    end

    describe "file format" do
      # Writes a .msg2 file for topic "a" and returns what the store replays
      replay = ->(content : Bytes) do
        dir = retain_dir
        Dir.mkdir_p(dir)
        File.write(File.join(dir, "index"), "a\n")
        File.write(File.join(dir, Digest::SHA1.hexdigest("a") + ".msg2"), content)
        store = LavinMQ::MQTT::RetainStore.new(dir, nil)
        seen = [] of Tuple(String, UInt8)
        store.each("a") { |_, io, size, qos| seen << {io.read_string(size), qos} }
        store.close
        seen
      end

      it "writes the version, QoS, publish time and an empty properties section before the payload" do
        store = LavinMQ::MQTT::RetainStore.new(retain_dir, nil)
        before = RoughTime.unix_ms
        store.retain(publish_packet(topic: "a", payload: "body".to_slice, retain: true, qos: 2u8))
        after = RoughTime.unix_ms

        file = IO::Memory.new(File.read(File.join(retain_dir, Digest::SHA1.hexdigest("a") + ".msg2")))
        file.read_byte.should eq 3
        file.read_byte.should eq 2
        (before..after).should contain file.read_bytes(Int64, IO::ByteFormat::LittleEndian)
        file.read_bytes(UInt32, IO::ByteFormat::LittleEndian).should eq 0
        file.gets_to_end.should eq "body"
      ensure
        store.try &.close
      end

      it "skips a properties section" do
        replay.call(Bytes[3, 1, 0, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 9, 9, 'x'.ord]).should eq [{"x", 1u8}]
      end

      it "reads the QoS and payload layout of 2.13.0-beta.1" do
        3u8.times do |qos|
          # A payload that starts like a version 3 header
          replay.call(Bytes[qos, 3, 1, 0]).should eq [{String.new(Bytes[3, 1, 0]), qos}]
        end
      end

      it "replaces a 2.13.0-beta.1 file" do
        replay.call(Bytes[1, 'o'.ord]).should eq [{"o", 1u8}]
        store = LavinMQ::MQTT::RetainStore.new(retain_dir, nil)
        store.retain(publish_packet(topic: "a", payload: "new".to_slice, retain: true, qos: 2u8))
        seen = [] of Tuple(String, UInt8)
        store.each("a") { |_, io, size, qos| seen << {io.read_string(size), qos} }
        seen.should eq [{"new", 2u8}]
        Dir.children(retain_dir).size.should eq 2
      ensure
        store.try &.close
      end

      it "skips a file it can't read, and keeps it" do
        {
          "empty"                       => Bytes.empty,
          "no payload, beta layout"     => Bytes[1],
          "unknown version"             => Bytes[4, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 'x'.ord],
          "truncated header"            => Bytes[3, 1, 0, 0],
          "invalid QoS"                 => Bytes[3, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 'x'.ord],
          "no payload"                  => Bytes[3, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
          "properties longer than file" => Bytes[3, 1, 0, 0, 0, 0, 0, 0, 0, 0, 255, 255, 255, 255, 'x'.ord],
        }.each do |_reason, content|
          replay.call(content).should be_empty
          File.exists?(File.join(retain_dir, Digest::SHA1.hexdigest("a") + ".msg2")).should be_true
        end
      end
    end

    describe "each" do
      it "can be called multiple times" do
        index = IndexTree.new
        store = LavinMQ::MQTT::RetainStore.new(retain_dir, nil, index)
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
        store = LavinMQ::MQTT::RetainStore.new(retain_dir, nil, index)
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
        store = LavinMQ::MQTT::RetainStore.new(retain_dir, nil, index)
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
        store = LavinMQ::MQTT::RetainStore.new(retain_dir, nil, index)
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
        store = LavinMQ::MQTT::RetainStore.new(retain_dir, nil, index)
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
        store = LavinMQ::MQTT::RetainStore.new(retain_dir, nil, index)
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
        store = LavinMQ::MQTT::RetainStore.new(retain_dir, nil, index)
        50.times do |i|
          store.retain(publish_packet(topic: "t/#{i}", payload: "body".to_slice, retain: true))
        end
        read = 0
        store.each("t/#") do |_topic, _io, _size|
          read += 1
        end
        read.should eq 50
        open_msg_fds(retain_dir).should eq 0
      ensure
        store.try &.close
      end
    end

    describe "restore_index" do
      it "restores the index from a file" do
        index = IndexTree.new
        store = LavinMQ::MQTT::RetainStore.new(retain_dir, nil, index)

        store.retain(publish_packet(topic: "a", payload: "body".to_slice, retain: true))
        store.close

        new_index = IndexTree.new
        LavinMQ::MQTT::RetainStore.new(retain_dir, nil, new_index)

        new_index.size.should eq(1)
        new_index.@leafs.has_key?("a").should be_true
      end

      it "restores topics with line breaks" do
        topics = {"a\nb", "a\r", "a\r\n", "\n", "a\\nb", "a", "b"}
        store = LavinMQ::MQTT::RetainStore.new(retain_dir, nil)
        topics.each { |topic| store.retain(publish_packet(topic: topic, payload: topic.to_slice, retain: true)) }
        store.close

        # The second restart reads the index that the delete made close compact
        2.times do
          store = LavinMQ::MQTT::RetainStore.new(retain_dir, nil)
          seen = Array(Tuple(String, String)).new
          store.each("#") { |topic, io, size| seen << {topic, io.read_string(size)} }
          seen.sort.should eq topics.map { |topic| {topic, topic} }.to_a.sort!
          store.retain(publish_packet(topic: "x", payload: "x".to_slice, retain: true))
          store.retain(publish_packet(topic: "x", payload: Bytes.empty, retain: true))
          store.close
        end
      ensure
        store.try &.close
      end

      it "drops a torn topic with a newline and keeps the others" do
        dir = retain_dir
        store = LavinMQ::MQTT::RetainStore.new(dir, nil)
        store.retain(publish_packet(topic: "a", payload: "body".to_slice, retain: true))
        store.retain(publish_packet(topic: "a\nb", payload: "body".to_slice, retain: true))
        store.close
        index_path = File.join(dir, "index")
        File.write(index_path, File.read(index_path).rchop("b\n"))

        store = LavinMQ::MQTT::RetainStore.new(dir, nil)
        store.retain(publish_packet(topic: "c\nd", payload: "body".to_slice, retain: true))
        store.@index_file.close # a crash, no compaction on close
        store = LavinMQ::MQTT::RetainStore.new(dir, nil)
        seen = Array(String).new
        store.each("#") { |topic, _io, _size| seen << topic }
        seen.sort.should eq ["a", "c\nd"]
      ensure
        store.try &.close
      end

      it "restores an index written by an older version" do
        dir = retain_dir
        Dir.mkdir_p dir
        topics = ["a\\nb", "a\\0b", "a\\", "a\rb", "a\r", "é/1", "a"]
        index_path = File.join(dir, "index")
        old_index = topics.join { |topic| "#{topic}\n" }
        File.write(index_path, old_index)
        topics.each { |topic| File.write(File.join(dir, Digest::MD5.hexdigest(topic) + ".msg"), topic) }

        2.times do
          store = LavinMQ::MQTT::RetainStore.new(dir, nil)
          seen = Array(Tuple(String, String)).new
          store.each("#") { |topic, io, size| seen << {topic, io.read_string(size)} }
          seen.sort.should eq topics.map { |topic| {topic, topic} }.sort!
          store.close
          File.read(index_path).should eq old_index
        ensure
          store.try &.close
        end
      end

      it "drops topics longer than 255 bytes and their msg files on restore" do
        dir = retain_dir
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
      store = LavinMQ::MQTT::RetainStore.new(retain_dir, nil, index)

      store.retain(publish_packet(topic: "topic", payload: "body".to_slice, retain: true))
      store.close

      # Reopen
      index = IndexTree.new
      store = LavinMQ::MQTT::RetainStore.new(retain_dir, nil, index)
      store.each("topic") do |topic, body_io, body_bytesize|
        body = Bytes.new(body_bytesize)
        body_io.read(body)
        body.should eq "body".to_slice
        topic.should eq "topic"
      end
    end

    it "does not rewrite a compact index on start or close" do
      store = LavinMQ::MQTT::RetainStore.new(retain_dir, nil)
      store.retain(publish_packet(topic: "topic", payload: "body".to_slice, retain: true))
      index_path = File.join(retain_dir, "index")
      before = File.info(index_path)
      sleep 10.milliseconds # so a rewrite would move the mtime
      # An added topic was appended, so the index is compact
      store.close
      LavinMQ::MQTT::RetainStore.new(retain_dir, nil).close
      File.info(index_path).modification_time.should eq before.modification_time
      File.read(index_path).should eq "topic\n"
    end

    it "compacts an index whose last line a crash left without its newline" do
      store = LavinMQ::MQTT::RetainStore.new(retain_dir, nil)
      store.retain(publish_packet(topic: "topic1", payload: "body".to_slice, retain: true))
      store.close
      index_path = File.join(retain_dir, "index")
      File.write(index_path, "topic1") # a torn append
      store = LavinMQ::MQTT::RetainStore.new(retain_dir, nil)
      store.retain(publish_packet(topic: "topic2", payload: "body".to_slice, retain: true))
      store.@index_file.close # a crash, no compaction on close
      store = LavinMQ::MQTT::RetainStore.new(retain_dir, nil)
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
