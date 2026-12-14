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

# The publish time of a retained message is RoughTime, a coarse clock that
# ticks every few milliseconds, so a fixed sleep doesn't always separate two
# publishes
def next_tick : Nil
  now = RoughTime.unix_ms
  while RoughTime.unix_ms == now
    sleep 1.millisecond
  end
end

def retained_body(store : LavinMQ::MQTT::RetainStore, topic : String) : String?
  body = nil
  store.each(topic) { |_, io, _| body = io.gets_to_end }
  body
end

module MqttSpecs
  extend MqttHelpers
  alias IndexTree = LavinMQ::MQTT::RetainStore::IndexTree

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

        entry = index["a"]?.should(be_a LavinMQ::MQTT::RetainStore::Entry).file_name
        File.exists?(File.join("tmp/retain_store", entry)).should be_true
      ensure
        store.try &.close
      end

      it "empty body deletes" do
        index = IndexTree.new
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil, index)

        store.retain(publish_packet(topic: "a", payload: "body".to_slice, retain: true))
        index.size.should eq(1)
        entry = index["a"]?.should(be_a LavinMQ::MQTT::RetainStore::Entry).file_name

        store.retain(publish_packet(topic: "a", payload: Bytes.empty, retain: true))
        index.size.should eq(0)
        File.exists?(File.join("tmp/retain_store", entry)).should be_false
      ensure
        store.try &.close
      end
    end

    describe "limits" do
      it "doesn't store a new topic over max_messages" do
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil)
        store.retain(publish_packet(topic: "a", payload: "body".to_slice, retain: true), max_messages: 1_i64).should be_true
        store.retain(publish_packet(topic: "b", payload: "body".to_slice, retain: true), max_messages: 1_i64).should be_false
        store.message_count.should eq 1
        store.bytesize.should eq 4
        topics = Array(String).new
        store.each("#") { |topic, _, _| topics << topic }
        topics.should eq ["a"]
      ensure
        store.try &.close
      end

      it "replaces a topic at max_messages" do
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil)
        store.retain(publish_packet(topic: "a", payload: "old".to_slice, retain: true), max_messages: 1_i64)
        store.retain(publish_packet(topic: "a", payload: "new".to_slice, retain: true), max_messages: 1_i64).should be_true
        retained_body(store, "a").should eq "new"
        store.message_count.should eq 1
      ensure
        store.try &.close
      end

      it "doesn't store a new topic over max_bytes" do
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil)
        store.retain(publish_packet(topic: "a", payload: "1234".to_slice, retain: true), max_bytes: 6_i64).should be_true
        store.retain(publish_packet(topic: "b", payload: "123".to_slice, retain: true), max_bytes: 6_i64).should be_false
        store.retain(publish_packet(topic: "b", payload: "12".to_slice, retain: true), max_bytes: 6_i64).should be_true
        store.message_count.should eq 2
        store.bytesize.should eq 6
      ensure
        store.try &.close
      end

      it "clears the topic when a larger replacement goes over max_bytes" do
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil)
        store.retain(publish_packet(topic: "a", payload: "old".to_slice, retain: true), max_bytes: 4_i64)
        store.retain(publish_packet(topic: "a", payload: "larger".to_slice, retain: true), max_bytes: 4_i64).should be_false
        # The publisher replaced the old message, so no subscriber gets it
        retained_body(store, "a").should be_nil
        store.message_count.should eq 0
        store.bytesize.should eq 0
        store.retain(publish_packet(topic: "a", payload: "new!".to_slice, retain: true), max_bytes: 4_i64).should be_true
        retained_body(store, "a").should eq "new!"
        store.bytesize.should eq 4
      ensure
        store.try &.close
      end

      it "clears the topic when a replacement can never fit with drop-head" do
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil)
        drop_head = LavinMQ::MQTT::RetainStore::Overflow::DropHead
        store.retain(publish_packet(topic: "a", payload: "old".to_slice, retain: true), max_bytes: 4_i64)
        store.retain(publish_packet(topic: "b", payload: "b".to_slice, retain: true), max_bytes: 4_i64)
        store.retain(publish_packet(topic: "a", payload: "larger".to_slice, retain: true), max_bytes: 4_i64, overflow: drop_head).should be_false
        retained_body(store, "a").should be_nil
        # Nothing else is removed for a message that can never fit
        retained_body(store, "b").should eq "b"
        store.message_count.should eq 1
        store.bytesize.should eq 1
      ensure
        store.try &.close
      end

      it "keeps what is stored when a limit is lowered" do
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil)
        store.retain(publish_packet(topic: "a", payload: "1234".to_slice, retain: true))
        store.retain(publish_packet(topic: "b", payload: "1234".to_slice, retain: true))
        store.retain(publish_packet(topic: "c", payload: "1".to_slice, retain: true), 1_i64, 2_i64).should be_false
        store.message_count.should eq 2
        # A replacement that doesn't grow is stored, a delete always works
        store.retain(publish_packet(topic: "a", payload: "12".to_slice, retain: true), 1_i64, 2_i64).should be_true
        store.retain(publish_packet(topic: "b", payload: Bytes.empty, retain: true), 1_i64, 2_i64).should be_true
        store.message_count.should eq 1
        store.bytesize.should eq 2
      ensure
        store.try &.close
      end

      it "doesn't count a new topic whose message file couldn't be written" do
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil)
        # A directory where the tmp file goes makes the write fail
        blocker = File.join("tmp/retain_store", "#{Digest::MD5.hexdigest("a")}.msg.tmp")
        Dir.mkdir(blocker)
        expect_raises(File::Error) do
          store.retain(publish_packet(topic: "a", payload: "body".to_slice, retain: true), max_messages: 1_i64)
        end
        Dir.delete(blocker)
        store.message_count.should eq 0
        store.retain(publish_packet(topic: "b", payload: "body".to_slice, retain: true), max_messages: 1_i64).should be_true
        topics = Array(String).new
        store.each("#") { |topic, _, _| topics << topic }
        topics.should eq ["b"]
      ensure
        store.try &.close
      end

      it "restores the message count and size" do
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil)
        store.retain(publish_packet(topic: "a", payload: "1234".to_slice, retain: true))
        store.retain(publish_packet(topic: "b", payload: "12".to_slice, retain: true))
        store.close
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil)
        store.message_count.should eq 2
        store.bytesize.should eq 6
        store.retain(publish_packet(topic: "c", payload: "1".to_slice, retain: true), max_bytes: 6_i64).should be_false
      ensure
        store.try &.close
      end
    end

    describe "drop-head overflow" do
      drop_head = LavinMQ::MQTT::RetainStore::Overflow::DropHead

      it "removes the oldest message to make room for a new topic" do
        dropped = 0
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil, on_dropped: ->(n : Int32) { dropped += n; nil })
        store.retain(publish_packet(topic: "a", payload: "1".to_slice, retain: true), 2_i64, nil, drop_head)
        next_tick
        store.retain(publish_packet(topic: "b", payload: "2".to_slice, retain: true), 2_i64, nil, drop_head)
        next_tick
        # Published again, so "b" is now the oldest
        store.retain(publish_packet(topic: "a", payload: "3".to_slice, retain: true), 2_i64, nil, drop_head)
        next_tick
        store.retain(publish_packet(topic: "c", payload: "4".to_slice, retain: true), 2_i64, nil, drop_head).should be_true
        topics = Array(String).new
        store.each("#") { |topic, _, _| topics << topic }
        topics.sort.should eq ["a", "c"]
        store.message_count.should eq 2
        dropped.should eq 1
      ensure
        store.try &.close
      end

      it "removes as many of the oldest messages as the new one needs" do
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil)
        {"a", "b", "c"}.each do |topic|
          store.retain(publish_packet(topic: topic, payload: "1234".to_slice, retain: true), nil, 12_i64, drop_head)
          next_tick
        end
        store.retain(publish_packet(topic: "d", payload: "12345678".to_slice, retain: true), nil, 12_i64, drop_head).should be_true
        topics = Array(String).new
        store.each("#") { |topic, _, _| topics << topic }
        topics.sort.should eq ["c", "d"]
        store.bytesize.should eq 12
      ensure
        store.try &.close
      end

      it "doesn't remove the topic that is replaced" do
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil)
        store.retain(publish_packet(topic: "a", payload: "1234".to_slice, retain: true), nil, 10_i64, drop_head)
        next_tick
        store.retain(publish_packet(topic: "b", payload: "1234".to_slice, retain: true), nil, 10_i64, drop_head)
        store.retain(publish_packet(topic: "a", payload: "12345678".to_slice, retain: true), nil, 10_i64, drop_head).should be_true
        retained_body(store, "a").should eq "12345678"
        retained_body(store, "b").should be_nil
      ensure
        store.try &.close
      end

      it "removes nothing for a message that can never fit" do
        store = LavinMQ::MQTT::RetainStore.new("tmp/retain_store", nil)
        store.retain(publish_packet(topic: "a", payload: "1234".to_slice, retain: true), nil, 10_i64, drop_head)
        store.retain(publish_packet(topic: "b", payload: "12345678901".to_slice, retain: true), nil, 10_i64, drop_head).should be_false
        store.retain(publish_packet(topic: "c", payload: "1".to_slice, retain: true), 0_i64, nil, drop_head).should be_false
        retained_body(store, "a").should eq "1234"
        store.message_count.should eq 1
      ensure
        store.try &.close
      end

      it "keeps the index file small when new topics push out old ones" do
        dir = "tmp/retain_store"
        store = LavinMQ::MQTT::RetainStore.new(dir, nil)
        200.times do |i|
          store.retain(publish_packet(topic: "t/#{i}", payload: "x".to_slice, retain: true), 5_i64, nil, drop_head).should be_true
        end
        store.message_count.should eq 5
        Dir.glob(File.join(dir, "*.msg")).size.should eq 5
        File.read_lines(File.join(dir, "index")).size.should be <= 11
      ensure
        store.try &.close
      end
    end

    describe "expiry" do
      it "doesn't yield an expired message, and delete_expired removes it" do
        dir = "tmp/retain_store"
        store = LavinMQ::MQTT::RetainStore.new(dir, nil)
        store.retain(publish_packet(topic: "old", payload: "1234".to_slice, retain: true))
        store.retain(publish_packet(topic: "new", payload: "12".to_slice, retain: true))
        store.close
        # The publish time of a restored message is the time of its file
        File.touch(File.join(dir, "#{Digest::MD5.hexdigest("old")}.msg"), 1.hour.ago)
        store = LavinMQ::MQTT::RetainStore.new(dir, nil)

        topics = Array(String).new
        store.each("#", 60_i64) { |topic, _, _| topics << topic }
        topics.should eq ["new"]
        store.each("#") { |topic, _, _| topics << topic }
        topics.sort.should eq ["new", "new", "old"]

        store.delete_expired(7200_i64).should eq 0
        store.delete_expired(60_i64).should eq 1
        store.message_count.should eq 1
        store.bytesize.should eq 2
        File.exists?(File.join(dir, "#{Digest::MD5.hexdigest("old")}.msg")).should be_false
      ensure
        store.try &.close
      end

      it "removes more than one batch and compacts the index file" do
        dir = "tmp/retain_store"
        store = LavinMQ::MQTT::RetainStore.new(dir, nil)
        250.times { |i| store.retain(publish_packet(topic: "t/#{i}", payload: "x".to_slice, retain: true)) }
        # 0 seconds: every stored message is expired
        store.delete_expired(0_i64).should eq 250
        store.message_count.should eq 0
        Dir.glob(File.join(dir, "*.msg")).should be_empty
        File.read(File.join(dir, "index")).should be_empty
      ensure
        store.try &.close
      end

      it "doesn't rewrite the index file while most of its lines are live" do
        dir = "tmp/retain_store"
        store = LavinMQ::MQTT::RetainStore.new(dir, nil)
        10.times { |i| store.retain(publish_packet(topic: "t/#{i}", payload: "x".to_slice, retain: true)) }
        store.close
        File.touch(File.join(dir, "#{Digest::MD5.hexdigest("t/0")}.msg"), 1.hour.ago)
        store = LavinMQ::MQTT::RetainStore.new(dir, nil)
        store.delete_expired(60_i64).should eq 1
        File.read_lines(File.join(dir, "index")).size.should eq 10
        store.close
        File.read_lines(File.join(dir, "index")).size.should eq 9
      end

      it "removes nothing after the store is closed" do
        dir = "tmp/retain_store"
        store = LavinMQ::MQTT::RetainStore.new(dir, nil)
        store.retain(publish_packet(topic: "a", payload: "x".to_slice, retain: true))
        store.close
        store.delete_expired(0_i64).should eq 0
        Dir.glob(File.join(dir, "*.msg")).size.should eq 1
      end

      it "counts the age from the last publish to the topic" do
        dir = "tmp/retain_store"
        store = LavinMQ::MQTT::RetainStore.new(dir, nil)
        store.retain(publish_packet(topic: "a", payload: "1234".to_slice, retain: true))
        store.close
        File.touch(File.join(dir, "#{Digest::MD5.hexdigest("a")}.msg"), 1.hour.ago)
        store = LavinMQ::MQTT::RetainStore.new(dir, nil)
        store.retain(publish_packet(topic: "a", payload: "12".to_slice, retain: true))
        store.delete_expired(60_i64).should eq 0
        retained_body(store, "a").should eq "12"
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
