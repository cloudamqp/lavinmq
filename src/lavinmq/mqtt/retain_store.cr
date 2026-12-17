require "../filesystem"
require "./consts"
require "./topic_tree"
require "./protocol"
require "../persister"
require "digest/md5"

module LavinMQ
  module MQTT
    class RetainStore
      Log = LavinMQ::Log.for("retainstore")

      MESSAGE_FILE_SUFFIX = ".msg"
      INDEX_FILE_NAME     = "index"

      alias IndexTree = TopicTree(String)

      def initialize(@dir : String, @replicator : Clustering::Replicator?, @index = IndexTree.new, @persister : Persister? = nil)
        FileSystem.mkdir_p @dir
        @index_file_name = File.join(@dir, INDEX_FILE_NAME)
        @index_file = File.new(@index_file_name, "a+")
        @replicator.try &.register_file(@index_file)
        @lock = Mutex.new
        # Set when the index file has lines the index doesn't, by
        # #restore_index or a delete, so it is compacted (see #write_index)
        @dirty = false
        if @index.empty?
          restore_index
          write_index if @dirty
        end
      end

      def close
        @lock.synchronize do
          write_index if @dirty
          @index_file.close
        end
      end

      # Marks the index file dirty when it needs compacting: lines it has that
      # weren't restored (dropped topics, repeated topics), or a last line a
      # crash left without its newline, which the next append would join
      private def restore_index : Nil
        Log.debug { "restoring index" }
        dir = @dir
        msg_count = 0u64
        lines = 0
        msg_file_segments = Set(String).new(
          Dir[Path[dir, "*#{MESSAGE_FILE_SUFFIX}"]].compact_map do |fname|
            File.basename(fname)
          end
        )

        torn = false
        while line = @index_file.gets(chomp: false)
          lines += 1
          torn = !line.ends_with?('\n')
          topic = line.chomp
          if topic.bytesize > MAX_TOPIC_BYTESIZE
            Log.warn { "dropping retained message, topic is #{topic.bytesize} bytes, max #{MAX_TOPIC_BYTESIZE}" }
            next
          end
          msg_file_name = make_file_name(topic)
          unless msg_file_segments.delete(msg_file_name)
            Log.warn { "msg file for topic #{topic} missing, dropping from index" }
            next
          end
          @index.insert(topic, msg_file_name)
          path = File.join(dir, msg_file_name)
          @replicator.try do |r|
            r.register_file(path)
            r.register_file("#{path}.qos") if File.exists?("#{path}.qos")
          end
          Log.debug { "restored #{topic}" }
          msg_count += 1
        end

        unless msg_file_segments.empty?
          Log.warn { "unreferenced messages will be deleted: #{msg_file_segments.join(",")}" }
          msg_file_segments.each do |file_name|
            path = File.join(dir, file_name)
            File.delete? path
            File.delete? "#{path}.qos"
          end
        end
        Log.debug { "restoring index done, msg_count = #{msg_count}" }
        @dirty = torn || lines != @index.size
      end

      def retain(packet : Protocol::Publish) : Nil
        @lock.synchronize do
          topic = packet.topic
          payload = packet.payload
          Log.debug { "retain topic=#{topic} body.bytesize=#{payload.bytesize}" }
          # An empty message with retain flag means clear the topic from retained messages
          # QoS 1 and 2 publishes are acked when durable, so like publish confirms
          # they sync what they changed before the persister acks them
          needs_sync = packet.qos > 0
          if payload.empty?
            delete_from_index(topic)
            @persister.try &.mark_dirty(@dir) if needs_sync
            return
          end

          previous = @index[topic]?
          msg_file_name = previous || make_file_name(topic)
          final_file_path = File.join(@dir, msg_file_name)
          # Keep the payload byte-for-byte readable by older brokers. They
          # recorded no QoS, so a missing companion retains the old ceiling.
          replace(final_file_path, &.write(payload))
          metadata = "#{final_file_path}.qos"
          if packet.qos == 1
            delete_file(metadata)
          else
            replace(metadata) do |file|
              file.write_byte(packet.qos)
              file.write(checksum(payload))
            end
            @persister.try &.mark_dirty(metadata) if needs_sync
          end
          if previous.nil?
            add_to_index(topic, msg_file_name)
            @persister.try &.mark_dirty(@index_file_name) if needs_sync
          end
          if needs_sync
            @persister.try &.mark_dirty(final_file_path)
            @persister.try &.mark_dirty(@dir)
          end
        end
      end

      private def replace(path : String, & : File ->) : Nil
        File.open("#{path}.tmp", "w") do |file|
          file.sync = true
          yield file
          file.rename(path)
        end
        @replicator.try &.replace_file(path)
      end

      # Closes current index file, writes the inmemory index to a tmp file
      # renames the file back to the correct name and replaces it on followers,
      # sets @index_file to the new compacted index file
      private def write_index
        @index_file.close
        f = File.new("#{@index_file_name}.tmp", "w")
        @index.each do |topic|
          f.puts topic
        end
        FileSystem.durable_rename(f, @index_file_name)
        @replicator.try &.replace_file(@index_file_name)
        @index_file = f
        @dirty = false
      end

      private def add_to_index(topic : String, file_name : String) : Nil
        @index.insert topic, file_name
        line = "#{topic}\n".to_slice
        offset = @index_file.size.to_i64
        @index_file.write line
        @index_file.flush
        @replicator.try &.append_bytes(@index_file_name, line, offset)
      end

      private def delete_from_index(topic : String) : Nil
        if file_name = @index.delete topic
          @dirty = true
          Log.trace { "deleted '#{topic}' from index, deleting file #{file_name}" }
          path = File.join(@dir, file_name)
          delete_file(path)
          delete_file("#{path}.qos")
        end
      end

      private def delete_file(file_path : String) : Nil
        return unless File.delete?(file_path)
        @replicator.try &.delete_file(file_path)
      end

      def each(subscription : String, &block : String, ::IO, UInt64, UInt8 -> Nil) : Nil
        @lock.synchronize do
          @index.each(subscription) do |topic, file_name|
            path = File.join(@dir, file_name)
            metadata = "#{path}.qos"
            File.open(path) do |f|
              f.read_buffering = false
              block.call(topic, f, f.size.to_u64, retained_qos(metadata, f))
            end
          end
        end
      end

      # The payload and its QoS are separate for downgrade compatibility.
      # An older broker can replace just the payload. Apply the metadata
      # only to the bytes it was written for.
      private def retained_qos(metadata : String, payload : File) : UInt8
        return 1u8 unless File.exists?(metadata)
        File.open(metadata) do |file|
          return 1u8 unless file.size == 1 + @hasher.digest_size
          qos = file.read_bytes(UInt8)
          return 1u8 unless qos == 0 || qos == 2
          expected = uninitialized UInt8[16]
          file.read_fully(expected.to_slice)
          matches = checksum(payload) == expected.to_slice
          payload.rewind
          matches ? qos : 1u8
        end
      end

      @hasher = Digest::MD5.new
      @checksum = Bytes.new(16)

      # Shared only under the retain store lock.
      private def checksum(payload : Bytes | File) : Bytes
        @hasher.update(payload).final(@checksum)
      ensure
        @hasher.reset
      end

      private def make_file_name(topic : String) : String
        @hasher.update topic.to_slice
        "#{@hasher.hexfinal}#{MESSAGE_FILE_SUFFIX}"
      ensure
        @hasher.reset
      end
    end
  end
end
