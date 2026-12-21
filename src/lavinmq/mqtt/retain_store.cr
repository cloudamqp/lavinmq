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

      # Released brokers kept only the payload. New files prefix it with one
      # QoS byte so a single rename replaces both, even for identical bodies.
      LEGACY_FILE_SUFFIX  = ".msg"
      MESSAGE_FILE_SUFFIX = ".msg2"
      INDEX_FILE_NAME     = "index"

      alias IndexTree = TopicTree(String)

      def initialize(@dir : String, @replicator : Clustering::Replicator?, @index = IndexTree.new, @persister : Persister? = nil)
        FileSystem.mkdir_p @dir
        @index_file_name = File.join(@dir, INDEX_FILE_NAME)
        @index_file = File.new(@index_file_name, "a+")
        @replicator.try &.register_file(@index_file)
        # Set when the index file has lines the index doesn't, by
        # #restore_index or a delete, so it is compacted (see #write_index)
        @dirty = false
        if @index.empty?
          restore_index
          write_index if @dirty
        end
      end

      def close
        write_index if @dirty
        @index_file.close
      end

      # Marks the index file dirty when it needs compacting: lines it has that
      # weren't restored (dropped topics, repeated topics), or a last line a
      # crash left without its newline, which the next append would join
      private def restore_index : Nil
        Log.debug { "restoring index" }
        dir = @dir
        msg_count = 0u64
        lines = 0
        files = Set(String).new
        Dir.each_child(dir) do |name|
          if name.ends_with?(MESSAGE_FILE_SUFFIX) || name.ends_with?(LEGACY_FILE_SUFFIX)
            files << name
          elsif name.ends_with?("#{MESSAGE_FILE_SUFFIX}.tmp")
            File.delete? File.join(dir, name)
          end
        end

        torn = false
        while line = @index_file.gets(chomp: false)
          lines += 1
          torn = !line.ends_with?('\n')
          topic = line.chomp
          if topic.bytesize > MAX_TOPIC_BYTESIZE
            Log.warn { "dropping retained message, topic is #{topic.bytesize} bytes, max #{MAX_TOPIC_BYTESIZE}" }
            next
          end
          next if @index[topic]?
          msg_file_name = make_file_name(topic)
          # A crash during the first replacement can leave both versions.
          msg_file_name = make_file_name(topic, LEGACY_FILE_SUFFIX) unless files.includes?(msg_file_name)
          unless files.delete(msg_file_name)
            Log.warn { "msg file for topic #{topic} missing, dropping from index" }
            next
          end
          @index.insert(topic, msg_file_name)
          @replicator.try &.register_file(File.join(dir, msg_file_name))
          Log.debug { "restored #{topic}" }
          msg_count += 1
        end

        unless files.empty?
          Log.warn { "unreferenced messages will be deleted: #{files.join(",")}" }
          files.each do |file_name|
            File.delete? File.join(dir, file_name)
          end
        end
        Log.debug { "restoring index done, msg_count = #{msg_count}" }
        @dirty = torn || lines != @index.size
      end

      def retain(packet : Protocol::Publish) : Nil
        topic = packet.topic
        if packet.payload.empty?
          delete_from_index(topic)
        else
          previous = @index[topic]?
          name = previous && previous.ends_with?(MESSAGE_FILE_SUFFIX) ? previous : make_file_name(topic)
          path = File.join(@dir, name)
          File.open("#{path}.tmp", "w") do |file|
            file.sync = true
            file.write_byte(packet.qos)
            file.write(packet.payload)
            file.rename(path)
          end
          @replicator.try &.replace_file(path)
          @persister.try &.mark_dirty(path) if packet.qos > 0
          if previous.nil?
            add_to_index(topic, name)
            # Even a QoS 0 addition can be replaced at QoS 2 before a drain.
            @persister.try &.mark_dirty(@index_file_name)
          elsif previous != name
            @index.insert(topic, name)
            remove_file(previous)
          end
        end
        @persister.try &.mark_dirty(@dir) if packet.qos > 0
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
        # A failed append must leave the topic new for a publisher retry.
        line = "#{topic}\n".to_slice
        offset = @index_file.size.to_i64
        @index_file.write line
        @index_file.flush
        @replicator.try &.append_bytes(@index_file_name, line, offset)
        @index.insert topic, file_name
      end

      private def delete_from_index(topic : String) : Nil
        if file_name = @index[topic]?
          remove_file(file_name)
          @index.delete(topic)
          @dirty = true
        end
      end

      private def remove_file(name : String) : Nil
        path = File.join(@dir, name)
        File.delete? path
        @replicator.try &.delete_file(path)
      end

      def each(subscription : String, &block : String, ::IO, UInt64, UInt8 -> Nil) : Nil
        @index.each(subscription) do |topic, name|
          File.open(File.join(@dir, name)) do |file|
            file.read_buffering = false
            size = file.size
            if name.ends_with?(LEGACY_FILE_SUFFIX)
              block.call(topic, file, size.to_u64, 0u8)
            elsif (qos = file.read_byte) && qos <= 2 && size > 1
              block.call(topic, file, (size - 1).to_u64, qos)
            else
              Log.warn { "Skipping invalid retained message for #{topic}" }
            end
          end
        end
      end

      @hasher = Digest::MD5.new

      private def make_file_name(topic : String, suffix = MESSAGE_FILE_SUFFIX) : String
        @hasher.update topic.to_slice
        "#{@hasher.hexfinal}#{suffix}"
      ensure
        @hasher.reset
      end
    end
  end
end
