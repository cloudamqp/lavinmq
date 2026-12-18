require "../filesystem"
require "./consts"
require "./topic_tree"
require "./protocol"
require "../persister"
require "digest/md5"
require "digest/sha256"

module LavinMQ
  module MQTT
    # The broker owns the lock so it can also serialize binding and replay.
    class RetainStore
      Log = LavinMQ::Log.for("retainstore")

      MESSAGE_FILE_SUFFIX = ".msg"
      INDEX_FILE_NAME     = "index"

      # Older brokers read the raw .msg directly. Bind the level to the
      # matching payload so a torn replacement cannot upgrade other bytes.
      # The .msg suffix lets an older broker discard unsupported records
      # as unindexed files. Otherwise it can replace identical payload bytes
      # at a different QoS and leave a valid but stale checksum behind.
      private QOS_SUFFIX      = ".qos.msg"
      private QOS_RECORD_SIZE = 1 + 32
      @checksum = Digest::SHA256.new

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
          case name
          when .ends_with?(".msg")
            files << name
          when .ends_with?(".msg.tmp")
            discard_staged(File.join(dir, name))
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
          msg_file_name = make_file_name(topic)
          unless files.delete(msg_file_name)
            Log.warn { "msg file for topic #{topic} missing, dropping from index" }
            next
          end
          @index.insert(topic, msg_file_name)
          @replicator.try &.register_file(File.join(dir, msg_file_name))
          meta = msg_file_name + QOS_SUFFIX
          @replicator.try &.register_file(File.join(dir, meta)) if files.delete(meta)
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
          name = previous || make_file_name(topic)
          replace(File.join(@dir, name), packet)
          unless previous
            add_to_index(topic, name)
            # A later QoS 1 or 2 replacement may rely on a QoS 0 addition.
            @persister.try &.mark_dirty(@index_file_name)
          end
        end
        @persister.try &.mark_dirty(@dir) if packet.qos > 0
      end

      private def replace(path : String, packet : Protocol::Publish) : Nil
        tmp = "#{path}.tmp"
        meta = path + QOS_SUFFIX
        File.open(tmp, "w") do |file|
          file.sync = true
          file.write(packet.payload)
          if packet.qos.zero?
            delete_metadata(meta)
            file.rename(path)
          else
            replace_with_qos(file, path, meta, packet)
          end
        end
        @replicator.try &.replace_file(path)
        return if packet.qos.zero?
        @replicator.try &.replace_file(meta)
        @persister.try &.mark_dirty(path)
        @persister.try &.mark_dirty(meta)
      rescue ex
        discard_staged(tmp)
        raise ex
      end

      # Reserve space for a new record before publishing the payload. On
      # overwrite, reuse the fixed-size file. A torn write fails the checksum.
      private def replace_with_qos(file, path, meta, packet) : Nil
        record = uninitialized UInt8[QOS_RECORD_SIZE]
        record[0] = packet.qos
        checksum(record.to_slice, packet.payload)
        if File.info?(meta, follow_symlinks: false).try(&.size) == record.size
          File.open(meta, "r+") do |qos|
            qos.sync = true
            file.rename(path)
            qos.write(record.to_slice)
          end
        else
          tmp = "#{meta}.tmp"
          File.write(tmp, record.to_slice)
          file.rename(path)
          File.rename(tmp, meta)
        end
      rescue ex
        discard_staged(tmp)
        raise ex
      end

      private def discard_staged(path : String?) : Nil
        File.delete?(path) if path && File.file?(path)
      end

      private def delete_metadata(path : String) : Nil
        @replicator.try &.delete_file(path) if File.delete?(path)
      end

      private def checksum(record : Bytes, payload) : Nil
        @checksum.update(record[0, 1]).update(payload).final(record[1..])
      ensure
        @checksum.reset
      end

      # Missing (including legacy), corrupt or stale metadata cannot
      # establish a nonzero QoS. Never infer one from the subscription.
      private def retained_qos(path : String, payload : File) : UInt8
        meta = path + QOS_SUFFIX
        return 0u8 unless File.file?(meta)
        record = uninitialized UInt8[QOS_RECORD_SIZE]
        File.open(meta) do |file|
          return 0u8 unless file.size == record.size
          file.read_buffering = false
          file.read_fully(record.to_slice)
        end
        qos = record[0]
        return 0u8 unless qos == 1 || qos == 2
        expected = uninitialized UInt8[QOS_RECORD_SIZE]
        expected[0] = qos
        checksum(expected.to_slice, payload)
        payload.rewind
        expected == record ? qos : 0u8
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
        line = "#{topic}\n".to_slice
        offset = @index_file.size.to_i64
        @index_file.write line
        @index_file.flush
        @index.insert topic, file_name
        @replicator.try &.append_bytes(@index_file_name, line, offset)
      end

      private def delete_from_index(topic : String) : Nil
        return unless file_name = @index[topic]?
        path = File.join(@dir, file_name)
        File.delete?(path)
        @index.delete(topic)
        @dirty = true
        @replicator.try &.delete_file(path)
        delete_metadata(path + QOS_SUFFIX)
      end

      def each(subscription : String, &block : String, ::IO, UInt64, UInt8 -> Nil) : Nil
        @index.each(subscription) do |topic, file_name|
          path = File.join(@dir, file_name)
          File.open(path) do |file|
            file.read_buffering = false
            block.call(topic, file, file.size.to_u64, retained_qos(path, file))
          end
        end
      end

      @hasher = Digest::MD5.new

      private def make_file_name(topic : String) : String
        @hasher.update topic.to_slice
        "#{@hasher.hexfinal}#{MESSAGE_FILE_SUFFIX}"
      ensure
        @hasher.reset
      end
    end
  end
end
