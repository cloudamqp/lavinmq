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
        @index_file.sync = true
        @replicator.try &.register_file(@index_file)
        @lock = Mutex.new
        # Set when the index file has lines the index doesn't, by
        # #restore_index or a delete, so it is compacted (see #write_index)
        @dirty = false
        # Set when the index file's last line has no newline, see #restore_index
        @torn = false
        if @index.empty?
          restore_index
          compact_index if @dirty
        end
      end

      def close
        @lock.synchronize do
          compact_index if @dirty
          @index_file.close
        end
      end

      # The index works without being compacted, so a full disk mustn't keep the server from
      # starting or stopping
      private def compact_index
        write_index
      rescue ex : IO::Error
        Log.warn { "Could not compact the index, keeping it as it is: #{ex.message}" }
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
          @replicator.try &.register_file(File.join(dir, msg_file_name))
          Log.debug { "restored #{topic}" }
          msg_count += 1
        end

        unless msg_file_segments.empty?
          Log.warn { "unreferenced messages will be deleted: #{msg_file_segments.join(",")}" }
          msg_file_segments.each do |file_name|
            File.delete? File.join(dir, file_name)
          end
        end
        Log.debug { "restoring index done, msg_count = #{msg_count}" }
        @torn = torn
        @dirty = torn || lines != @index.size
      end

      def retain(packet : Protocol::Publish) : Nil
        @lock.synchronize do
          topic = packet.topic
          payload = packet.payload
          Log.debug { "retain topic=#{topic} body.bytesize=#{payload.bytesize}" }
          # An empty message with retain flag means clear the topic from retained messages
          # QoS 1 publishes are acked when durable, so like publish confirms
          # they sync what they changed before the persister acks them
          needs_sync = packet.qos > 0
          if payload.empty?
            delete_from_index(topic)
            @persister.try &.mark_dirty(@dir) if needs_sync
            return
          end

          unless msg_file_name = @index[topic]?
            msg_file_name = make_file_name(topic)
            add_to_index(topic, msg_file_name)
            @persister.try &.mark_dirty(@index_file_name) if needs_sync
          end

          file = File.new(File.join(@dir, "#{msg_file_name}.tmp"), "w+")
          file.sync = true
          file.read_buffering = false
          # sync = true, so this writes the payload straight to the fd, no
          # intermediate buffer and no copy
          file.write payload
          final_file_path = File.join(@dir, msg_file_name)
          file.rename(final_file_path)
          @replicator.try &.replace_file(final_file_path)
          # Synced by the persister before the PUBACK, not inline on the read
          # loop while holding @lock
          if needs_sync
            @persister.try &.mark_dirty(final_file_path)
            @persister.try &.mark_dirty(@dir)
          end
          file.close
        end
      end

      # Writes the in-memory index to a tmp file, renames it to the index file,
      # replaces it on followers and sets @index_file to it. The current index
      # file is only closed once the new one is in place, so a failure (e.g. a
      # full disk) leaves the store with the index it had.
      private def write_index
        tmp_file_name = "#{@index_file_name}.tmp"
        f = File.new(tmp_file_name, "w")
        begin
          @index.each do |topic|
            f.puts topic
          end
          FileSystem.durable_rename(f, @index_file_name)
        rescue ex
          # Once renamed the new file is the index, even if fsyncing the
          # directory failed: the old one is no longer in it
          unless f.path == @index_file_name
            # A failed flush is retried, and fails again, on close
            f.close rescue nil
            File.delete?(tmp_file_name) rescue nil
            raise ex
          end
          Log.warn { "Compacted the index, but could not sync its directory: #{ex.message}" }
        end
        f.sync = true
        old_index_file = @index_file
        @index_file = f
        @dirty = false
        @torn = false
        old_index_file.close rescue nil
        @replicator.try &.replace_file(@index_file_name)
      end

      private def add_to_index(topic : String, file_name : String) : Nil
        # A last line without its newline (from a crash when compaction also
        # failed) would be joined by the appended topic, so end it first
        line = (@torn ? "\n#{topic}\n" : "#{topic}\n").to_slice
        offset = @index_file.size.to_i64
        begin
          @index_file.write line
        rescue ex : IO::Error
          rollback_partial_write(offset)
          raise ex
        end
        @torn = false
        @index.insert topic, file_name
        @replicator.try &.append_bytes(@index_file_name, line, offset)
      end

      private def rollback_partial_write(offset : Int64) : Nil
        return unless @index_file.size > offset
        begin
          @index_file.truncate(offset)
          @index_file.seek(offset)
        rescue ex : IO::Error
          Log.warn { "Could not roll back partial index write: #{ex.message}" }
          @torn = true
          @dirty = true
        end
        @replicator.try &.replace_file(@index_file_name)
      end

      private def delete_from_index(topic : String) : Nil
        if file_name = @index.delete topic
          @dirty = true
          Log.trace { "deleted '#{topic}' from index, deleting file #{file_name}" }
          file_path = File.join(@dir, file_name)
          File.delete? file_path
          @replicator.try &.delete_file(file_path)
        end
      end

      def each(subscription : String, &block : String, ::IO, UInt64 -> Nil) : Nil
        @lock.synchronize do
          @index.each(subscription) do |topic, file_name|
            File.open(File.join(@dir, file_name)) do |f|
              f.read_buffering = false
              block.call(topic, f, f.size.to_u64)
            end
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
