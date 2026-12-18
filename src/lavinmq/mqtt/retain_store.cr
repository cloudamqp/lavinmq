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

      private QOS_RECORD_SIZE = 1 + 16 # QoS byte followed by the payload's MD5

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
        unreferenced = Set(String).new
        Dir.each_child(dir) do |name|
          unreferenced << name if name.ends_with?(MESSAGE_FILE_SUFFIX) || name.ends_with?(".msg.qos")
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
          unless unreferenced.delete(msg_file_name)
            Log.warn { "msg file for topic #{topic} missing, dropping from index" }
            next
          end
          @index.insert(topic, msg_file_name)
          @replicator.try &.register_file(File.join(dir, msg_file_name))
          metadata = "#{msg_file_name}.qos"
          if unreferenced.delete(metadata)
            @replicator.try &.register_file(File.join(dir, metadata))
          end
          Log.debug { "restored #{topic}" }
          msg_count += 1
        end

        unless unreferenced.empty?
          Log.warn { "unreferenced retained files will be deleted: #{unreferenced.join(",")}" }
          unreferenced.each { |name| File.delete?(File.join(dir, name)) }
        end
        Log.debug { "restoring index done, msg_count = #{msg_count}" }
        @dirty = torn || lines != @index.size
      end

      def retain(packet : Protocol::Publish) : Nil
        retain(packet) { }
      end

      # Match and check before changing anything. A concurrent subscription
      # either binds before the match or replays the new value. Never hold
      # the retain lock across live delivery.
      def retain(packet : Protocol::Publish, &) : Nil
        @lock.synchronize do
          yield
          topic = packet.topic
          payload = packet.payload
          previous = @index[topic]?
          if payload.empty?
            if previous
              path = File.join(@dir, previous)
              File.delete?(path)
              @index.delete(topic)
              @dirty = true
              @replicator.try &.delete_file(path)
              delete_metadata("#{path}.qos")
            end
          else
            name = previous || make_file_name(topic)
            path = File.join(@dir, name)
            replace(path, payload, packet.qos)
            unless previous
              add_to_index(topic, name)
              # A later durable overwrite can depend on a QoS 0 addition.
              @persister.try &.mark_dirty(@index_file_name)
            end
          end
          @persister.try &.mark_dirty(@dir) if packet.qos > 0
        end
      end

      # Keep the original raw payload and topic index readable on downgrade.
      # QoS 1 is the legacy ceiling. Stage both files before replacing either.
      private def replace(path, payload, qos)
        metadata = "#{path}.qos"
        temp = "#{path}.tmp"
        File.open(temp, "w") do |file|
          file.sync = true
          file.write(payload)
          unless qos == 1
            record = uninitialized UInt8[QOS_RECORD_SIZE]
            record[0] = qos
            checksum(payload, record.to_slice[1..])
            File.write("#{metadata}.tmp", record.to_slice)
          end
          file.rename(path)
        rescue ex
          File.delete?(temp)
          raise ex
        end
        @replicator.try &.replace_file(path)
        if qos == 1
          delete_metadata(metadata)
        else
          File.rename("#{metadata}.tmp", metadata)
          @replicator.try &.replace_file(metadata)
          @persister.try &.mark_dirty(metadata) if qos > 0
        end
        @persister.try &.mark_dirty(path) if qos > 0
      end

      private def delete_metadata(path)
        @replicator.try &.delete_file(path) if File.delete?(path)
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

      def subscribe(session, tf, &block : String, ::IO, UInt64, UInt8 -> Nil) : Bool
        @lock.synchronize do
          return false unless session.subscribe(tf.topic, tf.qos)
          each_match(tf.topic, &block)
          true
        end
      end

      def each(subscription : String, &block : String, ::IO, UInt64, UInt8 -> Nil) : Nil
        @lock.synchronize { each_match(subscription, &block) }
      end

      private def each_match(subscription, &block : String, ::IO, UInt64, UInt8 -> Nil) : Nil
        @index.each(subscription) do |topic, file_name|
          path = File.join(@dir, file_name)
          File.open(path) do |file|
            file.read_buffering = false
            block.call(topic, file, file.size.to_u64, retained_qos(path, file))
          end
        end
      end

      # A crash, incomplete replica or older broker can leave metadata for
      # different bytes. Only trust it if it matches the current payload.
      private def retained_qos(path, payload) : UInt8
        metadata = "#{path}.qos"
        return 1u8 unless File.exists?(metadata)
        File.open(metadata) do |file|
          record = uninitialized UInt8[QOS_RECORD_SIZE]
          return 1u8 unless file.size == record.size
          file.read_buffering = false
          file.read_fully(record.to_slice)
          qos = record[0]
          return 1u8 unless qos == 0 || qos == 2
          digest = uninitialized UInt8[16]
          checksum(payload, digest.to_slice)
          payload.rewind
          digest.to_slice == record.to_slice[1..] ? qos : 1u8
        end
      end

      private def checksum(payload, buffer)
        @hasher.update(payload).final(buffer)
      ensure
        @hasher.reset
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
