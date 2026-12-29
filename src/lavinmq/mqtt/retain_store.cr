require "../filesystem"
require "./consts"
require "./topic_tree"
require "./protocol"
require "../persister"
require "../rough_time"
require "digest/md5"
require "digest/sha1"

module LavinMQ
  module MQTT
    class RetainStore
      Log = LavinMQ::Log.for("retainstore")

      # .msg2 files are named by the SHA1 of their topic, legacy .msg files,
      # which hold only the payload, by its MD5.
      LEGACY_FILE_SUFFIX  = ".msg"
      MESSAGE_FILE_SUFFIX = ".msg2"
      INDEX_FILE_NAME     = "index"

      # A .msg2 file is this header, little endian, and then the payload:
      #
      #   UInt8   format version
      #   UInt8   publish QoS
      #   Int64   publish time, unix ms
      #   UInt32  length of the properties
      #   Bytes   properties, reserved for MQTT 5, always empty in version 3
      #           files written so far. Readers skip what they don't know.
      #
      # .msg2 files from before this header, first in 2.13.0-beta.1, are the QoS
      # and the payload. Versions start at 3, as those files start with 0 to 2.
      FORMAT_VERSION    = 3u8
      FIXED_HEADER_SIZE =  14
      FORMAT            = ::IO::ByteFormat::LittleEndian

      alias IndexTree = TopicTree(String)

      def initialize(@dir : String, @replicator : Clustering::Replication::Replicator?, @index = IndexTree.new, @persister : Persister? = nil)
        FileSystem.mkdir_p @dir
        @index_file_name = File.join(@dir, INDEX_FILE_NAME)
        @index_file = File.new(@index_file_name, "a+")
        @replicator.try &.register_file(@index_file)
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

      # A missing newline would join the last topic to the next append.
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
          # Not chomp, which also removes a \r that belongs to the topic
          topic = line.rchop('\n').gsub('\0', '\n')
          if topic.bytesize > MAX_TOPIC_BYTESIZE
            Log.warn { "dropping retained message, topic is #{topic.bytesize} bytes, max #{MAX_TOPIC_BYTESIZE}" }
            next
          end
          next if @index[topic]?
          unless msg_file_name = take_msg_file(topic, files)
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
            write_header(file, packet.qos)
            file.write(packet.payload)
            file.rename(path)
          end
          @replicator.try &.replace_file(path)
          @persister.try &.mark_dirty(path) if packet.qos > 0
          if previous.nil?
            add_to_index(topic, name)
            # A QoS 2 update can replace a new QoS 0 entry before the next drain.
            @persister.try &.mark_dirty(@index_file_name)
          elsif previous != name
            @index.insert(topic, name)
            remove_file(previous)
          end
        end
        @persister.try &.mark_dirty(@dir) if packet.qos > 0
      end

      private def write_index
        @index_file.close
        f = File.new("#{@index_file_name}.tmp", "w")
        @index.each do |topic|
          f << index_line(topic)
        end
        FileSystem.durable_rename(f, @index_file_name)
        @replicator.try &.replace_file(@index_file_name)
        @index_file = f
        @dirty = false
      end

      private def add_to_index(topic : String, file_name : String) : Nil
        # A failed append must leave the topic new for a retry.
        line = index_line(topic).to_slice
        offset = @index_file.size.to_i64
        @index_file.write line
        @index_file.flush
        @replicator.try &.append_bytes(@index_file_name, line, offset)
        @index.insert topic, file_name
      end

      # One topic per line, with \0 for \n as MQTT doesn't allow \0 in a topic
      private def index_line(topic : String) : String
        "#{topic.gsub('\n', '\0')}\n"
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
            qos = name.ends_with?(LEGACY_FILE_SUFFIX) ? 0u8 : read_header(file)
            if qos
              block.call(topic, file, (file.size - file.pos).to_u64, qos)
            else
              Log.warn { "Skipping invalid retained message for #{topic}" }
            end
          end
        end
      end

      private def write_header(file : File, qos : UInt8) : Nil
        header = uninitialized UInt8[FIXED_HEADER_SIZE]
        bytes = header.to_slice
        bytes[0] = FORMAT_VERSION
        bytes[1] = qos
        FORMAT.encode(RoughTime.unix_ms, bytes[2, 8])
        FORMAT.encode(0u32, bytes[10, 4])
        file.write(bytes)
      end

      # Returns the publish QoS and leaves the file at its payload, or returns
      # nil if the file can't be read. Skipping it, rather than raising, keeps
      # one bad file from disconnecting every client that subscribes to it.
      private def read_header(file : File) : UInt8?
        first = file.read_byte || return
        if first <= 2 # from before the header
          qos = first
        else
          return unless first == FORMAT_VERSION
          header = uninitialized UInt8[FIXED_HEADER_SIZE]
          bytes = header.to_slice
          file.read_fully(bytes[1..])
          qos = bytes[1]
          return if qos > 2
          file.pos += FORMAT.decode(UInt32, bytes[10, 4])
        end
        qos if file.pos < file.size # an empty payload is never retained
      rescue ::IO::EOFError
        nil
      end

      # Not MD5, which OpenSSL doesn't offer in FIPS mode
      @hasher = Digest::SHA1.new

      private def make_file_name(topic : String) : String
        @hasher.update topic.to_slice
        "#{@hasher.hexfinal}#{MESSAGE_FILE_SUFFIX}"
      ensure
        @hasher.reset
      end

      # Removes the topic's msg file from files and returns its name. A crash
      # during the first replacement can leave both versions, so .msg2 wins.
      # MD5 is only needed for a legacy file, so a node with OpenSSL in FIPS
      # mode starts, but drops retained messages it can't find without MD5.
      private def take_msg_file(topic : String, files : Set(String)) : String?
        name = make_file_name(topic)
        return name if files.delete(name)
        legacy_name = "#{Digest::MD5.hexdigest(topic)}#{LEGACY_FILE_SUFFIX}"
        legacy_name if files.delete(legacy_name)
      rescue OpenSSL::Digest::Error
        nil
      end
    end
  end
end
