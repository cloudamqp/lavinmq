require "digest/crc32"
require "../persister"
require "../filesystem"

module LavinMQ::MQTT
  # Only the owning session, under its message store lock, writes this file.
  # The payload and the decision between PUBLISH and PUBREL stay in the queue.
  class QoS2Journal
    enum Kind : UInt16
      Header   = 1
      Received
      Released
      Sent
      Complete
      Outbound # retains segment retirement ordering over compaction
    end

    # Four native words, like the segment and ack files. A complete live set
    # fits in just over 2 MiB (65535 ids in each direction and two headers).
    VERSION    = 2u16
    WIDTH      =   16
    BATCH_SIZE =  256
    CAPACITY   = 4 * 1024 * 1024
    @file : File?
    @length = 0i64
    @dirty_batch = 0u64
    @received = Set(UInt16).new
    getter? outbound = false
    @failed = Atomic(Bool).new(false)

    def failed? : Bool
      @failed.get
    end

    def initialize(@path : String, @persister : Persister, @replicator : Clustering::Replicator?)
      @writer = @persister.mqtt_writer
    end

    def open(& : UInt16, SegmentPosition ->) : Nil
      unless File.exists?(@path)
        prepare
        @replicator.try &.register_file(@path)
        append(Kind::Header, VERSION, @writer)
        @persister.mark_dirty(File.dirname(@path))
        return
      end
      received, sent, writer = replay
      # Only a local process restart or a complete, ordered replica in
      # this boot proves the routing writes survived alongside the receipt.
      trusted = !@writer.zero? && (writer == @writer || @persister.current_replica?)
      received.clear unless trusted
      @received = received
      sent.each { |id, sp| yield id, sp }
      # Cover previous-process writes before persisting trusted receipts
      # under a new writer. An untrusted replacement holds no receipts.
      @persister.sync_recovered if trusted
      if @length.zero? || writer != @writer || !trusted
        replace(received, sent)
      else
        @replicator.try &.register_file(@path)
      end
      @persister.sync_recovered unless trusted
    rescue ex
      @failed.set(true)
      close
      @replicator.try &.register_file(@path) if File.file?(@path)
      raise ex
    end

    def close : Nil
      file = @file
      @file = nil
      file.try &.close
    end

    # Check that we can append before routing a new inbound message.
    # Crystal's sync disables userspace buffering. The persister still
    # batches the actual disk flushes, by path, even after disconnect.
    def prepare : Nil
      writer
    end

    private def writer : File
      @file ||= begin
        file = File.open(@path, @length.zero? ? "a" : "r+")
        file.sync = true
        if file.size != @length
          @failed.set(true)
          raise IO::Error.new("MQTT journal length changed")
        end
        file.seek(@length)
        file
      rescue ex
        file.try &.close
        raise ex
      end
    end

    def held?(id : UInt16) : Bool
      @received.includes?(id)
    end

    def size
      @received.size
    end

    def receive(id : UInt16) : Nil
      return if held?(id)
      append(Kind::Received, id)
      @received.add(id)
    end

    def release(id : UInt16) : Nil
      release(StaticArray[id].to_slice)
    end

    def release(ids : Slice(UInt16)) : Nil
      append_batch(ids) { |id| words(Kind::Released, id, 0u64) if held?(id) }
      ids.each { |id| @received.delete(id) }
    end

    private def encode(sp : SegmentPosition)
      (sp.segment.to_u64 << 32) | sp.position
    end

    private def decode(value : UInt64)
      SegmentPosition.new((value >> 32).to_u32, value.to_u32!, 0u32)
    end

    def sent(id : UInt16, sp : SegmentPosition) : Nil
      append(Kind::Sent, id, encode(sp))
      @outbound = true
    end

    # No record lives in a userspace buffer across a yield to another
    # session operation. Only new bookings in this one drain need a Sent.
    def sent(deliveries) : Nil
      wrote = append_batch(deliveries) do |item|
        next unless item.new_qos2?
        id = item.id || raise "Missing QoS 2 delivery id"
        words(Kind::Sent, id, encode(item.position))
      end
      @outbound = true if wrote
    end

    def complete(id : UInt16) : Nil
      append(Kind::Complete, id)
    end

    def complete(ids : Slice(UInt16), & : UInt16 -> Bool) : Bool
      append_batch(ids) { |id| words(Kind::Complete, id, 0u64) if yield id }
    end

    private def append_batch(items, &) : Bool
      records = uninitialized StaticArray(UInt32, 4)[BATCH_SIZE]
      count = 0
      items.each do |item|
        record = yield item
        next unless record
        records[count] = record
        count += 1
      end
      return false if count.zero?
      append(records.to_unsafe.as(UInt8*).to_slice(count * WIDTH))
      true
    end

    private def append(kind, id, value = 0u64) : Nil
      record = words(kind, id, value)
      append(record.to_unsafe.as(UInt8*).to_slice(WIDTH))
    end

    private def append(bytes : Bytes) : Nil
      raise IO::Error.new("Failed MQTT journal") if failed?
      file = writer # A failed open can be retried before any changes.
      begin
        if @length + bytes.size > CAPACITY
          received, sent, _ = replay
          # Compaction fsyncs the replacement. Cover earlier routing
          # writes first, including any from a still-open reply batch.
          @persister.sync unless received.empty?
          replace(received, sent)
          file = writer
        end
        file.write(bytes)
        @replicator.try &.append_bytes(@path, bytes, @length)
        @length += bytes.size
        @dirty_batch = @persister.mark_dirty(file, @dirty_batch)
      rescue ex
        # A local append can succeed before replication raises. Don't append a
        # second transition or authorize wire output from an ambiguous state.
        @failed.set(true)
        raise ex
      end
    end

    private def words(kind, id, value)
      words = StaticArray[(kind.value.to_u32 << 16) | id, value.to_u32!, (value >> 32).to_u32, 0u32]
      bytes = words.to_slice.to_unsafe.as(UInt8*).to_slice(WIDTH)
      words[3] = Digest::CRC32.checksum(bytes[0, 12])
      words
    end

    private def write(file, kind, id, value)
      record = words(kind, id, value)
      file.write(record.to_unsafe.as(UInt8*).to_slice(WIDTH))
      @length += WIDTH
    end

    # A short last write cannot be a committed record. A full record
    # with a bad checksum is ambiguous even at EOF. Leave it intact.
    private def replay
      File.open(@path, "r+") do |file|
        size = file.size
        raise IO::Error.new("Oversized MQTT journal") if size > CAPACITY
        result = read_records(file, size)
        file.truncate(@length) if @length < size
        result
      end
    end

    private def read_records(file, size)
      received = Set(UInt16).new
      sent = Hash(UInt16, SegmentPosition).new
      writer = 0u64
      records = uninitialized StaticArray(UInt32, 4)[512]
      bytes = records.to_unsafe.as(UInt8*).to_slice(records.size * WIDTH)
      pos = 0i64
      while pos + WIDTH <= size
        count = Math.min(records.size, (size - pos) // WIDTH).to_i
        file.read_fully(bytes[0, count * WIDTH])
        count.times do |i|
          words = records[i]
          unless words[3] == Digest::CRC32.checksum(bytes[i * WIDTH, 12])
            raise IO::Error.new("Corrupt MQTT journal at #{pos}")
          end
          kind = Kind.from_value((words[0] >> 16).to_u16)
          id = words[0].to_u16!
          value = (words[2].to_u64 << 32) | words[1]
          raise IO::Error.new("Invalid MQTT journal header") unless pos.zero? == kind.header?
          raise IO::Error.new("Invalid MQTT packet id") unless id.zero? == kind.outbound?
          case kind
          in .header?
            raise IO::Error.new("Unsupported MQTT journal version #{id}") unless id == VERSION
            writer = value
          in .received? then received.add(id)
          in .released? then received.delete(id)
          in .sent?
            @outbound = true
            sent[id] = decode(value)
          in .complete? then sent.delete(id)
          in .outbound? then @outbound = true
          end
          pos += WIDTH
        end
      end
      @length = pos
      {received, sent, writer}
    end

    private def replace(received, sent)
      close
      @length = 0i64
      FileSystem.replace(@path) do |file|
        write(file, Kind::Header, VERSION, @writer)
        received.each { |id| write(file, Kind::Received, id, 0u64) }
        sent.each { |id, sp| write(file, Kind::Sent, id, encode(sp)) }
        # A later QoS 1 ack can still retire a previously settled segment.
        write(file, Kind::Outbound, 0u16, 0u64) if @outbound && sent.empty?
      end
      @replicator.try &.replace_file(@path)
      @persister.mark_dirty(@path)
      @persister.mark_dirty(File.dirname(@path))
    end
  end
end
