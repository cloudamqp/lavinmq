require "digest/crc32"
require "../mfile"
require "../persister"
require "../filesystem"

module LavinMQ::MQTT
  # Only the owning session, under its message store lock, writes this file.
  # The payload and the decision between PUBLISH and PUBREL stay in the queue.
  class QoS2Journal
    enum Kind : UInt16
      Header         = 1
      Received
      Released
      Sent
      Complete
      DurableThrough
    end

    # Four native words, like the segment and ack files. A complete live set
    # fits in just over 2 MiB (65535 ids in each direction and two headers).
    VERSION  = 1u16
    WIDTH    =   16
    CAPACITY = 4 * 1024 * 1024
    BOOT     = begin
      id = File.read("/proc/sys/kernel/random/boot_id").strip
      IO::ByteFormat::LittleEndian.decode(UInt64, Digest::SHA1.digest(id))
    rescue File::Error
      0u64
    end

    @file : MFile
    @sequence = 0u64
    @through = 0u64
    @received = Hash(UInt16, UInt64).new
    getter? failed = false

    def initialize(@path : String, @persister : Persister, @replicator : Clustering::Replicator?)
      size = File.info?(@path).try(&.size) || 0
      raise IO::Error.new("Oversized MQTT journal") if size > CAPACITY
      # Check the schema before opening a writable mapping (which would
      # grow a small log even if the version was unknown).
      if size >= WIDTH
        File.open(@path) do |file|
          header = file.read_bytes(UInt32)
          unless header.zero? || header == ((Kind::Header.value.to_u32 << 16) | VERSION)
            raise IO::Error.new("Unsupported MQTT journal header")
          end
        end
      end
      @file = MFile.new(@path, CAPACITY)
      @file.advise(MFile::Advice::Random)
    end

    def open(& : UInt16, SegmentPosition ->) : Nil
      if @file.size.zero?
        @replicator.try &.register_file(@file)
        append(Kind::Header, VERSION, BOOT)
        return
      end
      received, sent, through, writer = replay
      # An ordered replication stream proves routing finished, even without
      # the subsequent prefix marker. Only trust it within this follower boot.
      trusted = !BOOT.zero? && (writer == BOOT || @persister.current_replica?)
      received.reject! { |_, seq| seq > through } unless trusted
      @received = received
      @through = through
      @sequence = Math.max(through, received.last_value? || 0u64)
      sent.each { |id, sp| yield id, sp }
      if @file.size.zero? || writer != BOOT || !trusted
        replace(received, sent, through)
      else
        @replicator.try &.register_file(@file)
      end
      # Previous-process writes are absent from this process's dirty list.
      @persister.sync_recovered
    rescue ex
      @failed = true
      @file.close(false)
      @replicator.try &.register_file(@path)
      raise ex
    end

    def close : Nil
      @file.close(!failed?)
    end

    def held?(id : UInt16) : Bool
      @received.has_key?(id)
    end

    def size
      @received.size
    end

    def receive(id : UInt16) : UInt64
      if seq = @received[id]?
        return seq
      end
      seq = @sequence += 1
      append(Kind::Received, id, seq)
      @received[id] = seq
    end

    def release(id : UInt16) : Nil
      return unless held?(id)
      append(Kind::Released, id)
      @received.delete(id)
    end

    def confirm(seq : UInt64) : Nil
      return if seq <= @through
      append(Kind::DurableThrough, 0u16, seq)
      @through = seq
    end

    def sent(id : UInt16, sp : SegmentPosition) : Nil
      append(Kind::Sent, id, (sp.segment.to_u64 << 32) | sp.position)
    end

    def complete(id : UInt16) : Nil
      append(Kind::Complete, id)
    end

    private def append(kind, id, value = 0u64) : Nil
      raise IO::Error.new("Failed MQTT journal") if failed?
      if @file.size + WIDTH > CAPACITY
        received, sent, through, _ = replay
        replace(received, sent, through)
      end
      pos = @file.size
      write(@file, kind, id, value)
      @replicator.try &.append(@path, pos, WIDTH)
      @persister.mark_dirty(@file)
    rescue ex
      # A local append can succeed before replication raises. Don't append a
      # second transition or authorize wire output from an ambiguous state.
      @failed = true
      raise ex
    end

    private def write(file, kind, id, value = 0u64)
      words = StaticArray[(kind.value.to_u32 << 16) | id, value.to_u32!, (value >> 32).to_u32, 0u32]
      bytes = words.to_slice.to_unsafe.as(UInt8*).to_slice(WIDTH)
      words[3] = Digest::CRC32.checksum(bytes[0, 12])
      file.write(bytes)
    end

    # Rebuild the live set only on open and compaction. Stop at sparse padding
    # or an incomplete final append. Never skip a hole in the middle.
    private def replay
      received = Hash(UInt16, UInt64).new
      sent = Hash(UInt16, SegmentPosition).new
      through = writer = 0u64
      bytes = @file.to_slice
      pos = 0
      while pos + WIDTH <= bytes.size
        words = (bytes.to_unsafe + pos).as(UInt32*)
        break if words[0].zero? || words[3] != Digest::CRC32.checksum(bytes[pos, 12])
        kind = Kind.from_value((words[0] >> 16).to_u16)
        id = words[0].to_u16!
        value = (words[2].to_u64 << 32) | words[1]
        raise IO::Error.new("Invalid MQTT journal header") unless pos.zero? == kind.header?
        raise IO::Error.new("Invalid MQTT packet id") unless id.zero? == kind.durable_through?
        case kind
        in .header?
          raise IO::Error.new("Unsupported MQTT journal version #{id}") unless id == VERSION
          writer = value
        in .received?        then received[id] = value
        in .released?        then received.delete(id)
        in .sent?            then sent[id] = SegmentPosition.new(words[2], words[1], 0u32)
        in .complete?        then sent.delete(id)
        in .durable_through? then through = value
        end
        pos += WIDTH
      end
      tail = bytes[pos..]
      if tail.size > WIDTH && tail[WIDTH..].any? { |b| !b.zero? }
        raise IO::Error.new("Corrupt MQTT journal at #{pos}")
      end
      if tail.empty? || tail[0, Math.min(WIDTH, tail.size)].all?(&.zero?)
        @file.resize(pos)
      else
        @file.erase(pos, Math.min(pos + WIDTH, bytes.size))
      end
      {received, sent, through, writer}
    end

    private def replace(received, sent, through)
      tmp = "#{@path}.tmp"
      File.delete?(tmp)
      replacement = MFile.new(tmp, CAPACITY)
      begin
        replacement.advise(MFile::Advice::Random)
        write(replacement, Kind::Header, VERSION, BOOT)
        received.each { |id, seq| write(replacement, Kind::Received, id, seq) }
        sent.each { |id, sp| write(replacement, Kind::Sent, id, (sp.segment.to_u64 << 32) | sp.position) }
        write(replacement, Kind::DurableThrough, 0u16, through) unless through.zero?
        FileSystem.durable_rename(replacement, @path)
        @replicator.try &.replace_file(replacement)
        @file.close(false)
        @file = replacement
        @persister.mark_dirty(replacement)
      rescue ex
        replacement.close(false)
        raise ex
      end
    end
  end
end
