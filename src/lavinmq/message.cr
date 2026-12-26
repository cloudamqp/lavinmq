require "amq-protocol"
require "./mfile"
require "./crc32c"

module LavinMQ
  # The CRC-32C that ends a message in a segment. It covers the whole message
  # before it, and is only verified when a segment is read through at load,
  # see MessageStore#produce_metadata.
  module MessageCRC
    BYTESIZE = sizeof(UInt32)

    # Appends the CRC of the message at *pos*, which ends the file, and then
    # writes its timestamp
    protected def finish_record(io : MFile, pos : Int64, timestamp : Int64, format) : Nil
      ts = uninitialized UInt8[8]
      format.encode(timestamp, ts.to_slice)
      after_timestamp = pos + sizeof(Int64)
      crc = CRC32C.update(ts.to_slice)
      crc = CRC32C.update(io.to_slice(after_timestamp, io.size - after_timestamp), crc)
      io.write_bytes crc, format
      io.write_at(pos, timestamp, format)
    end

    # Whether *record*, a whole message with its CRC, is as it was written
    def self.valid?(record : Bytes, format = IO::ByteFormat::SystemEndian) : Bool
      covered = record.size - BYTESIZE
      CRC32C.update(record[0, covered]) == format.decode(UInt32, record + covered)
    end
  end

  # Messages read from message store (mmap filed) and being delivered to consumers
  struct BytesMessage
    include MessageCRC
    getter timestamp, exchange_name, routing_key, properties, bodysize, body

    def needs_sync? : Bool
      false
    end

    def synced_by_commit? : Bool
      false
    end

    def moved? : Bool
      false
    end

    # Without a CRC, as in a v4 segment
    MIN_BYTESIZE = 8 + 1 + 1 + 2 + 8 + 1

    def initialize(@timestamp : Int64, @exchange_name : String,
                   @routing_key : String, @properties : AMQ::Protocol::Properties,
                   @bodysize : UInt64, @body : Bytes, @crc_bytesize : UInt8 = 0u8)
    end

    # As it's stored in a new segment, for a message that is read from a v4
    # segment and written again
    def with_crc : self
      BytesMessage.new(@timestamp, @exchange_name, @routing_key, @properties, @bodysize, @body,
        MessageCRC::BYTESIZE.to_u8)
    end

    def to_s(io : IO) : Nil
      io << "exchange=" << @exchange_name << " routing_key=" << @routing_key << " bodysize=" << @bodysize
    end

    # Leaves out the body
    def inspect(io : IO) : Nil
      io << self.class << "(@timestamp=" << @timestamp << ", @exchange_name="
      @exchange_name.inspect(io)
      io << ", @routing_key="
      @routing_key.inspect(io)
      io << ", @properties="
      @properties.inspect(io)
      io << ", @bodysize=" << @bodysize << ")"
    end

    def bytesize
      sizeof(Int64) + 1 + @exchange_name.bytesize + 1 + @routing_key.bytesize +
        @properties.bytesize + sizeof(UInt64) + @bodysize + @crc_bytesize
    end

    def ttl
      @properties.expiration.try(&.to_i64?)
    end

    def dlx : String?
      @properties.headers.try(&.fetch("x-dead-letter-exchange", nil).as?(String))
    end

    def dlrk : String?
      @properties.headers.try(&.fetch("x-dead-letter-routing-key", nil).as?(String))
    end

    def to_io(io : IO, format = IO::ByteFormat::SystemEndian)
      io.write_bytes @timestamp, format
      write_after_timestamp(io, format)
    end

    # To a segment the timestamp is written last, see Message#to_io
    def to_io(io : MFile, format = IO::ByteFormat::SystemEndian)
      pos = io.size
      io.write_bytes 0i64, format
      write_after_timestamp(io, format)
      finish_record(io, pos, @timestamp, format)
    end

    private def write_after_timestamp(io : IO, format) : Nil
      io.write_bytes AMQ::Protocol::ShortString.new(@exchange_name), format
      io.write_bytes AMQ::Protocol::ShortString.new(@routing_key), format
      io.write_bytes @properties, format
      io.write_bytes @bodysize, format
      io.write @body
    end

    # *crc* tells if the message is followed by its CRC, which it's not in a
    # v4 segment
    def self.skip(io, crc : Bool, format = IO::ByteFormat::SystemEndian) : UInt64
      skipped = 0_u64
      skipped += io.skip(sizeof(UInt64))                             # ts
      skipped += 1 + io.skip(io.read_byte || raise IO::EOFError.new) # ex
      skipped += 1 + io.skip(io.read_byte || raise IO::EOFError.new) # rk
      skipped += AMQ::Protocol::Properties.skip(io, format)
      skipped += io.skip(UInt64.from_io io, format) + sizeof(UInt64)
      skipped += io.skip(MessageCRC::BYTESIZE) if crc
      skipped
    end

    def self.from_bytes(bytes, crc : Bool, format = IO::ByteFormat::SystemEndian) : self
      ts = format.decode(Int64, bytes[0, 8]); pos = 8
      ex = AMQ::Protocol::ShortString.from_bytes(bytes + pos); pos += 1 + ex.bytesize
      rk = AMQ::Protocol::ShortString.from_bytes(bytes + pos); pos += 1 + rk.bytesize
      pr = AMQ::Protocol::Properties.from_bytes(bytes + pos, format); pos += pr.bytesize
      sz = format.decode(UInt64, bytes[pos, 8]); pos += 8
      body = bytes[pos, sz]
      return BytesMessage.new(ts, ex, rk, pr, sz, body) unless crc
      raise IndexError.new if bytes.size - pos - body.size < MessageCRC::BYTESIZE
      BytesMessage.new(ts, ex, rk, pr, sz, body, MessageCRC::BYTESIZE.to_u8)
    end
  end

  # Messages from publishers, read from socket and then written to mmap files
  struct Message
    include MessageCRC
    property timestamp
    getter exchange_name, routing_key, properties, bodysize, body_io
    # Set for publishes that are confirmed (AMQP confirm mode, MQTT QoS 1), so
    # the segments they're written to are synced before the confirm
    property? needs_sync = false
    # Set for transactional publishes, the commit syncs the data dir
    property? synced_by_commit = false
    # Set for the copies the broker makes of another queue's messages, see
    # .moved_copy, so the segments they're written to are synced before the
    # segment they were moved out of is unlinked, see
    # Persister#unlink_after_sync
    property? moved = false

    def initialize(@timestamp : Int64, @exchange_name : String,
                   @routing_key : String, @properties : AMQ::Protocol::Properties,
                   @bodysize : UInt64, @body_io : IO)
    end

    def initialize(@exchange_name : String, @routing_key : String,
                   body : String, @properties = AMQ::Protocol::Properties.new)
      @timestamp = RoughTime.unix_ms
      @bodysize = body.bytesize.to_u64
      @body_io = IO::Memory.new(body)
    end

    # A copy of a stored message that the broker moves to another queue
    # (dead-lettered, delayed, retried). Build every such copy with this, so
    # it's marked moved.
    def self.moved_copy(msg : BytesMessage, *, timestamp = msg.timestamp,
                        exchange_name = msg.exchange_name, routing_key = msg.routing_key,
                        properties = msg.properties) : self
      copy = new(timestamp, exchange_name, routing_key, properties, msg.bodysize, IO::Memory.new(msg.body))
      copy.moved = true
      copy
    end

    def to_s(io : IO) : Nil
      io << "exchange=" << @exchange_name << " routing_key=" << @routing_key << " bodysize=" << @bodysize
    end

    # Leaves out the body
    def inspect(io : IO) : Nil
      io << self.class << "(@timestamp=" << @timestamp << ", @exchange_name="
      @exchange_name.inspect(io)
      io << ", @routing_key="
      @routing_key.inspect(io)
      io << ", @properties="
      @properties.inspect(io)
      io << ", @bodysize=" << @bodysize << ")"
    end

    def bytesize
      sizeof(Int64) + 1 + @exchange_name.bytesize + 1 + @routing_key.bytesize +
        @properties.bytesize + sizeof(UInt64) + @bodysize + MessageCRC::BYTESIZE
    end

    def to_io(io : IO, format = IO::ByteFormat::SystemEndian)
      io.write_bytes @timestamp, format
      write_after_timestamp(io, format)
    end

    # To a segment the timestamp is written last, after the body and the CRC.
    # A zero timestamp ends a segment's messages at load (see
    # MessageStore#end_of_messages), so a message that a crash cut off isn't
    # loaded with part of its body missing.
    def to_io(io : MFile, format = IO::ByteFormat::SystemEndian)
      pos = io.size
      io.write_bytes 0i64, format
      write_after_timestamp(io, format)
      finish_record(io, pos, @timestamp, format)
    end

    private def write_after_timestamp(io : IO, format) : Nil
      io.write_bytes AMQ::Protocol::ShortString.new(@exchange_name), format
      io.write_bytes AMQ::Protocol::ShortString.new(@routing_key), format
      io.write_bytes @properties, format
      io.write_bytes @bodysize, format
      if io_mem = @body_io.as?(IO::Memory)
        slice = io_mem.to_slice
        raise IO::Error.new("Unexpected body size: #{slice.bytesize} != #{@bodysize}") if slice.bytesize != @bodysize
        io.write(slice)
        io_mem.pos = @bodysize # necessary for rewinding in Vhost#publish
      else
        copied = IO.copy(@body_io, io, @bodysize)
        if copied != @bodysize
          raise IO::Error.new("Could only write #{copied} of #{@bodysize} bytes to message store")
        end
      end
    end
  end

  struct Envelope
    getter segment_position, message, redelivered

    # `segment` is the segment the message, body and headers both, is read from
    def initialize(@segment_position : SegmentPosition, @message : BytesMessage, *,
                   @segment : MFile, @redelivered = false)
    end

    # Keeps the segment mapped until #release, even if it's deleted or its
    # store closed meanwhile. Prefer the stores' *_with_lease? helpers, which
    # release when their block returns.
    protected def lease : self
      @segment.lease
      self
    end

    protected def release : Nil
      @segment.release_lease
    end

    # The same message flagged as redelivered, for a message that left the
    # queue and came back through another store, like the retry queue
    def as_redelivered : self
      Envelope.new(@segment_position, @message, segment: @segment, redelivered: true)
    end
  end
end
