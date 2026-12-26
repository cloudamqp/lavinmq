require "./mfile"
require "./crc32c"

module LavinMQ
  # The metadata of a segment, as a record in the segment itself. Everything
  # before it is durable, so a segment that ends with one doesn't have to be
  # read at load. Written when a segment is finished and at a clean shutdown,
  # see MessageStore#append_checkpoint. More messages can follow it.
  struct SegmentCheckpoint
    # Where a message has its timestamp, which is never negative
    MARKER   = -0x4c4d515f434b5054_i64
    BYTESIZE =                      44

    # Messages before it, acked ones included, and the bytes of them
    getter count : UInt32
    getter msg_bytes : UInt32
    # Of the segment's messages, only set by streams
    getter first_offset : Int64
    getter first_ts : Int64
    getter last_ts : Int64

    def initialize(@count, @msg_bytes, @first_offset = 0i64, @first_ts = 0i64, @last_ts = 0i64)
    end

    def to_io(io : IO, format = IO::ByteFormat::SystemEndian) : Nil
      buf = encode(format)
      io.write buf.to_slice
    end

    # To a segment the marker is written last, like the timestamp of a message
    def to_io(io : MFile, format = IO::ByteFormat::SystemEndian) : Nil
      buf = encode(format)
      pos = io.size
      io.write_bytes 0i64, format
      io.write buf.to_slice[8..]
      io.write_at(pos, MARKER, format)
    end

    private def encode(format) : StaticArray(UInt8, BYTESIZE)
      buf = uninitialized UInt8[BYTESIZE]
      bytes = buf.to_slice
      format.encode(MARKER, bytes)
      format.encode(@count, bytes + 8)
      format.encode(@msg_bytes, bytes + 12)
      format.encode(@first_offset, bytes + 16)
      format.encode(@first_ts, bytes + 24)
      format.encode(@last_ts, bytes + 32)
      format.encode(CRC32C.update(bytes[0, 40]), bytes + 40)
      buf
    end

    # Nil unless *bytes* starts with a whole checkpoint
    def self.from_bytes?(bytes : Bytes, format = IO::ByteFormat::SystemEndian) : self?
      return if bytes.size < BYTESIZE
      return unless format.decode(Int64, bytes) == MARKER
      return unless format.decode(UInt32, bytes + 40) == CRC32C.update(bytes[0, 40])
      new(format.decode(UInt32, bytes + 8), format.decode(UInt32, bytes + 12),
        format.decode(Int64, bytes + 16), format.decode(Int64, bytes + 24), format.decode(Int64, bytes + 32))
    end

    # Whether the record at *pos* is a checkpoint and not a message
    def self.at?(mfile : MFile, pos : Int) : Bool
      pos + BYTESIZE <= mfile.size &&
        IO::ByteFormat::SystemEndian.decode(Int64, mfile.to_slice(pos, 8)) == MARKER
    end

    # The checkpoint that *mfile* ends with. Never searched for elsewhere, as
    # publishers decide what's in the message bodies.
    def self.last?(mfile : MFile) : self?
      pos = mfile.size - BYTESIZE
      return if pos < 4
      checkpoint = from_bytes?(mfile.to_slice(pos, BYTESIZE)) || return
      checkpoint if checkpoint.msg_bytes <= pos - 4
    end
  end
end
