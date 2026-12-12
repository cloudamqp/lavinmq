require "digest/crc32"
require "digest/io_digest"
require "./core"
require "../../logger"

module LavinMQ::Clustering::Raft
  # Persists a HardState. The state is a handful of bytes (ISR entries are
  # compacted on commit), so every save rewrites the whole file: write a temp
  # file, fsync it, rename over the old one and fsync the directory.
  class Storage
    Log = LavinMQ::Log.for "clustering.raft"

    MAGIC   = "LMQRAFT"
    VERSION = 6u8
    Format  = IO::ByteFormat::LittleEndian
    # Uncommitted entries are few, this only guards against a corrupt count.
    MAX_ENTRIES = 1 << 20

    class CorruptError < Exception; end

    getter path : String

    def initialize(dir : String)
      @dir = dir
      @path = File.join(dir, ".raft_state")
    end

    # Decodes while it reads, so a corrupt file is read no further than the
    # limits of the format allow, then verifies the checksum
    def load : HardState?
      File.open(@path) do |f|
        io = IO::Digest.new(f, Digest::CRC32.new)
        state = decode(io)
        crc = f.read_bytes(UInt32, Format)
        raise CorruptError.new("#{@path} checksum mismatch") unless crc == crc32(io)
        raise CorruptError.new("#{@path} has bytes after the state") if f.read_byte
        state
      end
    rescue File::NotFoundError
      nil
    rescue ex : IO::Error
      raise CorruptError.new("#{@path} is corrupt: #{ex.message}")
    end

    # The saved state, or a new one with a new id, or *id* if given, saved
    # before anyone learns the id, so it's never another id after a restart
    def load_or_create(id : Int32? = nil) : HardState
      load || HardState.new(0, nil, 0, 0, nil, Array(Entry).new, nil, id || new_id).tap { |state| save(state) }
    end

    # The clustering id is kept in the state, see HardState. Without a state
    # the node is a new one, also when it was a member before: it can't tell
    # which terms it voted in, so it mustn't vote again with that id.
    private def new_id : Int32
      id = rand(Int32::MAX)
      Log.info do
        "No raft state, starting as a new node with clustering id #{id.to_s(36)}. If this node was a member " \
        "before, remove its old id from the cluster and add it again, see docs/clustering.md"
      end
      id
    end

    def save(state : HardState) : Nil
      tmp = "#{@path}.tmp"
      File.open(tmp, "w") do |f|
        io = IO::Digest.new(f, Digest::CRC32.new, IO::Digest::DigestMode::Write)
        encode(io, state)
        f.write_bytes crc32(io), Format
        f.fsync
      end
      File.rename(tmp, @path)
      File.open(@dir, &.fsync)
    end

    private def encode(io, state : HardState) : Nil
      io.write MAGIC.to_slice
      io.write_byte VERSION
      io.write_bytes state.term, Format
      write_id(io, state.voted_for)
      io.write_bytes state.node_id, Format
      io.write_bytes state.snapshot_index, Format
      io.write_bytes state.snapshot_term, Format
      Codec.write_isr(io, state.snapshot_isr)
      Codec.write_membership(io, state.snapshot_membership)
      Codec.write_entries(io, state.entries)
    end

    # Digest#final is big endian
    private def crc32(io : IO::Digest) : UInt32
      IO::ByteFormat::BigEndian.decode(UInt32, io.final)
    end

    private def decode(io : IO) : HardState
      raise CorruptError.new("#{@path} has an invalid header") unless io.read_string(MAGIC.bytesize) == MAGIC
      version = io.read_byte
      raise CorruptError.new("#{@path} has unsupported version #{version}") unless version == VERSION
      term = io.read_bytes Int64, Format
      voted_for = read_id(io)
      node_id = io.read_bytes Int32, Format
      snapshot_index = io.read_bytes Int64, Format
      snapshot_term = io.read_bytes Int64, Format
      snapshot_isr = Codec.read_isr(io)
      snapshot_membership = Codec.read_membership(io)
      entries = Codec.read_entries(io, MAX_ENTRIES)
      HardState.new(term, voted_for, snapshot_index, snapshot_term, snapshot_isr, entries, snapshot_membership,
        node_id)
    end

    private def write_id(io, id : Int32?) : Nil
      if id
        io.write_byte 1u8
        io.write_bytes id, Format
      else
        io.write_byte 0u8
      end
    end

    private def read_id(io) : Int32?
      io.read_bytes(Int32, Format) if Codec.read_bool(io)
    end
  end
end
