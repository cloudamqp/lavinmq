require "digest/crc32"
require "digest/io_digest"
require "./messages"
require "../../logger"

module LavinMQ::Clustering::Raft
  # Rewrite the compacted HardState atomically. Fsync the temporary file before
  # renaming it and the directory afterwards.
  class Storage
    Log = LavinMQ::Log.for "clustering.raft"

    MAGIC          = "LMQRAFT"
    VERSION        = 7u8
    Format         = IO::ByteFormat::LittleEndian
    MAX_STATE_SIZE = 1 << 22

    class CorruptError < Exception; end

    getter dir : String
    getter path : String

    def initialize(@dir : String)
      @path = File.join(dir, ".raft_state")
    end

    def load : HardState?
      File.open(@path) do |f|
        raise CorruptError.new("#{@path} is too large") if f.size > MAX_STATE_SIZE
        io = IO::Digest.new(f, Digest::CRC32.new)
        raise CorruptError.new("#{@path} has an invalid header") unless io.read_string(MAGIC.bytesize) == MAGIC
        version = io.read_byte
        raise CorruptError.new("#{@path} has unsupported version #{version}") unless version == VERSION
        len = io.read_bytes UInt32, Format
        raise CorruptError.new("#{@path} is too large") if len > MAX_STATE_SIZE
        state = HardState.from_json(io.read_string(len))
        crc = f.read_bytes(UInt32, Format)
        raise CorruptError.new("#{@path} checksum mismatch") unless crc == crc32(io)
        raise CorruptError.new("#{@path} has bytes after the state") if f.read_byte
        state
      end
    rescue File::NotFoundError
      nil
    rescue ex : IO::Error | JSON::ParseException
      raise CorruptError.new("#{@path} is corrupt: #{ex.message}")
    end

    # The saved state, or a new one with a new id, or *id* if given, saved
    # before anyone learns the id, so it's never another id after a restart
    def load_or_create(id : Int32? = nil) : HardState
      state = load || HardState.new(0, nil, Snapshot.new, Array(Entry).new, id || new_id)
      # A previous process may have failed to sync the rename. Establish a
      # durable directory entry before participating in elections.
      save(state)
      state
    end

    # Without a voting record, assign a new ID to prevent double voting.
    private def new_id : Int32
      id = rand(Int32::MAX)
      Log.info do
        "No raft state, starting as a new node with clustering id #{id.to_s(36)}. If this node was a member " \
        "before, remove its old id from the cluster and add it again, see docs/clustering.md"
      end
      id
    end

    def save(state : HardState) : Nil
      File.open(@dir) { |directory| save(state, directory) }
    end

    # The node's storage worker keeps the directory open across saves.
    def save(state : HardState, directory : File) : Nil
      tmp = "#{@path}.tmp"
      File.open(tmp, "w") do |f|
        io = IO::Digest.new(f, Digest::CRC32.new, IO::Digest::DigestMode::Write)
        io.write MAGIC.to_slice
        io.write_byte VERSION
        json = state.to_json
        io.write_bytes json.bytesize.to_u32, Format
        io.write json.to_slice
        f.write_bytes crc32(io), Format
        f.fsync(flush_metadata: false)
      end
      File.rename(tmp, @path)
      directory.fsync
    end

    # Digest#final is big endian
    private def crc32(io : IO::Digest) : UInt32
      IO::ByteFormat::BigEndian.decode(UInt32, io.final)
    end
  end
end
