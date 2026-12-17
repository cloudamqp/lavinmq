require "json"

module LavinMQ::Clustering::Raft
  # IDs survive restarts. Only voters count toward quorum. Any member not in
  # `voters` is a non-voting learner.
  record Membership, voters : Set(Int32), addresses : Hash(Int32, String) do
    include JSON::Serializable

    def members : Set(Int32)
      addresses.keys.to_set
    end

    def learners : Set(Int32)
      addresses.keys.reject { |id| voters.includes?(id) }.to_set
    end

    def includes?(id : Int32) : Bool
      addresses.has_key?(id)
    end

    def voter?(id : Int32) : Bool
      voters.includes?(id)
    end

    def learner?(id : Int32) : Bool
      addresses.has_key?(id) && !voters.includes?(id)
    end
  end

  # Each non-nil field replaces the entire ISR or membership. A no-op changes
  # neither, so compaction only needs the latest value of each.
  record Entry, term : Int64, isr : Set(Int32)?, membership : Membership? = nil do
    include JSON::Serializable
  end

  # Committed ISR and membership through `index`.
  record Snapshot, index : Int64 = 0_i64, term : Int64 = 0_i64,
    isr : Set(Int32)? = nil, membership : Membership? = nil do
    include JSON::Serializable
  end

  # Persist before sending messages. Keeping the node ID with its vote
  # prevents a node that lost its vote from voting twice in one term.
  record HardState, term : Int64, voted_for : Int32?,
    snapshot : Snapshot, entries : Array(Entry), node_id : Int32 do
    include JSON::Serializable
  end

  # `from` is the sender's clustering id. Messages are one-way: replies are
  # sent back as their own message over the sender's outbound connection.
  record RequestVote, from : Int32, term : Int64,
    last_log_index : Int64, last_log_term : Int64, pre_vote : Bool, transfer : Bool do
    include JSON::Serializable
  end

  record VoteResponse, from : Int32, term : Int64, granted : Bool, pre_vote : Bool do
    include JSON::Serializable
  end

  record AppendEntries, from : Int32, term : Int64, leader_uri : String,
    prev_index : Int64, prev_term : Int64, entries : Array(Entry), commit : Int64 do
    include JSON::Serializable
  end

  # On failure match_index is a hint of the follower's last index.
  record AppendResponse, from : Int32, term : Int64, success : Bool, match_index : Int64 do
    include JSON::Serializable
  end

  record InstallSnapshot, from : Int32, term : Int64, leader_uri : String, snapshot : Snapshot do
    include JSON::Serializable
  end

  # Sent by a leader shutting down gracefully, so an up-to-date follower
  # campaigns at once instead of waiting out its election timeout.
  record TimeoutNow, from : Int32, term : Int64 do
    include JSON::Serializable
  end

  # A voter's whole log, sent to an in-ISR candidate whose log is older, see
  # Core#handle_catch_up.
  record CatchUp, from : Int32, term : Int64, snapshot : Snapshot, entries : Array(Entry) do
    include JSON::Serializable
  end

  alias Message = RequestVote | VoteResponse | AppendEntries | AppendResponse | InstallSnapshot | TimeoutNow |
                  CatchUp

  module Codec
    extend self

    Format = IO::ByteFormat::LittleEndian

    # Frames above this are rejected, a peer sending one is broken or hostile.
    MAX_FRAME = 1 << 20

    def encode(msg : Message) : Bytes
      io = IO::Memory.new
      encode(msg, io)
      io.to_slice
    end

    def encode(msg : Message, io : IO) : Nil
      type = case msg
             in RequestVote     then 1u8
             in VoteResponse    then 2u8
             in AppendEntries   then 3u8
             in AppendResponse  then 4u8
             in InstallSnapshot then 5u8
             in TimeoutNow      then 6u8
             in CatchUp         then 7u8
             end
      io.write_byte type
      msg.to_json(io)
    end

    def decode(bytes : Bytes) : Message
      raise IO::EOFError.new if bytes.empty?
      parser = JSON::PullParser.new(String.new(bytes[1..]))
      msg = case bytes[0]
            when 1 then RequestVote.new(parser)
            when 2 then VoteResponse.new(parser)
            when 3 then AppendEntries.new(parser)
            when 4 then AppendResponse.new(parser)
            when 5 then InstallSnapshot.new(parser)
            when 6 then TimeoutNow.new(parser)
            when 7 then CatchUp.new(parser)
            else        raise IO::Error.new("Unknown raft message type #{bytes[0]}")
            end
      raise IO::Error.new("Trailing bytes in raft frame") unless parser.kind.eof?
      msg
    rescue ex : JSON::ParseException
      raise IO::Error.new("Invalid raft message: #{ex.message}", cause: ex)
    end
  end
end
