# The body size of a message, published to "e" with "k", that fills a segment
# but still leaves room for its CRC and the checkpoints
def one_message_segment_bodysize : UInt64
  LavinMQ::Config.instance.segment_size.to_u64 - 128
end

# Writes segments as LavinMQ did before segment format v5: messages without a
# CRC, and a meta file for every segment but the last one. The meta files are
# those of a stream when *stream* is set.
def write_v4_segments(dir : String, segments : Array(Array(LavinMQ::Message)), *, stream = false) : Nil
  Dir.mkdir_p(dir)
  first_offset = 1i64
  segments.each_with_index(1) do |msgs, seg|
    id = seg.to_s.rjust(10, '0')
    File.open(File.join(dir, "msgs.#{id}"), "w") do |f|
      f.write_bytes 4
      msgs.each &.to_io(f)
    end
    next if seg == segments.size
    File.open(File.join(dir, "meta.#{id}"), "w") do |f|
      f.write_bytes msgs.size.to_u32
      if stream
        f.write_bytes first_offset
        f.write_bytes msgs.first.timestamp
        f.write_bytes msgs.last.timestamp
      end
    end
    first_offset += msgs.size
  end
end

# Gives the message at *pos* a CRC that matches it, after a spec changed it.
# For data that is as it was written, but that can't be decoded.
def rewrite_crc(path : String, pos : Int, bytesize : Int) : Nil
  File.open(path, "r+") do |f|
    f.seek(pos)
    record = Bytes.new(bytesize - sizeof(UInt32))
    f.read_fully(record)
    f.seek(pos + record.size)
    f.write_bytes LavinMQ::CRC32C.update(record)
  end
end

def append_checkpoint(path : String, count : UInt32, msg_bytes : UInt32) : Nil
  File.open(path, "a", &.write_bytes(LavinMQ::SegmentCheckpoint.new(count, msg_bytes)))
end

def last_checkpoint(path : String) : LavinMQ::SegmentCheckpoint?
  MFile.open(path) { |mfile| return LavinMQ::SegmentCheckpoint.last?(mfile) }
end
