require "./spec_helper"
require "../src/lavinmq/crc32c"

module LavinMQ::CRC32C
  def self.software(bytes : Bytes, crc = 0_u32) : UInt32
    update_software(bytes, crc)
  end
end

describe LavinMQ::CRC32C do
  # From RFC 3720, B.4
  vectors = {
    {"123456789".to_slice, 0xe3069283_u32},
    {Bytes.new(32), 0x8a9136aa_u32},
    {Bytes.new(32, 0xff_u8), 0x62a8ab43_u32},
    {Bytes.new(32, &.to_u8), 0x46dd794e_u32},
    {Bytes.empty, 0_u32},
  }

  it "matches the known vectors" do
    vectors.each do |bytes, crc|
      LavinMQ::CRC32C.update(bytes).should eq crc
      LavinMQ::CRC32C.software(bytes).should eq crc
    end
  end

  it "gives the same CRC in software as with the CPU's instruction, for any length and alignment" do
    bytes = Random.new(1).random_bytes(300)
    (0..8).each do |start|
      (0..64).each do |size|
        slice = bytes[start, size]
        LavinMQ::CRC32C.software(slice).should eq LavinMQ::CRC32C.update(slice)
      end
    end
  end

  it "gives the same CRC for chained updates as for one update" do
    bytes = Random.new(2).random_bytes(100)
    whole = LavinMQ::CRC32C.update(bytes)
    (0..bytes.size).each do |cut|
      crc = LavinMQ::CRC32C.update(bytes[0, cut])
      LavinMQ::CRC32C.update(bytes + cut, crc).should eq whole
      crc = LavinMQ::CRC32C.software(bytes[0, cut])
      LavinMQ::CRC32C.software(bytes + cut, crc).should eq whole
    end
  end
end
