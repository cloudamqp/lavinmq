{% if flag?(:aarch64) && flag?(:linux) %}
  lib LibC
    AT_HWCAP    = 16
    HWCAP_CRC32 = 1 << 7
    fun getauxval(type : ULong) : ULong
  end
{% end %}

module LavinMQ
  # CRC-32C (Castagnoli), the checksum of the records in a message segment.
  # Uses the CPU's instruction for it where there is one. Builds target a
  # generic CPU, so that's detected at start.
  module CRC32C
    # Reflected polynomial
    private POLYNOMIAL = 0x82f63b78_u32

    # Slicing-by-8 tables. Table 0 is the CRC of each byte, table n is that
    # of the byte with n zero bytes after it.
    private TABLES = begin
      tables = Pointer(UInt32).malloc(8 * 256)
      256.times do |i|
        crc = i.to_u32
        8.times { crc = crc.odd? ? (crc >> 1) ^ POLYNOMIAL : crc >> 1 }
        tables[i] = crc
      end
      (256...8 * 256).each do |i|
        prev = tables[i - 256]
        tables[i] = (prev >> 8) ^ tables[prev & 0xff]
      end
      tables
    end

    private HARDWARE = hardware?

    # The CRC of what *crc* covers followed by *bytes*
    def self.update(bytes : Bytes, crc : UInt32 = 0_u32) : UInt32
      HARDWARE ? update_hardware(bytes, crc) : update_software(bytes, crc)
    end

    protected def self.update_software(bytes : Bytes, crc : UInt32) : UInt32
      tables = TABLES
      crc = ~crc
      ptr = bytes.to_unsafe
      words, rest = bytes.size.divmod(8)
      words.times do
        word = IO::ByteFormat::LittleEndian.decode(UInt64, Bytes.new(ptr, 8)) ^ crc
        crc = tables[7 * 256 + (word & 0xff)] ^
              tables[6 * 256 + ((word >> 8) & 0xff)] ^
              tables[5 * 256 + ((word >> 16) & 0xff)] ^
              tables[4 * 256 + ((word >> 24) & 0xff)] ^
              tables[3 * 256 + ((word >> 32) & 0xff)] ^
              tables[2 * 256 + ((word >> 40) & 0xff)] ^
              tables[1 * 256 + ((word >> 48) & 0xff)] ^
              tables[word >> 56]
        ptr += 8
      end
      rest.times do |i|
        crc = (crc >> 8) ^ tables[(crc ^ ptr[i]) & 0xff]
      end
      ~crc
    end

    protected def self.update_hardware(bytes : Bytes, crc : UInt32) : UInt32
      crc = ~crc
      ptr = bytes.to_unsafe
      words, rest = bytes.size.divmod(8)
      words.times do
        crc = crc_word(crc, IO::ByteFormat::LittleEndian.decode(UInt64, Bytes.new(ptr, 8)))
        ptr += 8
      end
      rest.times { |i| crc = crc_byte(crc, ptr[i]) }
      ~crc
    end

    {% if flag?(:x86_64) %}
      protected def self.hardware? : Bool
        a = b = c = d = 0_u32
        asm("cpuid" : "={eax}"(a), "={ebx}"(b), "={ecx}"(c), "={edx}"(d) : "{eax}"(1_u32), "{ecx}"(0_u32))
        c.bit(20) == 1 # SSE4.2
      end

      @[AlwaysInline]
      private def self.crc_word(crc : UInt32, word : UInt64) : UInt32
        result = 0_u64
        asm("crc32q $2, $0" : "=r"(result) : "0"(crc.to_u64), "r"(word))
        result.to_u32!
      end

      @[AlwaysInline]
      private def self.crc_byte(crc : UInt32, byte : UInt8) : UInt32
        result = 0_u32
        asm("crc32b $2, $0" : "=r"(result) : "0"(crc), "q"(byte))
        result
      end
    {% elsif flag?(:aarch64) && (flag?(:linux) || flag?(:darwin)) %}
      protected def self.hardware? : Bool
        {% if flag?(:darwin) %}
          true # every Apple silicon CPU
        {% else %}
          LibC.getauxval(LibC::AT_HWCAP).bits_set?(LibC::HWCAP_CRC32)
        {% end %}
      end

      @[AlwaysInline]
      private def self.crc_word(crc : UInt32, word : UInt64) : UInt32
        result = 0_u32
        asm(".arch_extension crc\ncrc32cx ${0:w}, ${1:w}, $2" : "=r"(result) : "r"(crc), "r"(word))
        result
      end

      @[AlwaysInline]
      private def self.crc_byte(crc : UInt32, byte : UInt8) : UInt32
        result = 0_u32
        asm(".arch_extension crc\ncrc32cb ${0:w}, ${1:w}, ${2:w}" : "=r"(result) : "r"(crc), "r"(byte.to_u32))
        result
      end
    {% else %}
      protected def self.hardware? : Bool
        false
      end

      private def self.crc_word(crc : UInt32, word : UInt64) : UInt32
        raise NotImplementedError.new("CRC32C.crc_word")
      end

      private def self.crc_byte(crc : UInt32, byte : UInt8) : UInt32
        raise NotImplementedError.new("CRC32C.crc_byte")
      end
    {% end %}
  end
end
