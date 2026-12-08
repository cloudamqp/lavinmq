require "crypto/subtle"
require "json"
require "random/secure"

module LavinMQ
  # A password, token or key that must not end up in logs or API responses.
  #
  # `to_s`, `inspect` and string interpolation print `[REDACTED]`, and
  # serializing to JSON raises, so a secret can't be leaked by
  # accident. Read the value explicitly with `#reveal`.
  #
  # The value is copied into a buffer owned by the secret and zeroed when the
  # secret is garbage collected. Anything the value was copied from (a String,
  # a network buffer) is not zeroed: Crystal strings can't be changed in place.
  #
  # Instances are immutable, so they are safe to share between threads.
  class Secret
    REDACTED = "[REDACTED]"

    @bytes : Bytes

    def initialize(value : String)
      initialize(value.to_slice)
    end

    def initialize(value : Bytes)
      @bytes = Bytes.new(value.size)
      @bytes.copy_from(value)
    end

    # A secret of *n* random bytes, encoded as URL-safe Base64.
    def self.random_urlsafe_base64(n = 32) : self
      new(Random::Secure.urlsafe_base64(n))
    end

    def bytesize : Int32
      @bytes.size
    end

    def empty? : Bool
      @bytes.empty?
    end

    # Yields the value. Don't keep a reference to the slice after the block
    # returns: it is zeroed when the secret is collected.
    def reveal(& : Bytes -> T) : T forall T
      yield @bytes
    end

    # Returns the value as a new String, for APIs that only take strings (such
    # as `URI#password`). The String lives on the normal heap and is never
    # zeroed, so prefer the block form where possible.
    def reveal : String
      String.new(@bytes)
    end

    # Constant-time comparison against *other*.
    def matches?(other : Bytes | String) : Bool
      Crypto::Subtle.constant_time_compare(@bytes, other.to_slice)
    end

    # :ditto:
    def matches?(other : Secret) : Bool
      other.reveal { |b| matches?(b) }
    end

    def to_s(io : IO) : Nil
      io << REDACTED
    end

    def inspect(io : IO) : Nil
      io << "Secret(" << REDACTED << ')'
    end

    def to_json(json : JSON::Builder) : Nil
      raise NotSerializableError.new
    end

    def finalize
      @bytes.fill(0u8)
    end

    # Zeroes a buffer that held a password once it has been used.
    #
    # Only pass a buffer the caller allocated and no one else reads anymore,
    # such as a frame field parsed from the network. A String is overwritten
    # in place even though strings are meant to be immutable, so never pass a
    # literal (it lives in read-only memory) or a string that is still in use.
    def self.wipe(buffer : Bytes | String) : Nil
      buffer.to_unsafe.as(UInt8*).clear(buffer.bytesize)
    end

    class NotSerializableError < Exception
      def initialize
        super("Refusing to serialize a Secret, use Secret#reveal")
      end
    end
  end
end
