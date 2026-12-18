require "log"
require "socket"
require "digest/sha1"

module LavinMQ
  module Clustering
    Start = Bytes['R'.ord, 'E'.ord, 'P'.ord, 'L'.ord, 'I'.ord, 1, 0, 0]
    # Version 2 followers don't sync to disk before every ack; they fsync the
    # files named by fsync request records (a `$` prefixed path and a zero
    # length), and syncfs on a bare `$`.
    StartV2      = Bytes['R'.ord, 'E'.ord, 'P'.ord, 'L'.ord, 'I'.ord, 2, 0, 0]
    FSYNC_PREFIX = '$'

    # Keep the legacy boot marker local when upgrading an existing data directory.
    SYNC_MARKER      = ".replica-syncing"
    NODE_LOCAL_FILES = {".lock", ".clustering_id", ".boot_id", SYNC_MARKER}

    # A full sync replaces files individually. Until it completes a receipt
    # can be present without its payload, even when the previous ISR lists us.
    def self.ensure_complete!(dir : String) : Nil
      File.info(File.join(dir, SYNC_MARKER), follow_symlinks: false)
      raise IO::Error.new("Cannot serve an incomplete replica, finish full sync first")
    rescue File::NotFoundError
    end

    class Error < Exception; end

    class InvalidStartHeaderError < Error
      def initialize(bytes)
        super("Invalid start header: #{bytes} #{String.new(bytes)} ")
      end
    end

    class AuthenticationError < Error
      def initialize
        super("Authentication error")
      end
    end
  end
end
