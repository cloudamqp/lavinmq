require "log"
require "socket"
require "digest/sha1"
require "./filesystem"

module LavinMQ
  module Clustering
    Start = Bytes['R'.ord, 'E'.ord, 'P'.ord, 'L'.ord, 'I'.ord, 1, 0, 0]
    # Version 2 followers don't sync to disk before every ack; they fsync the
    # files named by fsync request records (a `$` prefixed path and a zero
    # length), and syncfs on a bare `$`.
    StartV2 = Bytes['R'.ord, 'E'.ord, 'P'.ord, 'L'.ord, 'I'.ord, 2, 0, 0]
    # Version 3 acknowledges the completed bulk flush before the leader
    # takes the final snapshot. Streaming is unchanged from version 2.
    StartV3      = Bytes['R'.ord, 'E'.ord, 'P'.ord, 'L'.ord, 'I'.ord, 3, 0, 0]
    FSYNC_PREFIX = '$'

    # Never replicate or restore local identity or full-sync progress.
    NODE_LOCAL_FILES = {".lock", ".clustering_id", ".mqtt-node", ".replica-boot"}
    BOOT_ID          = begin
      File.read("/proc/sys/kernel/random/boot_id").strip
    rescue File::Error
      ""
    end
    SYNCING = "incomplete"

    def self.replica_boot(dir : String) : String?
      boot = File.read(File.join(dir, ".replica-boot"))
      raise IO::Error.new("Cannot serve an incomplete replica, finish full sync first") if boot == SYNCING
      boot
    rescue File::NotFoundError
      nil
    end

    # A failed writeback can lose a routed message while its receipt
    # survives. A service restart in this boot must distrust both a local
    # writer and a previously promoted replica, just as on a reboot.
    def self.invalidate_receipts(dir : String) : Nil
      {".replica-boot", ".mqtt-node"}.each do |name|
        path = File.join(dir, name)
        # Never turn an interrupted full sync into a usable directory.
        next if name == ".replica-boot" && File.exists?(path) && File.read(path) == SYNCING
        File.delete?(path)
      rescue ex : IO::Error
        Log.fatal(exception: ex) { "Cannot invalidate #{name} after sync failure. Check storage before restarting" }
      end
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
