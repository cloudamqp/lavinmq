require "log"
require "socket"
require "digest/sha1"
require "openssl/hmac"

module LavinMQ
  module Clustering
    Start = Bytes['R'.ord, 'E'.ord, 'P'.ord, 'L'.ord, 'I'.ord, 1, 0, 0]
    # Version 2 followers don't sync to disk before every ack; they fsync the
    # files named by fsync request records (a `$` prefixed path and a zero
    # length), and syncfs on a bare `$`. Like version 1 they send the
    # password, as 2.11.0-rc.1 does.
    StartV2 = Bytes['R'.ord, 'E'.ord, 'P'.ord, 'L'.ord, 'I'.ord, 2, 0, 0]
    # Version 3 keeps v2 replication but authenticates both peers with MACs over
    # both nonces. The follower verifies the leader before sending its ID.
    StartV3        = Bytes['R'.ord, 'E'.ord, 'P'.ord, 'L'.ord, 'I'.ord, 3, 0, 0]
    FSYNC_PREFIX   = '$'
    CHALLENGE_SIZE = 32
    RESPONSE_SIZE  = 32 # HMAC-SHA256

    # This node's own files in the data dir, never replicated nor restored:
    # the data dir lock, the clustering identity and the raft state. Losing
    # or rolling back .raft_state could let the node vote twice in a term.
    NODE_LOCAL_FILES = {".lock", ".clustering_id", ".raft_state", ".raft_state.tmp"}

    # Replace the old etcd ISR on migration. This marker cannot parse as base 36
    # IDs, so even 2.11 and 2.12 refuse the stale ISR.
    MIGRATED_ETCD_ISR = "migrated to the builtin clustering backend"

    # Ignore backups, node-local files, sockets and entries that disappear
    # during the scan.
    def self.node_local?(data_dir : String, child : String) : Bool
      return true if child == "backups" || child.in?(NODE_LOCAL_FILES)
      type = File.info?(File.join(data_dir, child), follow_symlinks: false).try(&.type)
      type.nil? || type.socket? || type.pipe?
    end

    # What a broker writes at the top of its data dir, see .broker_data?
    BROKER_FILES = {"schema_version", "vhosts.json", "users.json"}

    # Only broker files and vhost directories count. A fresh volume may already
    # contain lost+found.
    def self.broker_data?(data_dir : String) : Bool
      return false unless Dir.exists?(data_dir)
      return true if BROKER_FILES.any? { |f| File.exists?(File.join(data_dir, f)) }
      Dir.each_child(data_dir) do |child|
        return true if File.exists?(File.join(data_dir, child, ".vhost"))
      end
      false
    end

    enum Role
      Leader
      Follower
    end

    # Bind the MAC to both nonces, the role and the protocol header to prevent
    # reflection and reuse in Raft with the same password.
    def self.challenge_response(password : String, role : Role, leader_nonce : Bytes,
                                follower_nonce : Bytes) : Bytes
      signed = IO::Memory.new
      signed.write StartV3
      signed.write role.to_s.downcase.to_slice
      signed.write leader_nonce
      signed.write follower_nonce
      OpenSSL::HMAC.digest(:sha256, password, signed.to_slice)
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
