require "crypto/subtle"
require "../../clustering"
require "../../rate_limiter"
require "../../filesystem"
require "./checksums"
require "lz4"
require "http/server"
require "wait_group"

module LavinMQ
  module Clustering::Replication
    class Client
      Log = LavinMQ::Log.for "clustering.replication.client"

      # Buffer used when streaming replicated file changes to disk. Matches
      # LZ4::Reader's internal 64 KiB buffer.
      BUFFER_SIZE = 64 * 1024

      # Files #hash_local_files hashes between Fiber.yields; a yield per (often
      # tiny) file costs more than it gives back.
      HASH_YIELD_INTERVAL = 32

      # Files #compare_files compares between Fiber.yields when their checksums
      # are cached, which makes each comparison only a stat and a few lookups.
      COMPARE_YIELD_INTERVAL = 1024

      # Capacity of the channel buffering acks from the stream-reading fiber to
      # the ack-sending fiber. Only bounds an in-process queue (send_ack_loop
      # drains and coalesces it continuously), so a fixed size is fine; the
      # leader's ack deadline, not this, governs how far a follower may lag.
      ACK_BUFFER_CAPACITY = 8192

      # Client protocols whose port a leader advertises in its URI's query, e.g.
      # tcp://leader:5679?amqp=5672&http=15672
      ADVERTISED_PORTS = {"amqp", "amqps", "mqtt", "mqtts", "http", "https"}

      # The leader being followed: where to replicate from, and the client
      # ports it advertises (none from leaders that don't advertise them)
      class Leader
        getter host : String
        getter port : Int32
        getter ports : Hash(String, Int32)

        def initialize(@host, @port, @ports = Hash(String, Int32).new)
        end

        def self.parse(uri : URI) : self
          host = uri.hostname.not_nil!("Host missing in follow URI")
          ports = Hash(String, Int32).new
          uri.query_params.each do |name, value|
            next unless ADVERTISED_PORTS.includes?(name)
            port = value.to_i? || next
            ports[name] = port if 0 < port <= 65535
          end
          new(host, uri.port || Config::DEFAULT_CLUSTERING_PORT, ports)
        end

        def_equals @host, @port, @ports

        # The port to forward a protocol to: the one the leader advertises, or
        # the follower's own when the leader doesn't advertise it
        def forward_port(protocol : String, own_port : Int32) : Int32
          @ports[protocol]? || own_port
        end
      end

      @closed = false
      @closing = Channel(Nil).new # closed by #close, cuts the reconnect wait short
      # #close may run on more than one thread at once, only one closes
      @close_lock = Mutex.new
      @close_done = Channel(Nil).new
      # Read by #follows? from the runner's fiber while #follow sets it
      @leader = Atomic(Leader?).new(nil)
      @socket : TCPSocket?
      getter streamed_bytes = 0_u64

      # To a HTTP::PrometheusWriter, see Runner#write_metrics
      def write_metrics(writer) : Nil
        writer.write({name:  "cluster_received_bytes_total",
                      value: @streamed_bytes,
                      type:  "counter",
                      help:  "Bytes streamed from the current leader, counted from when this follower starts streaming; kept across reconnects, resets on leader change"})
      end

      # Running SHA1 over each file's whole content, adopted as its checksum when
      # tracking ends. nil when we started seeing the file mid-content, so no
      # digest can cover the bytes already on disk (see #digest_for).
      @file_digests = Hash(String, Digest::SHA1?).new
      # Closed when the follow loop ends: #close may have stopped waiting by then
      @follower_done = Channel(Nil).new
      # Claimed by whichever of #follow and #close runs first, so #close only waits for a started follow loop
      @follow_claimed = Atomic(Bool).new(false)
      # Buffers acks (byte counts) and fsync requests (paths, "" for the whole
      # data dir) from the stream-reading fiber to the ack-sending fiber.
      # Replaced with a fresh channel on each (re)connect in #stream_changes.
      @acks = Channel(Int64 | String).new
      # Tracks the ack-sending fiber: #close must wait for it to finish before
      # closing @data_dir_fd, since it may sync (syncfs on that fd) before acks
      # it sends — even acks still buffered in @acks after the stream ends.
      @ack_loops = WaitGroup.new
      # Replication protocol version to connect with, the latest unless the
      # leader turned out to be older. Leaders that only speak version 1 don't
      # send fsync requests, so we sync before every ack then.
      @protocol_version = PROTOCOL_VERSION
      # Files this client created whose directory entry isn't fsynced yet,
      # fsynced along with the file when the leader requests it
      @created_files = Set(String).new
      # Parents of directories this client created, whose new entries aren't
      # fsynced yet, fsynced with the next fsync request (see #make_dirs).
      # Guarded by @created_dirs_lock across the stream and ack fibers.
      @created_dirs = Set(String).new
      @created_dirs_lock = Mutex.new(:unchecked)
      # Set when full_sync finishes so stream_changes queues a syncfs before
      # acking anything (letting the stream fiber drain TCP while syncfs runs).
      @pending_full_sync = false

      def initialize(@config : Config, @id : Int32, @password : String)
        System.maximize_fd_limit
        @data_dir = config.data_dir
        @files = Hash(String, File).new do |h, k|
          path = File.join(@data_dir, k)
          make_dirs File.dirname(path)
          @created_files << k unless File.exists?(path)
          h[k] = File.open(path, "a").tap &.sync = true
        end
        Dir.mkdir_p @data_dir
        @data_dir_fd = LibC.open(@data_dir.check_no_null_byte, LibC::O_RDONLY)
        raise IO::Error.from_errno("Failed to open #{@data_dir}") if @data_dir_fd < 0
        backup_dir = File.join(@data_dir, "backups")
        FileUtils.rm_rf(backup_dir) if Dir.exists?(backup_dir)
        @checksums = Checksums.new(@data_dir)
        @checksums.restore
      end

      property? downgrade_allowed = true

      @on_trust : Proc(Leader, Bool, Nil)? = nil
      # What #on_trust last reported, under @close_lock
      @trusted = false

      # Set before #follow. Called with the leader and true once it has
      # authenticated this node, from when it trusts the PROXY headers of
      # client connections forwarded from here, and with false when that
      # connection ends or #close is called. Not called once #close returns.
      # Called under a lock that #close takes: return quickly.
      def on_trust(&block : Leader, Bool -> Nil) : Nil
        @on_trust = block
      end

      def inspect(io : IO)
        io << "#<" << self.class << ": " << "@id=" << @id.to_s(36) << ">"
      end

      def follow(uri : String)
        follow(URI.parse(uri))
      end

      def follow(uri : URI)
        follow(Leader.parse(uri))
      end

      PROTOCOL_VERSION = 3

      def follow(host : String, port : Int32)
        follow(Leader.new(host, port))
      end

      def follow(leader : Leader)
        return if @follow_claimed.swap(true) # closed (or already following)
        follow_loop(leader)
      end

      private def follow_loop(leader : Leader)
        host = leader.host
        port = leader.port
        Log.info { "Following #{host}:#{port}" }
        @protocol_version = PROTOCOL_VERSION # a new leader may speak it
        @leader.set(leader)
        handshake_retry = 1.second
        loop do
          hash_local_files
          return if @closed
          @socket = socket = TCPSocket.new(host, port)
          socket.sync = true
          socket.read_buffering = false # use lz4 buffering
          lz4 = Compress::LZ4::Reader.new(socket)
          sync(socket, lz4)
          handshake_retry = 1.second
          Log.info { "Streaming changes" }
          stream_changes(socket, lz4)
        rescue ex : IO::Error | Error | Compress::LZ4::LZ4Error
          trust(false)
          lz4.try &.close
          socket.try &.close
          break if @closed
          if ex.is_a?(Error)
            # Back off persistent protocol, authentication and membership failures.
            Log.error { "Handshake with server #{host}:#{port} failed (#{ex.message}), retrying in #{handshake_retry.total_seconds.to_i}s" }
            break if closed_while_waiting?(handshake_retry)
            handshake_retry = Math.min(handshake_retry * 2, MAX_HANDSHAKE_RETRY)
          else
            # A corrupt stream too: the reconnect syncs every file again
            Log.info { "Disconnected from server #{host}:#{port} (#{ex}), retrying..." }
            break if closed_while_waiting?(1.second)
          end
        rescue ex
          break if @closed # e.g. #close closed the ack channel
          # A bug, and what it left behind is unknown: start over cleanly
          Log.fatal(exception: ex) { "Unexpected error following #{host}:#{port}" }
          exit 1
        end
      ensure
        trust(false)
        @follower_done.close
      end

      MAX_HANDSHAKE_RETRY = 1.minute

      # #close waits only so long for the follow loop, which may report later:
      # by then another client may follow the same leader
      private def trust(trusted : Bool) : Nil
        @close_lock.synchronize do
          report_trust(trusted) unless @closed
        end
      end

      # Called with @close_lock held
      private def report_trust(trusted : Bool) : Nil
        return if @trusted == trusted
        @trusted = trusted
        leader = @leader.get || return
        @on_trust.try &.call(leader, trusted)
      end

      private def closed_while_waiting?(span : Time::Span) : Bool
        select
        when @closing.receive?
          true
        when timeout(span)
          false
        end
      end

      def follows?(_nil : Nil) : Bool
        false
      end

      def follows?(uri : String) : Bool
        follows? URI.parse(uri)
      end

      # A leader that advertises other ports, e.g. after a restart with a new
      # configuration, isn't followed: client connections would be forwarded to
      # the old ports
      def follows?(uri : URI) : Bool
        @leader.get == Leader.parse(uri)
      end

      def follows?(host : String, port : Int32) : Bool
        return false unless leader = @leader.get
        leader.host == host && leader.port == port
      end

      private def sync(socket, lz4)
        Log.info { "Connected" }
        authenticate(socket)
        Log.info { "Authenticated" }
        trust(true)
        set_socket_opts(socket)
        full_sync(socket, lz4)
      end

      private def full_sync(socket, lz4)
        reset_file_state
        full_sync_time = Time.measure do
          bulk_time = Time.measure { sync_files(socket, lz4) }
          Log.info { "Bulk synchronised in #{bulk_time.total_seconds} seconds" }
          rest_time = Time.measure { sync_files(socket, lz4) }
          Log.info { "Changes since bulk synchronized in #{rest_time.total_seconds} seconds" }
          # Fsync requests only cover what's streamed after this, so make
          # everything received so far durable before acking anything.
          # Defer the syncfs into stream_changes's ack loop so the stream
          # reader can keep draining the TCP socket while syncfs runs.
          @pending_full_sync = true
          @created_dirs_lock.synchronize { @created_dirs.clear }
        end
        Log.info { "Fully synchronised in #{full_sync_time.total_seconds} seconds" }
      end

      # Forget the data dir as the previous connection left it. The sync ahead
      # deletes and re-fetches every file whose hash doesn't match the leader's,
      # which would leave cached handles writing to unlinked inodes and digests
      # covering content that's no longer on disk.
      private def reset_file_state : Nil
        finalize_digests
        @files.each_value &.close
        @files.clear
        @created_files.clear
        @created_dirs_lock.synchronize { @created_dirs.clear }
        @pending_full_sync = false
      end

      # Adopt the running digests as the files' checksums and stop tracking them.
      private def finalize_digests : Nil
        @file_digests.each do |filename, sha1|
          adopt_digest(filename, sha1)
        end
        @file_digests.clear
      end

      # Store `sha1` as `filename`'s checksum, unless it's untracked (nil, i.e.
      # covers only part of the content) or the file is gone.
      private def adopt_digest(filename : String, sha1 : Digest::SHA1?) : Nil
        return unless sha1
        return unless info = File.info?(File.join(@data_dir, filename))
        @checksums.set(filename, sha1.final, info.size)
      end

      private def set_socket_opts(socket)
        @config.apply_tcp_keepalive(socket)
      end

      private def sync_files(socket, lz4)
        Log.info { "Waiting for list of files" }
        hash_size = Digest::SHA1.new.digest_size

        # Drain the whole file list before hashing anything: stalling between
        # entries can make the leader's file-list write time out and drop us.
        # Once the list is read it waits for our file requests, so the comparison
        # below is free to hash.
        remote_files = Array({String, Bytes}).new
        loop do
          filename_len = lz4.read_bytes Int32, IO::ByteFormat::LittleEndian
          break if filename_len.zero?

          filename = lz4.read_string(filename_len)
          remote_hash = Bytes.new(hash_size)
          lz4.read_fully(remote_hash)
          remote_files << {filename, remote_hash}
        end
        Log.info { "Received list of #{remote_files.size} files" }

        # Now compare against local files, with the socket already drained.
        files_to_delete, dirs_to_delete = ls_r(@data_dir)
        requested_files = compare_files(remote_files, files_to_delete, dirs_to_delete)
        requested_files.each do |filename|
          request_file(filename, socket)
        end
        end_of_file_list(socket)
        Log.info { "Deleting #{files_to_delete.size} files not on leader" } unless files_to_delete.empty?
        files_to_delete.each do |path|
          Log.debug { "File not on leader: #{path}" }
          File.delete path
          # It got a checksum from #hash_local_files; drop it or the checksum map
          # accumulates dead paths.
          @checksums.delete(relative_path(path))
        rescue ex : File::Error
          Log.warn(exception: ex) { "Failed to delete #{path}" }
        end
        # Clean up any local empty directory
        # Sort and reverse to cleanup longer paths first
        Log.info { "Deleting #{dirs_to_delete.size} directories not on leader" } unless dirs_to_delete.empty?
        dirs_to_delete.to_a.sort!.reverse_each do |path|
          if Dir.empty? path
            Log.debug { "Dir empty or missing on leader: #{path}" }
            Dir.delete? path
          else
            Log.warn { "Dir #{path} in delete set, but not empty?" }
          end
        rescue ex : File::Error
          Log.warn(exception: ex) { "Failed to delete #{path}" }
        end
        received_count = 0
        log_limiter = RateLimiter.new(2.seconds)
        requested_files.each do |filename|
          file_from_socket(filename, lz4)
          received_count &+= 1
          log_limiter.do { Log.info { "Received #{received_count}/#{requested_files.size} files" } }
        end
        Log.info { "Received all #{requested_files.size} files" } unless requested_files.empty?
      end

      # Compares the leader's files with the local ones, deleting local files
      # whose hash differs, and returns the files to request. Removes every file
      # and directory the leader has from files_to_delete and dirs_to_delete.
      private def compare_files(remote_files : Array({String, Bytes}), files_to_delete : Set(String),
                                dirs_to_delete : Set(String)) : Array(String)
        requested_files = Array(String).new
        file_count = 0
        files_total = remote_files.size
        Log.info { "Comparing files" }
        log_limiter = RateLimiter.new(2.seconds)
        remote_files.each do |filename, remote_hash|
          path = File.join(@data_dir, filename)
          files_to_delete.delete(path)
          # Walk up the path to remove all ancestors from dirs_to_delete
          dir = File.dirname(path)
          while dirs_to_delete.delete(dir)
            dir = File.dirname(dir)
          end
          if File.exists? path
            # Pre-computed by #hash_local_files, except for files that appeared
            # after that pass.
            unless local_hash = @checksums[filename]?.try &.hash
              local_hash = hash_file(filename, path)
              Fiber.yield # CPU bound, so allow other fibers to run
            end
            if local_hash != remote_hash
              Log.info { "Mismatching hash: #{path}" }
              File.delete path
              requested_files << filename
            else
              Log.debug { "Matching hash: #{path}" }
            end
          else
            requested_files << filename
          end
          file_count &+= 1
          Fiber.yield if file_count % COMPARE_YIELD_INTERVAL == 0
          log_limiter.do { Log.info { "Compared #{file_count}/#{files_total} files…" } }
        end
        Log.info { "Compared #{file_count} files, #{requested_files.size} to sync" }
        requested_files
      end

      # Hash every local file before connecting, because hashing while connected
      # holds up the leader, which keeps its sync lock until we answer. Files
      # already in @checksums (from disk or an earlier pass) are skipped.
      private def hash_local_files : Nil
        computed = 0
        files, _dirs = ls_r(@data_dir)
        time = Time.measure do
          Log.info { "Calculating checksums for #{files.size} local files" }
          log_limiter = RateLimiter.new(2.seconds)
          files.each do |path|
            break if @closed
            filename = relative_path(path)
            next if @checksums[filename]?
            hash_file(filename, path)
            computed &+= 1
            Fiber.yield if computed % HASH_YIELD_INTERVAL == 0 # CPU bound, so let other fibers run
            log_limiter.do { Log.info { "Calculated #{computed} checksums" } }
          rescue ex : File::NotFoundError
            Log.debug(exception: ex) { "#{path} disappeared while hashing" }
          rescue ex : File::Error
            # This pass also hashes files the leader doesn't have, so one
            # unreadable file must not wedge the reconnect loop. Left uncached,
            # so the compare loop still fails if the leader has it.
            Log.warn(exception: ex) { "Failed to calculate checksum for #{path}" }
          end
          # #restore truncated checksums.sha1, so snapshot the full set or a
          # crash loses the hashes that were on disk at boot.
          @checksums.store if computed > 0
        end
        Log.info { "Calculated #{computed} checksums (#{files.size} local files) in #{time.total_seconds} seconds" }
      end

      # Hash one local file, persisting the hash right away so progress
      # survives a crash.
      private def hash_file(filename : String, path : String) : Bytes
        Log.debug { "Calculating checksum for #{filename}" }
        size = File.size(path)
        sha1 = Digest::SHA1.new
        sha1.file(path)
        hash = sha1.final
        @checksums.append(filename, hash, size)
        hash
      end

      # Path relative to the data dir, i.e. the name the leader knows a file by.
      private def relative_path(path : String) : String
        path.lchop(@data_dir).lchop('/')
      end

      private def ls_r(dir) : {Set(String), Set(String)}
        files = Set(String).new
        dirs = Set(String).new
        ls_r(dir) do |filename|
          if File.file?(filename)
            files << filename
          elsif File.directory?(filename)
            dirs << filename
          end
        end
        {files, dirs}
      end

      private def ls_r(dir, &blk : String -> Nil)
        Dir.each_child(dir) do |child|
          path = File.join(dir, child)
          if File.directory? path
            yield path
            ls_r(path, &blk)
          else
            # Local-only files the leader never sends; skip them so the
            # "delete files not on leader" sweep doesn't wipe them
            next if child.in?(NODE_LOCAL_FILES) || child.in?("checksums.sha1", "checksums.sha1.tmp")
            yield path
          end
        end
      end

      private def request_file(filename, socket)
        Log.debug { "Requesting #{filename}" }
        socket.write_bytes filename.bytesize, IO::ByteFormat::LittleEndian
        socket.write filename.to_slice
      end

      private def end_of_file_list(socket)
        socket.write_bytes 0 # endian-agnostic
      end

      private def file_from_socket(filename, lz4)
        Log.debug { "Waiting for #{filename}" }
        path = File.join(@data_dir, filename)
        make_dirs File.dirname(path)
        length = lz4.read_bytes Int64, IO::ByteFormat::LittleEndian
        Log.debug { "Receiving #{filename}, #{length.humanize_bytes}" }
        File.open(path, "w") do |f|
          buffer = uninitialized UInt8[BUFFER_SIZE]
          remaining = length
          sha1 = Digest::SHA1.new
          while (len = lz4.read(buffer.to_slice[0, Math.min(buffer.size, Math.max(remaining, 0))])) > 0
            bytes = buffer.to_slice[0, len]
            f.write bytes
            sha1.update bytes
            remaining &-= len
          end
          remaining.zero? || raise IO::EOFError.new
          # Persist immediately too: a file received here is complete and
          # stable, so a crash mid-sync won't force re-hashing it on restart.
          @checksums.append(filename, sha1.final, length)
        end
        Log.debug { "Received #{filename}, #{length.humanize_bytes}" }
      end

      private def stream_changes(socket, lz4)
        acks = @acks = Channel(Int64 | String).new(ACK_BUFFER_CAPACITY)
        if @pending_full_sync
          @pending_full_sync = false
          acks.send ""
        end
        @ack_loops.spawn(name: "Send ack loop") { send_ack_loop(acks, socket) }
        # Stops the logging fiber when this stream ends, so a reconnect doesn't
        # leave one behind per connection (they all report the same counter).
        log_loop_done = Channel(Nil).new
        spawn log_streamed_bytes_loop(log_loop_done), name: "Log streamed bytes loop"
        loop do
          filename_len = lz4.read_bytes Int32, IO::ByteFormat::LittleEndian
          next if filename_len.zero?
          filename = lz4.read_string(filename_len)

          len = lz4.read_bytes Int64, IO::ByteFormat::LittleEndian
          # For append/replace the framing bytes (length headers + filename)
          # are acked up front and the payload is acked incrementally as it's
          # written (see stream_with_checksum), so a single large action keeps
          # the leader's progress deadline reset instead of going silent until
          # it's done. For a delete the framing is the entire record — acking
          # it tells the leader the deletion is durable — so it's only acked
          # once the deletion has been applied.
          framing = sizeof(Int32) + filename_len + sizeof(Int64)
          if len.zero? && filename.starts_with?(FSYNC_PREFIX)
            fsync_request(filename[1..])
            ack(framing)
            next
          end
          case len
          when .negative? # append bytes to file
            ack(framing)
            append(filename, len, lz4)
          when .zero? # file is deleted
            delete(filename)
            ack(framing)
          when .positive? # replace file
            ack(framing)
            replace(filename, len, lz4)
          end
        end
      ensure
        @acks.close
        log_loop_done.try &.close
      end

      private def append(filename, len, lz4)
        Log.debug { "Appending #{len.abs} bytes to #{filename}" }
        f = @files[filename]
        stream_with_checksum(lz4, f, len.abs, digest_for(filename, f))
      end

      # The running digest over `filename`'s whole content, or nil if we can't
      # keep one: Digest::SHA1 can't be seeded with a hash, so tracking can only
      # start while the file is empty (`file` is opened in append mode, so its
      # size here is still the pre-append size). If it isn't, the checksum we
      # hold goes stale with this append and is dropped, making the next sync
      # re-hash the file from disk.
      private def digest_for(filename : String, file : File) : Digest::SHA1?
        # #fetch, not #[]?, to tell an absent entry from an untracked file
        @file_digests.fetch(filename) do
          if file.size.zero?
            @file_digests[filename] = Digest::SHA1.new
          else
            Log.debug { "Not checksumming #{filename}, appending to existing content" }
            @checksums.delete(filename)
            @file_digests[filename] = nil
          end
        end
      end

      # Queue the fsync for the ack-sending fiber, which syncs before it sends
      # the ack for this request. An empty filename means the whole data dir.
      private def fsync_request(filename : String) : Nil
        Log.debug { "Fsync requested for #{filename.empty? ? "data dir" : filename}" }
        if filename.empty?
          @created_dirs_lock.synchronize { @created_dirs.clear }
          @acks.send ""
          return
        end
        path = File.join(@data_dir, filename)
        @acks.send path
        @acks.send File.dirname(path) if @created_files.delete(filename)
        # Whatever the request covers may sit in a directory created since the
        # last one, so their entries are made durable before the ack too
        @created_dirs_lock.synchronize do
          @created_dirs.each { |dir| @acks.send dir }
          @created_dirs.clear
        end
      end

      # The parent of each directory this creates is fsynced with the next
      # fsync request, before the ack that makes anything in it durable, not
      # inline on the replication stream
      private def make_dirs(dir : String) : Nil
        FileSystem.mkdir_p(dir) do |parent|
          @created_dirs_lock.synchronize { @created_dirs << parent }
        end
      end

      private def delete(filename)
        Log.debug { "Deleting #{filename}" }
        @created_files.delete(filename)
        @files.delete(filename).try &.close
        File.delete? File.join(@data_dir, filename)
        @checksums.delete(filename)
        @file_digests.delete(filename)
        delete_empty_dirs File.dirname(filename)
      end

      # Removes now-empty parent directories (e.g. an emptied queue dir) after a
      # file delete. The leader only streams file deletes, not directory deletes,
      # so without this empty queue dirs would linger until the next full sync.
      #
      # We walk up one level per iteration until File.dirname reaches ".". The
      # non-recursive Dir.delete raises File::Error if the dir still has files
      # (or is already gone), and the rescue stops the walk safely. Both append
      # and replace file re-create the full path if needed.
      private def delete_empty_dirs(dir)
        while dir != "."
          path = File.join(@data_dir, dir)
          rmdir(path) || break
          Log.debug { "Deleted empty dir #{dir}" }
          dir = File.dirname(dir)
        end
      rescue ex : File::Error
        Log.error(exception: ex) { "Could not delete #{dir}: #{ex.message}" }
      end

      # rmdir returns false if the dir isn't empty, true if it was removed, and raises on other errors (e.g. permissions).
      private def rmdir(path)
        if LibC.rmdir(path.check_no_null_byte) == 0
          true
        elsif Errno.value.in?(Errno::ENOTEMPTY, Errno::EEXIST, Errno::ENOENT)
          false
        else
          raise ::File::Error.from_errno("Unable to remove directory", file: path)
        end
      end

      private def replace(filename, len, lz4)
        Log.debug { "Replacing file #{filename} (#{len} bytes)" }
        @files.delete(filename).try &.close

        # A replace rewrites the file from byte 0, so the digest below covers its
        # whole content — but only once the rename installs it. Until then the old
        # file is on disk, so leave it with a checksum matching it and start
        # tracking the new digest only after the rename.
        adopt_digest(filename, @file_digests.delete(filename))
        sha1 = Digest::SHA1.new

        path = File.join(@data_dir, "#{filename}.tmp")
        make_dirs File.dirname(path)
        @created_files.delete(filename)
        File.open(path, "w") do |f|
          f.sync = true
          # The record's final ack tells the leader the replace is durable, so
          # it must not be sent while the new content only exists as the .tmp
          # file; hold it back until the rename has installed the file.
          # The ack doesn't cover a directory created for the file here: that's
          # fsynced with the next fsync request (see #make_dirs). The only such
          # replace is a new queue's .queue file, which the leader doesn't fsync
          # either, and its directory is recreated from the definitions if lost.
          deferred = stream_with_checksum(lz4, f, len, sha1, defer_final_ack: true)
          # Fsync the content before the rename, so that a crash can't leave
          # a partially written file under the final name
          f.fsync if @config.sync?
          f.rename f.path[0..-5]
          @file_digests[filename] = sha1
          @acks.send File.dirname(f.path)
          ack(deferred)
        end
      end

      # Read from lz4, update SHA1, and write to file incrementally.
      # Returns the number of bytes received but not yet acked (see below).
      # A nil `sha1` streams the bytes without hashing them (see #digest_for).
      private def stream_with_checksum(lz4 : IO, file : IO, length : Int64, sha1 : Digest::SHA1?, defer_final_ack = false) : Int64
        # Read, hash, and write incrementally. Each chunk is acked as soon as
        # it's persisted so the leader sees continuous progress within a large
        # action and won't evict us on its ack deadline (a 128 MiB message would
        # otherwise stream for >10s with no ack on a 100 Mbit/s link).
        # With defer_final_ack the last chunk is not acked but its size
        # returned, for callers that must apply the action (replace's rename)
        # before the leader may consider it durable.
        buffer = uninitialized UInt8[BUFFER_SIZE]
        remaining = length
        while remaining > 0
          len = lz4.read(buffer.to_slice[0, Math.min(buffer.size, remaining)])
          raise IO::EOFError.new if len.zero?
          bytes = buffer.to_slice[0, len]
          file.write(bytes)
          sha1.try &.update(bytes)
          remaining -= len
          return len.to_i64 if remaining.zero? && defer_final_ack
          ack(len)
        end
        0i64
      end

      # Count streamed bytes and forward the count to the ack-sending fiber.
      private def ack(bytes : Int) : Nil
        n = bytes.to_i64
        @streamed_bytes &+= n
        @acks.send(n)
      end

      # Concatenate as many acks as possible to generate few TCP packets.
      # The leader holds publish confirms until in-sync followers have acked,
      # so the files it requests fsyncs for must be durable here before the
      # acks that follow the requests are sent (unless sync is disabled).
      # Syncing once per coalesced batch makes batching emerge naturally —
      # acks and requests accumulate while the blocking syncs run.
      private def send_ack_loop(acks, socket)
        socket.tcp_nodelay = true
        fsync_paths = Set(String).new
        while item = acks.receive?
          ack_bytes = 0i64
          syncfs = @protocol_version < 2
          loop do
            case item
            in Int64  then ack_bytes += item
            in String then item.empty? ? (syncfs = true) : fsync_paths << item
            end
            item = acks.try_receive? || break
          end
          if syncfs || fsync_paths.size > @config.syncfs_threshold
            # The syncfs covers them. Cleared before it, as #make_dirs can run
            # while it blocks.
            @created_dirs_lock.synchronize { @created_dirs.clear }
            sync_to_disk
          else
            fsync_to_disk(fsync_paths)
          end
          fsync_paths.clear
          socket.write_bytes ack_bytes, IO::ByteFormat::LittleEndian if ack_bytes > 0
        end
      rescue Channel::ClosedError
      rescue IO::Error
        socket.close rescue nil
      end

      # Make all replicated writes durable before acking the leader.
      private def sync_to_disk : Nil
        return unless @config.sync?
        sync_data_dir
      rescue ex
        # Can't ack data that isn't durable; die fast so the leader drops us
        # from the in-sync set and stops confirming publishes on our acks.
        Log.fatal(exception: ex) { "Failed to sync: #{ex.message}" }
        exit 1
      end

      private def sync_data_dir : Nil
        FileSystem.syncfs(@data_dir_fd)
      end

      private def fsync_to_disk(paths : Set(String)) : Nil
        return unless @config.sync?
        begin
          paths.each { |path| fsync_path(path) }
        rescue ex : IO::Error | RuntimeError
          raise ex unless FileSystem.out_of_file_descriptors?(ex)
          # Opening a path to fsync it needs a free descriptor, the already
          # open data dir fd doesn't, so sync everything through it instead
          Log.warn { "Out of file descriptors, syncing the whole data dir instead: #{ex.message}" }
          sync_data_dir
        end
      rescue ex
        Log.fatal(exception: ex) { "Failed to fsync: #{ex.message}" }
        exit 1
      end

      # A path deleted since it was requested needs no fsync
      private def fsync_path(path : String) : Nil
        File.open(path, &.fsync)
      rescue File::NotFoundError
      end

      # Logs the streamed byte count until #stream_changes closes the done
      # channel (or the client is closed), so the fiber doesn't outlive the
      # stream that spawned it.
      private def log_streamed_bytes_loop(done : Channel(Nil))
        loop do
          select
          when done.receive?
            break
          when timeout(30.seconds)
            break if @closed
            Log.info { "Total streamed bytes: #{@streamed_bytes}" }
          end
        end
      end

      private def authenticate(socket)
        nonces = nil
        if @protocol_version < 3
          socket.write(@protocol_version < 2 ? Start : StartV2)
          socket.write_bytes @password.bytesize.to_u8, IO::ByteFormat::LittleEndian
          socket.write @password.to_slice
        else
          socket.write StartV3
          nonces = answer_challenge(socket)
        end
        case byte = socket.read_byte
        when 0   then nonces.try { |(leader, follower)| verify_leader(socket, leader, follower) }
        when 1   then raise AuthenticationError.new
        when nil then raise IO::EOFError.new
        when Start[0]
          # The leader rejected our header and replied with its own
          header = Bytes.new(Start.size)
          header[0] = byte
          socket.read_fully(header[1..])
          older_leader(header)
        else
          raise Error.new("Unknown response from authentication")
        end
        socket.write_bytes @id, IO::ByteFormat::LittleEndian
        if @protocol_version >= 3
          case socket.read_byte
          when 0   then nil
          when 2   then raise Error.new("This node is not a member of the cluster, shut it down or run lavinmqctl join_cluster <member address> on it")
          when nil then raise IO::EOFError.new
          else          raise Error.new("Unknown response from membership check")
          end
        end
      end

      # A version 3 leader echoes the header followed by its nonce, an older
      # one rejects it by replying with its own header. Returns the leader's
      # and our nonce.
      private def answer_challenge(socket) : Tuple(Bytes, Bytes)
        header = Bytes.new(StartV3.size)
        socket.read_fully(header)
        older_leader(header) unless header == StartV3
        leader_nonce = Bytes.new(NONCE_SIZE)
        socket.read_fully(leader_nonce)
        nonce = Random::Secure.random_bytes(NONCE_SIZE)
        socket.write nonce
        socket.write Clustering.challenge_response(@password, :follower, leader_nonce, nonce)
        {leader_nonce, nonce}
      end

      # Before sending it anything else, so that something at the leader's
      # address that doesn't know the password, e.g. after the leader went
      # down, isn't followed and can't make us delete our data in a full sync
      private def verify_leader(socket, leader_nonce : Bytes, nonce : Bytes) : Nil
        response = Bytes.new(MAC_SIZE)
        socket.read_fully(response)
        expected = Clustering.challenge_response(@password, :leader, leader_nonce, nonce)
        return if Clustering.verify_mac(response, expected)
        raise AuthenticationError.new("The leader doesn't know the clustering password")
      end

      # The leader replied with the header of an older version: reconnect
      # with that version, which sends the password
      private def older_leader(header : Bytes) : NoReturn
        version =
          case header
          when StartV2 then 2
          when Start   then 1
          end
        unless version && version < @protocol_version
          raise Error.new("Unsupported replication protocol: #{String.new(header).inspect}")
        end
        # False in a cluster without older nodes, where an older "leader"
        # would be someone trying to get the password in clear text
        # It won't change by itself, so not an IO::Error: those are retried every second
        unless downgrade_allowed?
          raise Error.new("Leader only supports replication protocol version #{version}, refusing to send it the password")
        end
        Log.warn { "Leader only supports replication protocol version #{version}, reconnecting with it" }
        @protocol_version = version
        raise IO::Error.new("Replication protocol version mismatch")
      end

      # On promotion both the leader watcher and the runner close the
      # client, and the leader starts as soon as its call returns, so a call
      # made while another is closing waits for it to finish with the data dir.
      def close
        follow_started = false
        closing = @close_lock.synchronize do
          next false if @closed
          @closed = true
          report_trust(false)
          follow_started = @follow_claimed.swap(true)
          true
        end
        unless closing
          @close_done.receive?
          return
        end
        @closing.close
        @files.each_value &.close
        @socket.try &.close
        if follow_started
          select
          when @follower_done.receive?
          when timeout(5.seconds)
            Log.warn { "Follower loop did not exit within timeout, forcing shutdown" }
          end
        end
        # The ack loop keeps draining acks buffered in @acks even after the
        # channel is closed, syncing to disk before each send. Wait for it to
        # finish before closing @data_dir_fd below, or its syncfs would hit a
        # closed (or worse, reused) fd and the process would exit 1 mid
        # shutdown/promotion. Closing @acks is normally done by stream_changes,
        # but do it here too in case the follower loop is stuck.
        @acks.close
        @ack_loops.wait
        # Finalize all pending checksums
        finalize_digests
        @checksums.store
        LibC.close(@data_dir_fd) if @data_dir_fd >= 0
      ensure
        @close_done.close
      end

      class Error < Exception; end

      class AuthenticationError < Error
        def initialize(message = "Authentication error")
          super(message)
        end
      end
    end
  end
end
