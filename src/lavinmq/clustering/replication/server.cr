require "../../clustering"
require "./file_index"
require "./replicator"
require "./follower"
require "./checksums"
require "../coordinator"
require "../../config"
require "../../connection_info"
require "../../bool_channel"
require "../../message"
require "../../mfile"
require "crypto/subtle"
require "lz4"
require "sync/shared"

module LavinMQ
  module Clustering::Replication
    # Authenticate each follower and compare file checksums. Queue changes
    # while the follower fetches missing or outdated files, then stream
    # changes and track the bytes the follower acknowledges.
    class Server
      include FileIndex
      include Replicator
      Log = LavinMQ::Log.for "clustering.replication.server"

      @lock = Mutex.new(:unchecked)
      @fenced = BoolChannel.new(false)
      @broker_closing = Atomic(Bool).new(false)
      @sync_lock = Mutex.new(:unchecked)
      @followers = Array(Follower).new(4)
      # Connections from authenticated followers by address, from the moment
      # they authenticate, before they're registered (see #follower_address?)
      @follower_addresses = Hash(String, Int32).new(0)
      @password : String
      # The coordinator's ISR may list followers that haven't synced with this
      # leader, until #flush_isr commits the server's view
      @dirty_isr = true
      @id : Int32
      @config : Config
      # Maps relative paths to their MFile (for sparse, mmap-backed files) or
      # nil (for regular files where File.size is authoritative). MFile-backed
      # segments are sparse: ftruncate'd to capacity then appended from the
      # beginning, so we need mfile.size to know the real data length and
      # mfile.to_slice to read from the mmap. Full-sync paths always read from
      # disk via fresh File handles; only the append hot path reads the mmap.
      @file_index : Sync::Shared(Tuple(Hash(String, MFile?), Checksums))

      # ack_timeout, isr_retry_interval and sync_timeout are only lowered by specs
      def initialize(config : Config, @coordinator : Coordinator, @id : Int32,
                     @ack_timeout : Time::Span = Follower::ACK_TIMEOUT,
                     @isr_retry_interval : Time::Span = 0.5.seconds,
                     @sync_timeout : Time::Span = Follower::SYNC_WRITE_TIMEOUT)
        @config = config
        @data_dir = @config.data_dir
        @password = password
        # Before the broker starts writing, which invalidates them, and after
        # the replication client stored them
        checksums = Checksums.new(@data_dir).tap &.restore
        @file_index = Sync::Shared.new({Hash(String, MFile?).new, checksums}, :unchecked)
      end

      # Disconnects a follower that was removed from the cluster. It stays out
      # of the ISR and is refused when it reconnects.
      def drop_follower(id : Int32) : Nil
        follower = @lock.synchronize { @followers.find { |f| f.id == id } }
        return unless follower
        Log.warn { "Disconnecting follower id=#{id.to_s(36)}, it was removed from the cluster" }
        follower.close
      end

      def inspect(io : IO)
        io << "#<" << self.class << ": " << "@id=" << @id.to_s(36) << ">"
      end

      def clear
        @file_index.lock do |files, checksums|
          files.clear
          checksums.clear
        end
      end

      def register_file(path : String)
        path = strip_datadir path
        @file_index.lock do |files, checksums|
          files[path] = nil
          checksums.delete(path)
        end
      end

      def register_file(file : File)
        register_file file.path
      end

      def register_file(mfile : MFile)
        path = strip_datadir mfile.path
        @file_index.lock do |files, checksums|
          files[path] = mfile
          checksums.delete(path)
        end
      end

      def replace_file(path : String) # regular files, re-read from disk
        path = strip_datadir path
        @file_index.lock do |files, checksums|
          files[path] = nil
          checksums.delete(path)
        end
        each_follower do |f|
          f.replace(path)
          # The whole file was just resent; a synced baseline for it (captured
          # at this follower's join) no longer describes its content and would
          # wrongly skip appends at offsets below the old cut (e.g. after a
          # definitions compaction shrinks the file).
          f.forget_baseline(path)
        end
      end

      # Replace an mmap-backed file's entire content on all followers — used
      # after an in-place compaction (e.g. a stream's consumer_offsets file).
      # Unlike replace_file(path) the MFile stays registered, so the
      # zero-syscall append(path, pos, length) overload keeps working for later
      # writes, and the bytes are read from the mmap capped at mfile.size
      # (File.size would be the sparse ftruncate capacity, not the data length).
      def replace_file(mfile : MFile)
        path = strip_datadir mfile.path
        bytes = mfile.to_slice
        @file_index.lock do |files, checksums|
          files[path] = mfile
          checksums.delete(path)
        end
        each_follower do |f|
          f.replace(path, bytes)
          f.forget_baseline(path)
        end
      end

      # Replicate `length` bytes from `path` starting at `pos`. The bytes are
      # read from the registered MFile's mmap — zero syscalls. Callers must
      # have registered the path as an MFile first; for regular Files use the
      # `append(path, bytes)` overload instead.
      def append(path : String, pos : Int, length : Int)
        path = strip_datadir path
        mfile = @file_index.lock do |files, checksums|
          checksums.delete(path)
          files[path]?
        end
        raise ArgumentError.new("append(pos, length) requires an MFile-registered path: #{path}") unless mfile
        bytes = mfile.to_slice(pos.to_i64, length.to_i64)
        offset = pos.to_i64
        each_follower do |f|
          skip = f.already_synced(path, offset, bytes.size.to_i64)
          f.append(path, bytes[skip..]) if skip < bytes.size
        end
      end

      # Replicate a small in-memory integer (e.g. Schema::VERSION, ack
      # position). The follower writes it directly to its LZ4 stream — no
      # heap allocation. `offset` is where the value is written on the leader,
      # used to skip bytes a just-joined follower already got via full_sync.
      def append_value(path : String, value : UInt32 | Int32, offset : Int64)
        path = strip_datadir path
        @file_index.lock { |_files, checksums| checksums.delete(path) }
        size = sizeof(Int32).to_i64 # value is 4 bytes on the wire (Int32 or UInt32)
        each_follower do |f|
          case skip = f.already_synced(path, offset, size)
          when 0    then f.append(path, value)
          when size then next # entirely within the follower's full_sync snapshot
          else
            # A 4-byte value is written in a single call, so a cut inside it
            # shouldn't happen; stay byte-exact anyway and send the tail.
            buf = uninitialized UInt8[4]
            IO::ByteFormat::LittleEndian.encode(value, buf.to_slice)
            f.append(path, buf.to_slice[skip..])
          end
        end
      end

      # Replicate an in-memory byte buffer. Caller owns the buffer. See
      # append_value for `offset`.
      def append_bytes(path : String, bytes : Bytes, offset : Int64)
        path = strip_datadir path
        @file_index.lock { |_files, checksums| checksums.delete(path) }
        each_follower do |f|
          skip = f.already_synced(path, offset, bytes.bytesize.to_i64)
          f.append(path, bytes[skip..]) if skip < bytes.bytesize
        end
      end

      def delete_file(path : String)
        path = strip_datadir path
        @file_index.lock do |files, checksums|
          files.delete(path)
          checksums.delete(path)
        end
        each_follower do |f|
          f.delete(path)
          f.forget_baseline(path) # path may be reused by a future file
        end
      end

      def delete_dir(path : String)
        prefix = "#{strip_datadir path}/"
        deleted = @file_index.lock do |files, checksums|
          paths = files.keys.select!(&.starts_with?(prefix))
          paths.each do |p|
            files.delete(p)
            checksums.delete(p)
          end
          paths
        end
        each_follower do |f|
          deleted.each do |p|
            f.delete(p)
            f.forget_baseline(p)
          end
        end
      end

      def nr_of_files : Int32
        @file_index.shared { |files, _checksums| files.size }
      end

      # When `caps` is given (the last full_sync of a joining follower), each
      # file's hash is computed over only the first `caps[path]` bytes — the
      # cut the follower will be marked synced at. This excludes writes whose
      # replication dispatch hasn't happened yet (local write at
      # message_store.cr:339 races full_sync because it doesn't hold @lock), so
      # they are delivered incrementally instead of duplicated. Files absent
      # from `caps` are capped at 0 (delivered entirely via the stream).
      def files_with_hash(caps : Hash(String, Int64)? = nil, & : Tuple(String, Bytes) -> Nil)
        # Snapshot the index to allow safe iteration without holding the lock.
        # Files are read from disk via File handles (no MFile mmap reads), so
        # concurrent close of the MFile is harmless. For sparse MFile-backed
        # files, we cap the hash at mfile.size to match the follower's
        # contiguous (non-sparse) copy.
        snapshot = @file_index.shared { |files, _checksums| files.dup }
        sha1 = Digest::SHA1.new
        snapshot.each do |path, mfile|
          cap = caps ? caps[path]? || 0i64 : nil
          if cached_hash = cached_hash?(path, cap)
            yield({path, cached_hash})
          else
            filename = File.join(@data_dir, path)
            begin
              hashed_size = 0i64
              File.open(filename) do |f|
                size = mfile ? mfile.size : f.size.to_i64
                size = Math.min(size, cap) if cap
                hashed_size = size.to_i64
                sha1.update IO::Sized.new(f, size)
              end
              hash = sha1.final
              sha1.reset
              @file_index.lock { |_files, checksums| checksums.set(path, hash, hashed_size) } unless caps
              yield({path, hash})
            rescue File::NotFoundError
              next # File disappeared since we took the snapshot, just skip it.
            end
          end
        end
      end

      # Reuse a cached hash only when its recorded coverage fits: exactly
      # `cap` bytes for a capped pass, any coverage otherwise. Checking
      # a cap against the file's current size instead would race local writes
      # that haven't invalidated the cache yet.
      private def cached_hash?(path : String, cap : Int64?) : Bytes?
        @file_index.shared do |_files, checksums|
          if entry = checksums[path]?
            entry.hash if cap.nil? || entry.size == cap
          end
        end
      end

      # Yields the file (or nil if missing) along with its real data size in
      # bytes. For MFile-backed sparse files the size comes from mfile.size,
      # not from File.size which would be the capacity. `cap` (see
      # files_with_hash) limits the yielded size for a capped full_sync.
      def with_file(filename, cap : Int64? = nil, & : File?, Int64 -> _)
        # has_key? needed because a registered path with a nil MFile is
        # different from a path that's not in the index at all.
        has_key, mfile = @file_index.shared { |files, _checksums| {files.has_key?(filename), files[filename]?} }
        if has_key
          path = File.join(@data_dir, filename)
          begin
            File.open(path) do |f|
              f.read_buffering = false
              size = mfile ? mfile.size : f.size.to_i64
              size = Math.min(size, cap) if cap
              yield f, size
            end
          rescue File::NotFoundError
            yield nil, 0i64
          end
        else
          yield nil, 0i64
        end
      end

      # Snapshot the current logical size of every indexed file, using the same
      # size rule as full_sync (mfile.size for sparse MFiles, else File.size).
      # Captured at mark_synced to record the per-file cut a joining follower
      # received via full_sync. A live size may land *inside* a record that a
      # writer has written locally but not yet dispatched — that's fine: the
      # snapshot delivers the head bytes and Follower#already_synced makes the
      # later append stream only the tail. Callers hold @lock.
      private def snapshot_sizes : Hash(String, Int64)
        sizes = Hash(String, Int64).new
        @file_index.shared do |files, _checksums|
          files.each do |path, mfile|
            if mfile
              sizes[path] = mfile.size.to_i64
            else
              begin
                sizes[path] = File.size(File.join(@data_dir, path)).to_i64
              rescue File::NotFoundError
                next
              end
            end
          end
        end
        sizes
      end

      def followers : Array(Follower)
        @lock.synchronize do
          @followers.select(&.synced?) # select returns new array => thread safe
        end
      end

      def syncing_followers : Array(Follower)
        @lock.synchronize do
          @followers.reject(&.synced?) # select returns new array => thread safe
        end
      end

      private def streaming_followers : Array(Follower)
        @lock.synchronize do
          @followers.select(&.streaming?)
        end
      end

      private def confirm_followers : Array(Follower)
        @lock.synchronize do
          @followers.select(&.confirm_required?)
        end
      end

      def all_followers : Array(Follower)
        @lock.synchronize do
          @followers.dup # for thread safety
        end
      end

      def password : String
        @coordinator.password
      end

      # Serves a follower that connected to the runner's cluster listener
      def accept(socket : TCPSocket, header : Bytes? = nil) : Nil
        return socket.close if fenced?
        Fiber::ExecutionContext.default.spawn(name: "Replication follower") { handle_socket(socket, header) }
      end

      private def handle_socket(socket : TCPSocket, header : Bytes?)
        Log.context.set(follower: socket.remote_address.to_s)
        address = ConnectionInfo::IPAddress.unmap_ipv6(socket.remote_address.address)
        follower = Follower.new(socket, @data_dir, self)
        follower.authenticate!(@password, header)
        # Trust PROXY headers immediately after authentication, before another
        # follower's full sync can block this one on @sync_lock.
        add_follower_address(address)
        authenticated = true
        admitted = follower.accept! do |id|
          if id == @id
            Log.error { "Disconnecting follower with the clustering id of the leader" }
            false
          elsif !@coordinator.member?(id)
            Log.warn { "Refusing follower id=#{id.to_s(36)}, it is not a member of the cluster" }
            false
          else
            true
          end
        end
        return unless admitted
        add_follower(follower) || return
        sync_and_serve(follower)
      rescue AuthenticationError
        Log.warn { "Follower negotiation error" }
      rescue ex : InvalidStartHeaderError
        Log.warn { ex.message }
      rescue IO::EOFError
        Log.info { "Follower disconnected" }
      rescue ex : IO::Error
        Log.warn(exception: ex) { "Follower disonnected: #{ex.message}" }
      rescue Coordinator::StaleLeadership
        Log.info { "Not the leader anymore, disconnecting the follower" }
      ensure
        remove_follower_address(address) if authenticated && address
        follower.try &.close
        # No follower closed it if it was disconnected before there was one
        socket.close
      end

      private def add_follower(follower : Follower) : Bool
        @lock.synchronize do
          return false if fenced? # it would sync from files that aren't ours
          if stale_follower = @followers.find { |f| f.id == follower.id }
            Log.error { "Disconnecting stale follower with id #{follower.id.to_s(36)}" }
            @followers.delete(stale_follower)
            stale_follower.close
          end
          @followers << follower # Starts in Syncing state
          true
        end
      end

      # The replication and client listeners may be bound differently, one
      # dual-stack and one IPv4
      def follower_address?(address : String) : Bool
        address = ConnectionInfo::IPAddress.unmap_ipv6(address)
        @lock.synchronize { @follower_addresses.has_key?(address) }
      end

      private def add_follower_address(address : String) : Nil
        @lock.synchronize { @follower_addresses[address] += 1 }
      end

      private def remove_follower_address(address : String) : Nil
        @lock.synchronize do
          if (@follower_addresses[address] -= 1) <= 0
            @follower_addresses.delete(address)
          end
        end
      end

      # Full-sync an already-registered follower into the Synced state, then
      # serve its ack loop until it disconnects or is closed.
      private def sync_and_serve(follower : Follower) : Nil
        initial_sync_target = nil.as(Int64?)
        # Only allow one follower to do full sync at a time
        # The bandwidth between nodes should be very high, so
        # better with one fully synced than 2 partially synced followers
        # @sync_lock is always acquired before @lock to avoid deadlock
        @sync_lock.synchronize do
          follower.full_sync # sync the bulk
          @lock.synchronize do
            # Capture the per-file cut BEFORE the last sync and cap the sync to
            # it, so what full_sync sends equals the baseline exactly. A larger
            # mfile.size from an in-flight write (local write done, replication
            # dispatch still pending) is excluded here and delivered via the
            # stream instead of being duplicated — wholly, or just the record's
            # tail if the cut landed mid-record (Follower#already_synced).
            cut = snapshot_sizes
            follower.full_sync(cut) # sync the last, capped at the cut
            follower.write_timeout = @ack_timeout
            follower.capture_synced_baseline(cut)
            if follower.protocol_version < 2
              follower.mark_synced! # Change state to Synced
              update_isr
            else
              follower.mark_catching_up!
              follower.request_syncfs
              initial_sync_target = follower.sent_bytes
            end
          end
        end
        if target = initial_sync_target
          ack_done = follower.start_ack_loop(@ack_timeout, sync_timeout: @sync_timeout)
          return unless promote_to_isr(follower, target)
          ack_done.receive?
        else
          # Wait for follower to disconnect or be closed
          follower.ack_loop(@ack_timeout)
        end
      ensure
        # Stop ack_loop and flush_loop outside @lock (follower.close waits on @running).
        follower.close
        # Covers everything after registration, including a full_sync that
        # raised or an update_isr that failed right after mark_synced! — a
        # follower left in @followers as Synced with no ack_loop running
        # would hang every wait_for_confirm forever.
        @lock.synchronize do
          @followers.delete(follower)
          if follower.synced?
            # If the follower was behind (unacked replicated data) when it
            # dropped, it may be missing data that's about to be confirmed via
            # the surviving followers, so it must leave the ISR now rather
            # than lazily — otherwise it could be promoted on failover lacking
            # already-confirmed data. A caught-up follower (no lag) still has
            # everything confirmed so far, so we leave it in the ISR as a valid
            # failover candidate; the dirty ISR is flushed before the next
            # replicated durable operation returns (each_follower) and before
            # the next publish confirm (Persister), so nothing it lacks is
            # ever acknowledged while it remains listed.
            behind = follower.lag_in_bytes > 0
            @dirty_isr = true
            if behind
              begin
                update_isr # @dirty_isr stays set, so the lazy path retries on failure
              rescue Coordinator::StaleLeadership
                Log.debug { "Not the leader anymore, ISR not updated after follower id=#{follower.id.to_s(36)} disconnected" }
              rescue ex
                Log.warn(exception: ex) { "Failed to update ISR after follower id=#{follower.id.to_s(36)} disconnected" }
              end
            end
          end
        end
      end

      private def promote_to_isr(follower : Follower, initial_sync_target : Int64) : Bool
        return false unless follower.wait_for_ack(initial_sync_target)
        return false unless follower.wait_for_confirm
        barrier = @lock.synchronize do
          return false if fenced? || follower.dead? || !@followers.includes?(follower)
          follower.mark_joining!
          follower.sent_bytes
        end
        return false unless follower.wait_for_ack(barrier)
        @lock.synchronize do
          return false if fenced? || follower.dead? || !@followers.includes?(follower)
          follower.mark_synced!
          update_isr
        end
        true
      end

      private def update_isr
        ids = Set(Int32).new
        @followers.each do |f|
          # A dead follower may linger in @followers until its handler fiber
          # runs its cleanup; it must not re-enter the ISR meanwhile (flush_isr
          # races that cleanup when a confirm is pending).
          ids.add(f.id) if f.synced? && !f.dead? && @coordinator.member?(f.id)
        end
        ids.add(@id)
        # Closed, its followers were disconnected: they mustn't leave the ISR
        # for that, e.g. the target of a leadership handover
        raise_if_fenced
        Log.info { "In-sync replicas: #{ids.join(", ", &.to_s(36))}" }
        begin
          @coordinator.update_isr(ids)
        rescue ex : Coordinator::StaleLeadership
          @fenced.set(true)
          raise ex
        end
        @dirty_isr = false
      end

      private def raise_if_fenced : Nil
        raise Coordinator::StaleLeadership.new("Replication is fenced, nothing can be acknowledged") if fenced?
      end

      # True when the ISR last written to the coordinator may be stale (a
      # follower connected or disconnected since). Checked by the Persister
      # before sending publish confirms.
      def isr_dirty? : Bool
        @lock.synchronize { @dirty_isr }
      end

      # Commit the current ISR to the coordinator, retrying until it succeeds
      # or this node is no longer the leader (Coordinator::StaleLeadership is
      # raised then, the operation can't be acknowledged anymore).
      # Called before any durable operation is acknowledged when a synced
      # follower has disconnected — by each_follower after dispatching a
      # replicated change, and by the Persister before sending publish
      # confirms: the acknowledgment may only go out once the follower's
      # removal from the ISR is durable, otherwise a leader crash right after
      # the acknowledgment could elect that follower even though it lacks the
      # acknowledged data. Operations must stall rather than be acknowledged
      # against a stale ISR — if the coordinator stays unreachable the
      # leader's lease eventually expires and the process exits.
      def flush_isr : Nil
        loop do
          @lock.synchronize { update_isr }
          return
        rescue ex : Coordinator::StaleLeadership
          raise ex
        rescue ex
          Log.warn(exception: ex) { "Failed to update ISR, retrying" }
          sleep @isr_retry_interval
        end
      end

      # Block until every in-sync follower has acked everything replicated so
      # far, so a durable operation may be acknowledged to a client: once
      # this returns, every node the ISR lists as a failover candidate has the
      # operation durably on disk. Wait for all followers (no short-circuit)
      # — wait_for_confirm blocks until the follower acks or disconnects. A
      # follower that disconnected (wait_for_confirm == false, or it dropped
      # earlier and left the ISR dirty) may lack data that's about to be
      # acknowledged, so its removal must be committed to the coordinator
      # before this returns (see flush_isr).
      def request_fsync(paths : Enumerable(String)) : Nil
        return if paths.empty?
        relative = paths.map { |p| strip_datadir p }
        streaming_followers.each &.request_fsync(relative)
      end

      def request_syncfs : Nil
        streaming_followers.each &.request_syncfs
      end

      def fenced? : Bool
        @fenced.value
      end

      # Receives once fenced, e.g. when the coordinator said this node isn't
      # the leader anymore
      def when_fenced : Channel(Nil)
        @fenced.when_true
      end

      def broker_closing : Nil
        @broker_closing.set(true)
      end

      def wait_for_followers : Nil
        raise_if_fenced
        isr_dropped = false
        confirm_followers.each do |f|
          unless f.wait_for_confirm
            isr_dropped = true if f.synced?
          end
        end
        flush_isr if isr_dropped || isr_dirty?
        # Closed while waiting: what the followers didn't ack isn't replicated
        raise_if_fenced
      end

      def wait_for_acks(timeout : Time::Span) : Bool
        return false if fenced?
        acked = Channel(Nil).new(1)
        spawn(name: "Wait for follower acks") do
          followers.each &.wait_for_confirm # until acked or disconnected
          acked.send nil
        end
        select
        when acked.receive
          true
        when timeout(timeout)
          false
        end
      end

      # Fences without disconnecting the followers, for a process about to exit.
      # Doesn't take @lock: an ISR update holds it for as long as etcd doesn't answer.
      def stop_confirming : Nil
        @fenced.set(true)
      end

      # Disconnects the followers, so nothing more is confirmed, without
      # storing the checksums: later writes still change them, see #close
      def fence : Nil
        stop_confirming
        @lock.synchronize do
          @followers.each &.close
          @followers.clear
        end
        Fiber.yield # let follower fibers finish
      end

      def close
        fence
        @file_index.lock { |_files, checksums| checksums.store }
      end

      # Finish dispatch before flushing the ISR so coordinator failures cannot
      # leave gaps in follower files. Commit removals before acknowledging to
      # keep followers missing the write from winning an election.
      # Retry while leader. On leadership loss raise StaleLeadership unless
      # the broker is closing (see #broker_closing).
      private def each_follower(& : Follower -> Nil) : Nil
        # Nothing it replicates can be acknowledged, and the ISR may not be
        # ours to change anymore, e.g. the broker closing after leadership
        # was lost
        return if fenced?
        dirty = false
        broken = nil
        @lock.synchronize do
          @followers.each do |f|
            next unless f.streaming? # Performing a full sync
            yield f
          rescue IO::Error | Socket::Error
            Log.info { "Follower disconnected address=#{f.remote_address} id=#{f.id.to_s(36)}" }
            # Remove the dead follower inline: the lock is already held and
            # @lock guards every @followers mutation, so a Fiber.yield here
            # can't hand off to a removal path. The follower's handler fiber
            # ensure remains the safety net (its @followers.delete becomes a
            # no-op). A synced follower leaving dirties the ISR so it's
            # committed before this operation is acknowledged.
            (broken ||= Array(Follower).new) << f
            @dirty_isr = true if f.synced?
          end
          broken.try &.each { |f| @followers.delete(f) }
          dirty = @dirty_isr
        end
        broken.try &.each do |f|
          Fiber::ExecutionContext.default.spawn(name: "Close broken follower") { f.close }
        end
        return unless dirty
        begin
          flush_isr
        rescue ex : Coordinator::StaleLeadership
          # Fenced now, so nothing more is replicated or acknowledged
          raise ex unless @broker_closing.get
          Log.info { "Not the leader anymore, the rest of the broker's close isn't replicated" }
        end
      end

      private def strip_datadir(path : String) : String
        path[@data_dir.bytesize + 1..]
      end
    end
  end
end
