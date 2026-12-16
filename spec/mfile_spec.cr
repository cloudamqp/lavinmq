require "spec"
require "../src/lavinmq/mfile"
require "wait_group"

describe MFile do
  it "can be double closed" do
    file = File.tempfile "mfile_spec"
    file.sync = true
    begin
      file.puts "foobar" # can't mmap empty file
      mfile = MFile.new file.path
      mfile.close
      mfile.close
    ensure
      file.delete
    end
  end

  describe "leases" do
    it "unmaps on close only when the last lease is released" do
      path = File.tempname("mfile_spec")
      begin
        mfile = MFile.new(path, 4096)
        mfile.write "hello".to_slice
        slice = mfile.to_slice
        mfile.lease
        mfile.lease
        mfile.close
        mfile.closed?.should be_false
        # Truncated right away, the deferred unmap won't truncate
        File.size(path).should eq 5
        String.new(slice).should eq "hello"
        mfile.release_lease
        mfile.closed?.should be_false
        mfile.release_lease
        mfile.closed?.should be_true
      ensure
        File.delete?(path)
      end
    end

    it "doesn't truncate when the last lease is released" do
      path = File.tempname("mfile_spec")
      begin
        mfile = MFile.new(path, 4096)
        mfile.write "hello".to_slice
        mfile.lease
        mfile.close
        # Opened again and written to before the lease is released
        File.open(path, "a", &.print(" world"))
        mfile.release_lease
        mfile.closed?.should be_true
        File.read(path).should eq "hello world"
      ensure
        File.delete?(path)
      end
    end
  end

  describe "#unmap" do
    it "keeps the file open and maps it again on the next access" do
      path = File.tempname("mfile_spec")
      begin
        mfile = MFile.new(path, 4096)
        mfile.write "hello".to_slice
        mapped = MFile.mmap_count
        mfile.unmapped?.should be_false
        mfile.unmap.should be_true
        mfile.unmapped?.should be_true
        mfile.mapped?.should be_false
        mfile.closed?.should be_false
        MFile.mmap_count.should eq mapped - 1
        mfile.unmap.should be_true # already unmapped
        MFile.mmap_count.should eq mapped - 1
        # Not truncated to its size as on close
        File.size(path).should eq 4096
        String.new(mfile.to_slice).should eq "hello"
        mfile.mapped?.should be_true
        MFile.mmap_count.should eq mapped
        # Appends where it left off
        mfile.unmap.should be_true
        mfile.write " world".to_slice
        mfile.close
        File.read(path).should eq "hello world"
      ensure
        File.delete?(path)
      end
    end

    it "keeps the read position" do
      path = File.tempname("mfile_spec")
      begin
        mfile = MFile.new(path, 4096)
        mfile.write "hello".to_slice
        mfile.read_byte.should eq 'h'.ord
        mfile.unmap.should be_true
        mfile.read_byte.should eq 'e'.ord
        mfile.close
      ensure
        File.delete?(path)
      end
    end

    it "maps a read only file again" do
      path = File.tempname("mfile_spec")
      begin
        File.write(path, "hello")
        mfile = MFile.new(path)
        mfile.unmap.should be_true
        String.new(mfile.to_slice).should eq "hello"
        mfile.close
        File.read(path).should eq "hello"
      ensure
        File.delete?(path)
      end
    end

    it "keeps the mapping while it's leased" do
      path = File.tempname("mfile_spec")
      begin
        mfile = MFile.new(path, 4096)
        mfile.write "hello".to_slice
        slice = mfile.to_slice
        mfile.lease
        mfile.unmap.should be_false
        mfile.mapped?.should be_true
        String.new(slice).should eq "hello"
        mfile.release_lease
        mfile.unmap.should be_true
        mfile.close
      ensure
        File.delete?(path)
      end
    end

    it "maps a deleted file again, from its file descriptor" do
      path = File.tempname("mfile_spec")
      mfile = MFile.new(path, 4096)
      mfile.write "hello".to_slice
      mfile.delete
      mfile.unmap.should be_true
      mfile.fsync # nothing to persist
      mfile.unmapped?.should be_true
      String.new(mfile.to_slice).should eq "hello"
      mfile.write " world".to_slice
      mfile.unmap.should be_true
      String.new(mfile.to_slice).should eq "hello world"
      mfile.close
    end

    it "maps a renamed file again" do
      path = File.tempname("mfile_spec")
      renamed = "#{path}.renamed"
      begin
        mfile = MFile.new(path, 4096)
        mfile.write "hello".to_slice
        mfile.unmap.should be_true
        mfile.rename(renamed)
        String.new(mfile.to_slice).should eq "hello"
        mfile.close
        File.read(renamed).should eq "hello"
      ensure
        File.delete?(path)
        File.delete?(renamed) if renamed
      end
    end

    it "doesn't unmap a closed file" do
      path = File.tempname("mfile_spec")
      begin
        mfile = MFile.new(path, 4096)
        mfile.close
        mfile.unmap.should be_false
      ensure
        File.delete?(path)
      end
    end

    {% if flag?(:linux) %}
      it "holds one file descriptor until it's closed, mapped or not" do
        path = File.tempname("mfile_spec")
        # Descriptors of this process that are open on the file
        open_fds = -> do
          Dir.children("/proc/self/fd").count do |fd|
            File.readlink("/proc/self/fd/#{fd}") == path
          rescue File::Error
            false # closed since it was listed
          end
        end
        begin
          mfile = MFile.new(path, 4096)
          open_fds.call.should eq 1
          mfile.unmap.should be_true
          mfile.to_slice
          open_fds.call.should eq 1
          mfile.lease
          mfile.close
          open_fds.call.should eq 1
          mfile.release_lease
          open_fds.call.should eq 0
          # A file that can't be mapped doesn't leave its descriptor open
          File.write(path, "")
          expect_raises(RuntimeError, /mmap/) { MFile.new(path) }
          open_fds.call.should eq 0
        ensure
          File.delete?(path)
        end
      end
    {% end %}

    it "truncates to its size when closed while unmapped" do
      path = File.tempname("mfile_spec")
      begin
        mfile = MFile.new(path, 4096)
        mfile.write "hello".to_slice
        mapped = MFile.mmap_count
        mfile.unmap.should be_true
        mfile.close
        mfile.closed?.should be_true
        MFile.mmap_count.should eq mapped - 1 # not counted down twice
        File.size(path).should eq 5
        expect_raises(IO::Error, /Closed/) { mfile.to_slice }
      ensure
        File.delete?(path)
      end
    end

    it "can be truncated while unmapped and maps the new capacity" do
      path = File.tempname("mfile_spec")
      begin
        mfile = MFile.new(path, 8192)
        mfile.write "hello".to_slice
        mfile.unmap.should be_true
        mfile.truncate(4096)
        mfile.mapped?.should be_false
        mfile.capacity.should eq 4096
        File.size(path).should eq 4096
        String.new(mfile.to_slice).should eq "hello"
        mfile.close
      ensure
        File.delete?(path)
      end
    end

    it "fsyncs and flushes without mapping the file" do
      path = File.tempname("mfile_spec")
      begin
        mfile = MFile.new(path, 4096)
        mfile.write "hello".to_slice
        mfile.unmap.should be_true
        mfile.fsync
        mfile.flush
        mfile.mapped?.should be_false
        File.open(path, &.read_string(5)).should eq "hello"
        mfile.close
      ensure
        File.delete?(path)
      end
    end

    it "isn't mapped by dontneed or by an access pattern, which the next mapping gets" do
      path = File.tempname("mfile_spec")
      begin
        mfile = MFile.new(path, 4096)
        mfile.write "hello".to_slice
        mfile.advise(MFile::Advice::Sequential)
        mfile.unmap.should be_true
        mfile.dontneed
        mfile.mapped?.should be_false
        mfile.advise(MFile::Advice::Random)
        mfile.mapped?.should be_false
        String.new(mfile.to_slice).should eq "hello"
        {% if flag?(:linux) %}
          smaps = File.read_lines("/proc/self/smaps")
          flags = smaps.skip_while { |l| !l.ends_with?(path) }.find!(&.starts_with?("VmFlags:")).split
          flags.should contain "rr"
          flags.should_not contain "sr"
          flags.should contain "dd" # not in core dumps, as when first mapped
        {% end %}
        mfile.unmap.should be_true
        mfile.advise(MFile::Advice::WillNeed)
        mfile.mapped?.should be_true
        mfile.close
      ensure
        File.delete?(path)
      end
    end

    it "is mapped once by threads that access it at the same time" do
      path = File.tempname("mfile_spec")
      begin
        mfile = MFile.new(path, 4096)
        mfile.write "hello".to_slice
        mapped = MFile.mmap_count
        failed = Atomic(Int32).new(0)
        ctx = Fiber::ExecutionContext::Parallel.new("mfile-remap", 4)
        200.times do
          mfile.unmap.should be_true
          wg = WaitGroup.new(4)
          4.times do
            ctx.spawn do
              failed.add(1) unless String.new(mfile.to_slice) == "hello"
            rescue
              failed.add(1)
            ensure
              wg.done
            end
          end
          wg.wait
          MFile.mmap_count.should eq mapped
        end
        failed.get.should eq 0
        mfile.close
      ensure
        File.delete?(path)
      end
    end
  end

  it "can be read" do
    file = File.tempfile "mfile_spec"
    file.print "hello world"
    file.flush
    begin
      MFile.open(file.path) do |mfile|
        buf = Bytes.new(6)
        cnt = mfile.read(buf)
        String.new(buf[0, cnt]).should eq "hello "
        cnt = mfile.read(buf)
        String.new(buf[0, cnt]).should eq "world"
      end
    ensure
      file.delete
    end
  end

  describe "#write_at" do
    it "overwrites written bytes and integers of any size without moving the size" do
      path = File.tempname("mfile_spec")
      begin
        MFile.open(path, 4096) do |mfile|
          mfile.write Bytes.new(16, 0xff_u8)
          mfile.write_at(0, 0x0102030405060708_i64, IO::ByteFormat::BigEndian)
          mfile.write_at(8, 0x0a0b_u16, IO::ByteFormat::BigEndian)
          mfile.write_at(12, Bytes[1, 2])
          mfile.size.should eq 16
          mfile.to_slice.should eq Bytes[1, 2, 3, 4, 5, 6, 7, 8, 0x0a, 0x0b, 0xff, 0xff, 1, 2, 0xff, 0xff]
        end
      ensure
        File.delete?(path)
      end
    end

    it "raises instead of writing past the size" do
      path = File.tempname("mfile_spec")
      begin
        MFile.open(path, 4096) do |mfile|
          mfile.write Bytes.new(8)
          expect_raises(IO::EOFError) { mfile.write_at(4, 1_i64) }
          expect_raises(IO::EOFError) { mfile.write_at(7, Bytes[1, 2]) }
        end
      ensure
        File.delete?(path)
      end
    end
  end

  it "reads one byte at a time" do
    file = File.tempfile "mfile_spec"
    file.print "ab"
    file.flush
    begin
      MFile.open(file.path) do |mfile|
        mfile.read_byte.should eq 'a'.ord
        mfile.pos.should eq 1
        mfile.read_byte.should eq 'b'.ord
        mfile.read_byte.should be_nil
        mfile.pos.should eq 2
      end
    ensure
      file.delete
    end
  end

  describe "madvise chunking" do
    # madvise(MADV_DONTNEED) over PMD_SIZE or more lets the kernel reclaim the
    # page table and flush at the wrong address on Linux 7.0.0-rc1 through
    # 7.1.8 (CVE-2026-74674). The kernel check is `>=`, so exactly PMD_SIZE
    # triggers it too: measured on arm64, 2 MiB chunks storm, 1 MiB chunks do
    # not.
    it "derives PMD_SIZE from the running page size" do
      page_size = LibC.sysconf(LibC::SC_PAGESIZE)
      MFile::PMD_SIZE.should eq(page_size.to_i64 * (page_size // 8))
    end

    it "keeps the DontNeed chunk strictly below PMD_SIZE" do
      MFile::DONTNEED_CHUNK_SIZE.should be < MFile::PMD_SIZE
    end

    it "leaves at most one page of headroom, so the chunk is as large as it can be" do
      page_size = LibC.sysconf(LibC::SC_PAGESIZE)
      (MFile::PMD_SIZE - MFile::DONTNEED_CHUNK_SIZE).should eq page_size
    end
  end

  it "keeps its contents readable after dontneed over several chunks" do
    file = File.tempfile "mfile_spec"
    capacity = MFile::DONTNEED_CHUNK_SIZE * 2 + 4096
    begin
      MFile.open(file.path, capacity) do |mfile|
        mfile.write "hello world".to_slice
        mfile.dontneed
        mfile.pos = 0
        buf = Bytes.new(11)
        mfile.read(buf)
        String.new(buf).should eq "hello world"
      end
    ensure
      file.delete
    end
  end

  it "tracks mmap count" do
    file = File.tempfile "mfile_spec"
    file.print "test"
    file.flush
    begin
      count_before = MFile.mmap_count
      mfile = MFile.new file.path
      MFile.mmap_count.should eq(count_before + 1)
      mfile.close
      MFile.mmap_count.should eq(count_before)
    ensure
      file.delete
    end
  end

  describe "sync bookkeeping" do
    it "reports whether it created the file, once" do
      path = File.tempname("mfile_spec")
      begin
        mfile = MFile.new(path, 4096)
        mfile.take_created!.should be_true
        mfile.take_created!.should be_false
        mfile.close
        reopened = MFile.new(path, 4096)
        reopened.take_created!.should be_false
        reopened.close
      ensure
        File.delete?(path)
      end
    end

    it "dedupes the needs msync mark until cleared" do
      path = File.tempname("mfile_spec")
      begin
        MFile.open(path, 4096) do |mfile|
          mfile.mark_needs_msync!.should be_false
          mfile.mark_needs_msync!.should be_true
          mfile.clear_needs_msync!
          mfile.mark_needs_msync!.should be_false
        end
      ensure
        File.delete?(path)
      end
    end

    it "fsyncs written data, also after being closed" do
      path = File.tempname("mfile_spec")
      begin
        mfile = MFile.new(path, 4096)
        mfile.write "hello".to_slice
        mfile.fsync
        mfile.close
        mfile.fsync
        File.read(path).should eq "hello"
      ensure
        File.delete?(path)
      end
    end

    it "skips the fsync of a deleted file" do
      path = File.tempname("mfile_spec")
      mfile = MFile.new(path, 4096)
      mfile.write "hello".to_slice
      mfile.delete
      mfile.close
      mfile.fsync
    end
  end
end

describe MFile do
  describe "#allocated_size" do
    it "is what a sparse file occupies, not its size" do
      path = File.tempname("mfile_spec")
      begin
        File.write(path, "hello")
        File.open(path, "r+", &.truncate(1 << 20))
        mfile = MFile.new(path)
        mfile.size.should eq 1 << 20
        mfile.allocated_size.should be >= 5
        mfile.allocated_size.should be < 1 << 20
        mfile.close
      ensure
        File.delete?(path)
      end
    end
  end
end
