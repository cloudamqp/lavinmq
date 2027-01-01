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
        mfile.closed?.should be_false
        MFile.mmap_count.should eq mapped - 1
        mfile.unmap.should be_true # already unmapped
        MFile.mmap_count.should eq mapped - 1
        File.size(path).should eq 4096
        String.new(mfile.to_slice).should eq "hello"
        mfile.unmapped?.should be_false
        MFile.mmap_count.should eq mapped
        mfile.unmap.should be_true
        mfile.write " world".to_slice
        mfile.close
        File.read(path).should eq "hello world"
      ensure
        File.delete?(path)
      end
    end

    it "keeps the read position and remaps read only files" do
      path = File.tempname("mfile_spec")
      begin
        File.write(path, "hello")
        mfile = MFile.new(path)
        mfile.read_byte.should eq 'h'.ord
        mfile.unmap.should be_true
        mfile.read_byte.should eq 'e'.ord
        mfile.close
      ensure
        File.delete?(path)
      end
    end

    it "keeps the mapping while leased" do
      path = File.tempname("mfile_spec")
      begin
        mfile = MFile.new(path, 4096)
        mfile.write "hello".to_slice
        slice = mfile.to_slice
        mfile.lease
        mfile.unmap.should be_false
        mfile.unmapped?.should be_false
        String.new(slice).should eq "hello"
        mfile.release_lease
        mfile.unmap.should be_true
        mfile.close
      ensure
        File.delete?(path)
      end
    end

    it "keeps a deleted durable file mapped and raises if removed or shrunk while unmapped" do
      path = File.tempname("mfile_spec")
      begin
        mfile = MFile.new(path, 4096)
        mfile.write "hello".to_slice
        mfile.delete
        mfile.unmap.should be_false
        mfile.unmapped?.should be_false
        mfile.close

        mfile = MFile.new(path, 4096)
        mfile.write "hello".to_slice
        mfile.unmap.should be_true
        File.open(path, "r+", &.truncate(16))
        expect_raises(IO::Error, /shrank/) { mfile.to_slice }
        mfile.unmapped?.should be_true
        File.delete(path)
        expect_raises(File::Error) { mfile.to_slice }
        mfile.close
      ensure
        File.delete?(path)
      end
    end

    it "remaps an unlinked file via its retained fd and closes the fd on close or mmap failure" do
      path = File.tempname("mfile_spec")
      open_fds = -> do
        Dir.children("/proc/self/fd").count do |fd|
          File.readlink("/proc/self/fd/#{fd}").starts_with?(path)
        rescue File::Error
          false
        end
      end
      begin
        mfile = MFile.new(path, 4096, unlinked: true)
        File.exists?(path).should be_false
        {% if flag?(:linux) %} open_fds.call.should eq 1 {% end %}
        mfile.write "hello".to_slice
        mfile.unmap.should be_true
        mfile.fsync # no-op for deleted file
        mfile.unmapped?.should be_true
        {% if flag?(:linux) %} open_fds.call.should eq 1 {% end %}
        String.new(mfile.to_slice).should eq "hello"
        mfile.write " world".to_slice
        mfile.unmap.should be_true
        String.new(mfile.to_slice).should eq "hello world"
        mfile.lease
        mfile.close
        {% if flag?(:linux) %} open_fds.call.should eq 1 {% end %}
        mfile.release_lease
        {% if flag?(:linux) %} open_fds.call.should eq 0 {% end %}

        {% if flag?(:linux) %}
          # Durable files hold 0 FDs mapped or unmapped
          durable = MFile.new(path, 4096)
          open_fds.call.should eq 0
          durable.unmap.should be_true
          open_fds.call.should eq 0
          String.new(durable.to_slice).should eq ""
          open_fds.call.should eq 0
          durable.close

          # A file whose mmap fails doesn't leak its descriptor
          File.write(path, "")
          expect_raises(IO::Error, /mmap/) { MFile.new(path, unlinked: true) }
          open_fds.call.should eq 0
        {% end %}
      ensure
        File.delete?(path)
      end
    end

    it "maps a renamed file again, truncates, fsyncs, flushes, and closes while unmapped" do
      path = File.tempname("mfile_spec")
      renamed = "#{path}.renamed"
      begin
        mfile = MFile.new(path, 8192)
        mfile.write "hello".to_slice
        mfile.unmap.should be_true
        mfile.rename(renamed)
        mfile.truncate(4096)
        mfile.unmapped?.should be_true
        mfile.capacity.should eq 4096
        File.size(renamed).should eq 4096
        mfile.fsync
        mfile.flush
        mfile.unmapped?.should be_true
        String.new(mfile.to_slice).should eq "hello"
        mapped = MFile.mmap_count
        mfile.unmap.should be_true
        mfile.close
        mfile.closed?.should be_true
        MFile.mmap_count.should eq mapped - 1
        File.size(renamed).should eq 5
        expect_raises(IO::Error, /Closed/) { mfile.to_slice }
        expect_raises(IO::Error, /Closed/) { mfile.advise(MFile::Advice::Normal) }
        mfile.unmap.should be_false
      ensure
        File.delete?(path)
        File.delete?(renamed)
      end
    end

    {% if flag?(:linux) %}
      it "resets advice to random on unmap and advise does not mark used" do
        path = File.tempname("mfile_spec")
        flags = -> do
          smaps = File.read_lines("/proc/self/smaps")
          smaps.skip_while { |l| !l.ends_with?(path) }.find!(&.starts_with?("VmFlags:")).split
        end
        begin
          mfile = MFile.new(path, 4096)
          mfile.write "hello".to_slice
          mfile.unmap(if_unused: true).should be_false
          mfile.unmapped?.should be_false
          flags.call.should contain "rr"
          flags.call.should contain "dd"
          mfile.advise(MFile::Advice::Sequential)
          mfile.advice.sequential?.should be_true
          flags.call.should contain "sr"
          mfile.unmap(if_unused: true).should be_true
          mfile.unmapped?.should be_true
          mfile.advice.random?.should be_true

          mfile.advise(MFile::Advice::Sequential)
          mfile.unmapped?.should be_false
          mfile.advice.sequential?.should be_true
          flags.call.should contain "sr"
          mfile.unmap(if_unused: true).should be_true
          mfile.unmapped?.should be_true
          mfile.advice.random?.should be_true

          String.new(mfile.to_slice).should eq "hello"
          flags.call.should contain "rr"
          flags.call.should_not contain "sr"
          flags.call.should contain "dd"
          mfile.close
        ensure
          File.delete?(path)
        end
      end
    {% end %}

    it "is mapped once by threads accessing it concurrently" do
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
