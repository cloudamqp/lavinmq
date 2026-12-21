require "../spec_helper"
require "../../src/lavinmq/clustering/replication/checksums"

describe LavinMQ::Clustering::Replication::Checksums do
  it "persists an appended hash immediately, before any store/close" do
    with_datadir do |data_dir|
      checksums = LavinMQ::Clustering::Replication::Checksums.new(data_dir)
      hash = Digest::SHA1.digest("hello")
      checksums.append("queue1/msgs.0000000001", hash, 5i64)

      path = File.join(data_dir, "checksums.sha1")
      File.exists?(path).should be_true
      File.read(path).should eq "#{hash.hexstring} 5 *queue1/msgs.0000000001\n"
    end
  end

  it "restores appended hashes once, then discards them (one-shot)" do
    with_datadir do |data_dir|
      hash = Digest::SHA1.digest("hello")
      written = LavinMQ::Clustering::Replication::Checksums.new(data_dir)
      written.append("queue1/msgs.0000000001", hash, 5i64)

      restored = LavinMQ::Clustering::Replication::Checksums.new(data_dir)
      restored.restore
      restored["queue1/msgs.0000000001"]?.should eq LavinMQ::Clustering::Replication::Checksums::Entry.new(hash, 5i64)

      # one-shot: the on-disk copy is discarded after restore, so a stale hash
      # can't outlive a 2nd crash before a clean store rewrites it.
      File.size(File.join(data_dir, "checksums.sha1")).should eq 0
      again = LavinMQ::Clustering::Replication::Checksums.new(data_dir)
      again.restore
      again["queue1/msgs.0000000001"]?.should be_nil
    end
  end

  it "rewrites a clean snapshot on store" do
    with_datadir do |data_dir|
      checksums = LavinMQ::Clustering::Replication::Checksums.new(data_dir)
      checksums.append("a", Digest::SHA1.digest("a"), 1i64)
      checksums.append("b", Digest::SHA1.digest("b"), 1i64)
      checksums.store

      lines = File.read(File.join(data_dir, "checksums.sha1")).lines
      lines.size.should eq checksums.size
      lines.each(&.should(match(/^[0-9a-f]{40} \d+ \*/)))
      # No torn temp file left behind by the atomic rename.
      File.exists?(File.join(data_dir, "checksums.sha1.tmp")).should be_false
    end
  end

  it "keeps persisting via append after a store rewrite" do
    with_datadir do |data_dir|
      checksums = LavinMQ::Clustering::Replication::Checksums.new(data_dir)
      checksums.append("a", Digest::SHA1.digest("a"), 1i64)
      checksums.store # rewrites and adopts the new handle
      checksums.append("b", Digest::SHA1.digest("b"), 1i64)

      restored = LavinMQ::Clustering::Replication::Checksums.new(data_dir)
      restored.restore
      restored["a"]?.should eq LavinMQ::Clustering::Replication::Checksums::Entry.new(Digest::SHA1.digest("a"), 1i64)
      restored["b"]?.should eq LavinMQ::Clustering::Replication::Checksums::Entry.new(Digest::SHA1.digest("b"), 1i64)
    end
  end

  it "persists and restores the covered size" do
    with_datadir do |data_dir|
      hash = Digest::SHA1.digest("hello")
      written = LavinMQ::Clustering::Replication::Checksums.new(data_dir)
      written.append("q/msgs.0000000001", hash, 5i64)

      restored = LavinMQ::Clustering::Replication::Checksums.new(data_dir)
      restored.restore
      restored["q/msgs.0000000001"]?.should eq LavinMQ::Clustering::Replication::Checksums::Entry.new(hash, 5i64)
    end
  end

  it "keeps covered sizes across a store rewrite" do
    with_datadir do |data_dir|
      hash = Digest::SHA1.digest("hello")
      checksums = LavinMQ::Clustering::Replication::Checksums.new(data_dir)
      checksums.set("q/msgs.0000000001", hash, 5i64)
      checksums.store

      restored = LavinMQ::Clustering::Replication::Checksums.new(data_dir)
      restored.restore
      restored["q/msgs.0000000001"]?.should eq LavinMQ::Clustering::Replication::Checksums::Entry.new(hash, 5i64)
    end
  end

  it "drops old-format entries without a covered size on restore" do
    with_datadir do |data_dir|
      hash = Digest::SHA1.digest("hello")
      File.write File.join(data_dir, "checksums.sha1"), "#{hash.hexstring} *q/msgs.0000000001\n"

      checksums = LavinMQ::Clustering::Replication::Checksums.new(data_dir)
      checksums.restore
      checksums["q/msgs.0000000001"]?.should be_nil
    end
  end
end
