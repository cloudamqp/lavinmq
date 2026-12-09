require "./spec_helper"
require "../src/lavinmq/memory_pressure_reclaimer"

# Stubs the collection with a fixed pause
private class FakeReclaimer < LavinMQ::MemoryPressureReclaimer
  property pause = 1.millisecond

  protected def collect : Time::Span
    @pause
  end
end

private def stats(free_bytes, bytes_since_gc = 0)
  GC::Stats.new(heap_size: 2_u64 * 1024**3, free_bytes: free_bytes.to_u64, unmapped_bytes: 0_u64,
    bytes_since_gc: bytes_since_gc.to_u64, total_bytes: 0_u64)
end

private def reclaimer(max_pause = 5, min_reclaim = 64_i64 * 1024**2)
  config = LavinMQ::Config.new
  config.memory_pressure_gc_max_pause = max_pause
  config.memory_pressure_gc_min_reclaim = min_reclaim
  {FakeReclaimer.new(config), config}
end

describe LavinMQ::MemoryPressureReclaimer do
  it "collects when enough of the heap is reclaimable" do
    r, _ = reclaimer
    r.on_pressure(Time.instant, stats(100 * 1024**2, 90 * 1024**2)).should be_true
  end

  it "doesn't collect when too little of the heap is reclaimable" do
    r, _ = reclaimer
    r.on_pressure(Time.instant, stats(32 * 1024**2)).should be_false
  end

  it "doesn't wait after a skip for too little to reclaim" do
    r, _ = reclaimer
    now = Time.instant
    r.on_pressure(now, stats(0)).should be_false
    r.on_pressure(now + 1.millisecond, stats(100 * 1024**2)).should be_true
  end

  it "keeps the time stopped to the max pause share" do
    r, _ = reclaimer(max_pause: 5)
    r.pause = 3.seconds
    now = Time.instant
    enough = stats(100 * 1024**2)
    r.on_pressure(now, enough).should be_true
    r.on_pressure(now + 59.seconds, enough).should be_false
    r.on_pressure(now + 60.seconds, enough).should be_true
  end

  it "collects on every event when pauses are short" do
    r, _ = reclaimer(max_pause: 5)
    r.pause = 10.milliseconds
    now = Time.instant
    enough = stats(100 * 1024**2)
    r.on_pressure(now, enough).should be_true
    r.on_pressure(now + 2.seconds, enough).should be_true
    r.on_pressure(now + 4.seconds, enough).should be_true
  end

  it "never collects with a max pause of 0" do
    r, _ = reclaimer(max_pause: 0)
    r.on_pressure(Time.instant, stats(1024**3)).should be_false
  end

  it "follows settings changed in the config, as on a reload" do
    r, config = reclaimer(max_pause: 5)
    r.pause = 3.seconds
    now = Time.instant
    r.on_pressure(now, stats(100 * 1024**2)).should be_true
    config.memory_pressure_gc_max_pause = 10
    config.memory_pressure_gc_min_reclaim = 200_i64 * 1024**2
    r.on_pressure(now + 30.seconds, stats(100 * 1024**2)).should be_false
    r.on_pressure(now + 30.seconds, stats(200 * 1024**2)).should be_true
  end
end
