require "./spec_helper"
require "../src/lavinmq/memory_pressure_reclaimer"

private def stats(heap_size, free_bytes, bytes_since_gc)
  GC::Stats.new(heap_size: heap_size.to_u64, free_bytes: free_bytes.to_u64, unmapped_bytes: 0_u64,
    bytes_since_gc: bytes_since_gc.to_u64, total_bytes: 0_u64)
end

private def reclaimer(interval = 30, min_reclaim = 10)
  config = LavinMQ::Config.new
  config.memory_pressure_gc_interval = interval
  config.memory_pressure_gc_min_reclaim = min_reclaim
  {LavinMQ::MemoryPressureReclaimer.new(config), config}
end

describe LavinMQ::MemoryPressureReclaimer do
  it "collects when enough of the heap is reclaimable" do
    r, _ = reclaimer
    r.on_pressure(Time.instant, stats(1000, 60, 40)).should be_true
  end

  it "doesn't collect when too little of the heap is reclaimable" do
    r, _ = reclaimer
    r.on_pressure(Time.instant, stats(1000, 50, 49)).should be_false
  end

  it "doesn't start the interval when it skipped for too little to reclaim" do
    r, _ = reclaimer
    now = Time.instant
    r.on_pressure(now, stats(1000, 0, 0)).should be_false
    r.on_pressure(now + 1.second, stats(1000, 500, 0)).should be_true
  end

  it "collects at most once per interval" do
    r, _ = reclaimer
    now = Time.instant
    enough = stats(1000, 500, 0)
    r.on_pressure(now, enough).should be_true
    r.on_pressure(now + 1.second, enough).should be_false
    r.on_pressure(now + 29.seconds, enough).should be_false
    r.on_pressure(now + 30.seconds, enough).should be_true
  end

  it "follows limits changed in the config, as on a reload" do
    r, config = reclaimer
    now = Time.instant
    r.on_pressure(now, stats(1000, 500, 0)).should be_true
    config.memory_pressure_gc_interval = 60
    config.memory_pressure_gc_min_reclaim = 50
    r.on_pressure(now + 30.seconds, stats(1000, 500, 0)).should be_false
    r.on_pressure(now + 60.seconds, stats(1000, 400, 0)).should be_false
    r.on_pressure(now + 60.seconds, stats(1000, 500, 0)).should be_true
  end
end
