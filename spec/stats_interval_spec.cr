require "./spec_helper"

module LavinMQ
  private class IntervalProbe
    include Stats
    rate_stats({"x"})

    def bump(n : UInt64)
      @x_count.add(n)
    end

    def x_rate
      current_stats_details[:x_details][:rate]
    end
  end

  describe Server do
    describe "#update_system_metrics" do
      it "yields finite rates with sub-second stats_interval" do
        with_stats_interval(500) do
          with_amqp_server do |s|
            s.update_system_metrics(nil)
            s.update_system_metrics(nil)
            {s.user_time_log, s.sys_time_log, s.blocks_out_log, s.blocks_in_log}.each do |log|
              log.each &.finite?.should be_true
            end
          end
        end
      end
    end
  end

  describe Server do
    it "spans the time since the previous tick when a reload shortens the interval meanwhile" do
      with_stats_interval(1000) do
        with_amqp_server do |s|
          vhost = s.vhosts["/"]
          with_channel(s) do |ch|
            q = ch.queue("slept")
            ticks = s.stats_ticks
            wait_for { s.stats_ticks > ticks } # the loop is in its 1 s sleep
            LavinMQ::Config.instance.stats_interval = 30
            3.times { q.publish_confirm "m" }
            size = vhost.stats_details[:publish_details][:log].size
            wait_for { vhost.stats_details[:publish_details][:log].size > size }
            # Three messages over the second it slept; the 30 ms ticks after it log 0
            rate = vhost.stats_details[:publish_details][:log][size]
            rate.should be > 0.0
            rate.should be < 10.0 # over the 30 ms a reload set it would be 100
          end
        end
      end
    end

    it "ends its stats loop on close without waiting out the interval" do
      loops = -> { fibers = [] of Fiber; Fiber.list { |f| fibers << f if f.name == "Server#stats_loop" }; fibers }
      before = loops.call
      with_stats_interval(3_600_000) do
        with_amqp_server do |s|
          wait_for { s.stats_ticks > 0 }
          stats_fiber = (loops.call - before).first
          s.close
          wait_for { stats_fiber.dead? }
        end
      end
    end

    it "keeps checking free disk space while out of file descriptors" do
      with_stats_interval(50) do
        with_amqp_server do |s|
          # The stats loop opens a file when it starts
          wait_for { s.stats_ticks > 0 }
          without_free_file_descriptors do
            # Publishers are stopped when the disk is about to fill up
            size = s.disk_free_log.size
            wait_for(timeout: 5.seconds) { s.disk_free_log.size > size }
          end
          size = s.rss_log.size
          wait_for { s.rss_log.size > size }
        end
      end
    end
  end

  describe Stats do
    describe "#update_rates" do
      [1, 50, 250, 500, 999, 1000, 5000, 30_000].each do |ms|
        it "yields finite rates with stats_interval=#{ms}ms" do
          with_stats_interval(ms) do
            p = IntervalProbe.new
            p.update_rates
            p.x_rate.finite?.should be_true
            p.x_rate.should eq 0.0
            p.bump(1234_u64)
            p.update_rates
            p.x_rate.finite?.should be_true
            p.x_rate.should be > 0.0
          end
        end
      end

      it "reports events-per-second independent of the sampling interval" do
        {500 => 100.0, 1000 => 50.0, 5000 => 10.0}.each do |ms, expected|
          with_stats_interval(ms) do
            p = IntervalProbe.new
            p.update_rates
            p.bump(50_u64)
            p.update_rates
            p.x_rate.should eq expected
          end
        end
      end
    end
  end
end
