require "./spec_helper"
require "../src/lavinmq/standalone_runner"

private class RecordingService < LavinMQ::BrokerService
  getter? started = false
  getter? closed = false

  def initialize
    super(*spec_service_args)
  end

  def start(replicator : LavinMQ::Clustering::Replication::Replicator?) : LavinMQ::ClientListeners::ProtocolServers?
    @started = true
    nil
  end

  def finish_startup : Nil
  end

  def stop_broker : Nil
  end

  def close : Nil
    @closed = true
  end
end

describe LavinMQ::StandaloneRunner do
  it "does not start the broker after shutdown" do
    runner = spec_runner
    service = RecordingService.new
    runner.shutdown(service)
    runner.run(service)
    service.closed?.should be_true
    service.started?.should be_false
  end

  it "starts the service immediately" do
    runner = spec_runner
    service = RecordingService.new
    spawn { runner.run(service) }
    Fiber.yield
    service.started?.should be_true
    runner.shutdown(service)
  end

  it "closes the service and returns from run on shutdown" do
    runner = spec_runner
    service = RecordingService.new
    stopped = false
    spawn do
      runner.run(service)
      stopped = true
    end
    Fiber.yield
    stopped.should be_false
    runner.shutdown(service)
    Fiber.yield
    service.closed?.should be_true
    stopped.should be_true
  end
end
