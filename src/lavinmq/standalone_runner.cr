require "./runner"

module LavinMQ
  class StandaloneRunner < Runner
    @service = Atomic(Service?).new(nil)
    @stopped = Channel(Nil).new

    def run(service : Service) : Nil
      @service.set(service)
      service.start(nil)
      service.accept_clients
      @stopped.receive?
    end

    def shutdown : Nil
      @service.get.try &.close
    ensure
      @stopped.close
    end

    def write_metrics(writer) : Nil
    end
  end
end
