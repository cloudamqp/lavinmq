require "./runner"

module LavinMQ
  class StandaloneRunner < Runner
    @shutdown_done = Channel(Nil).new

    def run(service : BrokerService) : Nil
      return if @shutdown_done.closed?
      service.start(nil)
      @shutdown_done.receive?
    end

    def shutdown(service : BrokerService) : Nil
      service.close
    ensure
      @shutdown_done.close
    end
  end
end
