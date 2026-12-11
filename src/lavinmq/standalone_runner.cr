require "./runner"

module LavinMQ
  class StandaloneRunner < Runner
    @shutdown_done = Channel(Nil).new

    def initialize(@client_listeners : ClientListeners)
    end

    def run(service : BrokerService) : Nil
      return if @shutdown_done.closed?
      if servers = service.start(nil)
        @client_listeners.serve(*servers)
      end
      service.finish_startup
      @shutdown_done.receive?
    end

    def shutdown(service : BrokerService) : Nil
      service.close
    ensure
      @shutdown_done.close
    end
  end
end
