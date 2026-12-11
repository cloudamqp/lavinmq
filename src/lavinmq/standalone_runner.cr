require "./runner"

module LavinMQ
  class StandaloneRunner < Runner
    @service = Atomic(BrokerService?).new(nil)
    # Set before #shutdown reads the service, which #run stores before it
    # reads this, so the service is either not started or closed
    @shutting_down = Atomic(Bool).new(false)
    @stopped = Channel(Nil).new

    # *clients* are handed to the broker once it has started
    def initialize(@clients : ClientListeners)
    end

    def run(service : BrokerService) : Nil
      @service.set(service)
      unless @shutting_down.get
        if servers = service.start(nil)
          @clients.serve(*servers)
        end
        service.finish_startup
      end
      @stopped.receive?
    end

    def shutdown : Nil
      @shutting_down.set(true)
      @service.get.try &.close
    ensure
      @stopped.close
    end

    def cluster_admin : Clustering::ClusterAdmin?
    end

    def cluster_status : String?
    end

    def write_metrics(writer) : Nil
    end
  end
end
