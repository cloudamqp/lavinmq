require "./runner"

module LavinMQ
  class StandaloneRunner < Runner
    @stopped = Channel(Nil).new

    def run(& : Clustering::Replication::Replicator? -> _)
      yield nil
      @stopped.receive?
    end

    def shutdown(& : -> _) : Nil
      yield
    ensure
      @stopped.close
    end

    def on_demote(&_block : Proc(Nil)? -> Bool) : Nil
    end

    def broker_started : Nil
    end

    def cluster_admin : Clustering::ClusterAdmin?
    end

    def cluster_status : String?
    end

    def write_metrics(writer) : Nil
    end
  end
end
