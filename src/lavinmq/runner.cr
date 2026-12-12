require "./broker_service"
require "./clustering/cluster_admin"

module LavinMQ
  # Launcher calls #bind once, then #run on the main fiber. A signal
  # handler can call #shutdown from another fiber even before #run starts.
  abstract class Runner
    # Bind any backend-specific ports before joining the cluster.
    def bind : Nil
    end

    # Start the broker immediately in standalone mode or whenever this node
    # leads. Return once shutdown is under way, possibly before it completes.
    abstract def run(service : BrokerService) : Nil

    # Close the broker while this node still owns its role so its final
    # writes are replicated. Then relinquish leadership and close the
    # replicator to store the checksums of the final broker state.
    abstract def shutdown(service : BrokerService) : Nil

    # Cluster administration is available only with the builtin backend.
    def cluster_admin : Clustering::ClusterAdmin?
    end

    # The local view for GET /api/cluster over the control socket while
    # the broker is offline. With no local view, use the usual 503 response.
    def cluster_status : String?
    end

    def bootstrap_cluster(use_existing_data : Bool) : String?
      "Requires the builtin clustering backend"
    end

    def join_cluster(address : String, learner : Bool, timeout : Time::Span) : String?
      "Requires the builtin clustering backend"
    end

    # Backend metrics are available throughout the process lifetime.
    def write_metrics(writer) : Nil
    end
  end
end
