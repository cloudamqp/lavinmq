require "./broker_service"
require "./clustering/raft/node"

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

    # Replicate final broker writes before relinquishing leadership, then close
    # the replicator to save checksums.
    abstract def shutdown(service : BrokerService) : Nil

    # The local view for GET /api/cluster over the control socket while
    # the broker is offline. With no local view, use the usual 503 response.
    def cluster_status : String?
    end

    def bootstrap_cluster(use_existing_data : Bool) : String?
      "Requires the builtin clustering backend"
    end

    def join_cluster(address : String, timeout : Time::Span) : String?
      "Requires the builtin clustering backend"
    end

    # The builtin backend's Raft node, for the cluster API. Nil with the etcd
    # backend and without clustering.
    def raft_node : Clustering::Raft::Node?
    end

    # Validate and claim a leadership transfer. Yields it before the handover
    # so HTTP callers can respond first.
    def transfer_leadership(target : String? = nil, & : Clustering::Raft::Transfer ->) : String?
      "Requires the builtin clustering backend"
    end

    # Backend metrics are available throughout the process lifetime.
    def write_metrics(writer) : Nil
    end
  end
end
