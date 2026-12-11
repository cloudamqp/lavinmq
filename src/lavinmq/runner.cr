require "./broker_service"
require "./clustering/cluster_admin"

module LavinMQ
  # Decides when this node serves clients, and starts and closes the BrokerService
  # that does: StandaloneRunner right away, a clustering runner
  # (Clustering::Runner) once it leads.
  #
  # The Launcher calls #run in one fiber and #shutdown from another.
  abstract class Runner
    # Binds the ports the runner listens on itself, at startup, so that a
    # port in use stops the process before it joins a cluster
    def bind : Nil
    end

    # Starts *service* whenever this node is to serve, and stops it when it
    # stops leading. Returns once #shutdown has started, at the latest when
    # it gives up the node's role.
    abstract def run(service : BrokerService) : Nil

    # Shuts down gracefully, at most once: closes the service while this
    # node still has its role, so what closing writes is still replicated.
    # Then the node gives up its role, which makes #run return, and frees
    # what it holds for the broker, e.g. replication, whose checksums are
    # stored after the broker's last writes.
    abstract def shutdown : Nil

    # The cluster's membership and leadership, for the HTTP API, nil when
    # the runner has none to manage
    abstract def cluster_admin : Clustering::ClusterAdmin?

    # This node's view of the cluster, which the lavinmqctl socket answers
    # GET /api/cluster with while this node doesn't serve, see
    # HTTP::ControlSocket. Nil to answer as a follower.
    abstract def cluster_status : String?

    # Writes the runner's own metrics to every Prometheus scrape, whatever the
    # node's role, see HTTP::MetricsServer
    abstract def write_metrics(writer) : Nil
  end
end
