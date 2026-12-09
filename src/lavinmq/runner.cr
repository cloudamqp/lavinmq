require "./clustering/replication/replicator"
require "./clustering/cluster_admin"

module LavinMQ
  # Decides when this node serves clients: StandaloneRunner right away, a
  # clustering runner (Clustering::Runner) whenever it leads. The Launcher only
  # uses it through this.
  #
  # The Launcher calls #run in one fiber and #shutdown from another.
  abstract class Runner
    # Yields whenever this node is to start serving, with what the broker
    # replicates through, nil without clustering. Returns once #shutdown has
    # started, at the latest when it gives up the node's role.
    abstract def run(& : Clustering::Replication::Replicator? -> _)

    # Shuts down gracefully, at most once. The block closes what serves
    # clients, e.g. the listeners and the broker, while this node still has
    # its role, so what closing writes is still replicated. Then the node
    # gives up its role, which makes #run return, and frees what it holds
    # for the broker, e.g. replication, whose checksums are stored after the
    # broker's last writes.
    abstract def shutdown(& : -> _) : Nil

    # How the Launcher stops serving when this node stops leading, while the
    # process keeps running, see Clustering::Runner#on_demote
    abstract def on_demote(&block : Proc(Nil)? -> Bool) : Nil

    # Called once the broker has started, before it accepts client connections
    abstract def broker_started : Nil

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
