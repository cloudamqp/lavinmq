require "./clustering/replication/replicator"

module LavinMQ
  # Decides when this node serves clients: StandaloneRunner right away, a
  # clustering runner (Clustering::Runner) once it leads. The Launcher only
  # uses it through this.
  #
  # The Launcher calls #run in one fiber and #shutdown from another, then
  # #close once both have returned.
  abstract class Runner
    # Yields once this node is to start serving, with what the broker
    # replicates through, nil without clustering. Returns once #shutdown has
    # started, at the latest when it gives up the node's role.
    abstract def run(& : Clustering::Replication::Replicator? -> _)

    # Shuts down gracefully, at most once. The block closes what serves
    # clients, e.g. the listeners and the broker, while this node still has
    # its role, so what closing writes is still replicated. Then the node
    # gives up its role, which makes #run return.
    abstract def shutdown(& : -> _) : Nil

    # Called once the broker has started, before it accepts client connections
    abstract def broker_started : Nil

    # Frees what the runner holds for the broker, e.g. replication: its
    # checksums are stored after the broker's last writes. Called once,
    # after #shutdown and #run have returned.
    abstract def close : Nil

    # Writes the runner's own metrics to every Prometheus scrape, whatever the
    # node's role, see HTTP::MetricsServer
    abstract def write_metrics(writer) : Nil
  end
end
