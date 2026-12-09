require "./service"

module LavinMQ
  # Decides when this node serves clients, and starts and closes the Service
  # that does: StandaloneRunner right away, a clustering runner
  # (Clustering::Runner) once it leads.
  #
  # The Launcher calls #run in one fiber and #shutdown from another.
  abstract class Runner
    # Starts *service* whenever this node is to serve, and stops it when it
    # stops leading. Returns once #shutdown has started, at the latest when
    # it gives up the node's role.
    abstract def run(service : Service) : Nil

    # Shuts down gracefully, at most once: closes the service while this
    # node still has its role, so what closing writes is still replicated.
    # Then the node gives up its role, which makes #run return, and frees
    # what it holds for the broker, e.g. replication, whose checksums are
    # stored after the broker's last writes.
    abstract def shutdown : Nil

    # Writes the runner's own metrics to every Prometheus scrape, whatever the
    # node's role, see HTTP::MetricsServer
    abstract def write_metrics(writer) : Nil
  end
end
