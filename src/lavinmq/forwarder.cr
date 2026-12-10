require "./clustering/replication/client"

module LavinMQ
  # What a clustering runner starts while this node follows, so that client
  # connections reach the leader, and stops when there's no leader to
  # forward to, e.g. during an election or once this node leads. See
  # ClientForwarder.
  abstract class Forwarder
    # Forwards client connections to *leader* from now on
    abstract def start(leader : Clustering::Replication::Client::Leader) : Nil

    # Stops forwarding new connections, which wait until there's somewhere
    # to go. Those already forwarded stay connected.
    abstract def stop : Nil
  end
end
