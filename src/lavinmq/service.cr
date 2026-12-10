require "./clustering/replication/replicator"

module LavinMQ
  # What a Runner starts when this node is to serve clients, stops when it
  # stops leading, and closes when it shuts down, see BrokerService
  abstract class Service
    # Starts serving clients, with what the broker replicates through, nil
    # without clustering
    abstract def start(replicator : Clustering::Replication::Replicator?) : Nil

    # Hands client connections to the started broker
    abstract def accept_clients : Nil

    # Stops serving clients and closes the broker, which can be started
    # again. Raises if the broker didn't close. Does nothing once closed.
    abstract def stop : Nil

    # Stops serving clients and closes the broker for good, once a startup
    # under way is done. It doesn't start again.
    abstract def close : Nil
  end
end
