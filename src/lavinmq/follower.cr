require "./clustering/replication/client"

module LavinMQ
  # What a clustering runner tells about the leader while this node follows,
  # so that client connections reach it. See ClientListeners.
  abstract class Follower
    # Forwards client connections to *leader* from now on
    abstract def follow(leader : Clustering::Replication::Client::Leader) : Nil

    # There's no leader to forward to, e.g. during an election or once this
    # node leads: new connections wait until there's somewhere to go. Those
    # already forwarded stay connected.
    abstract def stop_following : Nil
  end
end
