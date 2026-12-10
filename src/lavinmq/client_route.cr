require "./clustering/replication/client"

module LavinMQ
  # Where a clustering runner sends client connections while this node
  # doesn't serve them itself. See ClientListeners.
  abstract class ClientRoute
    # Forwards client connections to *leader* from now on
    abstract def forward(leader : Clustering::Replication::Client::Leader) : Nil

    # New connections wait in the listen backlog until there's somewhere to
    # go, e.g. during an election or while this node starts to serve
    abstract def hold : Nil
  end
end
