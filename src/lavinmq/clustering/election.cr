module LavinMQ::Clustering
  # Decides which node leads, and tells this node its role
  abstract class Election
    # This node leads in *term* and may serve
    record Lead, term : Int64
    # The leader at *uri* leads in *term*
    record Follow, uri : String, term : Int64
    # No leader that this node can serve as or follow, e.g. during an election
    record NoLeader, term : Int64

    alias Role = Lead | Follow | NoLeader
  end
end
