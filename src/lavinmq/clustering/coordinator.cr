module LavinMQ::Clustering
  # What Clustering::Replication::Server uses to write ISR and read/write the shared
  # replication secret.
  #
  # All methods are safe to call from any thread.
  module Coordinator
    # This node isn't the leader anymore, so it can't change the ISR. That's
    # final: the new leader decides the ISR from then on, so nothing waiting
    # for an ISR change may be acknowledged.
    class StaleLeadership < Exception
    end

    # Replace the ISR set wholesale with the given node ids.
    abstract def update_isr(synced_node_ids : Set(Int32)) : Nil

    # Read the cluster's shared replication secret, generating one if missing.
    abstract def password : String

    # Whether the node with this clustering id belongs to the cluster. Only
    # members may replicate from the leader and be in the ISR.
    def member?(node_id : Int32) : Bool
      true
    end
  end
end
