require "./raft/node"

# What the cluster HTTP API needs from the builtin backend. The controller
# depends on this instead of RaftRunner: the runners require the broker
# service, which requires the HTTP server.
module LavinMQ::Clustering::ClusterAdmin
  abstract def node : Raft::Node
  abstract def transfer_leadership(target : String?, & : Raft::Transfer ->) : String?
end
