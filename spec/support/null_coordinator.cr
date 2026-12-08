require "../../src/lavinmq/clustering/coordinator"

class NullCoordinator < LavinMQ::Clustering::Coordinator
  def update_isr(synced_node_ids : Set(Int32)) : Nil
  end

  def password : LavinMQ::Secret
    LavinMQ::Secret.new("null-coordinator-secret")
  end
end
