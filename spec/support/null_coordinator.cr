require "../../src/lavinmq/clustering/coordinator"

class NullCoordinator
  include LavinMQ::Clustering::Coordinator

  def update_isr(synced_node_ids : Set(Int32)) : Nil
  end

  def password : String
    "null-coordinator-secret"
  end
end

# Rejects every ISR write, as when this node isn't the leader anymore
class StaleCoordinator
  include LavinMQ::Clustering::Coordinator

  def update_isr(synced_node_ids : Set(Int32)) : Nil
    raise LavinMQ::Clustering::Coordinator::StaleLeadership.new("Not the leader (spec)")
  end

  def password : String
    "stale-coordinator-secret"
  end
end
