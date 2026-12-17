require "../controller"
require "../../clustering/cluster_admin"

module LavinMQ
  module HTTP
    # The builtin leader handles membership and transfer requests. Followers
    # forward them to the leader.
    class ClusterController < Controller
      def initialize(server : LavinMQ::Server, @cluster : Clustering::ClusterAdmin?)
        super(server)
      end

      private def register_routes
        get "/api/cluster" do |context, _params|
          refuse_unless_administrator(context, user(context))
          cluster = require_cluster(context)
          status = require_status(context, cluster)
          JSON.build(context.response) do |json|
            status.to_json(json)
          end
          context
        end

        delete "/api/cluster/members/:member" do |context, params|
          refuse_unless_administrator(context, user(context))
          cluster = require_cluster(context)
          member = params["member"]
          id = require_member(context, cluster, member)
          if error = cluster.node.remove_member(id)
            not_found(context, "#{member} is not a member of the cluster") if error.unknown_member?
            conflict(context, error.message)
          end
          context.response.status_code = 204
          context
        end

        post "/api/cluster/transfer-leadership" do |context, _params|
          refuse_unless_administrator(context, user(context))
          cluster = require_cluster(context)
          body = parse_body(context)
          # Absent or null is any caught-up voter, anything else must name one
          target = nil
          if (t = body["target"]?) && !t.raw.nil?
            target = t.as_s?.presence || bad_request(context, "target must be a cluster address or clustering id")
          end
          error = cluster.transfer_leadership(target) do |plan|
            # Complete the response before stopping the broker and this connection.
            context.response.status_code = 202
            {target: plan.address, node_id: plan.target.to_s(36), term: plan.term}.to_json(context.response)
            context.response.close
          end
          conflict(context, error) if error
          context
        end
      end

      private def require_cluster(context) : Clustering::ClusterAdmin
        if cluster = @cluster
          return cluster
        end
        if Config.instance.clustering?
          bad_request(context, "Requires the builtin clustering backend")
        else
          not_found(context, "Clustering is not enabled")
        end
      end

      private def require_status(context, cluster : Clustering::ClusterAdmin) : Clustering::Raft::Status
        status = cluster.node.status ||
                 halt(context, 503, {error: "service_unavailable", reason: "The cluster didn't answer in time, try again"})
        conflict(context, "This node is not the leader") unless status.role.leader?
        status
      end

      # The clustering id of the member `ref` (a clustering id or cluster address)
      # refers to.
      private def require_member(context, cluster : Clustering::ClusterAdmin, ref : String) : Int32
        status = require_status(context, cluster)
        status.resolve(ref) || not_found(context, "#{ref} is not a member of the cluster")
      end
    end
  end
end
