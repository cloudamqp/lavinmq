require "../controller"
require "../../runner"

module LavinMQ
  module HTTP
    # The builtin leader handles membership and transfer requests. Followers
    # forward them to the leader.
    class ClusterController < Controller
      def initialize(server : LavinMQ::Server, @runner : LavinMQ::Runner)
        super(server)
      end

      private def register_routes
        get "/api/cluster" do |context, _params|
          refuse_unless_administrator(context, user(context))
          status = require_status(context, require_node(context))
          JSON.build(context.response) do |json|
            status.to_json(json)
          end
          context
        end

        delete "/api/cluster/members/:member" do |context, params|
          refuse_unless_administrator(context, user(context))
          node = require_node(context)
          member = params["member"]
          id = require_member(context, node, member)
          if error = node.remove_member(id)
            not_found(context, "#{member} is not a member of the cluster") if error.unknown_member?
            conflict(context, error.message)
          end
          log_change(context, "cluster.remove-member", name: member)
          context.response.status_code = 204
          context
        end

        post "/api/cluster/transfer-leadership" do |context, _params|
          refuse_unless_administrator(context, user(context))
          require_node(context)
          body = parse_body(context)
          # Absent or null is any caught-up voter, anything else must name one
          target = nil
          if (t = body["target"]?) && !t.raw.nil?
            target = t.as_s?.presence || bad_request(context, "target must be a cluster address or clustering id")
          end
          error = @runner.transfer_leadership(target) do |plan|
            log_change(context, "cluster.transfer-leadership", target: target)
            # Complete the response before stopping the broker and this connection.
            context.response.status_code = 202
            plan.to_json(context.response)
            context.response.close
          end
          conflict(context, error) if error
          context
        end
      end

      private def require_node(context) : Clustering::Raft::Node
        if node = @runner.raft_node
          return node
        end
        if Config.instance.clustering?
          bad_request(context, "Requires the builtin clustering backend")
        else
          not_found(context, "Clustering is not enabled")
        end
      end

      private def require_status(context, node : Clustering::Raft::Node) : Clustering::Raft::Status
        status = node.status ||
                 halt(context, 503, {error: "service_unavailable", reason: "The cluster didn't answer in time, try again"})
        conflict(context, "This node is not the leader") unless status.role.leader?
        status
      end

      # The clustering id of the member `ref` (a clustering id or cluster address)
      # refers to.
      private def require_member(context, node : Clustering::Raft::Node, ref : String) : Int32
        status = require_status(context, node)
        status.resolve(ref) || not_found(context, "#{ref} is not a member of the cluster")
      end
    end
  end
end
