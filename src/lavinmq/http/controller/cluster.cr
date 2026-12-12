require "../controller"
require "../../clustering/cluster_admin"

module LavinMQ
  module HTTP
    # Operator API for a cluster that keeps its own membership (the raft
    # backend, see Clustering::ClusterAdmin): the membership and leadership
    # transfer. The requests are handled by the leader, a follower proxies
    # them to it.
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

        post "/api/cluster/members" do |context, _params|
          refuse_unless_administrator(context, user(context))
          cluster = require_cluster(context)
          body = parse_body(context)
          address = body["address"]?.try(&.as_s?).presence || bad_request(context, "Field 'address' is required")
          address = Config.coordination_address(address)
          if error = Config.coordination_address_error(address)
            bad_request(context, "address '#{address}' #{error}")
          end
          if raw = body["node_id"]?
            id = raw.as_s?.try(&.to_i?(36)) || bad_request(context, "Invalid node_id")
          end
          change(context, cluster.add_learner(address, id), 201, address)
          context
        end

        post "/api/cluster/members/:member/promote" do |context, params|
          refuse_unless_administrator(context, user(context))
          cluster = require_cluster(context)
          member = params["member"]
          id = require_member(context, cluster, member)
          change(context, cluster.promote(id), 200, member)
          context
        end

        delete "/api/cluster/members/:member" do |context, params|
          refuse_unless_administrator(context, user(context))
          cluster = require_cluster(context)
          member = params["member"]
          id = require_member(context, cluster, member)
          change(context, cluster.remove_member(id), 204, member)
          context
        end

        post "/api/cluster/transfer-leadership" do |context, _params|
          refuse_unless_administrator(context, user(context))
          cluster = require_cluster(context)
          body = parse_body(context)
          # Absent or null is any caught up voter, anything else must name one
          target = nil
          if (t = body["target"]?) && !t.raw.nil?
            target = t.as_s?.presence || bad_request(context, "target must be a coordination address or clustering id")
          end
          case plan = cluster.request_transfer(target)
          in Clustering::ClusterAdmin::Transfer
            # The leader stops serving, including this connection, so the
            # response has to be complete before that.
            begin
              context.response.status_code = 202
              {target: plan.address, node_id: plan.target.to_s(36), term: plan.term}.to_json(context.response)
              context.response.close
            ensure
              # The transfer is claimed, so it has to proceed even if the
              # client went away, or no later transfer could be requested
              cluster.schedule_transfer(plan)
            end
          in String
            conflict(context, plan)
          end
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
        status = cluster.status ||
                 halt(context, 503, {error: "service_unavailable", reason: "The cluster didn't answer in time, try again"})
        conflict(context, "This node is not the leader") unless status.role.leader?
        status
      end

      # The clustering id of the member `ref` (a clustering id or coordination address)
      # refers to.
      private def require_member(context, cluster : Clustering::ClusterAdmin, ref : String) : Int32
        status = require_status(context, cluster)
        Clustering::ClusterAdmin.resolve(status, ref) || not_found(context, "#{ref} is not a member of the cluster")
      end

      private def change(context, error : Clustering::Raft::MembershipError?, success : Int32, member : String) : Nil
        if error
          case error
          in .unknown_member?
            not_found(context, "#{member} is not a member of the cluster")
          in .lost?
            conflict(context, "#{error.message}, check the cluster status")
          in .unreachable?
            conflict(context, "Couldn't reach #{member}, start it first")
          in .not_leader?, .not_serving?, .pending?, .already_member?, .not_learner?,
             .is_leader?, .not_in_isr?, .not_caught_up?, .address_in_use?
            conflict(context, error.message)
          end
        end
        context.response.status_code = success
      end
    end
  end
end
