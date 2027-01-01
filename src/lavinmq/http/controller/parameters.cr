require "../controller"
require "../../sortable_json"
require "../../shovel/store"

module LavinMQ
  module HTTP
    struct ParameterView
      include SortableJSON

      def initialize(@p : Parameter, @vhost : String?)
      end

      def details_tuple
        {
          name:      @p.parameter_name,
          value:     @p.value,
          component: @p.component_name,
          vhost:     @vhost,
        }
      end

      def search_match?(value : String) : Bool
        @p.parameter_name.includes? value
      end

      def search_match?(value : Regex) : Bool
        value === @p.parameter_name
      end
    end

    class ParametersController < Controller
      private def register_routes # ameba:disable Metrics/CyclomaticComplexity
        get "/api/parameters" do |context, _params|
          user = user(context)
          refuse_unless_policymaker(context, user)
          arr = vhosts(user).flat_map do |v|
            v.parameters.values.map { |p| map_parameter(v.name, p) }
          end
          page(context, arr)
        end

        get "/api/parameters/:component" do |context, params|
          user = user(context)
          refuse_unless_policymaker(context, user)
          component = params["component"]
          arr = vhosts(user).flat_map do |v|
            v.parameters.values
              .select { |p| p.component_name == component }
              .map { |p| map_parameter(v.name, p) }
          end
          page(context, arr)
        end

        get "/api/parameters/:component/:vhost" do |context, params|
          with_vhost(context, params) do |vhost|
            refuse_unless_policymaker(context, user(context), vhost)
            component = params["component"]
            arr = vhost.parameters.values
              .select { |p| p.component_name == component }
              .map { |p| map_parameter(vhost.name, p) }
            page(context, arr)
          end
        end

        get "/api/parameters/:component/:vhost/:name" do |context, params|
          with_vhost(context, params) do |vhost|
            refuse_unless_policymaker(context, user(context), vhost)
            component = params["component"]
            name = params["name"]
            param = param(context, vhost.parameters, {component, name})
            map_parameter(vhost.name, param).to_json(context.response.output)
          end
        end

        put "/api/parameters/:component/:vhost/:name" do |context, params|
          with_vhost(context, params) do |vhost|
            refuse_unless_policymaker(context, user(context), vhost)
            component = params["component"]
            name = params["name"]
            body = parse_body(context)
            value = body["value"]?
            unless value
              bad_request(context, "Field 'value' is required")
            end
            if component == "shovel"
              begin
                Shovel::Store.validate_config!(value, context.user)
              rescue ex : Shovel::ConfigError
                bad_request(context, ex.message)
              end
            end
            p = Parameter.new(component, name, value)
            is_update = vhost.parameters[{component, name}]?
            vhost.add_parameter(p)
            log_change(context, "parameter.set", vhost, component: component, name: name)
            context.response.status_code = is_update ? 204 : 201
          end
        end

        delete "/api/parameters/:component/:vhost/:name" do |context, params|
          with_vhost(context, params) do |vhost|
            refuse_unless_policymaker(context, user(context), vhost)
            component = params["component"]
            name = params["name"]
            param(context, vhost.parameters, {component, name})
            vhost.delete_parameter(component, name)
            log_change(context, "parameter.delete", vhost, component: component, name: name)
            context.response.status_code = 204
          end
        end

        get "/api/global-parameters" do |context, _params|
          refuse_unless_policymaker(context, user(context))
          page(context, @server.parameters.values.map { |p| map_parameter(nil, p) })
        end

        get "/api/global-parameters/:name" do |context, params|
          refuse_unless_policymaker(context, user(context))
          name = params["name"]
          param = param(context, @server.parameters, {nil, name})
          map_parameter(nil, param).to_json(context.response.output)
          context
        end

        put "/api/global-parameters/:name" do |context, params|
          refuse_unless_policymaker(context, user(context))
          name = params["name"]
          body = parse_body(context)
          value = body["value"]?
          unless value
            bad_request(context, "Field 'value' is required")
          end
          p = Parameter.new(nil, name, value)
          is_update = @server.parameters[{nil, name}]?
          @server.add_parameter(p)
          log_change(context, "global-parameter.set", name: name)
          context.response.status_code = is_update ? 204 : 201
          context
        end

        delete "/api/global-parameters/:name" do |context, params|
          refuse_unless_policymaker(context, user(context))
          name = params["name"]
          param(context, @server.parameters, {nil, name})
          @server.delete_parameter(nil, name)
          log_change(context, "global-parameter.delete", name: name)
          context.response.status_code = 204
          context
        end

        get "/api/policies" do |context, _params|
          user = user(context)
          refuse_unless_policymaker(context, user)
          arr = vhosts(user).flat_map(&.policies.values)
          page(context, arr)
        end

        get "/api/policies/:vhost" do |context, params|
          with_vhost(context, params) do |vhost|
            refuse_unless_policymaker(context, user(context), vhost)
            page(context, vhost.policies.values)
          end
        end

        get "/api/policies/:vhost/:name" do |context, params|
          with_vhost(context, params) do |vhost|
            refuse_unless_policymaker(context, user(context), vhost)
            name = params["name"]
            policy(context, name, vhost).to_json(context.response.output)
          end
        end

        put "/api/policies/:vhost/:name" do |context, params|
          with_vhost(context, params) do |vhost|
            refuse_unless_policymaker(context, user(context), vhost)
            name = params["name"]
            body = parse_body(context)
            pattern = body["pattern"]?.try &.as_s?
            definition = body["definition"]?.try &.as_h
            priority = body["priority"]?.try &.as_i? || 0
            apply_to = body["apply-to"]?.try &.as_s? || "all"
            unless pattern && definition
              bad_request(context, "Fields 'pattern' and 'definition' are required")
            end
            validate_policy_definition(context, definition)
            is_update = vhost.policies[name]?
            vhost.add_policy(name, pattern, apply_to, definition, priority.to_i8)
            log_change(context, "policy.set", vhost, name: name, pattern: pattern,
              "apply-to": apply_to, priority: priority, definition: definition.to_json)
            context.response.status_code = is_update ? 204 : 201
          end
        end

        delete "/api/policies/:vhost/:name" do |context, params|
          with_vhost(context, params) do |vhost|
            refuse_unless_policymaker(context, user(context), vhost)
            name = params["name"]
            policy(context, name, vhost)
            vhost.delete_policy(name)
            log_change(context, "policy.delete", vhost, name: name)
            context.response.status_code = 204
          end
        end

        get "/api/operator-policies" do |context, _params|
          user = user(context)
          refuse_unless_policymaker(context, user)
          arr = vhosts(user).flat_map(&.operator_policies.values)
          page(context, arr)
        end

        get "/api/operator-policies/:vhost" do |context, params|
          with_vhost(context, params) do |vhost|
            refuse_unless_policymaker(context, user(context), vhost)
            page(context, vhost.operator_policies.values)
          end
        end

        get "/api/operator-policies/:vhost/:name" do |context, params|
          with_vhost(context, params) do |vhost|
            refuse_unless_policymaker(context, user(context))
            name = params["name"]
            operator_policy(context, name, vhost).to_json(context.response.output)
          end
        end

        put "/api/operator-policies/:vhost/:name" do |context, params|
          with_vhost(context, params) do |vhost|
            refuse_unless_administrator(context, user(context))
            name = params["name"]
            body = parse_body(context)
            pattern = body["pattern"]?.try &.as_s?
            definition = body["definition"]?.try &.as_h
            priority = body["priority"]?.try &.as_i? || 0
            apply_to = body["apply-to"]?.try &.as_s? || "all"
            unless pattern && definition
              bad_request(context, "Fields 'pattern' and 'definition' are required")
            end
            definition.each_key do |k|
              bad_request(context, "Operator policy definition '#{k}' is not allowed") unless OperatorPolicy::ALLOWED_ARGUMENTS.includes?(k)
            end
            validate_policy_definition(context, definition)
            is_update = vhost.operator_policies[name]?
            vhost.add_operator_policy(name, pattern, apply_to, definition, priority.to_i8)
            log_change(context, "operator-policy.set", vhost, name: name, pattern: pattern,
              "apply-to": apply_to, priority: priority, definition: definition.to_json)
            context.response.status_code = is_update ? 204 : 201
          end
        end

        delete "/api/operator-policies/:vhost/:name" do |context, params|
          with_vhost(context, params) do |vhost|
            refuse_unless_administrator(context, user(context))
            name = params["name"]
            operator_policy(context, name, vhost)
            vhost.delete_operator_policy(name)
            log_change(context, "operator-policy.delete", vhost, name: name)
            context.response.status_code = 204
          end
        end
      end

      private def map_parameter(vhost, p)
        ParameterView.new(p, vhost)
      end

      private def param(context, parameters, id)
        parameters[id]? || not_found(context)
      end

      private def validate_policy_definition(context, definition)
        definition.each do |k, v|
          # Other keys are ignored when applied, e.g. RabbitMQ's ha-params
          next unless Policy::SUPPORTED_POLICIES.includes?(k)
          case k
          when "max-length", "max-length-bytes", "message-ttl", "expires", "delivery-limit"
            bad_request(context, "Policy definition '#{k}' should be of type Int") unless v.as_i64?
          when "delayed-retry-min", "delayed-retry-max"
            bad_request(context, "Policy definition '#{k}' should be an Int of at least 1") unless v.as_i64?.try &.>= 1
          when "delayed-retry-multiplier"
            bad_request(context, "Policy definition '#{k}' should be an Int between 1 and #{Int32::MAX}") unless v.as_i64?.try { |i| 1 <= i <= Int32::MAX }
          else
            bad_request(context, "Policy definition '#{k}' should be of type String") unless v.as_s?
          end
        end
      end

      private def policy(context, name, vhost)
        vhost.policies[name]? || not_found(context)
      end

      private def operator_policy(context, name, vhost)
        vhost.operator_policies[name]? || not_found(context)
      end
    end
  end
end
