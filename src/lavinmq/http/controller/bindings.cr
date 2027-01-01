require "base64"
require "uri"
require "./queues"
require "./exchanges"
require "../binding_helpers"
require "../controller"

module LavinMQ
  module HTTP
    class BindingsController < Controller
      include BindingHelpers
      include QueueHelpers
      include ExchangeHelpers

      # ameba:disable Metrics/CyclomaticComplexity
      private def register_routes
        get "/api/bindings" do |context, _params|
          itr = vhosts(user(context)).flat_map { |v| bindings(v) }
          page(context, itr)
        end

        get "/api/bindings/:vhost" do |context, params|
          with_vhost(context, params) do |vhost|
            refuse_unless_management(context, user(context), vhost)
            page(context, bindings(vhost))
          end
        end

        get "/api/bindings/:vhost/e/:name/q/:queue" do |context, params|
          with_vhost(context, params) do |vhost|
            refuse_unless_management(context, user(context), vhost)
            e = exchange(context, params, vhost)
            q = find_queue(context, params, vhost, "queue")
            # `e` is the virtual exchange type, so `bindings_details` may be either an
            # AMQP or MQTT array; collect into one array so the default binding can be prepended.
            arr = Array(AMQP::BindingDetails | MQTT::SubscriptionDetails).new
            e.bindings_details.each { |db| arr << db if db.destination == q }
            if e.default_exchange?
              binding_key = AMQP::BindingKey.new(q.name)
              arr.unshift(AMQP::BindingDetails.new("", q.vhost.name, binding_key, q))
            end
            page(context, arr)
          end
        end

        post "/api/bindings/:vhost/e/:name/q/:queue" do |context, params|
          with_vhost(context, params) do |vhost|
            refuse_unless_management(context, user(context), vhost)
            e = exchange(context, params, vhost)
            q = find_queue(context, params, vhost, "queue")
            user = user(context)
            if !user.can_read?(vhost.name, e.name)
              access_refused(context, "User doesn't have read permissions to exchange '#{e.name}'")
            elsif !user.can_write?(vhost.name, q.name)
              access_refused(context, "User doesn't have write permissions to queue '#{q.name}'")
            elsif e.default_exchange?
              access_refused(context, "Not allowed to bind to the default exchange")
            elsif q.internal?
              access_refused(context, "Queue '#{q.name}' is an internal queue")
            end
            body = parse_body(context)
            routing_key = body["routing_key"]?.try(&.as_s?) ||
                          body["routingKey"]?.try(&.as_s?)
            arguments = (args = body["arguments"]?.try(&.as_h?)) ? AMQP::Table.new(args) : AMQP::Table.new
            unless routing_key
              bad_request(context, "Field 'routing_key' is required")
            end
            ok = e.vhost.bind_queue(q.name, e.name, routing_key, arguments)
            if ok
              log_change(context, "queue.bind", vhost, queue: q.name, exchange: e.name,
                "binding-key": routing_key, arguments: binding_arguments(arguments))
            end
            props = AMQP::BindingKey.new(routing_key, arguments).properties_key
            context.response.headers["Location"] = q.name + "/" + props
            context.response.status_code = 201
            Log.debug do
              binding = binding_for_props(context, e, q, props)
              "exchange '#{e.name}' bound to queue '#{q.name}' with key '#{binding}' #{ok}"
            end
          end
        end

        get "/api/bindings/:vhost/e/:name/q/:queue/:props" do |context, params|
          with_vhost(context, params) do |vhost|
            refuse_unless_management(context, user(context), vhost)
            e = exchange(context, params, vhost)
            q = find_queue(context, params, vhost, "queue")
            props = params["props"]
            binding_for_props(context, e, q, props).to_json(context.response.output)
          end
        end

        delete "/api/bindings/:vhost/e/:name/q/:queue/*props" do |context, params|
          with_vhost(context, params) do |vhost|
            refuse_unless_management(context, user(context), vhost)
            e = exchange(context, params, vhost)
            q = find_queue(context, params, vhost, "queue")
            user = user(context)
            if !user.can_read?(vhost.name, e.name)
              access_refused(context, "User doesn't have read permissions to exchange '#{e.name}'")
            elsif !user.can_write?(vhost.name, q.name)
              access_refused(context, "User doesn't have write permissions to queue '#{q.name}'")
            elsif e.default_exchange?
              access_refused(context, "Not allowed to unbind from the default exchange")
            end
            props = params["props"]
            found = false
            e.bindings_details.each do |binding|
              next unless binding.destination == q && binding.binding_key.properties_key == props
              arguments = binding.arguments || AMQP::Table.new
              if vhost.unbind_queue(q.name, e.name, binding.routing_key, arguments)
                log_change(context, "queue.unbind", vhost, queue: q.name, exchange: e.name,
                  "binding-key": binding.routing_key, arguments: binding_arguments(arguments))
              end
              found = true
              Log.debug do
                "exchange '#{e.name}' unbound from queue '#{q.name}' with " \
                " key '#{binding.routing_key}'"
              end
              break
            end
            context.response.status_code = found ? 204 : 404
          end
        end

        get "/api/bindings/:vhost/e/:name/e/:destination" do |context, params|
          with_vhost(context, params) do |vhost|
            refuse_unless_management(context, user(context), vhost)
            source = exchange(context, params, vhost)
            destination = exchange(context, params, vhost, "destination")
            arr = source.bindings_details.select { |bd| bd.destination == destination }
            page(context, arr)
          end
        end

        post "/api/bindings/:vhost/e/:name/e/:destination" do |context, params|
          with_vhost(context, params) do |vhost|
            refuse_unless_management(context, user(context), vhost)
            source = exchange(context, params, vhost)
            destination = exchange(context, params, vhost, "destination")
            user = user(context)
            if !user.can_read?(vhost.name, source.name)
              access_refused(context, "User doesn't have read permissions to exchange '#{source.name}'")
            elsif !user.can_write?(vhost.name, destination.name)
              access_refused(context, "User doesn't have write permissions to exchange '#{destination.name}'")
            elsif source.default_exchange? || destination.default_exchange?
              access_refused(context, "Not allowed to bind to the default exchange")
            elsif destination.internal?
              bad_request(context, "Not allowed to bind to an internal exchange")
            end
            body = parse_body(context)
            routing_key = body["routing_key"]?.try(&.as_s?) ||
                          body["routingKey"]?.try(&.as_s?)
            arguments = (args = body["arguments"]?.try(&.as_h?)) ? AMQP::Table.new(args) : AMQP::Table.new
            unless routing_key
              bad_request(context, "Field 'routing_key' is required")
            end
            if source.vhost.bind_exchange(destination.name, source.name, routing_key, arguments)
              log_change(context, "exchange.bind", vhost, destination: destination.name, source: source.name,
                "binding-key": routing_key, arguments: binding_arguments(arguments))
            end
            props = AMQP::BindingKey.new(routing_key, arguments).properties_key
            context.response.headers["Location"] = context.request.path + "/" + props
            context.response.status_code = 201
          end
        end

        get "/api/bindings/:vhost/e/:name/e/:destination/:props" do |context, params|
          with_vhost(context, params) do |vhost|
            refuse_unless_management(context, user(context), vhost)
            source = exchange(context, params, vhost)
            destination = exchange(context, params, vhost, "destination")
            props = params["props"]
            binding = binding_for_props(context, source, destination, props)
            binding.to_json(context.response.output)
          end
        end

        delete "/api/bindings/:vhost/e/:name/e/:destination/*props" do |context, params|
          with_vhost(context, params) do |vhost|
            refuse_unless_management(context, user(context), vhost)
            source = exchange(context, params, vhost)
            destination = exchange(context, params, vhost, "destination")
            user = user(context)
            if !user.can_read?(vhost.name, source.name)
              access_refused(context, "User doesn't have read permissions to exchange '#{source.name}'")
            elsif !user.can_write?(vhost.name, destination.name)
              access_refused(context, "User doesn't have write permissions to queue '#{destination.name}'")
            elsif source.default_exchange? || destination.default_exchange?
              access_refused(context, "Not allowed to unbind from the default exchange")
            elsif destination.internal?
              bad_request(context, "Not allowed to unbind from an internal exchange")
            end
            props = params["props"]
            found = false
            source.bindings_details.each do |binding|
              next unless binding.destination == destination &&
                          binding.binding_key.properties_key == props
              arguments = binding.arguments || AMQP::Table.new
              if vhost.unbind_exchange(destination.name, source.name, binding.routing_key, arguments)
                log_change(context, "exchange.unbind", vhost, destination: destination.name, source: source.name,
                  "binding-key": binding.routing_key, arguments: binding_arguments(arguments))
              end
              found = true
              break
            end
            context.response.status_code = found ? 204 : 404
          end
        end

        get "/api/exchanges/:vhost/:name/bindings/source" do |context, params|
          with_vhost(context, params) do |vhost|
            refuse_unless_management(context, user(context), vhost)
            e = exchange(context, params, vhost)
            page(context, e.bindings_details)
          end
        end

        get "/api/exchanges/:vhost/:name/bindings/destination" do |context, params|
          with_vhost(context, params) do |vhost|
            refuse_unless_management(context, user(context), vhost)
            e = exchange(context, params, vhost)
            arr = bindings(e.vhost).select { |b| b.destination.name == e.name }
            page(context, arr)
          end
        end
      end

      private def binding_arguments(arguments : AMQP::Table) : String?
        arguments.to_json unless arguments.empty?
      end
    end
  end
end
