require "uri"
require "../controller"
require "../binding_helpers"

module LavinMQ
  module HTTP
    module ExchangeHelpers
      private def exchange(context, params, vhost, key = "name")
        name = params[key]
        name = "" if name == "amq.default"
        e = vhost.exchange?(name)
        not_found(context) unless e
        e
      end
    end

    class ExchangesController < Controller
      include ExchangeHelpers
      include BindingHelpers

      # ameba:disable Metrics/CyclomaticComplexity
      private def register_routes
        get "/api/exchanges" do |context, _params|
          itr = vhosts(user(context)).flat_map &.exchanges
          page(context, itr)
        end

        get "/api/exchanges/:vhost" do |context, params|
          with_vhost(context, params) do |vhost|
            refuse_unless_management(context, user(context), vhost)
            page(context, vhost.exchanges)
          end
        end

        get "/api/exchanges/:vhost/:name" do |context, params|
          with_vhost(context, params) do |vhost|
            refuse_unless_management(context, user(context), vhost)
            e = exchange(context, params, vhost)
            e.to_json(context.response.output)
          end
        end

        put "/api/exchanges/:vhost/:name" do |context, params|
          with_vhost(context, params) do |vhost|
            refuse_unless_management(context, user(context), vhost)
            user = user(context)
            name = params["name"]
            body = parse_body(context)
            type = body["type"]?.try &.as_s
            bad_request(context, "Field 'type' is required") unless type
            durable = body["durable"]?.try(&.as_bool?) || false
            auto_delete = body["auto_delete"]?.try(&.as_bool?) || false
            internal = body["internal"]?.try(&.as_bool?) || false
            tbl = (args = body["arguments"]?.try(&.as_h?)) ? AMQP::Table.new(args) : AMQP::Table.new
            if delayed = body["delayed"]?
              tbl["x-delayed-exchange"] = delayed.try(&.as_bool?)
            end
            ae = tbl["x-alternate-exchange"]?.try &.as?(String)
            ae_ok = ae.nil? || (user.can_write?(vhost.name, ae) && user.can_read?(vhost.name, name))
            unless user.can_config?(vhost.name, name) && ae_ok
              access_refused(context, "User doesn't have permissions to declare exchange '#{name}'")
            end
            if type == "x-mqtt-topic" && !user.can_read?(vhost.name, MQTT::EXCHANGE)
              access_refused(context, "User doesn't have read permissions to exchange '#{MQTT::EXCHANGE}', " \
                                      "which declaring an x-mqtt-topic exchange requires")
            end
            e = vhost.exchange?(name)
            if e
              unless e.match?(type, durable, auto_delete, internal, tbl)
                bad_request(context, "Existing exchange declared with other arguments arg")
              end
              context.response.status_code = 204
            elsif NameValidator.reserved_prefix?(name)
              bad_request(context, "Prefix #{NameValidator::PREFIX_LIST} forbidden, please choose another name")
            elsif name.bytesize > UInt8::MAX
              bad_request(context, "Exchange name too long, can't exceed 255 characters")
            else
              vhost.declare_exchange(name, type, durable, auto_delete, internal, tbl)
              context.response.status_code = 201
            end
          rescue ex : Error::ExchangeTypeError
            bad_request(context, ex.message)
          end
        end

        delete "/api/exchanges/:vhost/:name" do |context, params|
          with_vhost(context, params) do |vhost|
            refuse_unless_management(context, user(context), vhost)
            e = exchange(context, params, vhost)
            if e.default_exchange?
              access_refused(context, "Not allowed to delete the default exchange")
            end
            user = user(context)
            unless user.can_config?(e.vhost.name, e.name)
              access_refused(context, "User doesn't have permissions to delete exchange '#{e.name}'")
            end
            if NameValidator.reserved_prefix?(e.name)
              access_refused(context, "Can not delete exchange with prefix #{NameValidator::PREFIX_LIST}")
            end
            if context.request.query_params["if-unused"]? == "true"
              bad_request(context, "Exchange #{e.name} in vhost #{e.vhost.name} in use") if e.in_use?
            end
            vhost.delete_exchange(e.name)
            context.response.status_code = 204
          end
        end

        post "/api/exchanges/:vhost/:name/publish" do |context, params|
          with_vhost(context, params) do |vhost|
            user = user(context)
            refuse_unless_management(context, user, vhost)
            e = exchange(context, params, vhost)
            unless user.can_write?(e.vhost.name, e.name)
              access_refused(context, "User doesn't have permissions to write exchange '#{e.name}'")
            end
            if e.internal?
              bad_request(context, "Not allowed to publish to internal exchange")
            end
            unless vhost.flow?
              precondition_failed(context, "Server low on disk space")
            end
            # The body is parsed in memory, so it's refused before that when the payload, even
            # base64 encoded, can't be within max_message_size
            max_size = Config.instance.max_message_size
            limit_body_size(context, max_size)
            body = parse_body(context)
            properties = body["properties"]?
            routing_key = body["routing_key"]?.try(&.as_s)
            payload = body["payload"]?.try(&.as_s)
            payload_encoding = body["payload_encoding"]?.try(&.as_s)
            unless properties && routing_key && payload && payload_encoding
              bad_request(context, "Fields 'properties', 'routing_key', 'payload' and 'payload_encoding' are required")
            end
            if exp = properties["expiration"]?
              if exp = (exp.as_i? || exp.as_s?.try(&.to_i?))
                if exp.negative?
                  bad_request(context, "Negative expiration not allowed")
                end
              else
                bad_request(context, "Expiration not a number")
              end
            end
            case payload_encoding
            when "string"
              content = payload
            when "base64"
              content = Base64.decode(payload)
            else
              bad_request(context, "Unknown payload_encoding #{payload_encoding}")
            end
            payload_too_large(context, max_size) if content.bytesize > max_size
            size = content.bytesize.to_u64
            msg = Message.new(Time.utc.to_unix_ms,
              e.name,
              routing_key,
              AMQP::Properties.from_json(properties),
              size,
              IO::Memory.new(content))
            Log.debug { "Post to exchange=#{e.name} on vhost=#{e.vhost.name} with routing_key=#{routing_key} payload_encoding=#{payload_encoding} properties=#{properties} size=#{size}" }
            result = e.vhost.publish(msg)
            e.vhost.event_tick(EventType::ClientPublish)
            e.vhost.add_recv_bytes(size)
            # Report a rejection as not-routed so HTTP callers see the same
            # signal a publisher-confirms client would: any queue that didn't
            # store the message turns the publish into "not routed", even if
            # other bound queues accepted.
            {routed: result.routed? && !result.rejected?}.to_json(context.response.output)
          end
        end
      end

      private def limit_body_size(context, max_size) : Nil
        max_body_size = max_size.to_i64 // 3 * 4 + 64 * 1024
        request = context.request
        if length = request.content_length
          payload_too_large(context, max_size) if length > max_body_size
        elsif body = request.body
          # A chunked body has no Content-Length, so it's read up to the limit
          buffer = IO::Memory.new
          copied = IO.copy(body, buffer, max_body_size + 1)
          payload_too_large(context, max_size) if copied > max_body_size
          buffer.rewind
          request.body = buffer
        end
      end

      private def payload_too_large(context, max_size)
        halt(context, 413, {error:  "payload_too_large",
                            reason: "Message larger than max_message_size, #{max_size} bytes"})
      end
    end
  end
end
