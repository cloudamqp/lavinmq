require "../controller"
require "./users"
require "../../sortable_json"

module LavinMQ
  module HTTP
    struct PermissionsView
      include SortableJSON

      def initialize(@user : Auth::BaseUser, @vhost : String, @p : Auth::BaseUser::Permissions)
      end

      def details_tuple
        @user.permissions_details(@vhost, @p)
      end

      def search_match?(value : String) : Bool
        @user.name.includes? value
      end

      def search_match?(value : Regex) : Bool
        value === @user.name
      end
    end

    class PermissionsController < Controller
      include UserHelpers

      private def register_routes
        get "/api/permissions" do |context, _params|
          refuse_unless_administrator(context, user(context))
          arr = @server.users.values.reject(&.hidden?)
            .flat_map { |u| u.permissions.map { |vhost, p| PermissionsView.new(u, vhost, p) } }
          page(context, arr)
        end

        get "/api/permissions/:vhost/:user" do |context, params|
          refuse_unless_administrator(context, user(context))
          with_vhost(context, params) do |vhost|
            u = user(context, params, "user")
            perm = u.permissions[vhost.name]?
            not_found(context) unless perm
            u.permissions_details(vhost.name, perm).to_json(context.response.output)
          end
        end

        put "/api/permissions/:vhost/:user" do |context, params|
          refuse_unless_administrator(context, user(context))
          with_vhost(context, params) do |vhost|
            u = user(context, params, "user")
            body = parse_body(context)
            config = body["configure"]?.try &.as_s?
            read = body["read"]?.try &.as_s?
            write = body["write"]?.try &.as_s?
            unless config && read && write
              bad_request(context, "Fields 'configure', 'read' and 'write' are required")
            end
            is_update = @server.users[u.name].permissions[vhost.name]?
            @server.users
              .add_permission(u.name, vhost.name, Regex.new(config), Regex.new(read), Regex.new(write))
            log_change(context, "permissions.set", vhost, name: u.name,
              configure: config, read: read, write: write)
            context.response.status_code = is_update ? 204 : 201
          rescue ArgumentError
            bad_request(context, "Permissions must be valid Regex")
          end
        end

        delete "/api/permissions/:vhost/:user" do |context, params|
          refuse_unless_administrator(context, user(context))
          with_vhost(context, params) do |vhost|
            u = user(context, params, "user")
            if @server.users.rm_permission(u.name, vhost.name)
              log_change(context, "permissions.delete", vhost, name: u.name)
            end
            context.response.status_code = 204
          end
        end
      end
    end
  end
end
