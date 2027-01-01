require "../controller"

module LavinMQ
  module HTTP
    struct UserView
      include SortableJSON

      def initialize(@user : Auth::User)
      end

      def details_tuple
        @user.user_details
      end

      def search_match?(value : String) : Bool
        @user.name.includes? value
      end

      def search_match?(value : Regex) : Bool
        value === @user.name
      end
    end

    module UserHelpers
      private def user(context, params, key = "name")
        name = params[key]
        u = @server.users[name]?
        not_found(context, "Not Found") if u.nil? || u.hidden?
        u
      end
    end

    class UsersController < Controller
      include UserHelpers

      private def register_routes # ameba:disable Metrics/CyclomaticComplexity
        get "/api/users" do |context, _params|
          refuse_unless_administrator(context, user(context))
          page(context, @server.users.values.reject(&.hidden?)
            .map { |u| UserView.new(u) })
        end

        get "/api/users/without-permissions" do |context, _params|
          refuse_unless_administrator(context, user(context))
          arr = @server.users.values.reject(&.hidden?)
            .select(&.permissions.empty?)
            .map { |u| UserView.new(u) }
          page(context, arr)
        end

        post "/api/users/bulk-delete" do |context, _params|
          refuse_unless_administrator(context, user(context))
          body = parse_body(context)
          users = body["users"]?.try &.as_a?
          bad_request(context, "Field 'users' is required") unless users
          unless users.all?(&.as_s?)
            bad_request(context, "Field 'users' must be array of user names")
          end
          deleted = users.compact_map { |u| @server.users.delete(u.as_s, save: false) }
          @server.users.save! unless deleted.empty?
          deleted.each { |u| log_change(context, "user.delete", name: u.name) }
          context.response.status_code = 204
          context
        end

        get "/api/users/:name" do |context, params|
          refuse_unless_administrator(context, user(context))
          user(context, params).user_details.to_json(context.response.output)
          context
        end

        put "/api/users/:name" do |context, params|
          refuse_unless_administrator(context, user(context))
          name = params["name"]
          bad_request(context, "Illegal user name") if Auth::UserStore.hidden?(name)
          body = parse_body(context)
          if raw_ph = body["password_hash"]?
            bad_request(context, "Field 'password_hash' must be a string or null") unless raw_ph.raw.nil? || raw_ph.raw.is_a?(String)
          end
          password_hash = body["password_hash"]?.try &.as_s?
          password = body["password"]?.try &.as_s?
          tags = Tag.parse_list(body["tags"]?.try(&.as_s).to_s).uniq
          hashing_algorithm = body["hashing_algorithm"]?.try &.as_s? || "SHA256"
          unless @server.flow?
            precondition_failed(context, "Server low on disk space, can not create new user")
          end
          if u = @server.users[name]?
            if password_hash
              u.update_password_hash(password_hash, hashing_algorithm)
            elsif password
              u.update_password(password)
            end
            u.tags = tags if body["tags"]?
            @server.users.save!
            log_change(context, "user.update", name: name,
              "password-changed": !(password_hash || password).nil?,
              tags: body["tags"]? ? tag_list(tags) : nil)
            context.response.status_code = 204
          else
            if password_hash
              @server.users.add(name, password_hash, hashing_algorithm, tags)
            elsif password
              @server.users.create(name, password, tags)
            else
              bad_request(context, "Field 'password_hash' or 'password' is required when creating new user")
            end
            log_change(context, "user.create", name: name, tags: tag_list(tags))
            context.response.status_code = 201
          end
          context
        rescue ex : Base64::Error
          bad_request(context, ex.message)
        rescue ex : Auth::InvalidPasswordHash
          bad_request(context, ex.message)
        end

        delete "/api/users/:name" do |context, params|
          refuse_unless_administrator(context, user(context))
          u = user(context, params)
          @server.users.delete(u.name)
          log_change(context, "user.delete", name: u.name)
          context.response.status_code = 204
          context
        end

        get "/api/users/:name/permissions" do |context, params|
          refuse_unless_administrator(context, user(context))
          u = user(context, params)
          if vhost = params["vhost"]?
            u.permissions_details.find { |p| p[:vhost] == vhost }.to_json(context.response.output)
          else
            u.permissions_details.to_json(context.response.output)
          end
          context
        end

        put "/api/auth/hash_password" do |context, _params|
          body = parse_body(context)
          if password = body["password"]?.try &.as_s?
            hash = Auth::User.hash_password(password, "SHA256")
            {password_hash: hash.to_s}.to_json(context.response.output)
            context
          else
            bad_request(context, "Field 'password' is required")
          end
        end
      end

      private def tag_list(tags : Array(Tag)) : String
        tags.join(',', &.to_s.downcase)
      end
    end
  end
end
