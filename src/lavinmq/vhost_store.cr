require "./filesystem"
require "./boot_id"
require "json"
require "./vhost"
require "./auth/base_user"

module LavinMQ
  class DeletedVHostStats
    {% for m in VHost::STATS_KEYS + VHost::DEAD_LETTER_KEYS + VHost::MQTT_PUBLISHED_KEYS %}
      @{{ m.id }} = Atomic(UInt64).new(0_u64)

      def {{ m.id }} : UInt64
        @{{ m.id }}.get(:relaxed)
      end
    {% end %}

    def add(vhost : VHost) : Nil
      {% for m in VHost::STATS_KEYS + VHost::DEAD_LETTER_KEYS + VHost::MQTT_PUBLISHED_KEYS %}
        @{{ m.id }}.add(vhost.{{ m.id }}_count, :relaxed)
      {% end %}
    end
  end

  class VHostStore
    include Enumerable({String, VHost})

    Log = LavinMQ::Log.for "vhost_store"

    getter deleted_stats = DeletedVHostStats.new
    # Set by the first MQTT client and never cleared; /metrics reads it from another fiber
    @mqtt_client_connected = Atomic(Bool).new(false)

    def mqtt_client_connected? : Bool
      @mqtt_client_connected.get(:relaxed)
    end

    def mqtt_client_connected! : Nil
      @mqtt_client_connected.set(true, :relaxed)
    end

    def initialize(@data_dir : String, @users : Auth::UserStore, @replicator : Clustering::Replicator?, @persister : Persister)
      @vhosts = Hash(String, VHost).new
      @save_lock = Mutex.new
      BootId.load(@data_dir) do |rebooted|
        load!(rebooted)
        @vhosts.each_value.none?(&.recovery_incomplete?)
      end
    end

    def []?(name : String) : VHost?
      @vhosts[name]?
    end

    def [](name : String) : VHost
      @vhosts[name]
    end

    def each_value(& : VHost ->) : Nil
      @vhosts.each_value { |v| yield v }
    end

    def has_key?(name : String) : Bool
      @vhosts.has_key?(name)
    end

    def size : Int32
      @vhosts.size
    end

    def values : Array(VHost)
      @vhosts.values
    end

    def first_value? : VHost?
      @vhosts.first_value?
    end

    def each(&)
      @vhosts.each do |kv|
        yield kv
      end
    end

    def create(name : String, user : Auth::BaseUser = @users.default_user, description = "", tags = Array(String).new(0), save : Bool = true,
               mqtt_default_group : Bool = true)
      if v = @vhosts[name]?
        return v
      end
      vhost = VHost.new(name, @data_dir, @users, @replicator, @persister, description, tags, mqtt_default_group)
      Log.info { "Created vhost #{name}" }
      # Grant the creating user full permissions on the new vhost. Only local
      # users have stored permissions; OAuth users get theirs from token scopes.
      if local_user = @users[user.name]?
        unless local_user.permissions[name]?
          @users.add_permission(user.name, name, /.*/, /.*/, /.*/, save: save)
        end
      end
      @users.add_permission(@users.direct_user, name, /.*/, /.*/, /.*/, save: save)
      @vhosts[name] = vhost
      save! if save
      vhost
    end

    def delete(name) : VHost?
      if vhost = @vhosts.delete name
        Log.info { "Deleting vhost #{name}" }
        @deleted_stats.add(vhost)
        @users.rm_vhost_permissions_for_all(name)
        vhost.delete
        Log.info { "Deleted vhost #{name}" }
        save!
        vhost
      end
    end

    def close
      # Stop outbound links (federation upstreams and shovels) on every vhost
      # before tearing any vhost down. A link holds an AMQP client connection to
      # another vhost, so force-closing one vhost's connections while another
      # vhost's link is still live would close that link's socket from under it —
      # which the amqp-client read loop logs as "connection closed unexpectedly".
      # Stopping them first lets each link close cleanly against a live peer.
      WaitGroup.wait do |wg|
        @vhosts.each_value do |vhost|
          wg.spawn do
            vhost.stop_shovels
            vhost.stop_upstream_links
          end
        end
      end
      WaitGroup.wait do |wg|
        @vhosts.each_value do |vhost|
          wg.spawn { vhost.close }
        end
      end
    end

    def to_json(json : JSON::Builder)
      json.array do
        @vhosts.each_value do |vhost|
          vhost.to_json(json)
        end
      end
    end

    private def load!(rebooted : Bool)
      path = File.join(@data_dir, "vhosts.json")
      if File.exists? path
        Log.debug { "Loading vhosts from file" }
        File.open(path) do |f|
          JSON.parse(f).as_a.each do |vhost|
            name = vhost["name"].as_s
            tags = vhost["tags"]?.try(&.as_a.map(&.to_s)) || [] of String
            description = vhost["description"]?.try &.as_s || ""
            @vhosts[name] = VHost.new(name, @data_dir, @users, @replicator, @persister, description, tags, loading_after_reboot: rebooted)
            @users.add_permission(@users.direct_user, name, /.*/, /.*/, /.*/)
          end
          @replicator.try &.register_file(f)
        end
      elsif Config.instance.load_definitions.empty?
        Log.debug { "Loading default vhosts" }
        create("/")
      end
      # Wait for vhosts to be loaded ("not closed")
      @vhosts.each_value &.closed.when_false.receive
      Log.debug { "#{size} vhosts loaded" }
    rescue ex
      Log.error(exception: ex) { "Failed to load vhosts" }
      raise ex
    end

    def save!
      Log.debug { "Saving vhosts to file" }
      path = File.join(@data_dir, "vhosts.json")
      # Serialize saves so concurrent create/delete don't race on the shared
      # `.tmp` file and fail the rename.
      @save_lock.synchronize do
        FileSystem.replace(path) { |f| to_pretty_json(f) }
      end
      @replicator.try &.replace_file path
    end
  end
end
