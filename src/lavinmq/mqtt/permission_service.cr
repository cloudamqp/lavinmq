require "../filesystem"
require "json"
require "sync/shared"
require "./permission_group"
require "./topic_rule_segment"

module LavinMQ
  module MQTT
    # The groups live behind a reader-writer lock, held only for the in-memory
    # change, never across file or socket IO or a caller's block. Every change
    # rebuilds the compiled state and publishes it with one atomic store, so
    # the permission checks on the hot path never lock.
    #
    # A topic is allowed only when a rule grants it. A vhost is still open by
    # default: the DEFAULT_GROUP grants every user every topic, and the
    # operator locks the vhost down by deleting or narrowing that group.
    class PermissionService
      Log = LavinMQ::Log.for "mqtt.permission_service"

      DEFAULT_GROUP = PermissionGroup::DEFAULT_NAME

      # Keep disk failures distinct from client IO errors, which the HTTP
      # handler treats as disconnected clients instead of failed requests.
      class SaveError < Exception
      end

      record CompiledRule,
        chain : TopicRuleSegment,
        read : Bool,
        write : Bool

      # What a check knows about the connection. The username selects the
      # member rules, the client id feeds the {client_id} substitution. The
      # username is nil for a restored session no client has attached to yet.
      record Context,
        username : String?,
        client_id : String

      # Keep both indexes behind one reference for concurrent readers.
      class Compiled
        getter by_member : Hash(String, Array(CompiledRule))
        getter global_rules : Array(CompiledRule)

        def initialize(@by_member : Hash(String, Array(CompiledRule)),
                       @global_rules : Array(CompiledRule))
        end
      end

      # Serializes writers, including their save, so one edit cannot
      # overwrite another's.
      @save_lock = Mutex.new
      @groups : Sync::Shared(Hash(String, PermissionGroup))
      @compiled : Atomic(Compiled)

      # A vhost without mqtt_permissions.json gets the DEFAULT_GROUP unless
      # default_group is false, and the result is saved at once, so the file
      # always holds the groups that are in effect.
      def initialize(@vhost : String, @data_dir : String, @replicator : Clustering::Replicator?, default_group = true)
        @groups = Sync::Shared(Hash(String, PermissionGroup)).new(Hash(String, PermissionGroup).new, :unchecked)
        @compiled = Atomic(Compiled).new(Compiled.new(Hash(String, Array(CompiledRule)).new, Array(CompiledRule).new))
        load!(default_group)
      end

      # A group is never mutated once it is in the store, so one that outlives
      # the shared lock is safe to read.
      def []?(name : String) : PermissionGroup?
        @groups.shared(&.[name]?)
      end

      def values : Array(PermissionGroup)
        @groups.shared(&.values)
      end

      def size : Int32
        @groups.shared(&.size)
      end

      # Iterates a snapshot, so the block may do IO or edit the service.
      def each_value(& : PermissionGroup ->) : Nil
        values.each { |group| yield group }
      end

      def put(group : PermissionGroup) : PermissionGroup
        group.validate!
        @save_lock.synchronize do
          @groups.lock { |groups| groups[group.name] = group }
          commit
        end
        group
      end

      # Commit the group only when its name is free, so a concurrent create or
      # import cannot be overwritten. Returns false when the name is taken.
      def create(group : PermissionGroup) : Bool
        group.validate!
        @save_lock.synchronize do
          taken = @groups.lock do |groups|
            next true if groups[group.name]?
            groups[group.name] = group
            false
          end
          return false if taken
          commit
          true
        end
      end

      # The block runs under the save lock (no IO, no edits of the service),
      # mutates the clone it is given and returns whether to commit. The clone
      # replaces the original, so a shared group never mutates under a reader.
      def update(name : String, & : PermissionGroup -> Bool) : Bool
        @save_lock.synchronize do
          return false unless current = self[name]?
          updated = current.clone
          if yield updated
            @groups.lock { |groups| groups[name] = updated }
            commit
          end
          true
        end
      end

      def delete(name : String) : PermissionGroup?
        @save_lock.synchronize do
          if group = @groups.lock(&.delete(name))
            commit
            group
          end
        end
      end

      # Commit all imported groups together. Check existing names under the
      # same lock as API edits. An import adds and replaces groups, it never
      # deletes one.
      def import(imported : Array(PermissionGroup), skip_existing = false) : Nil
        return if imported.empty?
        imported.each(&.validate!)
        @save_lock.synchronize do
          changed = @groups.lock do |groups|
            added = false
            imported.each do |group|
              next if skip_existing && groups[group.name]?
              groups[group.name] = group
              added = true
            end
            added
          end
          commit if changed
        end
      end

      def can_write?(context : Context, topic : String) : Bool
        matches?(context, topic, write: true)
      end

      def can_read?(context : Context, topic : String) : Bool
        matches?(context, topic, write: false)
      end

      def to_json(json : JSON::Builder)
        values.to_json(json)
      end

      # Read @compiled once so a concurrent rebuild is never observed halfway.
      private def matches?(context : Context, topic : String, write : Bool) : Bool
        compiled = @compiled.get(:acquire)
        client_id = context.client_id
        return true if rules_match?(compiled.global_rules, client_id, topic, write)
        return false unless username = context.username
        return false unless own = compiled.by_member[username]?
        rules_match?(own, client_id, topic, write)
      end

      private def rules_match?(rules : Array(CompiledRule), client_id : String, topic : String, write : Bool) : Bool
        rules.each do |rule|
          next unless write ? rule.write : rule.read
          return true if TopicRuleSegment.matches?(rule.chain, topic, client_id)
        end
        false
      end

      # A group's compiled rules are stored once and referenced by each of its
      # members. A client in more than one group gets a merged copy.
      private def rebuild(groups : Array(PermissionGroup)) : Nil
        by_member = Hash(String, Array(CompiledRule)).new
        global_rules = Array(CompiledRule).new
        groups.each do |group|
          compiled_rules = Array(CompiledRule).new(group.rules.size)
          group.rules.each_value do |rule|
            chain = TopicRuleSegment.compile(rule.pattern)
            if chain.nil?
              Log.warn { "Ignoring invalid topic filter #{rule.pattern.inspect} in permission group #{group.name.inspect}" }
              next
            end
            compiled_rules << CompiledRule.new(chain, rule.read?, rule.write?)
          end
          # A group with no valid rule grants nothing, so its members need no entry.
          next if compiled_rules.empty?
          if group.members.includes?("*")
            global_rules.concat(compiled_rules)
          else
            group.members.each do |member|
              if own = by_member[member]?
                by_member[member] = own + compiled_rules
              else
                by_member[member] = compiled_rules
              end
            end
          end
        end
        @compiled.set(Compiled.new(by_member, global_rules), :release)
      end

      # Groups are validated on load as they are on put, so everything in
      # memory always passes validate! and every later put of a loaded group
      # can only fail on the change being made.
      private def load!(default_group : Bool)
        path = File.join(@data_dir, "mqtt_permissions.json")
        return create_groups(default_group) unless File.exists? path
        File.open(path) do |f|
          Array(PermissionGroup).from_json(f) do |group|
            @groups.lock { |groups| groups[group.name] = group.validate! }
          end
          @replicator.try &.register_file f
        end
        rebuild(values)
      rescue ex
        Log.error(exception: ex) { "Failed to load permission groups" }
        raise ex
      end

      # Called only when mqtt_permissions.json is missing, that is for a new
      # vhost or one from a version without topic permissions. A deleted
      # default group stays deleted, because the delete leaves an empty list
      # on disk.
      private def create_groups(default_group : Bool) : Nil
        @groups.lock { |groups| groups[DEFAULT_GROUP] = PermissionGroup.default(@vhost) } if default_group
        @save_lock.synchronize { commit }
      end

      # Called with @save_lock held, which keeps the snapshot current. Rebuild
      # before the save: on a failed save memory stays self-consistent and only
      # disk lags, like the other stores.
      private def commit : Nil
        groups = values
        rebuild(groups)
        path = save!(groups)
        @replicator.try &.replace_file path
      end

      private def save!(groups : Array(PermissionGroup)) : String
        path = File.join(@data_dir, "mqtt_permissions.json")
        FileSystem.replace(path) { |f| groups.to_pretty_json(f) }
        path
      rescue ex : IO::Error
        raise SaveError.new("Failed to save MQTT permission groups for vhost #{@vhost.inspect}", cause: ex)
      end
    end
  end
end
