require "../spec_helper"
require "../../src/lavinmq/mqtt/permission_service"

private def group(name, members, rules)
  LavinMQ::MQTT::PermissionGroup.new(name, "/", members, rules)
end

private def rule(pattern, read = false, write = false)
  identifier = pattern.gsub(/[^A-Za-z0-9-]/, "-")
  LavinMQ::MQTT::PermissionGroup::Rule.new(identifier, pattern, read: read, write: write)
end

private def ctx(username, client_id = "dev")
  LavinMQ::MQTT::PermissionService::Context.new(username, client_id)
end

private def with_data_dir(&)
  data_dir = File.tempname
  Dir.mkdir_p data_dir
  begin
    yield data_dir
  ensure
    FileUtils.rm_rf data_dir
  end
end

private def lock_down(service)
  service.delete(LavinMQ::MQTT::PermissionService::DEFAULT_GROUP)
  service
end

# A fresh vhost is open through its default group. Most examples test what a
# rule grants, so they start from a locked-down service.
private def with_service(&)
  with_data_dir do |data_dir|
    yield lock_down(LavinMQ::MQTT::PermissionService.new("/", data_dir, nil))
  end
end

describe LavinMQ::MQTT::PermissionService do
  it "seeds a default group that allows every user every topic" do
    with_data_dir do |data_dir|
      service = LavinMQ::MQTT::PermissionService.new("/", data_dir, nil)
      default = service[LavinMQ::MQTT::PermissionService::DEFAULT_GROUP]?.should_not be_nil
      default.members.should eq ["*"]
      service.can_write?(ctx("c1"), "a/b").should be_true
      service.can_read?(ctx(nil), "a/b").should be_true
    end
  end

  it "keeps the default group's grant next to a narrower group" do
    with_data_dir do |data_dir|
      service = LavinMQ::MQTT::PermissionService.new("/", data_dir, nil)
      service.put(group("g", ["c1"], [rule("a/#", read: true)]))
      service.can_write?(ctx("c2"), "b/c").should be_true
    end
  end

  it "saves the default group when it creates it" do
    with_data_dir do |data_dir|
      service = LavinMQ::MQTT::PermissionService.new("/", data_dir, nil)
      path = File.join(data_dir, "mqtt_permissions.json")
      JSON.parse(File.read(path)).should eq JSON.parse(service.to_json)
      service.put(group("g", ["c1"], [rule("a/#", read: true)]))
      reloaded = LavinMQ::MQTT::PermissionService.new("/", data_dir, nil)
      reloaded["g"]?.should_not be_nil
      reloaded[LavinMQ::MQTT::PermissionService::DEFAULT_GROUP]?.should_not be_nil
    end
  end

  it "saves an empty list when created without the default group" do
    with_data_dir do |data_dir|
      service = LavinMQ::MQTT::PermissionService.new("/", data_dir, nil, default_group: false)
      service.size.should eq 0
      service.can_write?(ctx("c1"), "a/b").should be_false
      JSON.parse(File.read(File.join(data_dir, "mqtt_permissions.json"))).as_a.should be_empty
      reloaded = LavinMQ::MQTT::PermissionService.new("/", data_dir, nil)
      reloaded.size.should eq 0
    end
  end

  it "denies everything once the default group is deleted" do
    with_service do |service|
      service.can_write?(ctx("c1"), "a/b").should be_false
      service.can_read?(ctx("c1"), "a/b").should be_false
    end
  end

  # Memory changes first, like in the other stores; a failed save leaves disk behind.
  it "keeps a new grant in memory when saving fails" do
    with_data_dir do |data_dir|
      service = lock_down(LavinMQ::MQTT::PermissionService.new("/", data_dir, nil))
      path = File.join(data_dir, "mqtt_permissions.json")
      original = File.read(path)
      Dir.mkdir("#{path}.tmp")
      expect_raises(LavinMQ::MQTT::PermissionService::SaveError) do
        service.put(group("g", ["c1"], [rule("a/#", read: true, write: true)]))
      end
      service["g"]?.should_not be_nil
      service.can_read?(ctx("c1"), "a/b").should be_true
      service.can_write?(ctx("c1"), "a/b").should be_true
      File.read(path).should eq original
    end
  end

  it "revokes a deleted group's grants in memory when saving the deletion fails" do
    with_data_dir do |data_dir|
      service = lock_down(LavinMQ::MQTT::PermissionService.new("/", data_dir, nil))
      service.put(group("g", ["c1"], [rule("a/#", read: true, write: true)]))
      path = File.join(data_dir, "mqtt_permissions.json")
      original = File.read(path)
      Dir.mkdir("#{path}.tmp")
      expect_raises(LavinMQ::MQTT::PermissionService::SaveError) { service.delete("g") }
      service["g"]?.should be_nil
      service.can_read?(ctx("c1"), "a/b").should be_false
      service.can_write?(ctx("c1"), "a/b").should be_false
      File.read(path).should eq original
    end
  end

  it "keeps concurrent group additions in memory and on disk" do
    with_data_dir do |data_dir|
      service = lock_down(LavinMQ::MQTT::PermissionService.new("/", data_dir, nil))
      done = Channel(Exception?).new(10)
      10.times do |i|
        spawn do
          service.put(group("g#{i}", ["c1"], [rule("a#{i}/#", read: true)]))
          done.send(nil)
        rescue ex
          done.send(ex)
        end
      end
      10.times { done.receive.should be_nil }
      reloaded = LavinMQ::MQTT::PermissionService.new("/", data_dir, nil)
      [service, reloaded].each do |permissions|
        permissions.size.should eq 10
        10.times { |i| permissions.can_read?(ctx("c1"), "a#{i}/b").should be_true }
      end
    end
  end

  it "does not create the default group again after it was deleted" do
    with_data_dir do |data_dir|
      lock_down(LavinMQ::MQTT::PermissionService.new("/", data_dir, nil))
      reloaded = LavinMQ::MQTT::PermissionService.new("/", data_dir, nil)
      reloaded.size.should eq 0
      reloaded.can_write?(ctx("c1"), "a/b").should be_false
    end
  end

  it "rejects an invalid group on put" do
    with_service do |service|
      expect_raises(ArgumentError, /Invalid MQTT topic filter/) do
        service.put(group("g", ["*"], [rule("a/#/b", write: true)]))
      end
      service.can_write?(ctx("c1"), "a/b").should be_false
    end
  end

  # The block runs under the same lock as the commit, so it always sees the
  # group as it is at commit time.
  it "commits a mutation made by the update block" do
    with_data_dir do |data_dir|
      service = lock_down(LavinMQ::MQTT::PermissionService.new("/", data_dir, nil))
      service.put(group("g", ["c1"], [rule("a/#", read: true)]))
      found = service.update("g") do |current|
        current.put_rule(rule("b/#", read: true))
        true
      end
      found.should be_true
      service.can_read?(ctx("c1"), "a/x").should be_true
      service.can_read?(ctx("c1"), "b/x").should be_true
      reloaded = LavinMQ::MQTT::PermissionService.new("/", data_dir, nil)
      reloaded.can_read?(ctx("c1"), "b/x").should be_true
    end
  end

  it "creates a group only when the name is free" do
    with_service do |service|
      service.create(group("g", ["c1"], [rule("a/#", read: true)])).should be_true
      service.create(group("g", ["c1"], [rule("b/#", read: true)])).should be_false
      service.can_read?(ctx("c1"), "a/x").should be_true
      service.can_read?(ctx("c1"), "b/x").should be_false
    end
  end

  # A reader streaming a group to a slow socket must not see a concurrent update.
  it "never mutates a group a reader already holds" do
    with_service do |service|
      service.put(group("g", ["c1"], [rule("a/#", read: true)]))
      held = service["g"]?.should_not be_nil
      service.update("g") do |current|
        current.put_rule(rule("b/#", read: true))
        current.add_member?("c2")
      end
      held.rules.keys.should eq ["a--"]
      held.members.should eq ["c1"]
      current = service["g"]?.should_not be_nil
      current.rules.keys.should eq ["a--", "b--"]
      current.members.should eq ["c1", "c2"]
    end
  end

  it "reports a missing group on update" do
    with_service do |service|
      service.update("nope") { true }.should be_false
      service.size.should eq 0
    end
  end

  it "does not save when the update block returns false" do
    with_data_dir do |data_dir|
      service = lock_down(LavinMQ::MQTT::PermissionService.new("/", data_dir, nil))
      service.put(group("g", ["c1"], [rule("a/#", read: true)]))
      path = File.join(data_dir, "mqtt_permissions.json")
      saved = File.read(path)
      service.update("g") { false }.should be_true
      service.can_read?(ctx("c1"), "a/x").should be_true
      File.read(path).should eq saved
    end
  end

  it "rejects an invalid rule on update" do
    with_service do |service|
      service.put(group("g", ["c1"], [rule("a/#", read: true)]))
      expect_raises(ArgumentError, /Invalid MQTT topic filter/) do
        service.update("g") do |current|
          current.put_rule(rule("a/#/b", read: true))
          true
        end
      end
      service.can_read?(ctx("c1"), "a/x").should be_true
    end
  end

  it "grants only the requested verb" do
    with_service do |service|
      service.put(group("g", ["c1"], [rule("a/#", read: true)]))
      service.can_read?(ctx("c1"), "a/b").should be_true
      service.can_write?(ctx("c1"), "a/b").should be_false
    end
  end

  it "applies a group only to its members" do
    with_service do |service|
      service.put(group("g", ["c1"], [rule("a/#", write: true)]))
      service.can_write?(ctx("c1"), "a/b").should be_true
      service.can_write?(ctx("c2"), "a/b").should be_false
    end
  end

  it "never attributes one group's rules to another group's members" do
    with_service do |service|
      service.put(group("a", ["c1"], [rule("a/#", read: true)]))
      service.put(group("b", ["c2"], [rule("b/#", write: true)]))

      service.can_read?(ctx("c1"), "a/x").should be_true
      service.can_read?(ctx("c2"), "a/x").should be_false
      service.can_write?(ctx("c1"), "b/x").should be_false
      service.can_write?(ctx("c2"), "b/x").should be_true

      service.can_write?(ctx("c1"), "a/x").should be_false
      service.can_read?(ctx("c2"), "b/x").should be_false
    end
  end

  it "applies a wildcard-member group to every client" do
    with_service do |service|
      service.put(group("g", ["*"], [rule("a/#", write: true)]))
      service.can_write?(ctx("anyone", "anything"), "a/b").should be_true
    end
  end

  it "binds {client_id} to the requesting client" do
    with_service do |service|
      service.put(group("g", ["*"], [rule("data/{client_id}/#", read: true, write: true)]))
      service.can_write?(ctx("u", "c1"), "data/c1/temp").should be_true
      service.can_write?(ctx("u", "c1"), "data/c2/temp").should be_false
    end
  end

  it "reflects an update on the next check" do
    with_service do |service|
      service.put(group("g", ["*"], [rule("a/#", write: true)]))
      service.can_write?(ctx("c1"), "a/b").should be_true

      service.put(group("g", ["*"], [rule("a/#", read: true)]))
      service.can_write?(ctx("c1"), "a/b").should be_false
      service.can_read?(ctx("c1"), "a/b").should be_true
    end
  end

  it "reflects a delete on the next check" do
    with_service do |service|
      service.put(group("g", ["c1"], [rule("a/#", read: true)]))
      service.can_read?(ctx("c1"), "a/b").should be_true
      service.delete("g")
      service.can_read?(ctx("c1"), "a/b").should be_false
    end
  end

  it "fails closed on {client_id} matching when the client id is the '#' wildcard" do
    with_service do |service|
      service.put(group("g", ["*"], [
        rule("data/{client_id}/#", read: true),
        rule("static/topic", read: true),
      ]))
      service.can_read?(ctx("u", "#"), "data/anything/temp").should be_false
      service.can_read?(ctx("u", "#"), "static/topic").should be_true
    end
  end

  it "survives a reload from disk" do
    with_data_dir do |data_dir|
      first = lock_down(LavinMQ::MQTT::PermissionService.new("/", data_dir, nil))
      first.put(group("g", ["c1"], [rule("a/#", write: true)]))

      second = LavinMQ::MQTT::PermissionService.new("/", data_dir, nil)
      second.can_write?(ctx("c1"), "a/b").should be_true
      second.can_write?(ctx("c2"), "a/b").should be_false
    end
  end

  # Everything put accepts is valid, so an invalid group on disk is a hand
  # edit or a foreign writer. Loading it would make the group unmodifiable
  # through the API, since every put revalidates the whole group.
  {
    {"an invalid pattern", /Invalid MQTT topic filter/,
     %([{"name":"g","vhost":"/","members":["c1"],"rules":[{"identifier":"bad","pattern":"bad/#/x","write":true}]}])},
    {"an invalid name", /Invalid group name/,
     %([{"name":"my group","vhost":"/","members":["c1"],"rules":[{"identifier":"ok","pattern":"ok/#","write":true}]}])},
    {"duplicate rule identifiers", /Duplicate rule identifier/,
     %([{"name":"g","vhost":"/","members":["c1"],"rules":[{"identifier":"r","pattern":"a/#","write":true},{"identifier":"r","pattern":"b/#","write":true}]}])},
  }.each do |what, message, json|
    it "refuses to load a group with #{what} from disk" do
      data_dir = File.tempname
      Dir.mkdir_p data_dir
      begin
        File.write File.join(data_dir, "mqtt_permissions.json"), json
        expect_raises(ArgumentError, message) do
          LavinMQ::MQTT::PermissionService.new("/", data_dir, nil)
        end
      ensure
        FileUtils.rm_rf data_dir
      end
    end
  end

  it "grants nothing for a group with rules but no members" do
    with_service do |service|
      service.put(group("g", Array(String).new, [rule("a/#", read: true)]))
      service.can_read?(ctx("c1"), "a/b").should be_false
    end
  end

  it "grants nothing for a group with an empty rules array" do
    with_service do |service|
      service.put(group("g", ["*"], Array(LavinMQ::MQTT::PermissionGroup::Rule).new))
      service.can_read?(ctx("c1"), "a/b").should be_false
      service.put(group("g", ["*"], [rule("a/#", read: true)]))
      service.can_read?(ctx("c1"), "a/b").should be_true
    end
  end

  it "gives a client the union of rules from every group it is a member of" do
    with_service do |service|
      service.put(group("a", ["c1"], [rule("a/#", read: true)]))
      service.put(group("b", ["c1"], [rule("b/#", write: true)]))
      service.can_read?(ctx("c1"), "a/x").should be_true
      service.can_write?(ctx("c1"), "b/x").should be_true
      service.can_write?(ctx("c1"), "a/x").should be_false
      service.can_read?(ctx("c1"), "b/x").should be_false
    end
  end

  it "applies only wildcard-member rules when the username is unknown" do
    with_service do |service|
      service.put(group("a", ["*"], [rule("a/#", read: true)]))
      service.put(group("b", ["c1"], [rule("b/#", read: true)]))
      service.can_read?(ctx(nil), "a/x").should be_true
      service.can_read?(ctx(nil), "b/x").should be_false
    end
  end

  it "keeps a shared group's rules intact when one member is also in another group" do
    with_service do |service|
      service.put(group("a", ["c1", "c2"], [rule("a/#", read: true)]))
      service.put(group("b", ["c1"], [rule("b/#", write: true)]))
      service.can_write?(ctx("c1"), "b/x").should be_true
      service.can_write?(ctx("c2"), "b/x").should be_false
      service.can_read?(ctx("c2"), "a/x").should be_true
    end
  end
end

describe "LavinMQ::MQTT::PermissionService concurrent readers" do
  # Readers on other threads must never see the groups mid-edit: a lookup of a
  # group that is always there must find it, and iteration must not raise.
  it "serves readers on other threads while groups are edited" do
    with_service do |service|
      service.put(group("stable", ["c1"], [rule("a/#", read: true)]))
      stop = Atomic(Bool).new(false)
      errors = Atomic(Int32).new(0)
      missing = Atomic(Int32).new(0)
      reads = Atomic(Int64).new(0)
      readers = Fiber::ExecutionContext::Parallel.new("permission-readers", 4)
      wg = WaitGroup.new
      begin
        4.times do
          wg.add(1)
          readers.spawn do
            until stop.get(:relaxed)
              begin
                missing.add(1) if service["stable"]?.nil?
                missing.add(1) unless service.values.any?(&.name.== "stable")
                found = false
                service.each_value { |g| found = true if g.name == "stable" }
                missing.add(1) unless found
                missing.add(1) unless service.can_read?(ctx("c1"), "a/x")
                reads.add(1, :relaxed)
              rescue
                errors.add(1)
              end
            end
          ensure
            wg.done
          end
        end

        # Adding and deleting other groups makes the hash compact and grow.
        deadline = Time.instant + 1.second
        i = 0
        until Time.instant >= deadline
          i += 1
          service.put(group("churn-#{i % 64}", ["c#{i}"], [rule("t/#{i}/#", read: true)]))
          service.delete("churn-#{(i + 32) % 64}")
          service.update("stable") { |g| g.add_member?("u#{i}") && g.delete_member("u#{i - 1}") }
        end
      ensure
        stop.set(true)
        wg.wait
      end
      errors.get.should eq 0
      missing.get.should eq 0
      reads.get.should be > 0
    end
  end
end
