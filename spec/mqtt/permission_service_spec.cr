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

  describe "the retain condition of a rule" do
    it "narrows a write rule to publishes with the same retain flag" do
      with_service do |service|
        rules = [
          LavinMQ::MQTT::PermissionGroup::Rule.new("game", "game/#", read: true, write: true, retain: false),
          LavinMQ::MQTT::PermissionGroup::Rule.new("saves", "game/saves/#", write: true, retain: true),
        ]
        service.put(group("g", ["c1"], rules))
        service.can_write?(ctx("c1"), "game/chat").should be_true
        service.can_write?(ctx("c1"), "game/chat", retain: true).should be_false
        service.can_write?(ctx("c1"), "game/saves/1").should be_true
        service.can_write?(ctx("c1"), "game/saves/1", retain: true).should be_true
        service.can_write?(ctx("c2"), "game/saves/1", retain: true).should be_false
      end
    end

    it "lets a write rule with retain true match only retained publishes" do
      with_service do |service|
        rules = [LavinMQ::MQTT::PermissionGroup::Rule.new("state", "state/#", write: true, retain: true)]
        service.put(group("g", ["c1"], rules))
        service.can_write?(ctx("c1"), "state/x", retain: true).should be_true
        service.can_write?(ctx("c1"), "state/x").should be_false
      end
    end

    it "does not apply to read" do
      with_service do |service|
        rules = [LavinMQ::MQTT::PermissionGroup::Rule.new("r", "a/#", read: true, retain: false)]
        service.put(group("g", ["c1"], rules))
        service.can_read?(ctx("c1"), "a/b").should be_true
      end
    end

    it "is absent in a rule stored without it, which matches both kinds of publish" do
      json = %({"name":"g","vhost":"/","members":["c1"],"rules":[{"identifier":"r","pattern":"a/#","write":true}]})
      with_service do |service|
        service.put(LavinMQ::MQTT::PermissionGroup.from_json(json))
        service.can_write?(ctx("c1"), "a/b").should be_true
        service.can_write?(ctx("c1"), "a/b", retain: true).should be_true
      end
      LavinMQ::MQTT::PermissionGroup.from_json(json).to_json.should_not contain "retain"
    end

    it "is absent in the default group" do
      with_data_dir do |data_dir|
        service = LavinMQ::MQTT::PermissionService.new("/", data_dir, nil)
        service.can_write?(ctx("c1"), "a/b", retain: true).should be_true
      end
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

  it "does not activate a new grant when saving fails" do
    with_data_dir do |data_dir|
      service = lock_down(LavinMQ::MQTT::PermissionService.new("/", data_dir, nil))
      path = File.join(data_dir, "mqtt_permissions.json")
      original = File.read(path)
      Dir.mkdir("#{path}.tmp")
      expect_raises(LavinMQ::MQTT::PermissionService::SaveError) do
        service.put(group("g", ["c1"], [rule("a/#", read: true, write: true)]))
      end
      service["g"]?.should be_nil
      service.can_read?(ctx("c1"), "a/b").should be_false
      service.can_write?(ctx("c1"), "a/b").should be_false
      File.read(path).should eq original
    end
  end

  it "keeps a deleted group's grants when saving the deletion fails" do
    with_data_dir do |data_dir|
      service = lock_down(LavinMQ::MQTT::PermissionService.new("/", data_dir, nil))
      service.put(group("g", ["c1"], [rule("a/#", read: true, write: true)]))
      path = File.join(data_dir, "mqtt_permissions.json")
      original = File.read(path)
      Dir.mkdir("#{path}.tmp")
      expect_raises(LavinMQ::MQTT::PermissionService::SaveError) { service.delete("g") }
      service["g"]?.should_not be_nil
      service.can_read?(ctx("c1"), "a/b").should be_true
      service.can_write?(ctx("c1"), "a/b").should be_true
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
  it "updates a group from its state at commit time" do
    with_service do |service|
      service.put(group("g", ["c1"], [rule("a/#", read: true)]))
      changed = service.update("g") do |current|
        LavinMQ::MQTT::PermissionGroup.new(current.name, current.vhost, current.members,
          current.rules + [rule("b/#", read: true)])
      end
      changed.should be_true
      service.can_read?(ctx("c1"), "a/x").should be_true
      service.can_read?(ctx("c1"), "b/x").should be_true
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

  it "reports a missing group on update" do
    with_service do |service|
      service.update("nope") { |current| current }.should be_false
      service.size.should eq 0
    end
  end

  it "keeps the group as it is when the update block returns nil" do
    with_service do |service|
      service.put(group("g", ["c1"], [rule("a/#", read: true)]))
      service.update("g") { nil }.should be_true
      service.can_read?(ctx("c1"), "a/x").should be_true
    end
  end

  it "rejects an invalid group on update" do
    with_service do |service|
      service.put(group("g", ["c1"], [rule("a/#", read: true)]))
      expect_raises(ArgumentError, /Invalid MQTT topic filter/) do
        service.update("g") do |current|
          LavinMQ::MQTT::PermissionGroup.new(current.name, current.vhost, current.members,
            [rule("a/#/b", read: true)])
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
