require "../spec_helper"

private def logged_changes(&)
  Log.capture("lmq.*", :info) do |logs|
    yield
    return logs.@entries.map(&.message).select(/^action=/)
  end
  raise "unreachable"
end

describe "Log of changes made over the HTTP API" do
  it "shows who changed queues, exchanges and bindings" do
    with_http_server do |http, _|
      changes = logged_changes do
        2.times { http.put("/api/queues/%2f/q", body: %({"durable": true})) }
        2.times { http.put("/api/exchanges/%2f/x", body: %({"type": "headers", "durable": true})) }
        2.times do
          http.post("/api/bindings/%2f/e/x/q/q", body: %({"routing_key": "a\\n", "arguments": {"x-match": "any"}}))
          http.post("/api/bindings/%2f/e/amq.topic/e/x", body: %({"routing_key": "b"}))
        end
        http.put("/api/queues/%2f/q/pause")
        http.put("/api/queues/%2f/q/resume")
        http.delete("/api/queues/%2f/q/contents")
        2.times { http.delete("/api/bindings/%2f/e/amq.topic/e/x/b") }
        2.times { http.delete("/api/queues/%2f/q") }
        2.times { http.delete("/api/exchanges/%2f/x") }
      end
      changes.should eq [
        %q(action=queue.declare name="q" user="guest"),
        %q(action=exchange.declare name="x" type="headers" user="guest"),
        %q(action=queue.bind queue="q" exchange="x" binding-key="a\n" arguments="{\"x-match\":\"any\"}" user="guest"),
        %q(action=exchange.bind destination="x" source="amq.topic" binding-key="b" user="guest"),
        %q(action=queue.pause name="q" user="guest"),
        %q(action=queue.resume name="q" user="guest"),
        %q(action=queue.purge name="q" user="guest"),
        %q(action=exchange.unbind destination="x" source="amq.topic" binding-key="b" user="guest"),
        %q(action=queue.delete name="q" user="guest"),
        %q(action=exchange.delete name="x" user="guest"),
      ]
    end
  end

  it "shows who changed users, permissions and vhosts, without passwords" do
    with_http_server do |http, _|
      changes = logged_changes do
        2.times { http.put("/api/vhosts/v") }
        http.put("/api/vhost-limits/v/max-queues", body: %({"value": 5}))
        http.delete("/api/vhost-limits/v/max-queues")
        http.put("/api/users/bob", body: %({"password": "s3cret", "tags": "management,monitoring"}))
        http.put("/api/users/bob", body: %({"password": "s3cret2"}))
        http.put("/api/users/bob", body: %({"tags": "administrator"}))
        http.put("/api/permissions/v/bob", body: %({"configure": "", "read": ".*", "write": "^q$"}))
        2.times { http.delete("/api/permissions/v/bob") }
        http.post("/api/users/bulk-delete", body: %({"users": ["bob", "missing"]}))
        http.delete("/api/vhosts/v")
      end
      changes.should eq [
        %q(action=vhost.create name="v" user="guest"),
        %q(action=vhost-limit.set name="max-queues" value=5 user="guest"),
        %q(action=vhost-limit.delete name="max-queues" user="guest"),
        %q(action=user.create name="bob" tags="management,monitoring" user="guest"),
        %q(action=user.update name="bob" password-changed=true user="guest"),
        %q(action=user.update name="bob" password-changed=false tags="administrator" user="guest"),
        %q(action=permissions.set name="bob" configure="" read=".*" write="^q$" user="guest"),
        %q(action=permissions.delete name="bob" user="guest"),
        %q(action=user.delete name="bob" user="guest"),
        %q(action=vhost.delete name="v" user="guest"),
      ]
    end
  end

  it "shows who changed policies, parameters and definitions, without parameter values" do
    with_http_server do |http, _|
      policy = %({"pattern": "^q$", "definition": {"max-length": 10}})
      changes = logged_changes do
        http.put("/api/policies/%2f/p", body: policy)
        http.delete("/api/policies/%2f/p")
        http.put("/api/operator-policies/%2f/op", body: policy)
        http.delete("/api/operator-policies/%2f/op")
        http.put("/api/parameters/custom/%2f/p", body: %({"value": {"uri": "amqp://u:s3cret@host"}}))
        http.delete("/api/parameters/custom/%2f/p")
        http.put("/api/global-parameters/g", body: %({"value": "s3cret"}))
        http.delete("/api/global-parameters/g")
        http.put("/api/mqtt/permission-groups/%2f/g")
        http.put("/api/mqtt/permission-groups/%2f/g/members/bob")
        http.put("/api/mqtt/permission-groups/%2f/g/rules/r", body: %({"pattern": "a/#", "read": true}))
        http.delete("/api/mqtt/permission-groups/%2f/g/rules/r")
        http.delete("/api/mqtt/permission-groups/%2f/g/members/bob")
        http.delete("/api/mqtt/permission-groups/%2f/g")
        http.post("/api/definitions", body: "{}")
      end
      changes.should eq [
        %q(action=policy.set name="p" pattern="^q$" apply-to="all" definition="{\"max-length\":10}" user="guest"),
        %q(action=policy.delete name="p" user="guest"),
        %q(action=operator-policy.set name="op" pattern="^q$" apply-to="all" definition="{\"max-length\":10}" user="guest"),
        %q(action=operator-policy.delete name="op" user="guest"),
        %q(action=parameter.set component="custom" name="p" user="guest"),
        %q(action=parameter.delete component="custom" name="p" user="guest"),
        %q(action=global-parameter.set name="g" user="guest"),
        %q(action=global-parameter.delete name="g" user="guest"),
        %q(action=mqtt-permission-group.create name="g" user="guest"),
        %q(action=mqtt-permission-group.add-member name="g" member="bob" user="guest"),
        %q(action=mqtt-permission-group.set-rule name="g" rule="r" pattern="a/#" read=true write=false user="guest"),
        %q(action=mqtt-permission-group.delete-rule name="g" rule="r" user="guest"),
        %q(action=mqtt-permission-group.remove-member name="g" member="bob" user="guest"),
        %q(action=mqtt-permission-group.delete name="g" user="guest"),
        %q(action=definitions.import user="guest"),
      ]
    end
  end

  it "shows the vhost and the client's address" do
    with_http_server do |http, _|
      Log.capture("lmq.*", :info) do |logs|
        http.put("/api/queues/%2f/q")
        entry = logs.@entries.find!(&.message.starts_with?("action="))
        entry.data[:vhost].as_s.should eq "/"
        entry.data[:address].as_s.should start_with "127.0.0.1:"
      end
    end
  end

  it "doesn't show refused changes" do
    with_http_server do |http, s|
      s.users.create("bob", "pw", [LavinMQ::Tag::Management])
      headers = HTTP::Headers{"Authorization" => "Basic #{Base64.strict_encode("bob:pw")}"}
      changes = logged_changes do
        http.put("/api/users/eve", headers: headers, body: %({"password": "pw"})).status_code.should eq 403
        http.put("/api/queues/%2f/q", headers: headers).status_code.should eq 403
      end
      changes.should be_empty
    end
  end
end
