require "../spec_helper"

private def logged_changes(&)
  Log.capture("lmq.*", :info) do |logs|
    yield
    return logs.@entries.map(&.message).select(/^action=/)
  end
  raise "unreachable"
end

describe LavinMQ::HTTP::Server do
  describe "LavinMQ-Version header" do
    it "advertises the server version on API responses" do
      with_http_server do |http, _|
        response = http.get("/api/whoami")
        response.headers["LavinMQ-Version"].should eq LavinMQ::VERSION
      end
    end

    it "advertises the stats interval on API responses" do
      with_http_server do |http, _|
        response = http.get("/api/whoami")
        response.headers["LavinMQ-Stats-Interval"].should eq LavinMQ::Config.instance.stats_interval.to_s
      end
    end

    it "is not set on static/HTML responses" do
      with_http_server do |http, _|
        response = ::HTTP::Client.get("#{http.addr}/login")
        response.headers["LavinMQ-Version"]?.should be_nil
      end
    end
  end

  describe "GET /api/livelog" do
    it "sends the response headers before the event stream" do
      with_http_server do |http, _|
        ::HTTP::Client.new(URI.parse http.test_uri("")) do |client|
          client.read_timeout = 5.seconds
          client.get("/api/livelog", headers: http.test_headers) do |response|
            response.status_code.should eq 200
            response.headers["Content-Type"].should eq "text/event-stream"
            entry = ::Log::Entry.new("spec", :warn, "livelog", ::Log::Metadata.empty, nil)
            ::Log::InMemoryBackend.instance.write(entry)
            response.body_io.read_line.should start_with "id: "
          end
        end
      end
    end
  end

  describe "GET /api/overview" do
    it "is sent with Content-Length instead of chunked" do
      with_http_server do |http, _|
        response = http.get("/api/overview")
        response.status_code.should eq 200
        response.headers["Content-Length"]?.should_not be_nil
        response.headers["Transfer-Encoding"]?.should be_nil
      end
    end

    it "should refuse access if no basic auth header" do
      with_http_server do |http, _|
        response = ::HTTP::Client.get("#{http.addr}/api/overview")
        response.status_code.should eq 401
      end
    end

    it "should refuse access if user does not exist" do
      with_http_server do |http, s|
        s.users.delete("arnold")
        # arnold:pw
        response = http.get("/api/overview",
          headers: ::HTTP::Headers{"Authorization" => "Basic YXJub2xkOnB3"})
        response.status_code.should eq 401
      end
    end

    it "should refuse access if password does not match" do
      with_http_server do |http, _|
        # guest:pw
        response = http.get("/api/overview",
          headers: ::HTTP::Headers{"Authorization" => "Basic Z3Vlc3Q6cHc="})
        response.status_code.should eq 401
      end
    end

    it "should allow access if user is correct" do
      with_http_server do |http, _|
        response = http.get("/api/overview")
        response.status_code.should eq 200
      end
    end

    it "should filter stats if x-vhost header is set" do
      with_http_server do |http, _|
        response = http.get("/api/whoami")
        response.status_code.should eq 200
      end
    end

    it "should count returned unroutable messages in message_stats" do
      with_http_server do |http, s|
        with_channel(s) do |ch|
          returned = Channel(Nil).new
          ch.on_return { |_msg| returned.send nil }
          ch.basic_publish("m1", "amq.direct", "none", mandatory: true)
          returned.receive
        end
        response = http.get("/api/overview")
        count = JSON.parse(response.body).dig("message_stats", "return_unroutable")
        count.should eq 1
      end
    end

    it "should return sum of all published messages" do
      with_http_server do |http, s|
        response = http.get("/api/overview")
        before_count = JSON.parse(response.body).dig("message_stats", "publish")

        with_channel(s) do |ch|
          q1 = ch.queue("stats_q1", exclusive: true)
          q2 = ch.queue("stats_q2", exclusive: true)
          5.times do
            q1.publish_confirm "m"
            q2.publish_confirm "m"
          end
        end

        response = http.get("/api/overview")
        count = JSON.parse(response.body).dig("message_stats", "publish")
        count.should eq(before_count.as_i + 10)
      end
    end

    it "should log queue totals over the same window as the rates" do
      with_http_server do |http, s|
        3.times { s.update_stats_rates }
        with_channel(s) do |ch|
          ch.queue("totals_q", exclusive: true)
          s.update_stats_rates
          body = JSON.parse(http.get("/api/overview").body)
          rates_size = body.dig("recv_oct_details", "log").size
          body.dig("queue_totals", "messages_ready_log").size.should eq rates_size
          body.dig("queue_totals", "messages_unacknowledged_log").size.should eq rates_size
          body.dig("queue_totals", "messages_log").size.should eq rates_size
        end
      end
    end

    it "should return the number of published messages" do
      with_http_server do |http, s|
        response = http.get("/api/overview")
        before_count = JSON.parse(response.body).dig("message_stats", "publish")

        with_channel(s) do |ch|
          x = ch.fanout_exchange
          q1 = ch.queue("stats_q1", exclusive: true)
          q2 = ch.queue("stats_q2", exclusive: true)
          q3 = ch.queue("stats_q3", exclusive: true)
          ch.queue_bind(q1.name, x.name, "#")
          ch.queue_bind(q2.name, x.name, "#")
          ch.queue_bind(q3.name, x.name, "#")
          5.times do
            x.publish_confirm("m", "stats")
          end
        end

        response = http.get("/api/overview")
        count = JSON.parse(response.body).dig("message_stats", "publish")
        count.should eq(before_count.as_i + 5)
      end
    end

    it "should return the number of bindings in object_totals" do
      with_http_server do |http, s|
        response = http.get("/api/overview")
        before_count = JSON.parse(response.body).dig("object_totals", "bindings").as_i

        with_channel(s) do |ch|
          x = ch.fanout_exchange
          q1 = ch.queue("bindings_q1", exclusive: true)
          q2 = ch.queue("bindings_q2", exclusive: true)
          ch.queue_bind(q1.name, x.name, "#")
          ch.queue_bind(q2.name, x.name, "#")

          response = http.get("/api/overview")
          count = JSON.parse(response.body).dig("object_totals", "bindings").as_i
          count.should eq(before_count + 2)
        end
      end
    end

    it "should return the number of acked and delivered messages" do
      with_http_server do |http, s|
        response = http.get("/api/overview")
        before_ack_count = JSON.parse(response.body).dig("message_stats", "ack")
        before_deliver_count = JSON.parse(response.body).dig("message_stats", "deliver")
        before_deliver_get_count = JSON.parse(response.body).dig("message_stats", "deliver_get")

        with_channel(s) do |ch|
          q1 = ch.queue("stats_q1", exclusive: true)
          5.times do
            q1.publish_confirm("m")
          end
          c = 0
          q1.subscribe(no_ack: false) do |msg|
            ch.basic_ack(msg.delivery_tag)
            c += 1
          end
          wait_for { c == 5 }
        end

        response = http.get("/api/overview")
        count = JSON.parse(response.body).dig("message_stats", "ack")
        count.should eq(before_ack_count.as_i + 5)
        count = JSON.parse(response.body).dig("message_stats", "deliver")
        count.should eq(before_deliver_count.as_i + 5)
        count = JSON.parse(response.body).dig("message_stats", "deliver_get")
        count.should eq(before_deliver_get_count.as_i + 5)
      end
    end

    it "should return the number of rejected and redelivered messages" do
      with_http_server do |http, s|
        response = http.get("/api/overview")
        before_redeliver_count = JSON.parse(response.body).dig("message_stats", "redeliver")
        before_reject_count = JSON.parse(response.body).dig("message_stats", "reject")
        rejected = false

        with_channel(s) do |ch|
          q1 = ch.queue("stats_q1", exclusive: true)
          q1.publish_confirm("m")
          q1.subscribe(no_ack: false) do |msg|
            msg.reject(requeue: true) unless rejected
            msg.ack if rejected
            rejected = true
          end
          wait_for { ch.queue_declare("stats_q1", passive: true)[:message_count] == 0 }
        end

        response = http.get("/api/overview")
        count = JSON.parse(response.body).dig("message_stats", "redeliver")
        count.should eq(before_redeliver_count.as_i + 1)
        count = JSON.parse(response.body).dig("message_stats", "reject")
        count.should eq(before_reject_count.as_i + 1)
      end
    end

    it "should return the number of message gets" do
      with_http_server do |http, s|
        response = http.get("/api/overview")
        before_count = JSON.parse(response.body).dig("message_stats", "get")
        before_count_deliver_get = JSON.parse(response.body).dig("message_stats", "deliver_get")

        with_channel(s) do |ch|
          q1 = ch.queue("stats_q1", exclusive: true)
          5.times do
            q1.publish_confirm("m")
          end
          5.times do
            q1.get(false).should_not be_nil
          end
        end

        response = http.get("/api/overview")
        count = JSON.parse(response.body).dig("message_stats", "get")
        count.should eq(before_count.as_i + 5)
        count = JSON.parse(response.body).dig("message_stats", "deliver_get")
        count.should eq(before_count_deliver_get.as_i + 5)
      end
    end
  end

  it "should return the number of message deliver_gets" do
    with_http_server do |http, s|
      response = http.get("/api/overview")
      before_count = JSON.parse(response.body).dig("message_stats", "deliver_get")

      with_channel(s) do |ch|
        q1 = ch.queue("stats_q1", exclusive: true)
        10.times do
          q1.publish_confirm("m")
        end
        5.times do
          q1.get.should_not be_nil
        end
      end

      response = http.get("/api/overview")
      count = JSON.parse(response.body).dig("message_stats", "deliver_get")
      count.should eq(before_count.as_i + 5)
    end
  end

  describe "GET /api/aliveness-test/vhost" do
    it "should run aliveness-test" do
      with_http_server do |http, _|
        response = http.get("/api/aliveness-test/%2f")
        response.status_code.should eq 200
        body = JSON.parse(response.body)
        body["status"].as_s.should eq "ok"
      end
    end
  end

  describe "PUT /api/vhost-limits/vhost/type" do
    it "clears max-connections with a negative value" do
      with_http_server do |http, s|
        s.vhosts["/"].max_connections = 100
        response = http.put("/api/vhost-limits/%2f/max-connections", body: %({"value": -1}))
        response.status_code.should eq 204
        s.vhosts["/"].max_connections.should be_nil
        restart_server(s)
        s.vhosts["/"].max_connections.should be_nil
      end
    end

    it "clears max-queues with a negative value" do
      with_http_server do |http, s|
        s.vhosts["/"].max_queues = 100
        response = http.put("/api/vhost-limits/%2f/max-queues", body: %({"value": -1}))
        response.status_code.should eq 204
        s.vhosts["/"].max_queues.should be_nil
        restart_server(s)
        s.vhosts["/"].max_queues.should be_nil
      end
    end
  end

  describe "DELETE /api/vhost-limits/vhost/type" do
    it "clears max-connections" do
      with_http_server do |http, s|
        s.vhosts["/"].max_connections = 100
        response = http.delete("/api/vhost-limits/%2f/max-connections")
        response.status_code.should eq 204
        s.vhosts["/"].max_connections.should be_nil
        restart_server(s)
        s.vhosts["/"].max_connections.should be_nil
      end
    end

    it "clears max-queues" do
      with_http_server do |http, s|
        s.vhosts["/"].max_queues = 100
        response = http.delete("/api/vhost-limits/%2f/max-queues")
        response.status_code.should eq 204
        s.vhosts["/"].max_queues.should be_nil
        restart_server(s)
        s.vhosts["/"].max_queues.should be_nil
      end
    end
  end

  describe "Pagination" do
    it "should page results" do
      with_http_server do |http, _|
        response = http.get("/api/vhosts?page=1&page_size=1")
        response.status_code.should eq 200
        body = JSON.parse(response.body)
        keys = ["filtered_count", "items", "item_count", "page", "page_size", "total_count"]
        keys.each { |k| body.as_h.keys.should contain(k) }
      end
    end
  end

  describe "Sorting" do
    it "should sort results" do
      with_http_server do |http, s|
        s.vhosts.create("x-vhost")
        s.vhosts.create("a-vhost")
        response = http.get("/api/vhosts?page=1&sort=name")
        response.status_code.should eq 200
        items = JSON.parse(response.body).as_h["items"].as_a
        items.first["name"].should eq "/"
        items.last["name"].should eq "x-vhost"
      end
    end

    it "should sort reverse results" do
      with_http_server do |http, s|
        s.vhosts.create("a-vhost")
        s.vhosts.create("x-vhost")
        response = http.get("/api/vhosts?page=1&sort=name&sort_reverse=true")
        response.status_code.should eq 200
        items = JSON.parse(response.body).as_h["items"].as_a
        items.first["name"].should eq "x-vhost"
        items.last["name"].should eq "/"
      end
    end

    it "should sort by column with nil values" do
      with_http_server do |http, s|
        vhost = s.vhosts["/"]
        vhost.declare_exchange("no-policy-ex", "direct", durable: false, auto_delete: false)
        vhost.declare_exchange("has-policy-ex", "direct", durable: false, auto_delete: false)
        definitions = {"federation-upstream" => JSON::Any.new("test")} of String => JSON::Any
        vhost.add_policy("test-policy", "^has-policy", "exchanges", definitions, 0_i8)

        response = http.get("/api/exchanges/%2F?page=1&sort=policy")
        response.status_code.should eq 200
        items = JSON.parse(response.body).as_h["items"].as_a
        policies = items.map { |i| i["policy"]?.try(&.as_s?) }
        non_nil = policies.compact
        non_nil.should eq non_nil.sort

        response = http.get("/api/exchanges/%2F?page=1&sort=policy&sort_reverse=true")
        response.status_code.should eq 200
      end
    end

    it "should sort by column when all values are nil" do
      with_http_server do |http, s|
        vhost = s.vhosts["/"]
        vhost.declare_exchange("no-policy-a", "direct", durable: false, auto_delete: false)
        vhost.declare_exchange("no-policy-b", "direct", durable: false, auto_delete: false)

        response = http.get("/api/exchanges/%2F?page=1&sort=policy")
        response.status_code.should eq 200

        response = http.get("/api/exchanges/%2F?page=1&sort=policy&sort_reverse=true")
        response.status_code.should eq 200
      end
    end

    it "should sort results by nested keys" do
      # Keeps the stats loop from zeroing the rates set below
      LavinMQ::Config.instance.stats_interval = 60_000
      with_http_server do |http, s|
        vhost = s.vhosts["/"]
        vhost.declare_exchange "b-exchange", "direct", durable: true, auto_delete: false
        vhost.declare_exchange "a-exchange", "direct", durable: true, auto_delete: false
        vhost.declare_queue "b-queue", durable: true, auto_delete: false
        spawn do
          with_channel(s) do |ch|
            x = ch.exchange("b-exchange", "direct")
            q = ch.queue("b-queue", durable: true)
            q.bind(x.name, q.name)
            100.times { x.publish("msg", q.name) }
          end
        end
        exchange = vhost.exchange("b-exchange")
        wait_for { exchange.details_tuple["message_stats"]["publish_in"] == 100 }
        s.update_stats_rates
        exchange.details_tuple["message_stats"]["publish_in_details"]["rate"].should be > 0
        response = http.get("/api/exchanges?page=1&sort=message_stats.publish_in_details.rate&sort_reverse=false")
        response.status_code.should eq 200
        items = JSON.parse(response.body).as_h["items"].as_a
        items.last["name"].should eq "b-exchange"

        response = http.get("/api/exchanges?page=1&sort=message_stats.publish_in_details.rate&sort_reverse=true")
        response.status_code.should eq 200
        items = JSON.parse(response.body).as_h["items"].as_a
        items.first["name"].should eq "b-exchange"
      end
    end
  end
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
        http.delete("/api/queues/%2f/q/contents?count=1")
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
        %q(action=queue.purge name="q" count=1 user="guest"),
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
        %q(action=policy.set name="p" pattern="^q$" apply-to="all" priority=0 definition="{\"max-length\":10}" user="guest"),
        %q(action=policy.delete name="p" user="guest"),
        %q(action=operator-policy.set name="op" pattern="^q$" apply-to="all" priority=0 definition="{\"max-length\":10}" user="guest"),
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

  it "shows who imported definitions when the import fails halfway" do
    with_http_server do |http, s|
      changes = logged_changes do
        body = %({"vhosts": [{"name": "imported"}], "queues": [{"name": "q", "vhost": "/"}]})
        http.post("/api/definitions", body: body).success?.should be_false
      end
      s.vhosts["imported"]?.should_not be_nil
      changes.should eq [%q(action=definitions.import user="guest")]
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
