require "../spec_helper"

describe LavinMQ::HTTP::ExchangesController do
  describe "GET /api/exchanges" do
    it "should return all exchanges" do
      with_http_server do |http, _|
        response = http.get("/api/exchanges")
        response.status_code.should eq 200
        body = JSON.parse(response.body)
        body.as_a.empty?.should be_false
        keys = ["arguments", "internal", "auto_delete", "durable", "type", "vhost", "name"]
        body.as_a.each { |v| keys.each { |k| v.as_h.keys.should contain(k) } }
      end
    end
  end

  describe "GET /api/exchanges/vhost" do
    it "should return all exchanges for a vhost" do
      with_http_server do |http, _|
        response = http.get("/api/exchanges/%2f")
        response.status_code.should eq 200
        body = JSON.parse(response.body)
        body.as_a.empty?.should be_false
      end
    end
  end

  describe "GET /api/exchanges/vhost/name" do
    it "should return exchange" do
      with_http_server do |http, _|
        response = http.get("/api/exchanges/%2f/amq.topic")
        response.status_code.should eq 200
      end
    end

    it "should return 404 if exchange does not exist" do
      with_http_server do |http, _|
        response = http.get("/api/exchanges/%2f/404")
        response.status_code.should eq 404
      end
    end
  end

  describe "PUT /api/exchanges/vhost/name" do
    it "should create exchange" do
      with_http_server do |http, _|
        body = <<-JSON
          {
            "type": "topic",
            "durable": false,
            "internal": false,
            "auto_delete": true,
            "arguments": {
              "alternate-exchange": "spexchange"
            }
          }
          JSON
        response = http.put("/api/exchanges/%2f/spechange", body: body)
        response.status_code.should eq 201
        response = http.get("/api/exchanges/%2f/spechange")
        response.status_code.should eq 200
      end
    end

    it "should require type" do
      with_http_server do |http, _|
        response = http.put("/api/exchanges/%2f/faulty", body: "")
        response.status_code.should eq 400
        body = JSON.parse(response.body)
        body["reason"].as_s.should match(/Field 'type' is required/)
      end
    end

    it "should require a known type" do
      with_http_server do |http, _|
        unknown_type = "tut"
        body = %({ "type": "#{unknown_type}" })
        response = http.put("/api/exchanges/%2f/faulty", body: body)
        response.status_code.should eq 400
        body = JSON.parse(response.body)
        body["reason"].as_s.should match(/unknown exchange type '#{unknown_type}'/)
      end
    end

    it "should require arguments if the type demands it" do
      with_http_server do |http, _|
        body = %({ "type": "x-delayed-message" })
        response = http.put("/api/exchanges/%2f/faulty", body: body)
        response.status_code.should eq 400
        body = JSON.parse(response.body)
        body["reason"].as_s.should match(/Missing required argument/)
      end
    end

    it "should handle unexpected input" do
      with_http_server do |http, _|
        response = http.put("/api/exchanges/%2f/faulty", body: "\"{}\"")
        response.status_code.should eq 400
      end
    end

    it "should handle invalid JSON" do
      with_http_server do |http, _|
        response = http.put("/api/exchanges/%2f/faulty", body: "a")
        response.status_code.should eq 400
        body = JSON.parse(response.body)
        body["reason"].as_s.should eq("Malformed JSON")
      end
    end

    it "should require durable to be the same when overwriting" do
      with_http_server do |http, _|
        body = <<-JSON
          {
            "type": "topic",
            "durable": true,
            "arguments": {
              "alternate-exchange": "tjotjo"
            }
          }
          JSON
        response = http.put("/api/exchanges/%2f/spechange", body: body)
        response.status_code.should eq 201
        body = <<-JSON
          {
            "type": "topic",
            "durable": false,
            "arguments": {
              "alternate-exchange": "tjotjo"
            }
          }
          JSON
        response = http.put("/api/exchanges/%2f/spechange", body: body)
        response.status_code.should eq 400
      end
    end

    it "should not be possible to declare amq. prefixed exchanges" do
      with_http_server do |http, _|
        body = <<-JSON
          {
            "type": "topic"
          }
          JSON
        response = http.put("/api/exchanges/%2f/amq.test", body: body)
        response.status_code.should eq 400
      end
    end

    it "should redeclare identical delayed_message_exchange" do
      with_http_server do |http, _|
        body = <<-JSON
          {
            "type": "x-delayed-message",
            "durable": true,
            "internal": false,
            "auto_delete": false,
            "arguments": {
              "x-delayed-type": "fanout",
              "test": "hello"
            }
          }
          JSON
        response = http.put("/api/exchanges/%2f/spechange", body: body)
        response.status_code.should eq 201
        response = http.put("/api/exchanges/%2f/spechange", body: body)
        response.status_code.should eq 204
      end
    end

    it "should redeclare identical internal exchange" do
      with_http_server do |http, _|
        body = %({"type": "direct", "durable": true, "internal": true})
        response = http.put("/api/exchanges/%2f/spechange", body: body)
        response.status_code.should eq 201
        response = http.put("/api/exchanges/%2f/spechange", body: body)
        response.status_code.should eq 204
      end
    end

    it "should redeclare identical x-mqtt-topic exchange" do
      with_http_server do |http, _|
        body = %({"type": "x-mqtt-topic", "durable": true})
        response = http.put("/api/exchanges/%2f/spechange", body: body)
        response.status_code.should eq 201
        response = http.put("/api/exchanges/%2f/spechange", body: body)
        response.status_code.should eq 204
      end
    end

    it "should require config access to declare" do
      with_http_server do |http, _|
        body = <<-JSON
          {
            "type": "topic"
          }
          JSON
        hdrs = HTTP::Headers{"Authorization" => "Basic dGVzdF9wZXJtOnB3"}
        response = http.put("/api/exchanges/%2f/test_perm", headers: hdrs, body: body)
        response.status_code.should eq 401
      end
    end
  end

  describe "DELETE /api/exchanges/vhost/name" do
    it "should delete exchange" do
      with_http_server do |http, s|
        s.vhosts["/"].declare_exchange("spechange", "topic", false, false)
        response = http.delete("/api/exchanges/%2f/spechange")
        response.status_code.should eq 204
      end
    end

    it "should delete internal exchange" do
      with_http_server do |http, s|
        s.vhosts["/"].declare_exchange("spechange", "topic", false, false, true)
        response = http.delete("/api/exchanges/%2f/spechange")
        response.status_code.should eq 204
      end
    end

    it "should not delete a default exchange (amq.#)" do
      with_http_server do |http, _s|
        response = http.delete("/api/exchanges/%2f/amq.topic")
        response.status_code.should eq 403
      end
    end

    it "should not delete the default exchange" do
      with_http_server do |http, s|
        response = http.delete("/api/exchanges/%2f/amq.default")
        response.status_code.should eq 403
        s.vhosts["/"].exchange?("").should_not be_nil
      end
    end

    it "should not delete exchange if in use as source when query param if-unused is set" do
      with_http_server do |http, s|
        s.vhosts["/"].declare_exchange("spechange", "topic", false, false)
        s.vhosts["/"].declare_queue("ex_q1", false, false)
        s.vhosts["/"].bind_queue("ex_q1", "spechange", ".*")
        response = http.delete("/api/exchanges/%2f/spechange?if-unused=true")
        response.status_code.should eq 400
      end
    end

    it "should not delete exchange if in use as destination when query param if-unused is set" do
      with_http_server do |http, s|
        s.vhosts["/"].declare_exchange("spechange", "topic", false, false)
        s.vhosts["/"].declare_exchange("spechange2", "topic", false, false)
        s.vhosts["/"].bind_exchange("spechange", "spechange2", ".*")
        response = http.delete("/api/exchanges/%2f/spechange?if-unused=true")
        response.status_code.should eq 400
      end
    end
  end

  describe "GET /api/exchanges/vhost/name/bindings/source" do
    it "should list bindings" do
      with_http_server do |http, s|
        s.vhosts["/"].declare_exchange("spechange", "topic", false, false)
        s.vhosts["/"].declare_queue("ex_q1", false, false)
        s.vhosts["/"].bind_queue("ex_q1", "spechange", ".*")
        response = http.get("/api/exchanges/%2f/spechange/bindings/source")
        response.status_code.should eq 200
        body = JSON.parse(response.body)
        body.as_a.size.should eq 1
      end
    end
  end

  describe "GET /api/exchanges/vhost/name/bindings/destination" do
    it "should list bindings" do
      with_http_server do |http, s|
        s.vhosts["/"].declare_exchange("spechange", "topic", false, false)
        s.vhosts["/"].declare_exchange("spechange2", "topic", false, false)
        s.vhosts["/"].bind_exchange("spechange", "spechange2", ".*")
        response = http.get("/api/exchanges/%2f/spechange/bindings/destination")
        response.status_code.should eq 200
        body = JSON.parse(response.body)
        body.as_a.size.should eq 1
      end
    end
  end

  describe "POST /api/exchanges/vhost/name/publish" do
    it "should publish" do
      with_http_server do |http, s|
        s.vhosts["/"].declare_exchange("spechange", "topic", false, false)
        s.vhosts["/"].declare_queue("q1p", false, false)
        s.vhosts["/"].bind_queue("q1p", "spechange", "*")
        body = <<-JSON
          {
            "properties": {},
            "routing_key": "rk",
            "payload": "test",
            "payload_encoding": "string"
          }
          JSON
        response = http.post("/api/exchanges/%2f/spechange/publish", body: body)
        response.status_code.should eq 200
        body = JSON.parse(response.body)
        body["routed"].as_bool.should be_true
        s.vhosts["/"].queue("q1p").message_count.should eq 1
      end
    end

    it "should require expiration to be a number" do
      with_http_server do |http, _|
        body = <<-JSON
          {
            "properties": { "expiration": "foo" },
            "routing_key": "rk",
            "payload": "test",
            "payload_encoding": "string"
          }
          JSON
        response = http.post("/api/exchanges/%2f/amq.direct/publish", body: body)
        response.status_code.should eq 400
        body = JSON.parse(response.body)
        body["reason"].as_s.should eq "Expiration not a number"
      end
    end

    it "should require expiration to be a non-negative number" do
      with_http_server do |http, _|
        body = <<-JSON
          {
            "properties": { "expiration": -100 },
            "routing_key": "rk",
            "payload": "test",
            "payload_encoding": "string"
          }
          JSON
        response = http.post("/api/exchanges/%2f/amq.direct/publish", body: body)
        response.status_code.should eq 400
        body = JSON.parse(response.body)
        body["reason"].as_s.should eq "Negative expiration not allowed"
      end
    end

    it "should require all args" do
      with_http_server do |http, s|
        s.vhosts["/"].declare_exchange("spechange", "topic", false, false)
        response = http.post("/api/exchanges/%2f/spechange/publish", body: "")
        response.status_code.should eq 400
        body = JSON.parse(response.body)
        body["reason"].as_s.should match(/Fields .+ are required/)
      end
    end

    it "should handle string encoding" do
      with_http_server do |http, s|
        body = <<-JSON
          {
            "properties": {},
            "routing_key": "rk",
            "payload": "test",
            "payload_encoding": "string"
          }
          JSON
        with_channel(s) do |ch|
          q = ch.queue("q2", durable: false)
          x = ch.exchange("str_enc", "topic", passive: false)
          q.bind(x.name, "*")
          response = http.post("/api/exchanges/%2f/str_enc/publish", body: body)
          response.status_code.should eq 200
          msgs = [] of AMQP::Client::DeliverMessage
          q.subscribe { |msg| msgs << msg }
          wait_for { msgs.size == 1 }
          msgs.first.body_io.to_s.should eq("test")
        end
      end
    end

    it "should handle base64 encoding" do
      with_http_server do |http, s|
        payload = Base64.urlsafe_encode("test")
        body = <<-JSON
          {
            "properties": {},
            "routing_key": "rk",
            "payload": "#{payload}",
            "payload_encoding": "base64"
          }
          JSON
        with_channel(s) do |ch|
          q = ch.queue("q2", durable: false)
          x = ch.exchange("str_enc", "topic", passive: false)
          q.bind(x.name, "*")
          response = http.post("/api/exchanges/%2f/str_enc/publish", body: body)
          response.status_code.should eq 200
          msgs = [] of AMQP::Client::DeliverMessage
          q.subscribe { |msg| msgs << msg }
          wait_for { msgs.size == 1 }
          msgs.first.body_io.to_s.should eq("test")
        end
      end
    end

    it "should refuse to publish when the server is low on disk space" do
      # Keeps the stats loop from starting flow again
      LavinMQ::Config.instance.free_disk_min = Int64::MAX
      with_http_server do |http, s|
        s.vhosts["/"].declare_queue("disk_q", false, false)
        s.flow(false)
        body = <<-JSON
          {
            "properties": {},
            "routing_key": "disk_q",
            "payload": "test",
            "payload_encoding": "string"
          }
          JSON
        response = http.post("/api/exchanges/%2f/amq.default/publish", body: body)
        response.status_code.should eq 412
        JSON.parse(response.body)["reason"].as_s.should eq "Server low on disk space"
        s.vhosts["/"].queue("disk_q").message_count.should eq 0
      ensure
        s.flow(true)
      end
    ensure
      LavinMQ::Config.instance.free_disk_min = 0
    end

    it "should return routed:false instead of 500 when queue rejects on overflow" do
      with_http_server do |http, s|
        args = LavinMQ::AMQP::Table.new({"x-max-length" => 1_i64, "x-overflow" => "reject-publish"})
        s.vhosts["/"].declare_exchange("of_ex", "topic", false, false)
        s.vhosts["/"].declare_queue("of_q", false, false, args)
        s.vhosts["/"].bind_queue("of_q", "of_ex", "rk")
        body = <<-JSON
          {
            "properties": {},
            "routing_key": "rk",
            "payload": "test",
            "payload_encoding": "string"
          }
          JSON
        response = http.post("/api/exchanges/%2f/of_ex/publish", body: body)
        response.status_code.should eq 200
        JSON.parse(response.body)["routed"].as_bool.should be_true
        response = http.post("/api/exchanges/%2f/of_ex/publish", body: body)
        response.status_code.should eq 200
        JSON.parse(response.body)["routed"].as_bool.should be_false
        s.vhosts["/"].queue("of_q").message_count.should eq 1
      end
    end

    it "delivers to non-overflowing queues even when one bound queue rejects" do
      with_http_server do |http, s|
        args = LavinMQ::AMQP::Table.new({"x-max-length" => 1_i64, "x-overflow" => "reject-publish"})
        s.vhosts["/"].declare_exchange("mof_ex", "topic", false, false)
        s.vhosts["/"].declare_queue("mof_full", false, false, args)
        s.vhosts["/"].declare_queue("mof_open", false, false)
        s.vhosts["/"].bind_queue("mof_full", "mof_ex", "rk")
        s.vhosts["/"].bind_queue("mof_open", "mof_ex", "rk")
        body = <<-JSON
          {
            "properties": {},
            "routing_key": "rk",
            "payload": "test",
            "payload_encoding": "string"
          }
          JSON
        response = http.post("/api/exchanges/%2f/mof_ex/publish", body: body)
        response.status_code.should eq 200
        JSON.parse(response.body)["routed"].as_bool.should be_true
        response = http.post("/api/exchanges/%2f/mof_ex/publish", body: body)
        response.status_code.should eq 200
        JSON.parse(response.body)["routed"].as_bool.should be_false
        s.vhosts["/"].queue("mof_full").message_count.should eq 1
        s.vhosts["/"].queue("mof_open").message_count.should eq 2
      end
    end
  end

  describe "GET /api/exchanges/vhost/name with x-hash-on argument" do
    it "should include x-hash-on in effective_arguments for consistent hash exchange" do
      with_http_server do |http, _|
        body = <<-JSON
          {
            "type": "x-consistent-hash",
            "durable": false,
            "arguments": {
              "x-hash-on": "cluster"
            }
          }
          JSON
        response = http.put("/api/exchanges/%2f/test-hash", body: body)
        response.status_code.should eq 201
        response = http.get("/api/exchanges/%2f/test-hash")
        response.status_code.should eq 200
        body = JSON.parse(response.body)
        body["effective_arguments"].as_a.should contain("x-hash-on")
      end
    end

    it "should not include x-hash-on in effective_arguments when not set" do
      with_http_server do |http, _|
        body = <<-JSON
          {
            "type": "x-consistent-hash",
            "durable": false
          }
          JSON
        response = http.put("/api/exchanges/%2f/test-hash-2", body: body)
        response.status_code.should eq 201
        response = http.get("/api/exchanges/%2f/test-hash-2")
        response.status_code.should eq 200
        body = JSON.parse(response.body)
        body["effective_arguments"].as_a.should_not contain("x-hash-on")
      end
    end
  end

  describe "the mqtt exchange" do
    it "is listed first" do
      with_http_server do |http, _|
        {http.get("/api/exchanges"), http.get("/api/exchanges/%2f")}.each do |response|
          response.status_code.should eq 200
          first = JSON.parse(response.body).as_a.first
          first["name"].should eq LavinMQ::MQTT::EXCHANGE
          first["type"].should eq "mqtt"
        end
        response = http.get("/api/exchanges/%2f?page=1&name=mqtt")
        JSON.parse(response.body)["items"].as_a.map(&.["name"]).should eq [LavinMQ::MQTT::EXCHANGE]
      end
    end

    it "is shown with the policies that match it" do
      with_http_server do |http, s|
        v = s.vhosts["/"]
        v.add_policy("all", ".*", "all", {"max-length" => JSON::Any.new(10)}, 0_i8)
        v.add_policy("mqtt", "^mqtt\\.", "exchanges", {"alternate-exchange" => JSON::Any.new("ae")}, 2_i8)
        v.add_policy("queues", ".*", "queues", {"max-length" => JSON::Any.new(20)}, 5_i8)
        v.add_operator_policy("op", "^mqtt", "all", {"max-length" => JSON::Any.new(5)}, 1_i8)
        response = http.get("/api/exchanges/%2f/#{LavinMQ::MQTT::EXCHANGE}")
        response.status_code.should eq 200
        body = JSON.parse(response.body)
        body["name"].should eq LavinMQ::MQTT::EXCHANGE
        body["type"].should eq "mqtt"
        body["internal"].should be_true
        body["policy"].should eq "mqtt"
        body["operator_policy"].should eq "op"
        body["effective_policy_definition"].should eq JSON.parse(%({"alternate-exchange": "ae", "max-length": 5}))
      end
    end

    it "can only be redeclared with its own properties" do
      with_http_server do |http, s|
        x = LavinMQ::MQTT::EXCHANGE
        http.put("/api/exchanges/%2f/#{x}", body: %({"type": "topic"})).status_code.should eq 400
        http.put("/api/exchanges/%2f/#{x}", body: %({"type": "mqtt", "internal": true})).status_code.should eq 204
        s.vhosts["/"].exchange?(x).should be_nil
      end
    end

    it "can't be deleted or published to" do
      with_http_server do |http, _|
        x = LavinMQ::MQTT::EXCHANGE
        http.delete("/api/exchanges/%2f/#{x}").status_code.should eq 403
        http.post("/api/exchanges/%2f/#{x}/publish", body: "{}").status_code.should eq 400
      end
    end
  end
end
