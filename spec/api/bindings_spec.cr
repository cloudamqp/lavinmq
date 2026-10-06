require "../spec_helper"

describe LavinMQ::HTTP::BindingsController do
  describe "GET /api/bindings" do
    it "should return all bindings" do
      with_http_server do |http, s|
        s.vhosts["/"].declare_exchange("be1", "topic", false, false)
        s.vhosts["/"].declare_queue("bindings_q1", false, false)
        s.vhosts["/"].bind_queue("bindings_q1", "be1", ".*")
        response = http.get("/api/bindings")
        response.status_code.should eq 200
        body = JSON.parse(response.body)
        body.as_a.empty?.should be_false
        keys = ["source", "vhost", "destination", "destination_type", "routing_key", "arguments",
                "properties_key"]
        body.as_a.each { |v| keys.each { |k| v.as_h.keys.should contain(k) } }
      end
    end
  end

  describe "GET /api/bindings/vhost" do
    it "should return all bindings for a vhost" do
      with_http_server do |http, s|
        s.vhosts["/"].declare_exchange("be1", "topic", false, false)
        s.vhosts["/"].declare_queue("bindings_q1", false, false)
        s.vhosts["/"].bind_queue("bindings_q1", "be1", ".*")
        response = http.get("/api/bindings/%2f")
        response.status_code.should eq 200
        body = JSON.parse(response.body)
        body.as_a.empty?.should be_false
      end
    end
  end

  describe "GET /api/bindings/vhost/e/exchange/q/queue" do
    it "should return bindings" do
      with_http_server do |http, s|
        s.vhosts["/"].declare_exchange("be1", "topic", false, false)
        s.vhosts["/"].declare_queue("bindings_q1", false, false)
        s.vhosts["/"].bind_queue("bindings_q1", "be1", ".*")
        response = http.get("/api/bindings/%2f/e/be1/q/bindings_q1")
        response.status_code.should eq 200
        body = JSON.parse(response.body)
        body.as_a.empty?.should be_false
      end
    end

    it "should return the implicit binding for the default exchange" do
      with_http_server do |http, s|
        s.vhosts["/"].declare_queue("bindings_q1", false, false)
        response = http.get("/api/bindings/%2f/e/amq.default/q/bindings_q1")
        response.status_code.should eq 200
        body = JSON.parse(response.body)
        body[0]["routing_key"].should eq "bindings_q1"
      end
    end

    it "should return 404 if exchange does not exist" do
      with_http_server do |http, _|
        response = http.get("/api/bindings/%2f/e/404/q/404")
        response.status_code.should eq 404
      end
    end
  end

  describe "POST /api/bindings/vhost/e/exchange/q/queue" do
    it "should refuse binding a delayed exchange to its internal queue" do
      with_http_server do |http, s|
        args = LavinMQ::AMQP::Table.new({"x-delayed-exchange" => true})
        s.vhosts["/"].declare_exchange("bindings_delayed", "topic", true, false, arguments: args)
        internal_q = "amq.delayed-bindings_delayed"
        s.vhosts["/"].queue?(internal_q).should_not be_nil
        body = %({ "routing_key": "#" })
        response = http.post("/api/bindings/%2f/e/bindings_delayed/q/#{internal_q}", body: body)
        response.status_code.should eq 403
        bindings = http.get("/api/bindings/%2f/e/bindings_delayed/q/#{internal_q}")
        JSON.parse(bindings.body).as_a.should be_empty
      end
    end

    it "should refuse binding an internal queue to any exchange" do
      with_http_server do |http, s|
        args = LavinMQ::AMQP::Table.new({"x-delayed-exchange" => true})
        s.vhosts["/"].declare_exchange("bindings_delayed2", "topic", true, false, arguments: args)
        internal_q = "amq.delayed-bindings_delayed2"
        s.vhosts["/"].queue?(internal_q).should_not be_nil
        body = %({ "routing_key": "rk" })
        response = http.post("/api/bindings/%2f/e/amq.direct/q/#{internal_q}", body: body)
        response.status_code.should eq 403
        bindings = http.get("/api/bindings/%2f/e/amq.direct/q/#{internal_q}")
        JSON.parse(bindings.body).as_a.should be_empty
      end
    end

    it "should create binding" do
      with_http_server do |http, s|
        s.vhosts["/"].declare_exchange("be1", "topic", false, false)
        s.vhosts["/"].declare_queue("bindings_q1", false, false)
        body = <<-JSON
          {
            "routing_key": "rk",
            "arguments": {}
          }
          JSON
        response = http.post("/api/bindings/%2f/e/be1/q/bindings_q1", body: body)
        response.status_code.should eq 201
        response.headers["Location"].should eq "bindings_q1/rk"
        s.vhosts["/"].exchange("be1").bindings_details.first.routing_key.should eq "rk"
      end
    end

    it "should inform about required fields" do
      with_http_server do |http, s|
        s.vhosts["/"].declare_exchange("be1", "topic", false, false)
        s.vhosts["/"].declare_queue("bindings_q1", false, false)

        response = http.post("/api/bindings/%2f/e/be1/q/bindings_q1", body: "")
        response.status_code.should eq 400
        body = JSON.parse(response.body)
        body["reason"].as_s.should match(/Field .+ is required/)
      end
    end

    it "should return 404 if exchange does not exist" do
      with_http_server do |http, _|
        response = http.get("/api/bindings/%2f/e/404/q/404")
        response.status_code.should eq 404
      end
    end

    it "should return forbidden for the default exchange" do
      with_http_server do |http, s|
        s.vhosts["/"].declare_queue("bindings_q2", false, false)
        body = <<-JSON
          {
            "routing_key": "rk",
            "arguments": {}
          }
          JSON
        response = http.post("/api/bindings/%2f/e/amq.default/q/bindings_q2", body: body)
        response.status_code.should eq 403
      end
    end

    it "should return bad request for invalid routing key on consistent hash exchange" do
      with_http_server do |http, s|
        s.vhosts["/"].declare_exchange("ch1", "x-consistent-hash", false, false)
        s.vhosts["/"].declare_queue("bindings_q1", false, false)
        body = <<-JSON
          {
            "routing_key": "",
            "arguments": {}
          }
          JSON
        response = http.post("/api/bindings/%2f/e/ch1/q/bindings_q1", body: body)
        response.status_code.should eq 400
        body = JSON.parse(response.body)
        body["reason"].as_s.should contain("number")
      end
    end
  end

  describe "GET /api/bindings/vhost/e/exchange/q/queue/props" do
    it "should return binding" do
      with_http_server do |http, s|
        s.vhosts["/"].declare_exchange("be1", "topic", false, false)
        s.vhosts["/"].declare_queue("bindings_q1", false, false)
        s.vhosts["/"].bind_queue("bindings_q1", "be1", ".*")
        response = http.get("/api/bindings/%2f/e/be1/q/bindings_q1")
        binding = JSON.parse(response.body)
        props = binding[0]["properties_key"].as_s
        response = http.get("/api/bindings/%2f/e/be1/q/bindings_q1/#{props}")
        response.status_code.should eq 200
      end
    end
  end

  describe "DELETE /api/bindings/vhost/e/exchange/q/queue/props" do
    it "should delete binding" do
      with_http_server do |http, s|
        s.vhosts["/"].declare_exchange("be1", "topic", false, false)
        s.vhosts["/"].declare_queue("bindings_q1", false, false)
        s.vhosts["/"].bind_queue("bindings_q1", "be1", ".*")
        response = http.get("/api/bindings/%2f/e/be1/q/bindings_q1")
        binding = JSON.parse(response.body)
        props = binding[0]["properties_key"].as_s
        response = http.delete("/api/bindings/%2f/e/be1/q/bindings_q1/#{props}")
        response.status_code.should eq 204
        s.vhosts["/"].exchange("be1").bindings_details.empty?.should be_true
      end
    end

    it "should return forbidden for the default exchange" do
      with_http_server do |http, s|
        s.vhosts["/"].declare_queue("bindings_q1", false, false)
        response = http.delete("/api/bindings/%2f/e/amq.default/q/bindings_q1/bindings_q1")
        response.status_code.should eq 403
      end
    end
  end

  describe "GET /api/bindings/vhost/e/source/e/destination" do
    it "should return bindings" do
      with_http_server do |http, s|
        s.vhosts["/"].declare_exchange("be1", "topic", false, false)
        s.vhosts["/"].declare_exchange("be2", "topic", false, false)
        s.vhosts["/"].bind_exchange("be2", "be1", ".*")
        response = http.get("/api/bindings/%2f/e/be1/e/be2")
        response.status_code.should eq 200
        body = JSON.parse(response.body)
        body.as_a.empty?.should be_false
      end
    end
  end

  describe "POST /api/bindings/vhost/e/source/e/destination" do
    it "should create binding" do
      with_http_server do |http, s|
        s.vhosts["/"].declare_exchange("be1", "topic", false, false)
        s.vhosts["/"].declare_exchange("be2", "topic", false, false)
        body = <<-JSON
          {
            "routing_key": "rk",
            "arguments": {}
          }
          JSON
        response = http.post("/api/bindings/%2f/e/be1/e/be2", body: body)
        response.status_code.should eq 201
      end
    end

    it "should return forbidden for the default exchange" do
      with_http_server do |http, _|
        body = <<-JSON
          {
            "routing_key": "rk",
            "arguments": {}
          }
          JSON
        response = http.post("/api/bindings/%2f/e/amq.default/e/amq.direct", body: body)
        response.status_code.should eq 403
      end
    end
  end

  describe "GET /api/bindings/vhost/e/source/e/destination/props" do
    it "should return binding" do
      with_http_server do |http, s|
        s.vhosts["/"].declare_exchange("be1", "topic", false, false)
        s.vhosts["/"].declare_exchange("be2", "topic", false, false)
        s.vhosts["/"].bind_exchange("be2", "be1", ".*")
        response = http.get("/api/bindings/%2f/e/be1/e/be2")
        binding = JSON.parse(response.body)
        props = binding[0]["properties_key"].as_s
        response = http.get("/api/bindings/%2f/e/be1/e/be2/#{props}")
        response.status_code.should eq 200
      end
    end
  end

  describe "DELETE /api/bindings/vhost/e/source/e/destination/props" do
    it "should delete binding" do
      with_http_server do |http, s|
        s.vhosts["/"].declare_exchange("be1", "topic", false, false)
        s.vhosts["/"].declare_exchange("be2", "topic", false, false)
        s.vhosts["/"].bind_exchange("be2", "be1", ".*")
        response = http.get("/api/bindings/%2f/e/be1/e/be2")
        binding = JSON.parse(response.body)
        props = binding[0]["properties_key"].as_s
        response = http.delete("/api/bindings/%2f/e/be1/e/be2/#{props}")
        response.status_code.should eq 204
      end
    end

    it "should return forbidden for the default exchange" do
      with_http_server do |http, _|
        response = http.delete("/api/bindings/%2f/e/amq.default/e/amq.direct/rk")
        response.status_code.should eq 403
      end
    end
  end

  describe "the mqtt exchange" do
    it "does not list subscriptions among the bindings" do
      with_http_server do |http, s|
        declare_mqtt_subscription(s, "mqtt.hidden", "a/b", 1u8)

        mqtt_bindings(http.get("/api/bindings"), "mqtt.hidden").should be_empty
        mqtt_bindings(http.get("/api/bindings/%2f"), "mqtt.hidden").should be_empty
      end
    end

    it "is not found by the binding routes" do
      with_http_server do |http, s|
        declare_mqtt_subscription(s, "mqtt.sub", "a", 1u8)
        s.vhosts["/"].declare_exchange("be1", "topic", false, false)
        x = LavinMQ::MQTT::EXCHANGE
        binding = %({"routing_key": "b", "arguments": {}})
        {
          "GET source"        => http.get("/api/exchanges/%2f/#{x}/bindings/source"),
          "GET destination"   => http.get("/api/exchanges/%2f/#{x}/bindings/destination"),
          "GET e/q"           => http.get("/api/bindings/%2f/e/#{x}/q/mqtt.sub"),
          "POST e/q"          => http.post("/api/bindings/%2f/e/#{x}/q/mqtt.sub", body: binding),
          "DELETE e/q"        => http.delete("/api/bindings/%2f/e/#{x}/q/mqtt.sub/a"),
          "POST e/e source"   => http.post("/api/bindings/%2f/e/#{x}/e/be1", body: binding),
          "DELETE e/e source" => http.delete("/api/bindings/%2f/e/#{x}/e/be1/b"),
          "POST e/e dest"     => http.post("/api/bindings/%2f/e/be1/e/#{x}", body: binding),
          "DELETE e/e dest"   => http.delete("/api/bindings/%2f/e/be1/e/#{x}/b"),
        }.each do |route, response|
          # The route is in the tuple so a failure says which one it was.
          {route, response.status_code}.should eq({route, 404})
        end
        session = s.vhosts["/"].session("mqtt.sub")
        s.vhosts["/"].session_subscriptions(session).map(&.routing_key).should eq ["a"]
      end
    end
  end

  describe "an mqtt session" do
    it "can't be bound from an AMQP exchange" do
      with_http_server do |http, s|
        declare_mqtt_subscription(s, "mqtt.sub", "a", 1u8)
        response = http.post("/api/bindings/%2f/e/amq.topic/q/mqtt.sub",
          body: %({"routing_key": "b", "arguments": {}}))
        response.status_code.should eq 403
        s.vhosts["/"].exchange("amq.topic").bindings_details.should be_empty
      end
    end
  end
end

private def declare_mqtt_subscription(s, name, topic_filter, qos)
  mqtt_args = LavinMQ::AMQP::Table.new({"x-queue-type" => "mqtt"})
  s.vhosts["/"].declare_queue(name, true, false, mqtt_args)
  s.vhosts["/"].bind_queue(name, LavinMQ::MQTT::EXCHANGE, topic_filter,
    LavinMQ::MQTT.qos_arguments(qos))
end

private def mqtt_bindings(response, destination)
  response.status_code.should eq 200
  JSON.parse(response.body).as_a.select { |b| b["destination"] == destination }
end
