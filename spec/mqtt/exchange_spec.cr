require "./spec_helper"

module MqttSpecs
  extend MqttHelpers

  describe LavinMQ::MQTT::Exchange do
    it "refuses exchange bindings to and from it with a channel error" do
      with_server do |server|
        conn = AMQP::Client.new(port: amqp_port(server)).connect
        begin
          refused = [
            ->(ch : AMQP::Client::Channel) { ch.exchange_bind("amq.topic", "mqtt.default", "a/b") },
            ->(ch : AMQP::Client::Channel) { ch.exchange_bind("mqtt.default", "amq.topic", "a/b") },
            ->(ch : AMQP::Client::Channel) { ch.exchange_unbind("mqtt.default", "amq.topic", "a/b") },
          ]
          refused.each do |op|
            ch = conn.channel
            # Names mqtt.default, the exchange that can't be bound, also when
            # it's the destination
            expect_raises(AMQP::Client::Channel::ClosedException, /ACCESS_REFUSED.*mqtt\.default/) do
              op.call(ch)
            end
            conn.closed?.should be_false
            conn.channel.exchange_declare("amq.topic", "topic", passive: true)
          end
        ensure
          conn.close
        end
        server.vhosts["/"].exchange("amq.topic").bindings_details.should be_empty
      end
    end

    it "removes all subscriptions from the subscription tree when a session is removed" do
      with_server do |server|
        exchange = server.vhosts["/"].exchange(LavinMQ::MQTT::EXCHANGE).as(LavinMQ::MQTT::Exchange)
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: true)
          subscribe(io, topic_filters: [
            subtopic("a/b", 0u8),
            subtopic("c/+", 0u8),
            subtopic("d/#", 0u8),
          ])
          exchange.bindings_details.size.should eq 3
          disconnect(io)
        end
        wait_for { exchange.bindings_details.empty? }
        exchange.bindings_details.should be_empty
      end
    end

    it "grants a QoS 2 subscription bound from outside the MQTT protocol as QoS 2" do
      with_server do |server|
        vhost = server.vhosts["/"]
        exchange = vhost.mqtt_exchange
        vhost.declare_queue("mqtt.sub", true, false,
          LavinMQ::AMQP::Table.new({"x-queue-type" => "mqtt"}))

        # Bindings made over the HTTP API or imported from a definitions file don't
        # pass through the MQTT parser, so the QoS header is any integer here.
        vhost.bind_queue("mqtt.sub", LavinMQ::MQTT::EXCHANGE, "a/b",
          LavinMQ::AMQP::Table.new({LavinMQ::MQTT::QOS_HEADER => 2}))

        binding = exchange.bindings_details.first
        binding.binding_key.qos.should eq 2u8
        binding.arguments.should eq LavinMQ::MQTT::QOS2_ARGUMENTS

        # bind and unbind must read the QoS the same way, or the unbind wouldn't
        # match the binding it's meant to remove
        vhost.unbind_queue("mqtt.sub", LavinMQ::MQTT::EXCHANGE, "a/b",
          LavinMQ::AMQP::Table.new({LavinMQ::MQTT::QOS_HEADER => 2}))
        exchange.bindings_details.should be_empty
      end
    end

    it "reads subscription options from a binding made outside the MQTT protocol" do
      with_server do |server|
        vhost = server.vhosts["/"]
        exchange = vhost.mqtt_exchange
        vhost.declare_queue("mqtt.sub", true, false,
          LavinMQ::AMQP::Table.new({"x-queue-type" => "mqtt"}))

        arguments = LavinMQ::AMQP::Table.new({
          LavinMQ::MQTT::QOS_HEADER                 => 1,
          LavinMQ::MQTT::NO_LOCAL_HEADER            => true,
          LavinMQ::MQTT::RETAIN_AS_PUBLISHED_HEADER => true,
        })
        vhost.bind_queue("mqtt.sub", LavinMQ::MQTT::EXCHANGE, "a/b", arguments)

        options = exchange.bindings_details.first
          .binding_key.as(LavinMQ::MQTT::SubscriptionKey).options
        options.qos.should eq 1u8
        options.no_local?.should be_true
        options.retain_as_published?.should be_true

        # Same symmetry requirement as the QoS above: bind and unbind must read
        # the options identically, or the unbind misses the binding it targets.
        vhost.unbind_queue("mqtt.sub", LavinMQ::MQTT::EXCHANGE, "a/b", arguments)
        exchange.bindings_details.should be_empty
      end
    end

    it "ignores an unusable subscription option value rather than raising" do
      # Exchange#bind runs during definitions load!, so a raise here is a boot
      # failure. An operator can put anything in these keys.
      with_server do |server|
        vhost = server.vhosts["/"]
        exchange = vhost.mqtt_exchange
        vhost.declare_queue("mqtt.sub", true, false,
          LavinMQ::AMQP::Table.new({"x-queue-type" => "mqtt"}))

        vhost.bind_queue("mqtt.sub", LavinMQ::MQTT::EXCHANGE, "a/b",
          LavinMQ::AMQP::Table.new({
            LavinMQ::MQTT::QOS_HEADER      => 1,
            LavinMQ::MQTT::NO_LOCAL_HEADER => "yes",
          }))

        options = exchange.bindings_details.first
          .binding_key.as(LavinMQ::MQTT::SubscriptionKey).options
        options.qos.should eq 1u8
        options.no_local?.should be_false
      end
    end

    it "exposes subscriptions as MQTT::SubscriptionDetails sharing the binding details interface" do
      with_server do |server|
        exchange = server.vhosts["/"].exchange(LavinMQ::MQTT::EXCHANGE).as(LavinMQ::MQTT::Exchange)
        with_client_io(server) do |io|
          connect(io, client_id: "sub", clean_session: true)
          subscribe(io, topic_filters: [subtopic("a/b", 0u8)])

          details = exchange.bindings_details
          details.size.should eq 1
          sd = details.first
          sd.should be_a(LavinMQ::MQTT::SubscriptionDetails)
          sd.binding_key.should be_a(LavinMQ::MQTT::SubscriptionKey)

          # Same NamedTuple shape as LavinMQ::AMQP::BindingDetails (see spec/api/bindings_spec.cr)
          # so the two are interchangeable through duck typing.
          tuple = sd.details_tuple
          tuple.keys.to_a.should eq %i[source vhost destination destination_type routing_key arguments properties_key]
          tuple[:source].should eq LavinMQ::MQTT::EXCHANGE
          tuple[:vhost].should eq "/"
          tuple[:destination_type].should eq "queue"
          tuple[:routing_key].should eq "a/b"

          sd.routing_key.should eq "a/b"
          sd.search_match?("a/b").should be_true
          sd.search_match?(/a\/.+/).should be_true

          disconnect(io)
        end
      end
    end
  end
end
