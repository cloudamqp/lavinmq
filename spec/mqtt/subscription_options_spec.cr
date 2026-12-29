require "./spec_helper"

describe LavinMQ::MQTT::SubscriptionOptions do
  it "survives a round trip through binding arguments" do
    {0u8, 1u8, 2u8}.each do |qos|
      options = LavinMQ::MQTT::SubscriptionOptions.new(qos)
      LavinMQ::MQTT::SubscriptionOptions.from_arguments(options.arguments).should eq options
    end
  end
end
