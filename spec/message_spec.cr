require "./spec_helper"

describe LavinMQ::Message do
  it "prints its exchange, routing key and body size" do
    msg = LavinMQ::Message.new(1_i64, "amq.direct", "rk", AMQ::Protocol::Properties.new, 4_u64, IO::Memory.new("body"))
    msg.to_s.should eq "exchange=amq.direct routing_key=rk bodysize=4"
  end

  it "inspects without the body" do
    msg = LavinMQ::Message.new(1_i64, "", "rk", AMQ::Protocol::Properties.new, 4_u64, IO::Memory.new("body"))
    msg.inspect.should eq %(LavinMQ::Message(@timestamp=1, @exchange_name="", @routing_key="rk", @properties=#{AMQ::Protocol::Properties.new.inspect}, @bodysize=4))
  end
end

describe LavinMQ::BytesMessage do
  it "prints its exchange, routing key and body size" do
    msg = LavinMQ::BytesMessage.new(1_i64, "amq.direct", "rk", AMQ::Protocol::Properties.new, 4_u64, "body".to_slice)
    msg.to_s.should eq "exchange=amq.direct routing_key=rk bodysize=4"
  end

  it "inspects without the body" do
    msg = LavinMQ::BytesMessage.new(1_i64, "", "rk", AMQ::Protocol::Properties.new, 4_u64, "body".to_slice)
    msg.inspect.should eq %(LavinMQ::BytesMessage(@timestamp=1, @exchange_name="", @routing_key="rk", @properties=#{AMQ::Protocol::Properties.new.inspect}, @bodysize=4))
  end
end
