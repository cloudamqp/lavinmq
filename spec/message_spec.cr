require "./spec_helper"

describe LavinMQ::Message do
  it "inspects without the body" do
    msg = LavinMQ::Message.new(1_i64, "", "rk", AMQ::Protocol::Properties.new, 4_u64, IO::Memory.new("body"))
    msg.inspect.should eq %(LavinMQ::Message(@timestamp=1, @exchange_name="", @routing_key="rk", @properties=#{AMQ::Protocol::Properties.new.inspect}, @bodysize=4))
  end
end

describe LavinMQ::BytesMessage do
  it "inspects without the body" do
    msg = LavinMQ::BytesMessage.new(1_i64, "", "rk", AMQ::Protocol::Properties.new, 4_u64, "body".to_slice)
    msg.inspect.should eq %(LavinMQ::BytesMessage(@timestamp=1, @exchange_name="", @routing_key="rk", @properties=#{AMQ::Protocol::Properties.new.inspect}, @bodysize=4))
  end
end
