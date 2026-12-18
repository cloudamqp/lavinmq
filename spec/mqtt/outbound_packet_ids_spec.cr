require "./spec_helper"

alias PacketIds = LavinMQ::MQTT::OutboundPacketIds

private def sp(n : Int)
  LavinMQ::SegmentPosition.new(1u32, n.to_u32 * 10, 10u32)
end

private def state(ids, id)
  ids[id].should_not(be_nil).state
end

describe LavinMQ::MQTT::OutboundPacketIds do
  it "re-sends a requeued delivery under its id, moving the id rather than copying it" do
    ids = PacketIds.new
    ids.reserve(sp(1), 2u8, 10).should eq({1u16, false})
    ids.requeue_all { }
    state(ids, 1u16).resend_qos2?.should be_true
    ids.in_window.should eq 0

    ids.reserve(sp(1), 2u8, 10).should eq({1u16, true})
    state(ids, 1u16).awaiting_pub_rec?.should be_true
    ids.resend_size.should eq 0
    ids.in_window.should eq 1
  end

  it "never hands out an id that is held in any state [MQTT-4.4.0-1]" do
    ids = PacketIds.new
    ids.reserve(sp(1), 1u8, 10) # 1: re-sent below
    ids.reserve(sp(2), 2u8, 10) # 2: awaiting PUBCOMP below
    ids.requeue_all { }
    ids.reserve(sp(2), 2u8, 10)
    ids.pubrec_done(2u16)
    ids.unknown_pubrec(3u16)
    pointerof(ids.@last_id).value = 0u16

    ids.reserve(sp(4), 1u8, 10).should eq({4u16, false})
  end

  it "does not hand out id 0 after the counter wraps [MQTT-2.3.1-1]" do
    ids = PacketIds.new
    pointerof(ids.@last_id).value = UInt16::MAX
    ids.reserve(sp(1), 1u8, 10).should eq({1u16, false})
  end

  it "counts only our deliveries towards the window" do
    ids = PacketIds.new
    ids.unknown_pubrec(9u16)
    ids.reserve(sp(1), 2u8, 2)
    ids.reserve(sp(2), 1u8, 2)
    ids.in_window.should eq 2
    ids.reserve(sp(3), 1u8, 2).should be_nil
    ids.pubrec_done(1u16) # still in the window until PUBCOMP
    ids.in_window.should eq 2
    ids.delete(1u16)
    ids.in_window.should eq 1
  end

  it "requeues every delivery of a large window" do
    ids = PacketIds.new
    1000.times { |i| ids.reserve(sp(i), (i % 2 + 1).to_u8, 1000) }
    requeued = 0
    ids.requeue_all { requeued += 1 }
    requeued.should eq 1000
    ids.resend_size.should eq 1000
    ids.in_window.should eq 0
  end

  it "keeps the PUBRELs it owes over a requeue, and a clean session's unknown PUBRECs" do
    ids = PacketIds.new
    ids.reserve(sp(1), 2u8, 10)
    ids.pubrec_done(1u16)
    ids.unknown_pubrec(5u16)
    ids.reserve(sp(2), 1u8, 10)
    requeued = [] of LavinMQ::SegmentPosition
    ids.requeue_all { |s| requeued << s }
    requeued.should eq [sp(2)]
    pubrels = [] of UInt16
    ids.each_pubrel { |id| pubrels << id }
    pubrels.sort.should eq [1u16, 5u16]

    ids.clear
    ids[5u16].should_not be_nil
    ids[1u16].should be_nil
    ids.in_window.should eq 0
  end

  it "rolls back only a delivery that is still reserved" do
    ids = PacketIds.new
    ids.reserve(sp(1), 1u8, 10)
    ids.requeue_all { } # a reattach got there first
    ids.rollback_delivery(1u16, sp(1)).should be_false
    ids.reserve(sp(1), 1u8, 10)
    ids.rollback_delivery(1u16, sp(1)).should be_true
    state(ids, 1u16).resend_qos1?.should be_true
  end

  it "releases a dropped QoS 2 message's id with a PUBREL and frees a QoS 1 one [MQTT-4.3.3-2]" do
    ids = PacketIds.new
    ids.reserve(sp(1), 1u8, 10)
    ids.reserve(sp(2), 2u8, 10)
    ids.requeue_all { }

    ids.dropped(sp(1)).should eq({1u16, false})
    ids[1u16].should be_nil
    ids.dropped(sp(2)).should eq({2u16, true})
    state(ids, 2u16).awaiting_pub_comp?.should be_true
    ids.in_window.should eq 1
    ids.dropped(sp(3)).should be_nil
  end

  it "tells a PUBACK for a re-send from one for the wrong QoS [MQTT-4.8.0-1]" do
    ids = PacketIds.new
    ids.reserve(sp(1), 1u8, 10)
    ids.reserve(sp(2), 2u8, 10)
    ids.requeue_all { }
    ids.puback(1u16).should be_nil
    ids.reserve(sp(1), 1u8, 10)
    ids.puback(1u16).should eq sp(1)
    ids.reserve(sp(2), 2u8, 10)
    expect_raises(LavinMQ::MQTT::Session::ProtocolViolation) { ids.puback(2u16) }
    expect_raises(LavinMQ::MQTT::Session::ProtocolViolation) { ids.puback(3u16) }
  end
end
