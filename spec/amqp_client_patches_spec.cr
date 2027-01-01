require "./spec_helper"

# Runs before each frame is written to the server
class AMQP::Client::Connection
  property before_write : Proc(Frame, Nil)? = nil

  def unsafe_write(frame : Frame)
    @before_write.try &.call(frame)
    previous_def
  end
end

describe "amqp-client patches" do
  # The confirm can be handled on another thread as soon as the publish is
  # written, and was dropped if the publish wasn't recorded yet
  it "records a publish before writing it" do
    with_amqp_server do |s|
      with_channel(s) do |ch|
        ch.queue("q")
        ch.confirm_select
        recorded = [] of Bool
        ch.@connection.before_write = ->(frame : AMQ::Protocol::Frame) do
          if frame.is_a?(AMQ::Protocol::Frame::Basic::Publish)
            recorded << (ch.@unconfirmed_publishes.last?.try(&.[0]) == recorded.size + 1)
          end
          nil
        end
        blk = ->(_ok : Bool) { nil }
        props = AMQ::Protocol::Properties.new
        ch.basic_publish("m", "", "q")
        ch.basic_publish("m", "", "q") { }
        ch.basic_publish("m".to_slice, "", "q")
        ch.basic_publish("m".to_slice, "", "q") { }
        ch.basic_publish(IO::Memory.new("m"), "", "q")
        ch.basic_publish(IO::Memory.new("m"), "", "q") { }
        ch.basic_publish(IO::Memory.new("m"), 1, "", "q")
        ch.basic_publish(IO::Memory.new("m"), 1, "", "q") { }
        ch.basic_publish("m".to_slice, 1, "", "q", false, false, props, blk)
        ch.basic_publish_confirm("m", "", "q").should be_true
        ch.basic_publish_confirm(IO::Memory.new("m"), 1, "", "q").should be_true
        recorded.should eq Array.new(11, true)
      end
    end
  end

  # The read loop clears the channels on another thread, and going through
  # them meanwhile segfaulted
  it "doesn't touch the channels without their lock when closing a connection" do
    with_amqp_server do |s|
      conn = AMQP::Client.new(port: amqp_port(s)).connect
      conn.channel
      closed = Channel(Nil).new
      conn.@channels_lock.synchronize do
        spawn do
          conn.close
          closed.send nil
        end
        select
        when closed.receive
          fail "closed while another fiber held the channels lock"
        when timeout(100.milliseconds)
        end
        conn.@channels.size.should eq 1
      end
      closed.receive
      conn.@channels.should be_empty
    end
  end
end
