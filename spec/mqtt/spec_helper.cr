require "./spec_helper/mqtt_helpers_spec"
require "./spec_helper/mqtt_matchers_spec"
require "./spec_helper/mqtt_protocol_spec"

class LavinMQ::MQTT::SessionMessageStore
  class_getter fail_segment = Sync::Exclusive(String?).new(nil)

  private def open_segment_at_load(path : String, last : Bool) : MFile
    if last && self.class.fail_segment.get == path
      raise File::Error.from_os_error("Open segment", Errno::EACCES, file: path)
    end
    super
  end

  property? raise_store_error_on_delete = false
  class_property? fail_next_delete = false

  # As a delete whose write to the ack file fails
  def delete(sp, sync_ack = @durable_acks) : Nil
    if raise_store_error_on_delete? || LavinMQ::MQTT::SessionMessageStore.fail_next_delete?
      LavinMQ::MQTT::SessionMessageStore.fail_next_delete = false
      raise Error.new(@wfile)
    end
    previous_def
  end
end
