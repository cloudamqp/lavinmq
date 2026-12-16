require "./spec_helper/mqtt_helpers_spec"
require "./spec_helper/mqtt_matchers_spec"
require "./spec_helper/mqtt_protocol_spec"

class LavinMQ::MQTT::SessionMessageStore
  property? raise_store_error_on_delete = false
  class_property? fail_next_delete = false

  # As a delete whose write to the ack file fails
  def delete(sp) : Nil
    if raise_store_error_on_delete? || LavinMQ::MQTT::SessionMessageStore.fail_next_delete?
      LavinMQ::MQTT::SessionMessageStore.fail_next_delete = false
      raise Error.new(@wfile)
    end
    previous_def
  end
end
