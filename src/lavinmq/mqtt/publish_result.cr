module LavinMQ
  module MQTT
    # What happened to a PUBLISH, with the PUBACK and PUBREC reason codes from MQTT 5.
    # MQTT 3.1 and 3.1.1 have no way to tell the client.
    enum PublishResult : UInt8
      Success               = 0x00
      NoMatchingSubscribers = 0x10
      NotAuthorized         = 0x87
      QuotaExceeded         = 0x97
    end
  end
end
