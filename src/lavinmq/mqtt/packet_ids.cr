require "./packet_id_log"

module LavinMQ::MQTT
  # One namespace per direction, protected by Session's store lock.
  # The reverse index is only populated while a payload awaits redelivery.
  class PacketIds
    private alias Action = PacketIdLog::Action

    enum Phase
      AwaitingAck
      PendingDelete
      Resend
      AwaitingPubComp
    end

    record Outgoing, position : SegmentPosition, qos : UInt8, phase : Phase do
      def released? : Bool
        phase.awaiting_pub_comp?
      end

      def action : PacketIdLog::Action
        qos == 1 ? PacketIdLog::Action::PublishQoS1 : PacketIdLog::Action::PublishQoS2
      end
    end

    @outgoing = Hash(UInt16, Outgoing).new
    @resends = Hash(SegmentPosition, UInt16).new
    @last_id = 0u16
    @log : PacketIdLog?

    def initialize(path : String?, replicator : Clustering::Replicator?, persister : Persister?)
      return unless path
      log = @log = PacketIdLog.new(path, replicator, persister)
      log.load(self)
    end

    def release_mapping : Nil
      @log.try &.release_mapping
    end

    def close : Nil
      @log.try &.close
    end

    def size : Int32
      @received.size + @outgoing.size
    end

    def in_flight : Int32
      @outgoing.size - @resends.size
    end

    private enum Inbound
      Routing
      Pending
      Recorded
    end

    @received = Hash(UInt16, Inbound).new

    def self.check_limit(size : Int) : Nil
      if size >= Config.instance.max_awaiting_pubrel
        raise IO::Error.new("Too many QoS 2 publishes awaiting PUBREL")
      end
    end

    def reserve_publish(id : UInt16) : Bool
      return false if received?(id)
      PacketIds.check_limit(@received.size)
      @received[id] = Inbound::Routing
      true
    end

    def cancel_publish(id : UInt16) : Nil
      @received.delete(id) if @received[id]?.try &.routing?
    end

    def received?(id : UInt16) : Bool
      @received.has_key?(id)
    end

    # The message has reached its destinations. Keep the reservation even
    # if the append fails, so a reconnect cannot route another copy.
    def routed(id : UInt16) : Nil
      @log.try &.append(self, Action::Routed, id)
    ensure
      @received[id] = Inbound::Pending
    end

    # A failed append leaves this id reserved. A retry writes only the
    # missing record, without delivering another copy [MQTT-4.3.3-2].
    def record_receipt(id : UInt16) : Bool
      return false unless @received[id]?.try &.pending?
      @log.try &.append(self, Action::Receive, id)
      @received[id] = Inbound::Recorded
      true
    end

    def pending_receipts? : Bool
      @received.has_value?(Inbound::Pending)
    end

    def record_pending_receipts : Nil
      @received.each_key { |id| record_receipt(id) }
    end

    def release(id : UInt16) : Nil
      return unless received?(id)
      @log.try &.append(self, Action::Release, id)
      @received.delete(id)
    end

    def outgoing?(id : UInt16) : Outgoing?
      @outgoing[id]?
    end

    private def next_id : UInt16?
      UInt16::MAX.times do
        @last_id = @last_id == UInt16::MAX ? 1u16 : @last_id + 1u16
        return @last_id unless @outgoing.has_key?(@last_id)
      end
    end

    # A recovered position omits the message length. Replace it with
    # the complete position from the queue before updating byte counts.
    def reserve(sp : SegmentPosition, qos : UInt8) : {UInt16, Bool}?
      return if in_flight >= Config.instance.max_inflight_messages
      if !@resends.empty? && (id = @resends.delete(sp))
        if (held = @outgoing[id]?) && held.phase.resend? && held.position == sp
          @outgoing[id] = Outgoing.new(sp, qos, Phase::AwaitingAck)
          return {id, true}
        end
      end
      id = next_id || return
      delivery = Outgoing.new(sp, qos, Phase::AwaitingAck)
      @log.try &.append(self, delivery.action, id, sp)
      @outgoing[id] = delivery
      {id, false}
    end

    def requeue(& : SegmentPosition ->) : Nil
      @outgoing.each do |id, delivery|
        next if delivery.released? || delivery.phase.resend?
        next if delivery.phase.pending_delete? && delivery.qos == 1
        @outgoing[id] = delivery.copy_with(phase: Phase::Resend)
        @resends[delivery.position] = id
        yield delivery.position
      end
    end

    # PUBACK frees a QoS 1 ID. At PUBREC only the payload is gone.
    # An unsuccessful delete retains both until resume or disconnect.
    def acknowledge(id : UInt16, qos : UInt8, & : SegmentPosition, Bool ->) : SegmentPosition?
      entry = @outgoing[id]? || raise IO::Error.new("Unknown packet ID #{id}")
      raise IO::Error.new("Wrong acknowledgement for packet ID #{id}") unless entry.qos == qos
      return if entry.phase.resend? || entry.released?
      begin
        yield entry.position, entry.phase.awaiting_ack?
      rescue ex : MessageStore::Error
        @outgoing[id] = entry.copy_with(phase: Phase::PendingDelete)
        raise ex
      end
      remove_payload(id, entry)
      entry.position
    end

    def each_pending_delete(& : UInt16, UInt8 ->) : Nil
      @outgoing.each { |id, entry| yield id, entry.qos if entry.phase.pending_delete? }
    end

    def dropped(sp : SegmentPosition, & : UInt16, UInt8 ->) : Nil
      id = @resends.delete(sp) || return
      entry = @outgoing[id]
      remove_payload(id, entry)
      yield id, entry.qos
    end

    private def remove_payload(id : UInt16, entry : Outgoing) : Nil
      if entry.qos == 1
        @outgoing.delete(id)
      else
        @outgoing[id] = entry.copy_with(phase: Phase::AwaitingPubComp)
      end
    end

    def each_pubrel(& : UInt16 ->) : Nil
      @outgoing.each { |id, delivery| yield id if delivery.released? }
    end

    def complete(id : UInt16) : Nil
      delivery = @outgoing[id]? || return # repeated PUBCOMP
      raise IO::Error.new("Premature PUBCOMP for id #{id}") unless delivery.released?
      @log.try &.append(self, Action::Complete, id)
      @outgoing.delete(id)
    end

    def each_record(& : Action, UInt16, SegmentPosition? ->) : Nil
      @received.each do |id, state|
        next if state.routing?
        yield state.recorded? ? Action::Receive : Action::Routed, id, nil
      end
      @outgoing.each { |id, entry| yield entry.action, id, entry.position }
    end

    def restore(action : Action, id : UInt16, sp : SegmentPosition) : Nil
      case action
      in Action::Routed   then @received[id] = Inbound::Pending
      in Action::Receive  then @received[id] = Inbound::Recorded
      in Action::Release  then @received.delete(id)
      in Action::Complete then @outgoing.delete(id)
      in Action::PublishQoS2, Action::PublishQoS1
        qos = action == Action::PublishQoS1 ? 1u8 : 2u8
        @outgoing[id] = Outgoing.new(sp, qos, Phase::Resend)
      end
    end

    # Reconcile the last recorded delivery with the durable queue.
    # A missing QoS 2 payload still requires PUBREL, even after a purge.
    def restore_deliveries(& : SegmentPosition -> Bool) : Nil
      @outgoing.each do |id, entry|
        if yield entry.position
          @resends[entry.position] = id
        else
          remove_payload(id, entry)
        end
      end
    end
  end
end
