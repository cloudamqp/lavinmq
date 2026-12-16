module LavinMQ::MQTT
  # The session lock covers both indexes and the corresponding queue operations.
  # Only queued resends have a reverse index. They reserve their ids without
  # consuming window slots until they are actually sent again.
  class PacketIds
    record Delivery, position : SegmentPosition, qos : UInt8, queued : Bool = false

    enum Release
      Owed
      Unknown
    end

    @entries = Hash(UInt16, Delivery | Release).new
    @resends = Hash(SegmentPosition, UInt16).new
    @unknown = 0
    @count = 0u16

    def [](id)
      @entries[id]?
    end

    def in_window
      @entries.size - @resends.size - @unknown
    end

    def capacity?
      in_window < Config.instance.max_inflight_messages && (@entries.size < UInt16::MAX || !@resends.empty?)
    end

    def next_id : UInt16?
      return if @entries.size == UInt16::MAX
      loop do
        @count = @count == UInt16::MAX ? 1u16 : @count + 1u16
        return @count unless @entries.has_key?(@count)
      end
    end

    def resend(sp)
      id = @resends[sp]? || return
      entry = @entries[id]?
      return id if entry.is_a?(Delivery) && entry.queued && entry.position == sp
      # A stale reverse index must never overwrite a live reservation.
      @entries.each do |candidate, delivery|
        return candidate if delivery.is_a?(Delivery) && delivery.queued && delivery.position == sp
      end
      nil
    end

    def book(id, sp, qos)
      @resends.delete(sp) unless @resends.empty?
      @entries[id] = Delivery.new(sp, qos)
    end

    def restore(id, sp, qos = 2u8)
      @entries[id] = Delivery.new(sp, qos, queued: true)
      @resends[sp] = id
    end

    def requeue(store)
      @entries.each do |id, entry|
        next if !entry.is_a?(Delivery) || entry.queued
        store.requeue(entry.position)
        restore(id, entry.position, entry.qos)
      end
    end

    def drop(sp) : UInt16?
      id = @resends.delete(sp) || return
      entry = @entries[id].as(Delivery)
      if entry.qos == 2
        release(id)
        id
      else
        @entries.delete(id)
        nil
      end
    end

    def release(id)
      @entries[id] = Release::Owed
    end

    def reserve_unknown(id)
      @entries[id] = Release::Unknown
      @unknown += 1
    end

    def free(id)
      @unknown -= 1 if @entries.delete(id) == Release::Unknown
    end

    def each_release(& : UInt16 ->)
      @entries.each { |id, entry| yield id if entry == Release::Owed }
    end
  end
end
