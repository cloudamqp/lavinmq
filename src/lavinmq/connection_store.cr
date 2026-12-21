require "wait_group"
require "sync/shared"
require "./client/client"
require "./logger"

module LavinMQ
  class ConnectionStore
    @connections = Sync::Shared(Set(Client)).new(Set(Client).new(512), :unchecked)

    def add(client : Client) : Nil
      @connections.lock &.add(client)
    end

    def delete(client : Client)
      @connections.lock &.delete(client)
    end

    # Iterates without copying, holding a shared lock that blocks `add` and
    # `delete`. The block must not add or remove clients (that deadlocks), nor
    # do anything slow such as socket IO. Iterate `to_a` for that instead.
    def each(& : Client ->) : Nil
      @connections.shared &.each { |c| yield c }
    end

    def to_a : Array(Client)
      @connections.shared &.to_a
    end

    def size : Int32
      @connections.shared &.size
    end

    def empty? : Bool
      @connections.shared &.empty?
    end

    def close_all(reason : String, log : Logger) : Nil
      WaitGroup.wait do |wg|
        to_close = Channel(Client).new
        fiber_count = 0
        # A copy, as a closing client removes itself from the store
        to_a.each do |client|
          select
          when to_close.send client
          else
            fiber_id = fiber_count &+= 1
            log.trace { "spawning close conn fiber #{fiber_id} " }
            client_inner = client
            wg.spawn do
              client_inner.close(reason)
              while client_to_close = to_close.receive?
                client_to_close.close(reason)
              end
              log.trace { "exiting close conn fiber #{fiber_id} " }
            end
            Fiber.yield
          end
        end
        to_close.close
      end
    end
  end
end
