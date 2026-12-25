module LavinMQ
  module Clustering::Replication
    # Acks and fsync requests from a follower's stream-reading fiber to its
    # ack-sending fiber. They're coalesced, so adding never blocks: the stream
    # must be read also while a slow sync runs, or the leader's writes stall.
    class AckQueue
      @lock = Mutex.new(:unchecked)
      @wakeup = ::Channel(Bool).new(1)
      @closed = false
      @bytes = 0i64
      @syncfs = false
      @fsync_paths = Set(String).new

      def ack(bytes : Int64) : Nil
        add { @bytes += bytes }
      end

      def fsync(path : String) : Nil
        add { @fsync_paths << path unless @syncfs }
      end

      def syncfs : Nil
        add do
          @syncfs = true
          @fsync_paths.clear
        end
      end

      # Waits for something to be added and takes all of it: adds the paths to
      # `fsync_paths` and returns the bytes to ack and whether to syncfs first.
      # What was added before #close is still returned, then nil.
      def take?(fsync_paths : Set(String)) : {Int64, Bool}?
        loop do
          open = @wakeup.receive?
          @lock.synchronize do
            unless empty?
              taken = {@bytes, @syncfs}
              fsync_paths.concat(@fsync_paths)
              @bytes = 0i64
              @syncfs = false
              @fsync_paths.clear
              return taken
            end
          end
          return unless open
        end
      end

      def close : Nil
        @lock.synchronize { @closed = true }
        @wakeup.close
      end

      private def add(&) : Nil
        @lock.synchronize do
          raise ::Channel::ClosedError.new if @closed
          was_empty = empty?
          yield
          # #take? takes everything, so only the first addition has to wake it
          @wakeup.try_send(true) if was_empty
        end
      end

      private def empty? : Bool
        @bytes.zero? && !@syncfs && @fsync_paths.empty?
      end
    end
  end
end
