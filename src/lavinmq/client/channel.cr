require "../sortable_json"
require "./channel/consumer"

module LavinMQ
  abstract class Client
    abstract class Channel
      include SortableJSON
      @name = ""

      def to_s(io : IO) : Nil
        io << @name
      end

      def inspect(io : IO) : Nil
        io << "#<" << self.class << ": @name="
        @name.inspect(io)
        io << ">"
      end
    end
  end
end
