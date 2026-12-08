require "../sortable_json"
require "./channel/consumer"

module LavinMQ
  abstract class Client
    abstract class Channel
      include SortableJSON
      @name = ""

      def inspect(io : IO)
        io << "#<" << self.class << ": " << "@name=" << @name << ">"
      end
    end
  end
end
