require "../sortable_json"
require "./channel"

module LavinMQ
  abstract class Client
    include SortableJSON
    @name = ""

    def inspect(io : IO)
      io << "#<" << self.class << ": " << "@name=" << @name << ">"
    end
  end
end
