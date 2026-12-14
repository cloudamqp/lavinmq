require "../sortable_json"
require "./channel"

module LavinMQ
  abstract class Client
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
