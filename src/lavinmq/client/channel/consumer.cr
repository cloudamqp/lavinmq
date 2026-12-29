require "../../sortable_json"
require "../../bool_channel"

module LavinMQ
  abstract class Client
    abstract class Channel
      abstract class Consumer
        include SortableJSON

        abstract def tag : String

        def ensure_deliver_loop; end

        protected def search_value
          tag
        end
      end
    end
  end
end
