require "./amqp/queue/state"

module LavinMQ
  module SortableJSON
    abstract def details_tuple

    record Unsortable, type : String
    alias SortValue = (Int64 | UInt64 | Float64 | String | Bool | QueueState | Unsortable)?

    def to_json(json : JSON::Builder)
      details_tuple.to_json(json)
    end

    protected def search_value
      @name
    end

    def search_match?(value : String)
      search_value.includes? value
    end

    def search_match?(value : Regex)
      value === search_value
    end

    def state_match?(_states : Array(QueueState)) : Bool
      true
    end

    # The value at the (nested) *keys* of the details, nil if the item can't be described
    def sort_value(keys : Array(String), log : ::Log) : SortValue
      tuple = details_tuple?(log) || return
      SortableJSON.sort_value(SortableJSON.dig(tuple, keys))
    end

    # Returns false if the item can't be described
    def details_to_json(json : JSON::Builder, columns : Array(String)?, log : ::Log) : Bool
      tuple = details_tuple?(log) || return false
      if columns
        json.object do
          columns.each do |col|
            json.field col, tuple[col]
          rescue KeyError
            next
          end
        end
      else
        tuple.to_json(json)
      end
      true
    end

    # An item that can't be described any more (e.g. deleted meanwhile) is left out
    private def details_tuple?(log)
      details_tuple
    rescue ex
      log.warn(exception: ex) { "Could not list all items" }
      nil
    end

    # Type erased view of an item array, so code using it compiles once for all item types
    abstract class List
      abstract def size : Int32
      # The indexes of the items that match, in order
      abstract def matching(search_term : (String | Regex)?, states : Array(QueueState)?) : Array(Int32)
      abstract def sort_value(index : Int32, keys : Array(String), log : ::Log) : SortValue
      abstract def details_to_json(index : Int32, json : JSON::Builder, columns : Array(String)?, log : ::Log) : Bool
    end

    class ArrayList(A) < List
      def initialize(@items : A)
      end

      def size : Int32
        @items.size
      end

      # The loop is here and not in the caller, so it's one virtual call per list and not per item
      def matching(search_term : (String | Regex)?, states : Array(QueueState)?) : Array(Int32)
        index = Array(Int32).new
        @items.each_with_index do |item, i|
          if (search_term.nil? || item.search_match?(search_term)) &&
             (states.nil? || item.state_match?(states))
            index << i
          end
        end
        index
      end

      def sort_value(index : Int32, keys : Array(String), log : ::Log) : SortValue
        @items[index].sort_value(keys, log).as(SortValue)
      end

      def details_to_json(index : Int32, json : JSON::Builder, columns : Array(String)?, log : ::Log) : Bool
        @items[index].details_to_json(json, columns, log)
      end
    end

    protected def self.dig(tuple : NamedTuple, keys : Array(String))
      if keys.size > 1
        nt = tuple[keys.first].as?(NamedTuple) || raise KeyError.new("'#{keys.first}' is not a nested tuple")
        dig(nt, keys[1..])
      else
        tuple[keys.first]?
      end
    end

    protected def self.sort_value(value) : SortValue
      case value
      when SortValue     then value
      when Float         then value.to_f64
      when Int::Signed   then value.to_i64
      when Int::Unsigned then value.to_u64
      else                    Unsortable.new(value.class.to_s)
      end
    end
  end
end
