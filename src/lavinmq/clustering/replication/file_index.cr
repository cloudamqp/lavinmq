require "../../clustering"

module LavinMQ
  module Clustering::Replication
    module FileIndex
      abstract def files_with_hash(caps : Hash(String, Int64)?, & : Tuple(String, Bytes) -> Nil)
      abstract def with_file(filename : String, cap : Int64?, & : File?, Int64 -> _)
      abstract def nr_of_files : Int32
    end
  end
end
