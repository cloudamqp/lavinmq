require "http/server"
require "../../stdlib/http_server"
require "json"
require "./constants"
require "./listener"
require "./handler/*"
require "./controller"
require "./controller/prometheus"

module LavinMQ
  module HTTP
    # Serves Prometheus metrics for the whole life of the process. It reports
    # the broker's metrics once this node serves (see #broker=), and
    # the runner's own (see Runner#write_metrics) throughout.
    class MetricsServer
      Log = LavinMQ::Log.for "metrics.server"

      def initialize(runner : LavinMQ::Runner, broker : LavinMQ::Server? = nil)
        @closed = false
        @controller = PrometheusController.new(broker, require_authentication: false, runner: runner)
        handlers = [
          ApiErrorHandler.new,
          ApiDefaultsHandler.new,
          @controller,
        ] of ::HTTP::Handler
        handlers.unshift(::HTTP::LogHandler.new(log: Log)) if Log.level == ::Log::Severity::Debug
        @http = ::HTTP::Server.new(handlers)
      end

      # Reports the broker's metrics from now on, or with nil, once this node
      # stopped serving, the runner's only
      def broker=(server : LavinMQ::Server?) : Nil
        @controller.server = server
      end

      def bind_tcp(address, port)
        tcp = HTTP.tcp_listener(address, port) { |socket| @http.bind(socket) }
        Log.info { "Bound to #{tcp.local_address}" }
        tcp.local_address
      end

      def listen
        @http.listen
      end

      def close
        return if @closed
        @closed = true
        @http.try &.close
      end
    end
  end
end
