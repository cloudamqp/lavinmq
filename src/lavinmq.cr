require "./lavinmq/version"
require "./stdlib/*"
require "./lavinmq/config"

config = LavinMQ::Config.instance
begin
  config.parse # both ARGV and config file
rescue ex : OptionParser::Exception
  abort "Error: #{ex.message}\nTry '#{PROGRAM_NAME} --help' for more information."
rescue ex : LavinMQ::Config::Error
  abort "Error: #{ex.message}"
end

{% unless flag?(:gc_none) %}
  if config.raise_gc_warn?
    LibGC.set_warn_proc ->(msg, _word) {
      raise String.new(msg)
    }
  end
{% end %}
unless config.journald_stream? || config.log_file
  STDOUT.puts <<-LOGO

        ██╗      █████╗ ██╗   ██╗██╗███╗   ██╗███╗   ███╗ ██████╗
        ██║     ██╔══██╗██║   ██║██║████╗  ██║████╗ ████║██╔═══██╗
        ██║     ███████║██║   ██║██║██╔██╗ ██║██╔████╔██║██║   ██║
        ██║     ██╔══██║╚██╗ ██╔╝██║██║╚██╗██║██║╚██╔╝██║██║▄▄ ██║
        ███████╗██║  ██║ ╚████╔╝ ██║██║ ╚████║██║ ╚═╝ ██║╚██████╔╝
        ╚══════╝╚═╝  ╚═╝  ╚═══╝  ╚═╝╚═╝  ╚═══╝╚═╝     ╚═╝ ╚══▀▀═╝

                 The message broker built for peaks

    LOGO
end

# config has to be loaded before we require vhost/queue, byte_format is a constant
require "./lavinmq/launcher"
require "./lavinmq/memory_pressure_reclaimer"

launcher = LavinMQ::Launcher.new(config)
LavinMQ::MemoryPressureReclaimer.new(config).monitor
launcher.run
