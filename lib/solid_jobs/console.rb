# frozen_string_literal: true

require "optparse"
require "yaml"
require_relative "cluster"

module SolidJobs
  class Console
    SIGNALS = %w[INT TERM TSTP TTIN INFO].freeze

    def initialize
      @options = {channels: []}
    end

    def run(arguments = ARGV)
      $stdout.sync = true # a buffer would hold the log back
      parse(arguments)
      apply_environment
      load_configuration
      load_application
      apply_options
      return serve unless @options[:processes]

      with_signals do |signals|
        Cluster.new(SolidJobs.config, processes: Integer(@options[:processes]), signals: signals) do |lifeline, started|
          serve(lifeline, started)
        end.run
      end
    end

    # Has a part of the server not ended, or ended by itself? Ruby waits for the
    # first kind before the process ends, perhaps for ever.
    def abandoned?
      !@server.nil? && @server.abandoned.any?
    end

    def parse(arguments)
      parser.parse!(arguments)
      @options
    end

    def parser
      @parser ||= OptionParser.new do |options|
        options.banner = "Usage: solid-jobs [options]"
        options.on("-r", "--require PATH", "Require an application file") { |value| @options[:require] = value }
        options.on("-C", "--config PATH", "Load YAML configuration") { |value| @options[:config] = value }
        options.on("-c", "--concurrency N", Integer, "Engine count") { |value| @options[:concurrency] = value }
        options.on("--processes N", Integer, "Forks N servers, needs threads") { |value| @options[:processes] = value }
        options.on("--redis-execution-mode MODE", "ractor (default) or thread, for the channels of Redis") do |value|
          @options[:redis_execution_mode] = value
        end
        options.on("--channel CHANNEL", "Channel name or name,weight") do |value|
          @options[:channels] << channel(value)
        end
        options.on("-e", "--environment NAME", "Application environment") { |value| @options[:environment] = value }
        options.on("-t", "--timeout SECONDS", Float, "Graceful shutdown timeout") { |value| @options[:timeout] = value }
        options.on("-v", "--version", "Print version") do
          puts "solid-jobs #{VERSION}"
          exit
        end
        options.on("-h", "--help", "Print help") do
          puts options
          exit
        end
      end
    end

    private

    # Until the end of this server. That of its +lifeline+ is an order to stop.
    def serve(lifeline = nil, started = nil)
      @server = Conductor.new(config: SolidJobs.config)
      # Before the start: without them, a signal ends Ruby at once, and the jobs
      # that already run are cut.
      with_signals do |signals|
        @server.start
        started&.call
        wait_for_shutdown(@server, signals, lifeline)
      ensure
        @server.stop
      end
      return 0 unless abandoned?

      SolidJobs.config.logger.error("SolidJobs ends with status 1 because of #{@server.abandoned.join(", ")}")
      1
    end

    def with_signals
      read_io, write_io = IO.pipe
      handlers = install_signal_handlers(write_io)
      yield read_io
    ensure
      handlers&.each { |signal, handler| Signal.trap(signal, handler) }
      read_io&.close
      write_io&.close
    end

    # The application reads it while it loads.
    def apply_environment
      ENV["RAILS_ENV"] = ENV["RACK_ENV"] = @options[:environment] if @options[:environment]
    end

    def load_configuration
      return unless @options[:config]

      values = YAML.safe_load_file(@options[:config], permitted_classes: [Symbol], aliases: true) || {}
      values = values.fetch(@options[:environment], values) if @options[:environment]
      @options[:concurrency] ||= values["concurrency"]
      @options[:timeout] ||= values["timeout"]
      @options[:processes] ||= values["processes"]
      @options[:redis_execution_mode] ||= values["redis_execution_mode"]
      if @options[:channels].empty?
        @options[:channels] = Array(values["channels"]).map { |value| channel(value) }
      end
      if (url = values.dig("redis", "url") || values["redis_url"])
        SolidJobs.config.redis = SolidRedis::Config.new(url: url)
      end
    end

    def load_application
      return unless @options[:require]

      prepare_rails
      require File.expand_path(@options[:require])
    end

    # Rails looks for the adapter of Active Job while it starts. This program has loaded
    # SolidJobs before Rails: without its railtie, `queue_adapter = :solid_jobs` is unknown.
    def prepare_rails
      return unless Gem.loaded_specs.key?("railties")

      require "rails"
      require_relative "railtie"
    end

    def apply_options
      SolidJobs.config.concurrency = @options[:concurrency] if @options[:concurrency]
      SolidJobs.config.channels = @options[:channels] unless @options[:channels].empty?
      SolidJobs.config.shutdown_timeout = @options[:timeout] if @options[:timeout]
      SolidJobs.config.redis_execution_mode = @options[:redis_execution_mode] if @options[:redis_execution_mode]
    end

    # Linux has no INFO signal.
    def install_signal_handlers(write_io)
      (SIGNALS & Signal.list.keys).to_h do |signal|
        previous = Signal.trap(signal) do
          write_io.write_nonblock("#{signal}\n", exception: false)
        end
        [signal, previous]
      end
    end

    # Until a signal, or until the server no longer runs. The application has then
    # stopped it, or a part of it has ended by itself. The server cannot replace this
    # part: the process ends, and its supervisor starts another one.
    def wait_for_shutdown(server, read_io, lifeline = nil)
      while server.running?
        ready, = IO.select([read_io, lifeline].compact, nil, nil, 0.5)
        return if ready&.include?(lifeline)

        if ready
          signal = read_io.gets&.strip
          return if handle_signal(server, signal)
        end
        remote = server.next_control_signal
        return if remote && handle_signal(server, remote)
      end
    end

    def handle_signal(server, signal)
      case signal
      when "INT", "TERM"
        true
      when "TSTP"
        server.quiet
        false
      when "TTIN", "INFO"
        dump_threads
        false
      else
        false
      end
    end

    def dump_threads
      Thread.list.each do |thread|
        SolidJobs.config.logger.info(
          "Thread #{thread.object_id}: #{Array(thread.backtrace).join("\n")}",
        )
      end
    end

    def channel(value)
      name, weight = value.to_s.split(",", 2)
      weight ? [name, Integer(weight)] : name
    end
  end
end
