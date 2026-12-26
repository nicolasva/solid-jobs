# frozen_string_literal: true

require "timeout"

module SolidJobs
  class Conductor
    # Extra time granted beyond shutdown_timeout before a component is
    # considered stuck, and how many times :stop is re-sent before giving up.
    STOP_GRACE = 5.0
    STOP_RESENDS = 3

    attr_reader :config, :identity, :ractors

    def initialize(config: SolidJobs.config, stop_grace: STOP_GRACE)
      @config = config
      @stop_grace = stop_grace
      @ractors = []
      @scheduler = nil
      @heartbeat = nil
      @started = false
      @backend_threads = []
      @backend_workers = []
      @backend_ractors = []
      @backend_stop = false
      @backend_paused = false
      @identity = config.identity
      @started_at = Time.now.to_f
    end

    def start
      raise Error, "Conductor is already running" if @started

      return start_backend_only if config.redis_channel_entries.empty?

      warn_ruby34_multi_ractor
      connect_without_threads
      snapshot = Utilities.shareable_copy(
        config.ractor_snapshot.merge(started_at: @started_at),
      )
      Recovery.call(config: config)
      barrier = StartupBarrier.new(config.concurrency + 2)
      heartbeat_ready = barrier.channel
      @heartbeat = Ractor.new(snapshot, heartbeat_ready) do |settings, ready|
        local_config = heartbeat = nil
        begin
          started = SolidJobs::StartupBarrier.boot(ready) do
            local_config = SolidJobs::Blueprint.from_ractor_snapshot(settings)
            SolidJobs.use_config(local_config)
            heartbeat = SolidJobs::Heartbeat.new(
              local_config,
              identity: settings.fetch(:identity),
              started_at: settings.fetch(:started_at),
              concurrency: settings.fetch(:concurrency),
            )
            # Written before any Engine is released: a job claimed by a node
            # without a beat looks abandoned, and Recovery would take it back
            # while it runs.
            heartbeat.beat(silent: true)
          end
          unless started
            begin
              heartbeat.cleanup
            rescue SolidRedis::Error => error
              local_config.logger.warn("Redis heartbeat cleanup failed: #{error.class}: #{error.message}")
            end
            next :aborted
          end
          heartbeat.run
          :stopped
        ensure
          local_config&.close
        end
      end
      barrier.register!(@heartbeat, heartbeat_ready)
      @ractors = Array.new(config.concurrency) do |processor_id|
        ready = barrier.channel
        ractor = Ractor.new(
          snapshot, processor_id, @heartbeat, ready,
        ) do |settings, id, heartbeat_port, ready_port|
          local_config = processor = nil
          begin
            started = SolidJobs::StartupBarrier.boot(ready_port) do
              local_config = SolidJobs::Blueprint.from_ractor_snapshot(settings)
              SolidJobs.use_config(local_config)
              processor = SolidJobs::Engine.new(
                local_config,
                identity: settings.fetch(:identity),
                processor_id: id,
                heartbeat: heartbeat_port,
              )
              local_config.redis_pool.call("PING")
            end
            next :aborted unless started
            control = ::Queue.new
            listener = Thread.new do
              loop do
                command = Ractor.receive
                control << command
                next unless command == :stop

                sleep settings.fetch(:shutdown_timeout)
                processor.interrupt_current
              end
            end
            result = processor.run(control: control)
            SolidJobs::RactorSupport.end_thread(listener)
            result
          ensure
            local_config&.close
          end
        end
        barrier.register!(ractor, ready)
        ractor
      end
      scheduler_ready = barrier.channel
      @scheduler = Ractor.new(
        snapshot, scheduler_ready,
      ) do |settings, ready|
        local_config = scheduler = nil
        begin
          started = SolidJobs::StartupBarrier.boot(ready) do
            local_config = SolidJobs::Blueprint.from_ractor_snapshot(settings)
            SolidJobs.use_config(local_config)
            scheduler = SolidJobs::Timer.new(local_config)
            local_config.redis_pool.call("PING")
          end
          next :aborted unless started
          control = ::Queue.new
          listener = Thread.new { loop { control << Ractor.receive } }
          scheduler.run(stop: -> { !control.empty? })
          SolidJobs::RactorSupport.end_thread(listener)
          :stopped
        ensure
          local_config&.close
        end
      end
      barrier.register!(@scheduler, scheduler_ready)
      barrier.run!
      start_backend_workers
      @started = true
      config.fire(:startup, self)
      self
    rescue StandardError
      barrier&.abort!
      @ractors = []
      @scheduler = @heartbeat = nil
      raise
    end

    def quiet
      return self unless @started

      @backend_paused = true
      @backend_ractors.each { |ractor| ractor.send(:quiet) }
      @ractors.each { |ractor| ractor.send(:quiet) }
      @heartbeat&.send(:quiet)
      config.fire(:quiet, self)
      self
    end

    def stop
      return [] unless @started

      @backend_stop = true
      @ractors.each { |ractor| ractor.send(:stop) }
      @scheduler&.send(:stop)
      results = @ractors.each_with_index.map do |ractor, index|
        await_termination(ractor, "processor #{index}")
      end
      await_termination(@scheduler, "scheduler") if @scheduler
      @heartbeat&.send(:stop)
      await_termination(@heartbeat, "heartbeat") if @heartbeat
      results.concat(stop_backend_workers)
      @ractors = []
      @scheduler = nil
      @heartbeat = nil
      @started = false
      config.fire(:shutdown, self)
      results
    end

    def running?
      @started
    end

    # The next signal that Node#request_control has sent to this server, or nil.
    # A server without a Redis channel never asks Redis. An outage of Redis does
    # not end the server: it is reported once, until Redis answers again.
    def next_control_signal
      return if config.redis_channel_entries.empty?

      signal = remote_signal
      @control_failed = false
      signal
    rescue SolidRedis::Error => error
      unless @control_failed
        config.logger.warn("Redis control signals failed, retrying: #{error.class}: #{error.message}")
      end
      @control_failed = true
      nil
    end

    private

    # Since Ruby 3.4, Socket.tcp looks a host name up in threads, see
    # RactorSupport: after a restart of Redis, some Engines, or the whole server,
    # would stand still. This switch is one for the whole process. Not on macOS:
    # there, a Ruby without the correction of https://bugs.ruby-lang.org/issues/22223
    # would take an address that refuses the connection for a good one.
    def connect_without_threads
      return if RUBY_PLATFORM.include?("darwin") || !Socket.respond_to?(:tcp_fast_fallback=)

      Socket.tcp_fast_fallback = false
    end

    # Channels routed to a non-Redis backend run in Ractors (one client each)
    # or, with execution_mode = :thread, in threads of this process.
    def start_backend_workers
      channels = config.engine_channel_entries
      return if channels.empty?

      @backend_stop = false
      @backend_paused = false
      groups = channels.group_by { |channel, _| config.backend_name_for(channel) }
      if config.execution_mode == :ractor
        start_backend_ractors(groups)
      else
        start_backend_threads(groups)
      end
    end

    def start_backend_threads(groups)
      groups.each do |name, scoped|
        config.concurrency.times do |index|
          worker = Backends::Worker.new(config: config, backend_name: name, channels: scoped, processor_id: index)
          @backend_workers << worker
          @backend_threads << Thread.new do
            worker.run(stop: -> { @backend_stop }, paused: -> { @backend_paused })
          end
        end
      end
    end

    def start_backend_ractors(groups)
      snapshot = Utilities.shareable_copy(config.ractor_snapshot.merge(started_at: @started_at))
      barrier = StartupBarrier.new(groups.size * config.concurrency)
      groups.each do |name, scoped|
        shared_channels = Utilities.shareable_copy(scoped)
        config.concurrency.times do |index|
          ready = barrier.channel
          ractor = Ractor.new(snapshot, name, shared_channels, index, ready) do |settings, backend, entries, id, ready_port|
            local_config = worker = nil
            begin
              started = SolidJobs::StartupBarrier.boot(ready_port) do
                local_config = SolidJobs::Blueprint.from_ractor_snapshot(settings)
                SolidJobs.use_config(local_config)
                worker = SolidJobs::Backends::Worker.new(
                  config: local_config, backend_name: backend, channels: entries, processor_id: id,
                )
              end
              next :aborted unless started

              control = ::Queue.new
              listener = Thread.new { loop { control << Ractor.receive } }
              state = {stop: false, paused: false}
              drain = lambda do
                until control.empty?
                  case control.pop(true)
                  when :stop then state[:stop] = true
                  when :quiet then state[:paused] = true
                  end
                end
              end
              worker.run(stop: -> { drain.call; state[:stop] }, paused: -> { state[:paused] })
              SolidJobs::RactorSupport.end_thread(listener)
              {processed: worker.processed, failed: worker.failed}
            ensure
              local_config&.close
            end
          end
          barrier.register!(ractor, ready)
          @backend_ractors << ractor
        end
      end
      barrier.run!
    rescue StandardError
      barrier&.abort!
      @backend_ractors = []
      raise
    end

    # Without Redis channels no Ractor, heartbeat or Redis scheduler is needed.
    def start_backend_only
      start_backend_workers
      @started = true
      config.fire(:startup, self)
      self
    end

    def stop_backend_workers
      @backend_ractors.each { |ractor| ractor.send(:stop) }
      ractor_results = @backend_ractors.each_with_index.map do |ractor, index|
        await_termination(ractor, "backend worker #{index}")
      end
      @backend_ractors = []
      deadline = config.shutdown_timeout + @stop_grace
      @backend_threads.each { |thread| thread.join(deadline) || thread.kill }
      results = @backend_workers.map { |worker| {processed: worker.processed, failed: worker.failed} }
      @backend_threads = []
      @backend_workers = []
      ractor_results.compact + results
    end

    RUBY34_MULTI_RACTOR_WARNING =
      "SolidJobs: Ruby %s can deadlock the whole VM on a Ractor GC barrier " \
      "under multi-Engine load (see docs/reliability.md). Run multi-Ractor " \
      "servers on Ruby >= 4.0, or use concurrency: 1 (one process per Engine)."

    def warn_ruby34_multi_ractor
      return if RUBY_VERSION >= "4" || config.concurrency <= 1

      config.logger.warn(format(RUBY34_MULTI_RACTOR_WARNING, RUBY_VERSION))
    end

    # Waits for a component Ractor to return after :stop. Ruby 3.4 can lose
    # the wakeup of a Ractor.receive running in a secondary thread while the
    # inbox is busy; a fresh :stop message re-triggers it. If the component
    # still does not return, it is abandoned so shutdown never hangs forever.
    def await_termination(ractor, name)
      deadline = config.shutdown_timeout + @stop_grace
      resends = 0
      begin
        Timeout.timeout(deadline) { RactorSupport.value(ractor) }
      rescue Timeout::Error
        if resends < STOP_RESENDS
          resends += 1
          config.logger.warn(
            "SolidJobs #{name} did not stop within #{deadline}s, " \
            "re-sending :stop (#{resends}/#{STOP_RESENDS})",
          )
          begin
            ractor.send(:stop)
          rescue Ractor::ClosedError
            nil
          end
          retry
        end
        config.logger.error("SolidJobs #{name} did not stop; abandoning it")
        nil
      end
    end

    def remote_signal
      config.redis_pool.call("RPOP", Keyspace.node_signals(identity))
    end

  end
end
