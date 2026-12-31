# frozen_string_literal: true

require "timeout"

module SolidJobs
  class Conductor
    # Extra time granted beyond shutdown_timeout before a component is
    # considered stuck.
    STOP_GRACE = 5.0

    class << self
      # Does a server of this process stop? For the jobs in its threads.
      def stopping? = @stopping == true
      attr_writer :stopping
    end

    attr_reader :config, :identity, :ractors

    # The names of the components that the last #stop could not end, or that had
    # ended before. One of them may still be running a job.
    attr_reader :abandoned

    def initialize(config: SolidJobs.config, stop_grace: STOP_GRACE)
      @config = config
      @stop_grace = stop_grace
      @ractors = []
      @threads = []
      @scheduler = nil
      @heartbeat = nil
      @inbox = nil # of a heartbeat that is a thread
      @abandoned = []
      @started = false
      @backend_threads = []
      @backend_workers = []
      @backend_ractors = []
      @backend_stop = false
      @backend_paused = false
      @identity = config.identity
      @started_at = Time.now.to_f
    end

    # Returns once the server works. When a hook of the application or a backend
    # makes the start fail, the Engines already work: they end as in #stop.
    def start
      raise Error, "Conductor is already running" if @started
      raise Error, "Conductor cannot start again: #{abandoned.join(", ")} did not end as it should" if abandoned.any?

      @orders = Orders.new
      warn_small_pools
      begin
        start_redis_components unless config.redis_channel_entries.empty?
        start_backend_workers
        @started = true
        config.fire(:startup, self)
      rescue Exception # a hook can also call exit
        stop_components
        raise
      end
      self
    end

    def quiet
      return self unless @started

      @backend_paused = true
      @orders.give(:quiet)
      tell(@inbox || @heartbeat, :quiet) if @heartbeat
      config.fire(:quiet, self)
      self
    end

    # All components get :stop at once and have the same time to end:
    # shutdown_timeout for the job in progress, then the grace. The heartbeat
    # comes last: without it, another server would take the jobs that still run
    # here. A component that does not end is abandoned, see #abandoned.
    def stop
      return [] unless @started

      results = stop_components
      config.fire(:shutdown, self)
      results
    end

    # False before the start and after the stop. Also as soon as a component has
    # ended by itself, see Supervision: the others still work, call #stop then.
    def running?
      @started && !@orders.alarm?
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

    def start_redis_components
      return start_redis_threads if config.redis_execution_mode == :thread

      warn_active_job
      warn_ruby34_multi_ractor
      connect_without_threads
      refuse_channels_of_another_redis
      snapshot = Utilities.shareable_copy(
        config.ractor_snapshot.merge(started_at: @started_at, mixed: config.engine_channel_entries.any?),
      )
      Recovery.call(config: config, starting: true)
      barrier = StartupBarrier.new(config.concurrency + 2)
      heartbeat_ready = barrier.channel
      @heartbeat = Ractor.new(snapshot, heartbeat_ready, @orders.to_ractor) do |settings, ready, orders|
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
          SolidJobs::Supervision.call(orders, local_config, "heartbeat") { heartbeat.run }
          :stopped
        ensure
          local_config&.close
        end
      end
      barrier.register!(@heartbeat, heartbeat_ready)
      @ractors = Array.new(config.concurrency) do |processor_id|
        ready = barrier.channel
        ractor = Ractor.new(
          snapshot, processor_id, @heartbeat, ready, @orders.to_ractor,
        ) do |settings, id, heartbeat_port, ready_port, orders|
          local_config = processor = listener = nil
          begin
            started = SolidJobs::StartupBarrier.boot(ready_port) do
              local_config = SolidJobs::Blueprint.from_ractor_snapshot(settings)
              SolidJobs.use_config(local_config)
              processor = SolidJobs::Engine.new(
                local_config,
                identity: settings.fetch(:identity),
                processor_id: id,
                heartbeat: heartbeat_port,
                mixed: settings.fetch(:mixed),
              )
              local_config.redis_pool.call("PING")
            end
            next :aborted unless started
            control = ::Queue.new
            listener = SolidJobs::Orders.listen(orders) do |order|
              control << order
              next unless order == :stop

              sleep settings.fetch(:shutdown_timeout)
              processor.interrupt_current
            end
            SolidJobs::Supervision.call(
              orders, local_config, "processor #{id}", processor_id: id, job: -> { processor.job },
            ) { processor.run(control: control) }
          ensure
            SolidJobs::RactorSupport.end_thread(listener) if listener
            local_config&.close
          end
        end
        barrier.register!(ractor, ready)
        ractor
      end
      scheduler_ready = barrier.channel
      @scheduler = Ractor.new(
        snapshot, scheduler_ready, @orders.to_ractor,
      ) do |settings, ready, orders|
        local_config = scheduler = listener = nil
        begin
          started = SolidJobs::StartupBarrier.boot(ready) do
            local_config = SolidJobs::Blueprint.from_ractor_snapshot(settings)
            SolidJobs.use_config(local_config)
            scheduler = SolidJobs::Timer.new(local_config)
            local_config.redis_pool.call("PING")
          end
          next :aborted unless started
          control = ::Queue.new
          listener = SolidJobs::Orders.listen(orders) { |order| control << order if order == :stop }
          SolidJobs::Supervision.call(orders, local_config, "scheduler") do
            scheduler.run(stop: -> { !control.empty? })
          end
          :stopped
        ensure
          SolidJobs::RactorSupport.end_thread(listener) if listener
          local_config&.close
        end
      end
      barrier.register!(@scheduler, scheduler_ready)
      barrier.run!
    rescue Exception # behind the barrier, a component does not hear :stop
      barrier&.abort!
      @ractors = []
      @scheduler = @heartbeat = nil
      raise
    end

    # The same parts in threads of this Ractor, for jobs that do not run in another one.
    # What fails here is ended by #start.
    def start_redis_threads
      refuse_channels_of_another_redis
      Recovery.call(config: config, starting: true)
      orders = @orders.to_ractor
      inbox = Heartbeat::Inbox.new
      heartbeat = Heartbeat.new(
        config.for_thread, identity: identity, started_at: @started_at, concurrency: config.concurrency,
      )
      heartbeat.beat(silent: true) # before any Engine, as in a Ractor
      @heartbeat = Thread.new do
        Supervision.call(orders, config, "heartbeat") { heartbeat.run(inbox) }
      end
      @inbox = inbox
      mixed = config.engine_channel_entries.any?
      engines = Array.new(config.concurrency) do |id|
        control = Thread::Queue.new
        engine = Engine.new(config.for_thread, identity: identity, processor_id: id, heartbeat: inbox, mixed: mixed)
        @threads << Thread.new do
          Supervision.call(orders, config, "processor #{id}", processor_id: id, job: -> { engine.job }) do
            engine.run(control: control)
          end
        end
        [engine, control]
      end
      stopping = false
      timer = Timer.new(config.for_thread)
      @scheduler = Thread.new do
        Supervision.call(orders, config, "scheduler") { timer.run(stop: -> { stopping }) }
      end
      @listener = Orders.listen(orders) do |order|
        engines.each { |_, control| control << order }
        next unless order == :stop

        stopping = true
        sleep config.shutdown_timeout
        engines.each { |engine, _| engine.interrupt_current }
      end
    end

    # Since Ruby 3.4, Socket.tcp looks a host name up in threads, see
    # RactorSupport: after a restart of Redis, some Engines, or the whole server,
    # would stand still. This switch is one for the whole process. Not on macOS:
    # there, a Ruby without the correction of https://bugs.ruby-lang.org/issues/22223
    # would take an address that refuses the connection for a good one.
    def connect_without_threads
      return if RUBY_PLATFORM.include?("darwin") || !Socket.respond_to?(:tcp_fast_fallback=)

      Socket.tcp_fast_fallback = false
    end

    # An Engine only reads the Redis of `config.redis`. In another one, the jobs
    # of its channels would wait for ever, without a word.
    def refuse_channels_of_another_redis
      channels = config.channels_of_another_redis
      return if channels.empty?

      places = channels.map do |channel|
        name = config.backend_name_for(channel)
        "#{channel} (backend #{name.inspect}, #{config.backend_adapter(name).config.redis_config.server_url})"
      end
      raise ConfigurationError,
        "This server only reads #{config.redis_config.server_url} (config.redis). The jobs of some of its channels " \
        "are in another Redis, where they would wait for ever: #{places.join(", ")}. Give config.redis and the " \
        "backend the same address, or remove the url of the backend, or take these channels out of config.channels " \
        "and start a server for that Redis"
    end

    def stop_components
      Conductor.stopping = true
      @backend_stop = true
      @orders.give(:stop)
      deadline = monotonic_time + config.shutdown_timeout + @stop_grace
      ended_before = @orders.take_alarms
      announce_stop(ended_before) if @heartbeat
      # First those that can be threads of this Ractor. Before Ruby 4.0, a job in one of
      # them must not wait for a Ractor while this thread does, see Orders.
      results = stop_redis_threads(deadline)
      backend_results = stop_backend_workers(deadline)
      @ractors.each_with_index do |ractor, index|
        results << await("processor #{index}", deadline) { RactorSupport.value(ractor) }
      end
      await("scheduler", deadline) { RactorSupport.value(@scheduler) } if @scheduler
      results.concat(backend_results)
      stop_heartbeat(deadline) if @heartbeat
      @ractors = []
      @scheduler = nil
      @heartbeat = nil
      @started = false
      ended_before |= @orders.take_alarms
      @orders.close if abandoned.empty?
      @abandoned |= ended_before
      results
    ensure
      Conductor.stopping = false
    end

    def stop_redis_threads(deadline)
      results = @threads.each_with_index.map do |thread, index|
        await("processor #{index}", deadline) { join(thread) }
      end
      if @scheduler.is_a?(Thread)
        await("scheduler", deadline) { join(@scheduler) }
        @threads << @scheduler
        @scheduler = nil
      end
      cut([*@threads, *@listener])
      @threads = []
      @listener = nil
      results
    end

    # See Claim::STOPPING.
    def announce_stop(ended)
      Claim.stopping(config, identity, ended.filter_map { |name| name[/\Aprocessor (\d+)\z/, 1] })
    rescue SolidRedis::Error => error
      config.logger.warn("SolidJobs could not tell Redis that this server stops: #{error.class}: #{error.message}")
    end

    def stop_heartbeat(deadline)
      tell(@inbox || @heartbeat, :stop)
      await("heartbeat", [deadline, monotonic_time + @stop_grace].max) do
        @heartbeat.is_a?(Thread) ? join(@heartbeat) : RactorSupport.value(@heartbeat)
      end
      cut([@heartbeat]) if @heartbeat.is_a?(Thread)
      @inbox = nil
    end

    def tell(inbox, order)
      inbox.send(order)
    rescue Ractor::ClosedError
      nil # it has ended by itself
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
      orders = @orders.to_ractor
      groups.each do |name, scoped|
        config.concurrency.times do |index|
          worker = Backends::Worker.new(config: config, backend_name: name, channels: scoped, processor_id: index)
          @backend_workers << worker
          component = "backend worker #{@backend_threads.size}"
          @backend_threads << Thread.new do
            Supervision.call(orders, config, component, processor_id: index, job: -> { worker.job }) do
              worker.run(stop: -> { @backend_stop }, paused: -> { @backend_paused })
            end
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
          component = "backend worker #{@backend_ractors.size}".freeze
          ractor = Ractor.new(
            snapshot, name, shared_channels, index, component, ready, @orders.to_ractor,
          ) do |settings, backend, entries, id, component, ready_port, orders|
            local_config = worker = listener = nil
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
              listener = SolidJobs::Orders.listen(orders) { |order| control << order }
              state = {stop: false, paused: false}
              drain = lambda do
                until control.empty?
                  case control.pop(true)
                  when :stop then state[:stop] = true
                  when :quiet then state[:paused] = true
                  end
                end
              end
              SolidJobs::Supervision.call(
                orders, local_config, component, processor_id: id, job: -> { worker.job },
              ) { worker.run(stop: -> { drain.call; state[:stop] }, paused: -> { state[:paused] }) }
              {processed: worker.processed, failed: worker.failed}
            ensure
              SolidJobs::RactorSupport.end_thread(listener) if listener
              local_config&.close
            end
          end
          barrier.register!(ractor, ready)
          @backend_ractors << ractor
        end
      end
      barrier.run!
    rescue Exception # as in #start_redis_components
      barrier&.abort!
      @backend_ractors = []
      raise
    end

    def stop_backend_workers(deadline)
      ractor_results = @backend_ractors.each_with_index.map do |ractor, index|
        await("backend worker #{index}", deadline) { RactorSupport.value(ractor) }
      end
      @backend_ractors = []
      @backend_threads.each_with_index do |thread, index|
        await("backend worker #{index}", deadline) { join(thread) }
      end
      cut(@backend_threads)
      results = @backend_workers.map { |worker| {processed: worker.processed, failed: worker.failed} }
      @backend_threads = []
      @backend_workers = []
      ractor_results.compact + results
    end

    # What the thread returns. As for a Ractor, what has ended it becomes the cause of an
    # ordinary error. An Interrupt, from an instrumenter for example, would end this thread too.
    def join(thread)
      thread.value
    rescue Exception
      raise if thread.alive? # this thread is interrupted, for example at the deadline

      raise Error, "this thread has ended with an error"
    end

    # Ends those that are left. They have to be gone before this thread waits for a Ractor
    # again, see Orders. One that refuses to end is left behind.
    def cut(threads)
      threads.each(&:kill)
      limit = monotonic_time + 1
      sleep 0.01 while threads.any?(&:alive?) && monotonic_time < limit
    end

    # Not refused: the jobs of Active Job can have other servers, or SolidEngine.
    def warn_active_job
      base = ::ActiveJob::Base if defined?(::ActiveJob::Base)
      return unless base.respond_to?(:queue_adapter_name) && base.queue_adapter_name.to_s == "solid_jobs"

      config.logger.warn(
        "SolidJobs: any job of Active Job in the channels of this server (#{config.redis_channel_entries.map(&:first).join(", ")}) " \
        "will fail, because Active Job does not run in a Ractor. Set config.redis_execution_mode = :thread, or give them other channels",
      )
    end

    # A job that finds no connection within `checkout_timeout` fails.
    def warn_small_pools
      return unless defined?(::ActiveRecord::Base)

      threads = 0
      threads += config.concurrency if config.redis_execution_mode == :thread && config.redis_channel_entries.any?
      if config.execution_mode == :thread
        threads += config.concurrency * config.engine_channel_entries.map { |channel, _| config.backend_name_for(channel) }.uniq.size
      end
      ::ActiveRecord::Base.connection_handler.connection_pool_list(:all).each do |pool|
        next unless pool.size && pool.size < threads

        config.logger.warn(
          "SolidJobs: the pool of Active Record for the database #{pool.db_config.name.inspect} has #{pool.size} connections " \
          "for #{threads} threads: jobs can fail for want of a connection. Give it at least #{threads} in database.yml",
        )
      end
    rescue StandardError
      nil # it never keeps a server from starting
    end

    RUBY34_MULTI_RACTOR_WARNING =
      "SolidJobs: Ruby %s can deadlock the whole VM on a Ractor GC barrier " \
      "under multi-Engine load (see docs/reliability.md). Run multi-Ractor " \
      "servers on Ruby >= 4.0, or use concurrency: 1 (one process per Engine)."

    def warn_ruby34_multi_ractor
      return if RUBY_VERSION >= "4" || config.concurrency <= 1

      config.logger.warn(format(RUBY34_MULTI_RACTOR_WARNING, RUBY_VERSION))
    end

    # What the block returns once the component has ended. A component that does
    # not end before the deadline, or that had failed, is reported instead of
    # stopping the shutdown.
    def await(name, deadline, &ending)
      Timeout.timeout([deadline - monotonic_time, 0.1].max, &ending)
    rescue Timeout::Error
      abandon(name, "did not stop; abandoning it")
    rescue StandardError => error
      abandon(name, "had failed: #{(error.cause || error).full_message(highlight: false)}")
    end

    def abandon(name, reason)
      config.logger.error("SolidJobs #{name} #{reason}")
      @abandoned << name
      nil
    end

    def monotonic_time
      ::Process.clock_gettime(::Process::CLOCK_MONOTONIC)
    end

    def remote_signal
      config.redis_pool.call("RPOP", Keyspace.node_signals(identity))
    end
  end
end
