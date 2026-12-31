# frozen_string_literal: true

require "json"

module SolidJobs
  class Engine
    # What Redis or the network can answer to a correct call. None of them
    # ends an Engine.
    REDIS_FAILURES = [SolidRedis::ConnectionError, SolidRedis::CommandError, SolidRedis::ProtocolError].freeze

    # An Engine that has to end leaves a claim that Redis did not let it settle.
    Unsettled = Class.new(StandardError)

    # The masks of #run and #interruptible. Ruby copies a mask unless it is
    # frozen and compares by identity.
    HALT_LATER = Ractor.make_shareable({ExecutionHalt => :never}.compare_by_identity)
    HALT_NOW = Ractor.make_shareable({ExecutionHalt => :immediate}.compare_by_identity)

    private_constant :Unsettled, :HALT_LATER, :HALT_NOW

    # The envelope of the job in progress, nil between two jobs.
    attr_reader :job

    def initialize(config, identity: nil, processor_id: nil, heartbeat: nil, mixed: false)
      @config = config
      @claims = Claim.new(config, identity: identity, processor_id: processor_id, mixed: mixed)
      @executor = Executor.new(redis_config: config.redis_config, config: config)
      @identity = identity
      @processor_id = processor_id
      @heartbeat = heartbeat
      @state_mutex = Mutex.new
      @busy = false
      @redis_status = nil
    end

    # An interruption (#interrupt_current) only reaches the code of the
    # application, see #interruptible. It never cuts a call to Redis, whose
    # outcome would then be unknown.
    def run(control:)
      result = nil
      begin
        Thread.handle_interrupt(HALT_LATER) { result = process(control) }
      rescue ExecutionHalt
        nil # it came after the end of the last job
      end
      result
    end

    # Raised under the lock that marks the end of a job, so that it cannot
    # reach the Engine between two jobs.
    def interrupt_current
      @state_mutex.synchronize do
        @runner.raise(ExecutionHalt, "SolidJobs shutdown timeout exceeded") if @busy
      end
    end

    private

    def process(control)
      @state_mutex.synchronize { @runner = Thread.current }
      @control = control
      @halted = false
      processed = 0
      failed = 0
      @quiet = false
      @stopping = false
      loop do
        receive_commands
        break if @stopping
        if @quiet
          sleep 0.05
          next
        end

        claim = retrieve
        next unless claim

        receive_commands
        if @stopping || @quiet
          requeue(claim)
          break if @stopping

          next
        end

        begin
          @state_mutex.synchronize { @busy = true }
          envelope = @job = claim.envelope
          register_work(claim, envelope)
          attributes = telemetry_attributes(claim)
          started_at = ::Process.clock_gettime(::Process::CLOCK_MONOTONIC)
          begin
            interruptible do
              Instrumentation.emit(@config, :started, envelope, **attributes)
              started_at = ::Process.clock_gettime(::Process::CLOCK_MONOTONIC)
              Executor.in_application { @executor.execute(envelope) }
            end
          rescue ApplicationFailure => error
            duration = ::Process.clock_gettime(::Process::CLOCK_MONOTONIC) - started_at
            record_failure(claim, envelope, error, attributes, duration)
            complete(claim)
            failed += 1
          else
            duration = ::Process.clock_gettime(::Process::CLOCK_MONOTONIC) - started_at
            announce { Instrumentation.emit(@config, :completed, envelope, **attributes, duration: duration) }
            processed += 1 if complete(claim)
          end
        rescue ExecutionHalt
          @halted = true
          requeue(claim)
        rescue Unsettled
          nil # reported by #settle; the claim stays for Recovery
        ensure
          @state_mutex.synchronize { @busy = false }
          clear_work
        end
        @job = nil
        break if ending?
      end
      {processed: processed, failed: failed}
    ensure
      send_heartbeat(:stats, processed || 0, failed || 0)
      @config.close
    end

    # The code of the application: the only place that an interruption can
    # reach.
    def interruptible
      Thread.handle_interrupt(HALT_NOW) { yield }
    end

    # Emits an event about a job whose result is known. An interruption ends
    # the event, then the Engine, but does not give the job back. Without an
    # instrumenter, the event reaches no code of the application.
    def announce
      return yield if @config.instrumenter.equal?(NullInstrumenter)

      interruptible { yield }
    rescue ExecutionHalt
      @halted = true
    end

    # Stores the retry or the discarded job. An interruption gives the job back
    # as long as nothing is written. Afterwards the job must not go back to its
    # channel as well: the claim is completed if Redis has confirmed the write,
    # and left to Recovery otherwise.
    def record_failure(claim, envelope, error, attributes, duration)
      progress = :deciding
      interruptible do
        Instrumentation.emit(
          @config,
          :failed,
          envelope,
          **attributes,
          duration: duration,
          error_class: error.class.name,
          error_message: Utilities.error_message(error),
        )
        Executor.in_application do # the task has callbacks
          FailurePolicy.call(
            config: @config,
            payload: envelope,
            error: error,
            telemetry_attributes: attributes,
            published: claim.payload,
            settle: lambda do |&write|
              Thread.handle_interrupt(HALT_LATER) do
                settle(claim) do
                  progress = :writing
                  write.call
                  progress = :written
                end
              end
            end,
          )
        end
      end
    rescue ExecutionHalt
      raise if progress == :deciding

      @halted = true
      raise Unsettled unless progress == :written
    end

    # Repeats the write that ends a claim until Redis has confirmed it, and
    # returns its result. The job does not run again meanwhile, and the Engine
    # takes no other one. Only for writes that are safe to repeat, and where an
    # interruption is masked.
    def settle(claim)
      failures = 0
      begin
        result = yield
        report_redis("connected")
        result
      rescue *REDIS_FAILURES => error
        failures += 1
        report_redis("disconnected") if error.is_a?(SolidRedis::ConnectionError)
        receive_commands
        report_unsettled(claim, error) if ending? || failures % 100 == 1
        raise Unsettled if ending?

        sleep 0.1
        retry
      end
    end

    def report_unsettled(claim, error)
      consequence = if !ending?
        "trying again, the job does not run again meanwhile"
      elsif claim.claimed_key
        "this Engine stops, and Recovery gives the job back once this node is gone"
      else
        "this Engine stops, and the job may be lost (reliable_fetch is false)"
      end
      @config.logger.warn(
        "SolidJobs could not settle job #{claim.envelope["id"]}: #{error.class}: #{error.message}; #{consequence}",
      )
    end

    def ending?
      @stopping || @halted || Thread.pending_interrupt?(ExecutionHalt)
    end

    def complete(claim)
      completed = settle(claim) { claim.complete }
      unless completed
        @config.logger.warn(
          "Claim fencing rejected stale completion: #{claim.claim_token}",
        )
        withdraw_crash(claim)
      end
      if completed
        announce { Instrumentation.emit(@config, :acknowledged, claim.envelope, **telemetry_attributes(claim)) }
      end
      completed
    end

    def requeue(claim)
      return requeue_once(claim) unless claim.claimed_key

      requeued = settle(claim) { claim.requeue }
      unless requeued
        @config.logger.warn(
          "Claim fencing rejected stale requeue: #{claim.claim_token}",
        )
        withdraw_crash(claim)
      end
      requeued
    rescue Unsettled
      false
    end

    def withdraw_crash(claim)
      claim.withdraw_crash
    rescue *REDIS_FAILURES
      nil # it counts then, as long as Recovery::MEMORY_MS
    end

    # With reliable_fetch = false, Redis knows nothing of the claim: a second
    # RPUSH could store the job twice, so there is none.
    def requeue_once(claim)
      requeued = claim.requeue
      report_redis("connected")
      requeued
    rescue *REDIS_FAILURES => error
      report_redis("disconnected") if error.is_a?(SolidRedis::ConnectionError)
      @config.logger.error(
        "SolidJobs could not give job #{claim.envelope["id"]} back to channel #{claim.channel.inspect}: " \
        "#{error.class}: #{error.message}; it may be lost (reliable_fetch is false)",
      )
      false
    end

    def retrieve
      claim = @claims.next
      report_redis("connected")
      claim
    rescue *REDIS_FAILURES => error
      report_redis("disconnected") if error.is_a?(SolidRedis::ConnectionError)
      @claims.connection_failed!
      @config.logger.warn("Redis claim failed, retrying: #{error.class}: #{error.message}")
      sleep 0.1
      nil
    end

    def register_work(claim, envelope)
      return unless @identity

      work = {
        "job_id" => envelope["id"],
        "channel" => claim.channel,
        "envelope" => envelope,
        "started_at" => Time.now.to_f,
        "claim_token" => claim.claim_token,
        "attempt" => claim.attempt,
      }
      send_heartbeat(:work, @processor_id, encode(work), envelope["id"])
    end

    # Ruby can read arguments that it does not write here, such as those that are
    # nested almost too deeply: they are left out.
    def encode(work)
      JSON.generate(work)
    rescue JSON::JSONError
      JSON.generate(work.merge("envelope" => work["envelope"].slice("id", "task", "channel")))
    end

    def clear_work
      return unless @identity

      send_heartbeat(:done, @processor_id)
    end

    def send_heartbeat(*message)
      @heartbeat&.send(Utilities.shareable_copy(message))
    rescue Ractor::ClosedError
      nil # it has ended by itself: the server stops, and this Engine still settles its job
    end

    def report_redis(status)
      return if @redis_status == status

      @redis_status = status
      send_heartbeat(:redis, @processor_id, status)
    end

    def receive_commands
      until @control.empty?
        case @control.pop(true)
        when :quiet
          @quiet = true
        when :stop
          @stopping = true
        end
      end
    rescue ThreadError
      nil
    end

    def telemetry_attributes(claim)
      {
        reservation_id: claim.claim_token,
        attempt: claim.attempt,
        **Instrumentation.worker_attributes(@processor_id),
      }
    end
  end
end
