# frozen_string_literal: true

module SolidJobs
  module Backends
    # Claim/execute/ack loop for channels served by a non-Redis backend
    # (SolidEngine). One instance per thread; it owns its backend connection.
    # Neither the engine nor the network ends it. For what a task can still do, see
    # Supervision.
    class Worker
      IDLE_SLEEP = 0.02

      # The pause after a failure doubles at each failure in a row, up to the
      # longest one.
      FIRST_PAUSE = 0.1
      LONGEST_PAUSE = 1.0

      # A failure that lasts comes back several times a second. The log gets one
      # line in this time.
      REPORT_EVERY = 30.0

      # How long a worker that stops still tries to settle its last job.
      LAST_TRIES = 1.0

      # +job+: the envelope of the job in progress, nil between two jobs.
      attr_reader :processed, :failed, :job

      def initialize(config:, backend_name:, channels:, processor_id: 0)
        @config = config
        @backend_name = backend_name
        @backend = config.build_backend(backend_name)
        @channels = channels.flat_map { |name, weight| Array.new(weight, name) }
        @processor_id = processor_id
        @executor = Executor.new(redis_config: config.redis_config, config: config)
        @processed = 0
        @failed = 0
        @cursor = 0
        @failures = 0
        @refused = {} # the channels that the engine refuses for now: [failures, end of the pause]
        @stop = -> { false }
        @lease = Mutex.new
        @lease_seconds = @backend.supports?(:lease_extension) ? @backend.lease_ms / 1000.0 : 0.0
      end

      def run(stop:, paused: -> { false })
        @stop = stop
        until stop.call
          if paused.call
            sleep 0.05
            next
          end

          work
        end
        self
      ensure
        RactorSupport.end_thread(@keeper) if @keeper
        @backend.close
      end

      private

      def work
        @job = nil
        claim = next_claim
        claim ? perform(claim) : sleep(IDLE_SLEEP)
      rescue ApplicationFailure => error
        # Nothing should come here. The job in progress, if any, is delivered
        # again once its lease has ended.
        log(:error, "SolidJobs backend worker goes on after an unexpected error: #{error.class}: " \
                    "#{Utilities.error_message(error)} (#{error.backtrace&.first})")
        failure_pause
      end

      # Each channel has its turn, as often as its weight says. One that the
      # engine refuses for now waits alone. Without an answer, all of them wait: a
      # claim is not sent again, the job that it may have reserved waits for the
      # end of its lease.
      def next_claim
        @channels.length.times do
          channel = @channels[@cursor % @channels.length]
          @cursor += 1
          failures, pause_end = @refused.fetch(channel, [0, 0])
          next if monotonic < pause_end

          begin
            claim = @backend.claim(channel)
            @failures = 0
            @refused.delete(channel)
            return claim if claim
          rescue Backends::SolidEngine::Error => error
            report_claim(error)
            @refused[channel] = [failures + 1, monotonic + pause_after(failures + 1)]
          end
        end
        nil
      rescue ExecutionHalt
        raise
      rescue StandardError => error
        report_claim(error)
        failure_pause
        nil
      end

      def report_claim(error)
        return if @reported_at && monotonic - @reported_at < REPORT_EVERY

        @reported_at = monotonic
        log(:warn, "SolidJobs backend claim failed, retrying: #{error.class}: #{error.message}")
      end

      def perform(claim)
        envelope = @job = claim.envelope
        attributes = {reservation_id: claim.reservation_id, attempt: claim.attempt,
                      **Instrumentation.worker_attributes(@processor_id)}
        hold(claim)
        return refuse(claim, attributes) unless envelope

        Instrumentation.emit(@config, :reserved, envelope, **attributes)
        Instrumentation.emit(@config, :started, envelope, **attributes)
        started = monotonic
        begin
          Executor.in_application { @executor.execute(envelope) }
        rescue ApplicationFailure => error
          @failed += 1
          details = {**attributes, error_class: error.class.name, error_message: Utilities.error_message(error)}
          Instrumentation.emit(@config, :failed, envelope, **details, duration: monotonic - started)
          handle_failure(claim, envelope, error, details)
        else
          Instrumentation.emit(@config, :completed, envelope, **attributes, duration: monotonic - started)
          if settle(claim) { @backend.ack(claim) }
            @processed += 1
            Instrumentation.emit(@config, :acknowledged, envelope, **attributes)
          end
        end
      ensure
        hold(nil)
      end

      # A job of another program: its payload is not one of ours. The engine keeps
      # it as dead.
      def refuse(claim, attributes)
        @failed += 1
        error = InvalidJobError.new("its payload is not a SolidJobs envelope")
        log(:error, "SolidJobs cannot run job #{claim.id}: #{error.message}")
        return unless settle(claim) { @backend.fail_job(claim) }

        Instrumentation.emit(@config, :dead, {"id" => claim.id}, **attributes,
                             error_class: error.class.name, error_message: error.message)
      end

      # Mirrors FailurePolicy: retry with backoff while allowed, then discard.
      def handle_failure(claim, envelope, error, details)
        delay = Executor.in_application { next_attempt(claim, envelope, error) }
        if delay
          confirmed = settle(claim) { @backend.retry_job(claim, delay: delay) }
          Instrumentation.emit(@config, :retry_scheduled, envelope, **details) if confirmed
        else
          confirmed = settle(claim) { @backend.fail_job(claim) }
          Instrumentation.emit(@config, :dead, envelope, **details) if confirmed
        end
      end

      # The seconds before the next attempt, nil if there is none.
      def next_attempt(claim, envelope, error)
        task = resolve_task(envelope)
        decision = call_task(claim, envelope, task, :retry_delay_callback, claim.attempt, error, envelope)
        if retry_allowed?(envelope, claim.attempt) && !%i[drop archive].include?(decision)
          return usable_delay(envelope, decision) || backoff(claim.attempt)
        end

        call_task(claim, envelope, task, :final_failure_callback, envelope, error) if decision != :drop
        nil
      end

      # The code of the application cannot keep the job from being settled.
      def call_task(claim, envelope, task, name, *arguments)
        return unless task.respond_to?(name)

        # The engine keeps the job as it was published. The callbacks receive it so too.
        Utilities.restore_arguments(envelope, claim.payload) if claim.respond_to?(:payload)
        ForkGuard.call { task.public_send(name, *arguments) }
      rescue ApplicationFailure => error
        log(:error, "SolidJobs: #{name} of #{envelope["task"]} failed for job #{envelope["id"]}: " \
                    "#{error.class}: #{Utilities.readable_text(Utilities.error_message(error))}")
        nil
      end

      # The engine has no number for NaN or for an endless delay.
      def usable_delay(envelope, value)
        return unless value.is_a?(Numeric)
        return value if value.real? && value.finite?

        log(:warn, "SolidJobs: #{envelope["task"]} returned the retry delay #{value}; the default delay is used")
        nil
      end

      def retry_allowed?(envelope, attempt)
        if envelope["retry_within"]
          created = Float(envelope.fetch("created_ms", Utilities.realtime_milliseconds)) / 1_000
          Time.now.to_f - created < Float(envelope["retry_within"])
        else
          attempt <= Integer(envelope.fetch("max_failures", 0))
        end
      rescue ArgumentError, TypeError, RangeError => error # another program has written them
        log(:warn, "SolidJobs cannot read the retry options of job #{envelope["id"]}, it is not retried: #{error.message}")
        false
      end

      def backoff(failure_count)
        ceiling = [Float(@config.retry_base_delay) * (2**(failure_count - 1)), Float(@config.retry_max_delay)].min
        (ceiling / 2) + (rand * ceiling / 2)
      end

      # nil if there is no such class, or if its file cannot be loaded.
      def resolve_task(envelope)
        Utilities.constantize(envelope.fetch("task"))
      rescue ApplicationFailure
        nil
      end

      # Asks the engine to end the reservation. True once the engine has confirmed
      # it: nothing else may be reported as done.
      #
      # What the engine refuses for now, or what could not be sent, has changed
      # nothing: it is asked again while the lease can last. What may have been
      # done is not asked again: if it was not done, the engine delivers the job
      # again at the end of its lease (at-least-once).
      def settle(claim)
        started = monotonic
        failures = 0
        begin
          @lease.synchronize do
            unless @lost
              yield
              @held = nil # its reservation has ended: nothing to extend any more
              return true
            end
          end
          log(:warn, "Claim fencing: the reservation of job #{claim.id} had ended, its result is not reported")
        rescue ExecutionHalt
          raise
        rescue StandardError => error
          failures += 1
          if not_executed?(error) && monotonic - started < (@stop.call ? LAST_TRIES : @lease_seconds)
            sleep pause_after(failures)
            retry
          end
          report_settlement(claim, error)
        end
        false
      end

      def report_settlement(claim, error)
        if reservation_ended?(error)
          log(:warn, "Claim fencing rejected stale settlement: #{claim.id}")
        else
          log(:warn, "SolidJobs settlement failed, job will be redelivered unless the engine has settled it: " \
                     "#{claim.id} #{error.class}: #{error.message}")
        end
      end

      # The engine says so, or the request has not left.
      def not_executed?(error)
        return %i[overloaded shutting_down].include?(error.code) if error.is_a?(Backends::SolidEngine::Error)

        error.is_a?(Backends::SolidEngine::Outcome) && !error.outcome_unknown?
      end

      def reservation_ended?(error)
        error.is_a?(Backends::SolidEngine::Error) && %i[stale_reservation not_found].include?(error.code)
      end

      # The claim whose lease must not expire, nil between two jobs. Waits for an
      # extension that is on its way.
      def hold(claim)
        return unless @backend.supports?(:lease_extension)

        @keeper = keep_leases unless @keeper&.alive?
        @lease.synchronize do
          @held = claim
          @held_until = monotonic + @lease_seconds
          @lost = false
        end
      end

      # One thread for all the jobs of this worker, see RactorSupport.
      def keep_leases
        interval = @lease_seconds / 3
        Thread.new do
          failures = 0
          loop do
            sleep failures.zero? ? interval : [pause_after(failures), interval / 4].min
            failures = @lease.synchronize { extend_held } ? 0 : failures + 1
          end
        end
      end

      # False if the engine must be asked again soon: it has not extended the
      # lease, but the lease can still last. An extension can be sent twice, it only
      # moves the end of the lease.
      def extend_held
        return true unless @held

        asked = monotonic
        @backend.extend_lease(@held)
        @held_until = asked + @lease_seconds
        true
      rescue StandardError => error
        return false if passing?(error) && monotonic < @held_until

        let_go(error)
        true
      end

      # What the engine or the network can answer to a correct extension, and that
      # says nothing about the lease.
      def passing?(error)
        case error
        when Backends::SolidEngine::Error then %i[overloaded shutting_down internal].include?(error.code)
        when Backends::SolidEngine::ProtocolError, SystemCallError, IOError, SocketError then true
        else false
        end
      end

      def let_go(error)
        claim, @held = @held, nil
        @lost = reservation_ended?(error)
        log(:warn, "SolidJobs #{@lost ? "has lost" : "could not extend"} the lease of job #{claim.id} " \
                   "(reservation #{claim.reservation_id}, backend #{@backend_name}, worker #{@processor_id}), " \
                   "another worker may run it too: #{error.class}: #{error.message}")
      end

      # Ends early for a stop.
      def failure_pause
        @failures += 1
        ends_at = monotonic + pause_after(@failures)
        until @stop.call || (left = ends_at - monotonic) <= 0
          sleep [left, 0.1].min
        end
      end

      # Not the same one for all the workers, which would come back together.
      def pause_after(failures)
        [FIRST_PAUSE * (2**[failures - 1, 10].min), LONGEST_PAUSE].min * (0.5 + (rand / 2))
      end

      # A logger that fails does not end the worker either.
      def log(severity, message)
        @config.logger.public_send(severity, message)
      rescue StandardError, ScriptError
        nil
      end

      def monotonic = Utilities.monotonic_seconds
    end
  end
end
