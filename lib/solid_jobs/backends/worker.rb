# frozen_string_literal: true

require "json"

module SolidJobs
  module Backends
    # Claim/execute/ack loop for channels served by a non-Redis backend
    # (SolidEngine). One instance per thread; it owns its backend connection.
    class Worker
      IDLE_SLEEP = 0.02

      attr_reader :processed, :failed

      def initialize(config:, backend_name:, channels:, processor_id: 0)
        @config = config
        @backend = config.build_backend(backend_name)
        @channels = channels.flat_map { |name, weight| Array.new(weight, name) }
        @processor_id = processor_id
        @executor = Executor.new(redis_config: config.redis_config, config: config)
        @processed = 0
        @failed = 0
        @cursor = 0
        @lease = Mutex.new
      end

      def run(stop:, paused: -> { false })
        until stop.call
          if paused.call
            sleep 0.05
            next
          end

          claim = next_claim
          if claim
            perform(claim)
          else
            sleep IDLE_SLEEP
          end
        end
        self
      ensure
        RactorSupport.end_thread(@keeper) if @keeper
        @backend.close
      end

      private

      def next_claim
        @channels.length.times do
          channel = @channels[@cursor % @channels.length]
          @cursor += 1
          claim = @backend.claim(channel)
          return claim if claim
        end
        nil
      rescue SystemCallError, IOError, EOFError, Backends::SolidEngine::ProtocolError => error
        @config.logger.warn("SolidJobs backend claim failed, retrying: #{error.class}: #{error.message}")
        sleep 0.1
        nil
      end

      def perform(claim)
        envelope = claim.envelope
        attributes = {reservation_id: claim.reservation_id, attempt: claim.attempt,
                      **Instrumentation.worker_attributes(@processor_id)}
        Instrumentation.emit(@config, :reserved, envelope, **attributes)
        Instrumentation.emit(@config, :started, envelope, **attributes)
        started = ::Process.clock_gettime(::Process::CLOCK_MONOTONIC)
        hold(claim)
        begin
          @executor.execute(envelope)
        rescue ApplicationFailure => error
          duration = ::Process.clock_gettime(::Process::CLOCK_MONOTONIC) - started
          Instrumentation.emit(@config, :failed, envelope, **attributes, duration: duration,
                               error_class: error.class.name, error_message: Utilities.error_message(error))
          handle_failure(claim, envelope, error, attributes)
          @failed += 1
        else
          duration = ::Process.clock_gettime(::Process::CLOCK_MONOTONIC) - started
          Instrumentation.emit(@config, :completed, envelope, **attributes, duration: duration)
          settle(claim) { @backend.ack(claim) }
          Instrumentation.emit(@config, :acknowledged, envelope, **attributes)
          @processed += 1
        end
      ensure
        hold(nil)
      end

      # Mirrors FailurePolicy: retry with backoff while allowed, then discard.
      def handle_failure(claim, envelope, error, attributes)
        failure_count = claim.attempt
        task = resolve_task(envelope)
        decision = call_task(envelope, task, :retry_delay_callback, failure_count, error, envelope)
        if retry_allowed?(envelope, claim.attempt) && !%i[drop archive].include?(decision)
          delay = usable_delay(envelope, decision) || backoff(failure_count)
          settle(claim) { @backend.retry_job(claim, delay: delay) }
          Instrumentation.emit(@config, :retry_scheduled, envelope, **attributes,
                               error_class: error.class.name, error_message: Utilities.error_message(error))
        else
          call_task(envelope, task, :final_failure_callback, envelope, error) if decision != :drop
          settle(claim) { @backend.fail_job(claim) }
          Instrumentation.emit(@config, :dead, envelope, **attributes,
                               error_class: error.class.name, error_message: Utilities.error_message(error))
        end
      end

      # An error of a callback neither ends the worker nor keeps the job from being
      # retried or discarded.
      def call_task(envelope, task, name, *arguments)
        ForkGuard.call { task.public_send(name, *arguments) } if task.respond_to?(name)
      rescue ApplicationFailure => error
        @config.logger.error(
          "SolidJobs: #{name} of #{envelope["task"]} failed for job #{envelope["id"]}: " \
          "#{error.class}: #{Utilities.readable_text(Utilities.error_message(error))}",
        )
        nil
      end

      # The engine has no number for NaN or for an endless delay.
      def usable_delay(envelope, value)
        return unless value.is_a?(Numeric)
        return value if value.real? && value.finite?

        @config.logger.warn("SolidJobs: #{envelope["task"]} returned the retry delay #{value}; the default delay is used")
        nil
      end

      def retry_allowed?(envelope, attempt)
        if envelope["retry_within"]
          created = Float(envelope.fetch("created_ms", Utilities.realtime_milliseconds)) / 1_000
          Time.now.to_f - created < Float(envelope["retry_within"])
        else
          attempt <= Integer(envelope.fetch("max_failures", 0))
        end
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

      # A stale reservation means the job was reclaimed: fencing did its job.
      def settle(claim)
        yield
      rescue Backends::SolidEngine::Error => error
        raise unless error.code == :stale_reservation

        @config.logger.warn("Claim fencing rejected stale settlement: #{claim.id}")
      rescue SystemCallError, IOError, EOFError, Backends::SolidEngine::ProtocolError => error
        # Settlement unknown: leave the lease to expire so the job is redelivered (at-least-once).
        @config.logger.warn("SolidJobs settlement failed, job will be redelivered: #{claim.id} #{error.class}: #{error.message}")
      end

      # The claim whose lease must not expire, nil between two jobs. Waits for an extension
      # that is on its way.
      def hold(claim)
        return unless @backend.supports?(:lease_extension)

        @keeper ||= keep_leases
        @lease.synchronize { @held = claim }
      end

      # One thread for all the jobs of this worker, see RactorSupport.
      def keep_leases
        interval = @backend.lease_ms / 3000.0
        Thread.new do
          loop do
            sleep interval
            @lease.synchronize do
              @backend.extend_lease(@held) if @held
            rescue StandardError
              @held = nil
            end
          end
        end
      end
    end
  end
end
