# frozen_string_literal: true

require "json"

module SolidJobs
  class FailurePolicy < Service::Base
    # What #call writes into the envelope.
    OUTCOME = %w[channel exception_message exception_type first_failed_ms last_failed_ms failure_count].freeze

    def call
      payload = Utilities.restore_arguments(@payload.dup, @published)
      now = Time.now
      now_ms = Utilities.realtime_milliseconds
      failure_count = Integer(payload["failure_count"], exception: false).to_i + 1
      payload["exception_message"] = Utilities.readable_text(Utilities.error_message(@error))
      payload["exception_type"] = @error.class.name
      payload["first_failed_ms"] ||= now_ms
      payload["last_failed_ms"] = now_ms
      payload["failure_count"] = failure_count
      payload["channel"] = payload["retry_channel"] if payload["retry_channel"]

      if retry_allowed?(payload, failure_count, now)
        decision = retry_decision(payload, failure_count)
        if decision == :drop
          emit_dead(payload)
          return nil
        end
        return archive(payload, now.to_f) if decision == :archive

        next_attempt = now.to_f + (decision || retry_delay(failure_count))
        member = encode(payload)
        write { Utilities.idempotent_call(@config.redis_pool, "ZADD", Keyspace::RETRIES, next_attempt, member) }
        Instrumentation.emit(
          @config,
          :retry_scheduled,
          payload,
          **telemetry_attributes,
          error_class: @error.class.name,
          error_message: Utilities.error_message(@error),
        )
        append_message("retry scheduled")
        next_attempt
      else
        invoke_final_failure(payload)
        archive(payload, now.to_f)
        append_message("task discarded")
        nil
      end
    end

    private

    # The Engine passes +settle+ to repeat the write until Redis has confirmed
    # it. The write is the same each time, so the job is stored once, and the
    # callbacks of the task are not called again.
    def write(&block)
      @settle ? @settle.call(&block) : yield
    end

    def telemetry_attributes
      @telemetry_attributes || {}
    end

    def retry_allowed?(payload, failure_count, now)
      if payload["retry_within"]
        first_failure = Float(payload["first_failed_ms"]) / 1_000
        now.to_f - first_failure < Float(payload["retry_within"])
      else
        maximum = Integer(payload.fetch("max_failures", 0))
        failure_count <= maximum
      end
    rescue ArgumentError, TypeError, RangeError => error # another program has written them
      @config.logger.warn(
        "SolidJobs cannot read the retry options of job #{payload["id"]}, it is not retried: #{error.message}",
      )
      false
    end

    def retry_delay(failure_count)
      ceiling = [
        Float(@config.retry_base_delay) * (2**(failure_count - 1)),
        Float(@config.retry_max_delay),
      ].min
      (ceiling / 2) + (rand * ceiling / 2)
    end

    def retry_decision(payload, failure_count)
      value = call_task(payload, :retry_delay_callback, failure_count, @error, payload)
      return value if %i[drop archive].include?(value)
      return unless value.is_a?(Numeric)
      return value if value.real? && value.finite?

      # Redis refuses NaN, and an infinite delay never ends.
      @config.logger.warn("SolidJobs: #{payload.fetch("task")} returned the retry delay #{value}; the default delay is used")
      nil
    end

    def invoke_final_failure(payload)
      call_task(payload, :final_failure_callback, payload, @error)
    end

    # An error of a callback neither ends the Engine nor keeps the job from being
    # retried or discarded.
    def call_task(payload, name, *arguments)
      task = resolve_task(payload)
      return unless task.respond_to?(name)

      ForkGuard.call { task.public_send(name, *arguments) }
    rescue ApplicationFailure => error
      @config.logger.error(
        "SolidJobs: #{name} of #{payload["task"]} failed for job #{payload["id"]}: " \
        "#{error.class}: #{Utilities.readable_text(Utilities.error_message(error))}",
      )
      nil
    ensure
      Utilities.restore_arguments(payload, @published) # the callback has received them too
    end

    # nil if there is no such class, or if its file cannot be loaded.
    def resolve_task(payload)
      Utilities.constantize(payload.fetch("task"))
    rescue ApplicationFailure
      nil
    end

    # An interceptor or a callback can have put into the envelope what JSON refuses,
    # such as bytes that are no text. The job is then stored as it was published.
    def encode(payload)
      JSON.generate(payload)
    rescue JSON::JSONError, EncodingError
      raise unless @published

      JSON.generate(PublicationBarrier.strip(JSON.parse(@published)).merge(payload.slice(*OUTCOME)))
    end

    def archive(payload, timestamp)
      member = encode(payload)
      result = write do
        @config.redis_pool.pipelined do |pipeline|
          Utilities.idempotent_call(pipeline, "ZADD", Keyspace::DISCARDED, timestamp, member)
          Utilities.idempotent_call(
            pipeline,
            "ZREMRANGEBYSCORE",
            Keyspace::DISCARDED,
            "-inf",
            timestamp - @config.discarded_retention,
          )
          Utilities.idempotent_call(
            pipeline,
            "ZREMRANGEBYRANK",
            Keyspace::DISCARDED,
            0,
            -(@config.discarded_limit + 1),
          )
        end
      end
      emit_dead(payload)
      result
    end

    def emit_dead(payload)
      Instrumentation.emit(
        @config,
        :dead,
        payload,
        **telemetry_attributes,
        error_class: @error.class.name,
        error_message: Utilities.error_message(@error),
      )
    end
  end
end
