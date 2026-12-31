# frozen_string_literal: true

require "json"
require "socket"

module SolidJobs
  class Heartbeat
    INTERVAL = 5
    TTL = 60
    PAUSE = 0.05

    # Where a heartbeat that is a thread receives its messages. A Ractor has its own.
    class Inbox
      def initialize = @messages = Thread::Queue.new
      def send(message) = @messages.push(message)
      def receive = @messages.pop
    end

    def initialize(config, identity:, started_at:, concurrency:, observations: Observations.new)
      @config = config
      @identity = identity
      @started_at = started_at
      @concurrency = concurrency
      @observations = observations
    end

    # The life of the heartbeat. It reads the messages of the other parts of the server
    # in rounds and beats every INTERVAL seconds, also in the middle of a long
    # round. One thread does everything: with a second one that receives the
    # messages, a busy server can stand still on Ruby 3.3 and 3.4, see
    # docs/reliability.md.
    def run(inbox = nil)
      @inbox = inbox
      @quiet = false
      @work = {}
      @redis = {}
      @processed = @failed = 0
      write
      (@inbox || Ractor.current).send(:pause)
      until (message = (@inbox || Ractor).receive) == :stop
        message == :pause ? pause : record(*message)
        write if monotonic_time >= @next_beat
      end
      finish
    end

    # A starting server writes a +silent+ beat, without observations: the
    # instrumenter can be slow and must not delay the start.
    def beat(quiet: false, work: {}, processed: 0, failed: 0, redis: {}, phase: nil, silent: false)
      now = Time.now.to_f
      info = {
        "hostname" => Socket.gethostname,
        "pid" => ::Process.pid,
        "started_at" => @started_at,
        "channels" => @config.channels,
        "labels" => [],
        "identity" => @identity,
      }
      node_key = Keyspace.node(@identity)
      work_key = Keyspace.node_work(@identity)
      begin
        busy = @config.redis_pool.call("HLEN", work_key)
        @config.redis_pool.pipelined do |pipeline|
          # Only a beat without these two is safe to repeat.
          pipeline.call("INCRBY", Keyspace::PROCESSED, processed) if processed.positive?
          pipeline.call("INCRBY", Keyspace::FAILED, failed) if failed.positive?
          Utilities.idempotent_call(pipeline, "SADD", Keyspace::NODES, @identity)
          Utilities.idempotent_call(
            pipeline,
            "HSET",
            node_key,
            "info", JSON.generate(info),
            "beat", now,
            "busy", busy,
            "quiet", quiet ? "true" : "false",
            "concurrency", @concurrency,
          )
          Utilities.idempotent_call(pipeline, "EXPIRE", node_key, TTL)
          Utilities.idempotent_call(pipeline, "DEL", work_key)
          Utilities.idempotent_call(pipeline, "HSET", work_key, *work.flatten(1)) unless work.empty?
          Utilities.idempotent_call(pipeline, "EXPIRE", work_key, TTL)
        end
      ensure
        observe(quiet: quiet, work: work, redis: redis, phase: phase, observed_at: now) unless silent
      end
      now
    end

    def observe(quiet: false, work: {}, redis: {}, phase: nil, observed_at: Time.now.to_f)
      Instrumentation.observe(
        @config,
        "process.observed",
        @observations.process(node_id: @identity, observed_at: observed_at),
      )
      @observations.ractors(
        node_id: @identity,
        concurrency: @concurrency,
        work: work,
        quiet: quiet,
        phase: phase,
        observed_at: observed_at,
      ).each { |payload| Instrumentation.observe(@config, "ractor.observed", payload) }
      @observations.redis(
        node_id: @identity,
        concurrency: @concurrency,
        statuses: redis,
        observed_at: observed_at,
      ).each { |payload| Instrumentation.observe(@config, "redis.observed", payload) }
      true
    end

    def observe_redis(processor_id, status, observed_at: Time.now.to_f)
      payload = @observations.redis_worker(
        node_id: @identity,
        processor_id: processor_id,
        status: status,
        observed_at: observed_at,
      )
      Instrumentation.observe(@config, "redis.observed", payload)
    end

    def observe_ractor(
      processor_id, work, job_id: nil, quiet: false, phase: nil,
      observed_at: Time.now.to_f
    )
      payload = @observations.ractor_worker(
        node_id: @identity,
        processor_id: processor_id,
        work: work,
        job_id: job_id,
        quiet: quiet,
        phase: phase,
        observed_at: observed_at,
      )
      Instrumentation.observe(@config, "ractor.observed", payload)
    end

    def cleanup
      @config.redis_pool.pipelined do |pipeline|
        Utilities.idempotent_call(pipeline, "SREM", Keyspace::NODES, @identity)
        Utilities.idempotent_call(pipeline, "DEL", Keyspace.node(@identity))
        Utilities.idempotent_call(pipeline, "DEL", Keyspace.node_work(@identity))
      end
    ensure
      @config.close
    end

    private

    # The mailbox always contains one :pause, which ends the round. So the
    # heartbeat never waits for a message, and does not wake up for each job.
    def pause
      sleep PAUSE
      (@inbox || Ractor.current).send(:pause)
    end

    def record(event, *arguments)
      case event
      when :quiet
        @quiet = true
        observe(quiet: true, work: @work, redis: @redis)
      when :work
        @work[arguments[0].to_s] = arguments[1]
        observe_ractor(arguments[0], arguments[1], job_id: arguments[2], quiet: @quiet)
      when :done
        @work.delete(arguments[0].to_s)
        observe_ractor(arguments[0], nil, quiet: @quiet)
      when :stats
        @processed += arguments[0]
        @failed += arguments[1]
      when :redis
        @redis[arguments[0].to_s] = arguments[1]
        observe_redis(arguments[0], arguments[1])
      end
    end

    def write
      @next_beat = monotonic_time + INTERVAL
      beat(quiet: @quiet, work: @work, processed: @processed, failed: @failed, redis: @redis)
      @processed = @failed = 0
    rescue SolidRedis::Error => error
      @config.logger.warn("Redis heartbeat failed, retrying: #{error.class}: #{error.message}")
    end

    def finish
      observe(quiet: @quiet, work: @work, redis: @redis, phase: :stopping)
      beat(quiet: @quiet, work: @work, processed: @processed, failed: @failed, redis: @redis, phase: :stopped)
      cleanup
    rescue SolidRedis::Error => error
      @config.logger.warn("Redis heartbeat cleanup failed: #{error.class}: #{error.message}")
    end

    def monotonic_time
      ::Process.clock_gettime(::Process::CLOCK_MONOTONIC)
    end
  end
end
