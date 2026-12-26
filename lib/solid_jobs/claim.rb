# frozen_string_literal: true

require "json"
require "securerandom"
require "digest/sha1"

module SolidJobs
  class Claim
    TIMEOUT = 0.25

    # How many jobs a claim looks at, and after how long a whole row of them
    # that waits for its publication is taken for an abandoned batch.
    LOOK_AHEAD = 20
    ABANDONED_AFTER_MS = 5_000

    # Takes the oldest job of the channel whose publication is finished. A job
    # that still has its barrier keeps its place: its publisher is at work, or
    # it has gone and the barrier will expire. Only a row of LOOK_AHEAD such
    # jobs could stop the channel until then: once abandoned, it goes behind
    # the others. The next jobs are only read until one can be taken, so an
    # error loses none of them. Recovery names the barrier of a job without a
    # publication field after the bytes of the job.
    TAKE = <<~LUA.freeze
      local function take(prefix)
        local barrier
        local function published(payload)
          local job = cjson.decode(payload)
          barrier = prefix .. (job["#{PublicationBarrier::FIELD}"] or redis.sha1hex(payload))
          if redis.call("exists", barrier) == 0 then
            return job
          end
        end

        local payload = redis.call("rpop", KEYS[1])
        if not payload then
          return nil
        end
        local job = published(payload)
        if job then
          return payload, job
        end
        redis.call("rpush", KEYS[1], payload)

        for index = 2, #{LOOK_AHEAD} do
          payload = redis.call("lindex", KEYS[1], -index)
          if not payload then
            return nil
          end
          local readable, next_job = pcall(published, payload)
          if readable and next_job then
            redis.call("lrem", KEYS[1], -1, payload)
            return payload, next_job
          end
        end

        if redis.call("pttl", barrier) < #{PublicationBarrier::TIMEOUT_MS - ABANDONED_AFTER_MS} then
          for _ = 1, #{LOOK_AHEAD} do
            redis.call("lpush", KEYS[1], redis.call("rpop", KEYS[1]))
          end
        end
        return nil
      end
    LUA
    RESERVE = (TAKE + <<~LUA).freeze
      local payload, job = take(ARGV[5])
      if not payload then
        return nil
      end

      redis.call("lpush", KEYS[2], payload)
      local attempt = redis.call("hincrby", KEYS[4], job["id"], 1)
      local metadata = {
        task_id = job["id"],
        claim_token = ARGV[1],
        node_id = ARGV[2],
        executor_id = ARGV[3],
        channel = job["channel"],
        claimed_at = tonumber(ARGV[4]),
        attempt = attempt
      }
      redis.call("hset", KEYS[3], ARGV[3], cjson.encode(metadata))
      return {payload, attempt}
    LUA
    POP_READY = (TAKE + <<~LUA).freeze
      return (take(ARGV[1]))
    LUA
    REGISTER = <<~LUA.freeze
      local attempt = redis.call("hincrby", KEYS[2], ARGV[1], 1)
      local metadata = cjson.decode(ARGV[3])
      metadata["attempt"] = attempt
      redis.call("hset", KEYS[1], ARGV[2], cjson.encode(metadata))
      return attempt
    LUA
    ACK = <<~LUA.freeze
      local metadata = redis.call("hget", KEYS[2], ARGV[2])
      if not metadata then
        return 0
      end
      if cjson.decode(metadata)["claim_token"] ~= ARGV[3] then
        return 0
      end
      local removed = redis.call("lrem", KEYS[1], 1, ARGV[1])
      redis.call("hdel", KEYS[2], ARGV[2])
      if removed > 0 then
        redis.call("hdel", KEYS[3], ARGV[4])
      end
      return removed
    LUA
    REQUEUE = <<~LUA.freeze
      local metadata = redis.call("hget", KEYS[2], ARGV[2])
      if not metadata then
        return 0
      end
      if cjson.decode(metadata)["claim_token"] ~= ARGV[3] then
        return 0
      end
      local removed = redis.call("lrem", KEYS[1], 1, ARGV[1])
      if removed > 0 then
        redis.call("rpush", KEYS[3], ARGV[1])
      end
      redis.call("hdel", KEYS[2], ARGV[2])
      return removed
    LUA
    RESERVE_SHA = Digest::SHA1.hexdigest(RESERVE).freeze
    POP_READY_SHA = Digest::SHA1.hexdigest(POP_READY).freeze
    REGISTER_SHA = Digest::SHA1.hexdigest(REGISTER).freeze
    ACK_SHA = Digest::SHA1.hexdigest(ACK).freeze
    REQUEUE_SHA = Digest::SHA1.hexdigest(REQUEUE).freeze

    ClaimRecord = Struct.new(
      :channel,
      :payload,
      :envelope,
      :redis_pool,
      :claimed_key,
      :claims_key,
      :executor_field,
      :claim_token,
      :attempt,
      keyword_init: true,
    ) do
      # ACK and REQUEUE only act for the claim token that they carry, so they
      # are safe to repeat. The RPUSH of an unreliable claim is not.
      def complete
        if claimed_key
          removed = begin
            Utilities.idempotent_call(
              redis_pool,
              "EVALSHA", Claim::ACK_SHA, 3,
              claimed_key, claims_key, Keyspace::ATTEMPTS,
              payload, executor_field, claim_token, envelope.fetch("id"),
            )
          rescue SolidRedis::CommandError => error
            raise unless error.message.include?("NOSCRIPT")

            Utilities.idempotent_call(
              redis_pool,
              "EVAL", Claim::ACK, 3,
              claimed_key, claims_key, Keyspace::ATTEMPTS,
              payload, executor_field, claim_token, envelope.fetch("id"),
            )
          end
          return Integer(removed) == 1
        end
        true
      end

      def requeue
        if claimed_key
          destination = Keyspace.channel(channel)
          removed = begin
            Utilities.idempotent_call(
              redis_pool,
              "EVALSHA", Claim::REQUEUE_SHA, 3,
              claimed_key, claims_key, destination,
              payload, executor_field, claim_token,
            )
          rescue SolidRedis::CommandError => error
            raise unless error.message.include?("NOSCRIPT")

            Utilities.idempotent_call(
              redis_pool,
              "EVAL", Claim::REQUEUE, 3,
              claimed_key, claims_key, destination,
              payload, executor_field, claim_token,
            )
          end
          return Integer(removed) == 1
        else
          redis_pool.call("RPUSH", Keyspace.channel(channel), payload)
        end
        true
      end
    end

    def initialize(config, identity: nil, processor_id: nil)
      @config = config
      @redis_pool = config.redis_pool
      @channel_order = config.channel_order
      @reliable = config.reliable_fetch
      @channels = config.channel_entries.flat_map do |name, weight|
        Array.new(weight, Keyspace.channel(name))
      end.freeze
      @channel_names = @channels.to_h do |key|
        [key, key.delete_prefix("#{Keyspace::PREFIX}:channel:")]
      end.freeze
      @available_channels = @channels
      @claimed_key = Keyspace.claimed(identity, processor_id) if @reliable && identity
      @claims_key = Keyspace.claims(identity) if @claimed_key
      @identity = identity
      @processor_id = processor_id
      @executor_field = processor_id.to_s
      @paused = []
      @paused_refresh_at = 0.0
      @channel_index = 0
      @check_claimed = !!@claimed_key
    end

    def next
      if @check_claimed
        @check_claimed = false
        if (payload = @redis_pool.call("LINDEX", @claimed_key, -1))
          return existing_claim(payload)
        end
      end

      refresh_paused
      channels = @available_channels
      return sleep(0.05) if channels.empty?

      if @claimed_key
        claim_reliable(channels)
      else
        claim_unreliable(channels)
      end
    end

    def connection_failed!
      @check_claimed = !!@claimed_key
    end

    private

    def record(payload, channel = nil, claim_token: nil, attempt: nil)
      envelope = PublicationBarrier.strip(JSON.parse(payload))
      channel ||= envelope.fetch("channel")
      claim_token, attempt = register(envelope, channel) unless claim_token
      claim = ClaimRecord.new(
        channel: channel,
        payload: payload,
        envelope: envelope,
        redis_pool: @redis_pool,
        claimed_key: @claimed_key,
        claims_key: @claims_key,
        executor_field: @executor_field,
        claim_token: claim_token,
        attempt: attempt,
      )
      Instrumentation.emit(
        @config,
        :reserved,
        envelope,
        reservation_id: claim_token,
        attempt: attempt,
        **Instrumentation.worker_attributes(@processor_id),
      )
      claim
    end

    def existing_claim(payload)
      raw = @redis_pool.call("HGET", @claims_key, @processor_id)
      if raw
        metadata = JSON.parse(raw)
        envelope = PublicationBarrier.strip(JSON.parse(payload))
        if metadata["task_id"] == envelope["id"]
          return ClaimRecord.new(
            channel: envelope.fetch("channel"),
            payload: payload,
            envelope: envelope,
            redis_pool: @redis_pool,
            claimed_key: @claimed_key,
            claims_key: @claims_key,
            executor_field: @executor_field,
            claim_token: metadata.fetch("claim_token"),
            attempt: Integer(metadata.fetch("attempt")),
          )
        end
      end
      record(payload)
    end

    def register(envelope, channel)
      return [nil, nil] unless @claimed_key

      claim_token = SecureRandom.hex(16)
      metadata = JSON.generate(
        "task_id" => envelope["id"],
        "claim_token" => claim_token,
        "node_id" => @identity,
        "executor_id" => @processor_id,
        "channel" => channel,
        "claimed_at" => Time.now.to_f,
      )
      attempt = begin
        @redis_pool.call(
          "EVALSHA", REGISTER_SHA, 2,
          @claims_key, Keyspace::ATTEMPTS,
          envelope["id"], @processor_id, metadata,
        )
      rescue SolidRedis::CommandError => error
        raise unless error.message.include?("NOSCRIPT")

        @redis_pool.call(
          "EVAL", REGISTER, 2,
          @claims_key, Keyspace::ATTEMPTS,
          envelope["id"], @processor_id, metadata,
        )
      end
      [claim_token, Integer(attempt)]
    end

    def next_channel(channels)
      return channels.sample if @channel_order == :shuffle

      channel = channels[@channel_index % channels.length]
      @channel_index += 1
      channel
    end

    def claim_reliable(channels)
      ordered_sources(channels).each do |source|
        claim = claim_now(source)
        return claim if claim
      end
      sleep(TIMEOUT)
      nil
    end

    def claim_unreliable(channels)
      ordered_sources(channels).each do |source|
        payload = pop_ready(source)
        return record(payload, @channel_names.fetch(source)) if payload
      end
      sleep(TIMEOUT)
      nil
    end

    def ordered_sources(channels)
      case @channel_order
      when :priority
        channels.uniq
      when :shuffle
        channels.shuffle.uniq
      else
        preferred = next_channel(channels)
        ([preferred] + channels).uniq
      end
    end

    def claim_now(source)
      claim_token = SecureRandom.hex(16)
      claimed_at = Time.now.to_f
      result = begin
        @redis_pool.call(
          "EVALSHA", RESERVE_SHA, 4,
          source, @claimed_key, @claims_key, Keyspace::ATTEMPTS,
          claim_token, @identity, @processor_id, claimed_at, Keyspace::PUBLICATION_PREFIX,
        )
      rescue SolidRedis::CommandError => error
        raise unless error.message.include?("NOSCRIPT")

        @redis_pool.call(
          "EVAL", RESERVE, 4,
          source, @claimed_key, @claims_key, Keyspace::ATTEMPTS,
          claim_token, @identity, @processor_id, claimed_at, Keyspace::PUBLICATION_PREFIX,
        )
      end
      return unless result

      payload, attempt = result
      record(
        payload,
        @channel_names.fetch(source),
        claim_token: claim_token,
        attempt: Integer(attempt),
      )
    end

    def pop_ready(source)
      @redis_pool.call(
        "EVALSHA", POP_READY_SHA, 1,
        source, Keyspace::PUBLICATION_PREFIX,
      )
    rescue SolidRedis::CommandError => error
      raise unless error.message.include?("NOSCRIPT")

      @redis_pool.call(
        "EVAL", POP_READY, 1,
        source, Keyspace::PUBLICATION_PREFIX,
      )
    end

    def refresh_paused
      now = ::Process.clock_gettime(::Process::CLOCK_MONOTONIC)
      return if now < @paused_refresh_at

      @paused = Array(@redis_pool.call("SMEMBERS", Keyspace::PAUSED_CHANNELS))
      @available_channels = if @paused.empty?
        @channels
      else
        @channels.reject { |key| @paused.include?(@channel_names.fetch(key)) }
      end
      @paused_refresh_at = now + 5
    end
  end
end
