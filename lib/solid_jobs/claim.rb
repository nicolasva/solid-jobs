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

    # How often, in seconds, a claim logs that it has met something else than
    # a job, or that Redis refuses the quarantine.
    NOTICE_INTERVAL = 60.0

    # Finds the oldest job of the channel whose publication is finished. A job
    # that still has its barrier keeps its place: its publisher is at work, or
    # it has gone and the barrier will expire. Only a row of LOOK_AHEAD such
    # jobs could stop the channel until then: once abandoned, it goes behind
    # the others. Recovery names the barrier of a job without a publication
    # field after the bytes of the job.
    #
    # An entry that is not a job also keeps its place. Once it is the oldest
    # one, it is returned without a job, and #set_aside moves it.
    #
    # The scripts take the job out of the channel last, because Lua has no
    # rollback, and with LREM, which does not reply with the job once more: each
    # copy of a large one costs time.
    FIND = <<~LUA.freeze
      local function read(payload)
        local readable, job = pcall(cjson.decode, payload)
        if readable and type(job) == "table" then
          local kind = type(job["id"])
          if kind == "string" or kind == "number" then
            return job
          end
        end
      end

      local function find(prefix)
        local barrier
        local function published(payload, job)
          local publication = job["#{PublicationBarrier::FIELD}"]
          if type(publication) ~= "string" then
            publication = redis.sha1hex(payload)
          end
          barrier = prefix .. publication
          return redis.call("exists", barrier) == 0
        end

        local payload = redis.call("lindex", KEYS[1], -1)
        if not payload then
          return nil
        end
        local job = read(payload)
        if not job then
          return payload
        end
        if published(payload, job) then
          return payload, job
        end

        for index = 2, #{LOOK_AHEAD} do
          payload = redis.call("lindex", KEYS[1], -index)
          if not payload then
            return nil
          end
          job = read(payload)
          if job and published(payload, job) then
            return payload, job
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

    # Replies nil without a job, {payload} for an entry that is not a job, and 0
    # if this Engine already has a claim. It only asks for a job when it has
    # none, so Redis has run an earlier call too late, after the Engine had given
    # up waiting for its reply. A second claim would hide the first one.
    RESERVE = (FIND + <<~LUA).freeze
      if redis.call("exists", KEYS[2]) == 1 then
        return 0
      end
      local payload, job = find(ARGV[5])
      if not job then
        return payload and {payload}
      end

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
      redis.call("lpush", KEYS[2], payload)
      redis.call("lrem", KEYS[1], -1, payload)
      return {payload, attempt}
    LUA
    POP_READY = (FIND + <<~LUA).freeze
      local payload, job = find(ARGV[1])
      if not job then
        return payload and {payload}
      end
      redis.call("lrem", KEYS[1], -1, payload)
      return payload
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
      @current_token = nil
      @next_notices = {}
    end

    def next
      if @check_claimed
        @check_claimed = false
        claim = existing_claim
        return claim if claim
      end

      refresh_paused
      channels = @available_channels
      if channels.empty?
        sleep(0.05)
        return
      end

      claim = @claimed_key ? claim_reliable(channels) : claim_unreliable(channels)
      claim || nil
    end

    def connection_failed!
      @check_claimed = !!@claimed_key
    end

    private

    # The claim of a job that has left its channel, or false if it is not a job:
    # Redis can read some that Ruby refuses.
    def record(payload, channel = nil, claim_token: nil, attempt: nil)
      envelope, reason = Quarantine.read(payload)
      channel ||= envelope["channel"] if envelope
      reason ||= "missing_channel" unless channel
      return set_aside(payload, reason, claimed: true, source: channel && Keyspace.channel(channel)) if reason

      PublicationBarrier.strip(envelope)
      claim_token, attempt = register(envelope, channel) unless claim_token
      @current_token = claim_token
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

    # The job that Redis has reserved for this Engine without its knowledge:
    # the reply was lost, or the call ran late. Nil if the caller already has
    # it: one that uses the backend directly can ask again too early.
    def existing_claim
      payload = @redis_pool.call("LINDEX", @claimed_key, -1)
      return unless payload

      raw = @redis_pool.call("HGET", @claims_key, @processor_id)
      metadata = raw ? JSON.parse(raw) : {}
      token = metadata["claim_token"]
      return if token && token == @current_token

      envelope, = Quarantine.read(payload)
      return record(payload) unless token && envelope && metadata["task_id"] == envelope["id"]

      record(payload, claim_token: token, attempt: Integer(metadata.fetch("attempt")))
    end

    # Moves what is not a job to the quarantine, from its channel (+source+) or
    # from the claimed list. Without reliable_fetch, a claimed one is in no list.
    # Returns false: the channel may have other jobs. Or nil if Redis refuses the
    # quarantine: the entry stays in its channel, and the others have their turn.
    def set_aside(payload, reason, claimed:, source:)
      list = claimed ? @claimed_key : source
      owner = claimed ? {claims: @claims_key, executor: @executor_field} : {}
      if list
        Quarantine.move(@config, list, payload, reason, **owner)
      else
        Quarantine.store(@config, source, payload, reason)
      end
      notice(
        :warn, "SolidJobs moved an entry of #{source || list} to the quarantine (#{reason}); " \
               "inspect it with SolidJobs::QuarantinedTasks",
      )
      false
    rescue SolidRedis::CommandError => error
      raise unless list && source

      Quarantine.postpone(@config, list, source, payload, **owner)
      notice(
        :error, "SolidJobs could not move an entry of #{source} to the quarantine (#{reason}), " \
                "it stays there behind the jobs: #{error.class}: #{error.message}",
      )
      nil
    end

    def notice(level, message)
      now = Utilities.monotonic_seconds
      return if now < @next_notices.fetch(level, 0.0)

      @next_notices[level] = now + NOTICE_INTERVAL
      @config.logger.public_send(level, message)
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
        return claim unless claim.nil?
      end
      sleep(TIMEOUT)
      nil
    end

    def claim_unreliable(channels)
      ordered_sources(channels).each do |source|
        reply = pop_ready(source)
        next unless reply

        claim = if reply.is_a?(Array)
          set_aside(reply.first, Quarantine.reason(reply.first), claimed: false, source: source)
        else
          record(reply, @channel_names.fetch(source))
        end
        return claim unless claim.nil?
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
      return existing_claim if result == 0

      payload, attempt = result
      return set_aside(payload, Quarantine.reason(payload), claimed: false, source: source) unless attempt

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
