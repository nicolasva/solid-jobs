# frozen_string_literal: true

require "digest/sha1"
require "json"
require "securerandom"

module SolidJobs
  # Moves due jobs from PLANNED and RETRIES to READY. A due member leaves its
  # set only through one atomic script: PROMOTE moves it to READY, QUARANTINE
  # moves a member that cannot be read as a job to the quarantine. Reading is
  # not destructive, so a lost reply or a killed scheduler never loses a job.
  class Timer
    COLLECTIONS = [Keyspace::RETRIES, Keyspace::PLANNED].freeze
    BATCH_SIZE = 100
    SKIP_LIMIT = 1_000
    NOTICE_INTERVAL = 60.0

    # KEYS: source set, channel list, CHANNELS set, publication barrier.
    # ARGV: member, payload, owner token, barrier TTL (ms), channel, due cutoff.
    # Key types are checked before the first write because Lua has no
    # rollback. The score check keeps a late call from moving an identical
    # member that was scheduled again. A call that finds the member gone but
    # its own barrier owner in place is a replay of a call that succeeded.
    PROMOTE = <<~LUA.freeze
      local expected = {"zset", "list", "set", "string"}
      for index, key in ipairs(KEYS) do
        local kind = redis.call("type", key)["ok"]
        if kind ~= "none" and kind ~= expected[index] then
          return redis.error_reply("WRONGTYPE SolidJobs promotion: " .. key .. " is a " .. kind)
        end
      end
      local score = redis.call("zscore", KEYS[1], ARGV[1])
      if score and tonumber(score) <= tonumber(ARGV[6]) then
        redis.call("zrem", KEYS[1], ARGV[1])
        redis.call("set", KEYS[4], ARGV[3], "PX", ARGV[4])
        redis.call("sadd", KEYS[3], ARGV[5])
        redis.call("lpush", KEYS[2], ARGV[2])
        return 1
      end
      if redis.call("get", KEYS[4]) == ARGV[3] then
        return 1
      end
      return 0
    LUA
    PROMOTE_SHA = Digest::SHA1.hexdigest(PROMOTE).freeze

    # KEYS: source set, quarantine raw hash, quarantine metadata hash.
    # ARGV: member, quarantine ID, metadata JSON, due cutoff.
    QUARANTINE = <<~LUA.freeze
      local expected = {"zset", "hash", "hash"}
      for index, key in ipairs(KEYS) do
        local kind = redis.call("type", key)["ok"]
        if kind ~= "none" and kind ~= expected[index] then
          return redis.error_reply("WRONGTYPE SolidJobs quarantine: " .. key .. " is a " .. kind)
        end
      end
      local score = redis.call("zscore", KEYS[1], ARGV[1])
      if score and tonumber(score) <= tonumber(ARGV[4]) then
        redis.call("hset", KEYS[2], ARGV[2], ARGV[1])
        redis.call("hset", KEYS[3], ARGV[2], ARGV[3])
        redis.call("zrem", KEYS[1], ARGV[1])
        return 1
      end
      if redis.call("hexists", KEYS[2], ARGV[2]) == 1 then
        return 1
      end
      return 0
    LUA
    QUARANTINE_SHA = Digest::SHA1.hexdigest(QUARANTINE).freeze

    # A call whose outcome is unknown: its reply was lost, or it failed with
    # an error reply, which can also answer SolidRedis's replay of a call that
    # already ran. The next tick settles it.
    Unconfirmed = Struct.new(:barrier, :envelope, :source, :raw)
    UnconfirmedQuarantine = Struct.new(:id, :metadata, :reason, :source)

    def initialize(config)
      @config = config
      @publisher = Publisher.new(config: config)
      @unconfirmed = []
      @resume = {}
      @notices = {}
      @connection_warned = false
    end

    def enqueue_due(now = Time.now.to_f)
      prune_notices
      count = settle_unconfirmed
      COLLECTIONS.each { |collection| count += promote_due(collection, now) }
      count
    end

    def run(stop:)
      until stop.call
        @connection_warned = false
        guarded(:recovery) { Recovery.call(config: @config, except: @config.identity) }
        guarded(:promotion) { enqueue_due }
        interruptible_sleep(randomized_interval, stop)
      end
    ensure
      @config.close
    end

    private

    # Each phase fails alone: an error in Recovery does not delay promotion.
    # A connection error is logged once per tick, as before the phases were
    # split.
    def guarded(phase)
      yield
    rescue ExecutionHalt
      raise
    rescue SolidRedis::ConnectionError => error
      return if @connection_warned

      @connection_warned = true
      @config.logger.warn("Redis scheduler poll failed, retrying: #{error.class}: #{error.message}")
    rescue StandardError => error
      log_limited(
        [:phase, phase, error.class.name], :error,
        "SolidJobs scheduler #{phase} failed: #{error.class}: #{error.message}",
      )
    end

    # Reads due members in score order without removing them. Promoted,
    # quarantined or vanished members leave the set; skipped members (held,
    # or refused by Redis) stay, so the read offset moves past them. After
    # SKIP_LIMIT skipped members the next tick resumes where this one stopped.
    def promote_due(collection, now)
      offset = @resume.delete(collection) || 0
      skipped = 0
      promoted = 0
      loop do
        page = Array(
          @config.redis_pool.call(
            "ZRANGE", collection, "-inf", now, "BYSCORE", "LIMIT", offset, BATCH_SIZE, "WITHSCORES",
          ),
        )
        return promoted if page.empty?

        page.each_slice(2) do |raw, score|
          case transfer(collection, raw, score, now)
          when :promoted
            promoted += 1
          when :skipped
            offset += 1
            skipped += 1
            if skipped >= SKIP_LIMIT
              @resume[collection] = offset
              return promoted
            end
          end
        end
      end
    end

    def transfer(collection, raw, score, now)
      envelope, reason = @publisher.promotion_candidate(raw)
      return quarantine(collection, raw, reason, now) if reason

      channel = envelope.fetch("channel")
      return hold(collection, envelope, score) unless @config.local_redis_channel?(channel)

      envelope["queued_ms"] = Utilities.realtime_milliseconds
      envelope[PublicationBarrier::FIELD] = SecureRandom.hex(16)
      payload = encode(envelope)
      return quarantine(collection, raw, "unencodable", now) unless payload

      barrier = PublicationBarrier.prepare(publication: envelope.fetch(PublicationBarrier::FIELD))
      pending = Unconfirmed.new(barrier, envelope, collection, raw)
      result = begin
        promote(collection, raw, payload, barrier, channel, now)
      rescue SolidRedis::ConnectionError, SolidRedis::ProtocolError => error
        interrupted(pending, error, "promotion of job #{envelope["id"]}")
      rescue SolidRedis::CommandError => error
        @unconfirmed << pending
        log_limited(
          [:command_error, collection, channel], :error,
          "SolidJobs could not confirm the promotion of job #{envelope["id"]} from #{collection} to channel " \
          "#{channel.inspect}: #{error.class}: #{error.message}; the next tick checks whether Redis applied it " \
          "and promotes the job again if not",
        )
        return :skipped
      end
      return :gone unless Integer(result) == 1

      confirm(envelope, barrier)
      :promoted
    end

    # The atomic move of one due member to READY.
    def promote(source, raw, payload, barrier, channel, cutoff)
      evaluate(
        PROMOTE_SHA, PROMOTE,
        [source, Keyspace.channel(channel), Keyspace::CHANNELS, barrier.key],
        [raw, payload, barrier.owner, PublicationBarrier::TIMEOUT_MS, channel, cutoff],
      )
    end

    def confirm(envelope, barrier)
      Instrumentation.emit(@config, :enqueued, envelope)
      Instrumentation.emit(@config, :journaled, envelope)
      PublicationBarrier.release(@config.redis_pool, [barrier])
    rescue SolidRedis::Error => error
      @config.logger.warn(
        "SolidJobs publication barrier release failed; waiting for expiry: #{error.class}: #{error.message}",
      )
    end

    # Settles the calls whose outcome was unknown at the previous tick. For a
    # PROMOTE call, the barrier owner token proves that it moved the job, and
    # a member still in its set shows that it did not: this tick promotes the
    # member again. Otherwise the outcome stays unknown: the job is in READY
    # at most once, possibly without its events, and it is never published
    # again from here. A QUARANTINE call ran if its entry exists.
    #
    # An error reply to a check (for example NOPERM) drops its record and
    # leaves the outcome unknown: the refusal can last, and a kept record
    # would then stop the promotion of every other job. No job depends on its
    # record, which a killed scheduler loses too: a promoted job runs once its
    # barrier expires, any other one is still in its set. A connection or
    # protocol error ends the tick and keeps the records not settled yet.
    def settle_unconfirmed
      settled = 0
      while (pending = @unconfirmed.first)
        begin
          outcome = outcome_of(pending)
        rescue SolidRedis::CommandError => error
          @unconfirmed.shift
          report_refused_check(pending, error)
          next
        end

        @unconfirmed.shift
        case outcome
        when :promoted
          confirm(pending.envelope, pending.barrier)
          settled += 1
        when :quarantined
          announce_quarantine(pending)
        when :unknown
          report_unknown(pending)
        end
      end
      settled
    end

    def outcome_of(pending)
      if pending.is_a?(UnconfirmedQuarantine)
        return quarantined?(pending.id) ? :quarantined : :not_applied
      end
      return :promoted if @config.redis_pool.call("GET", pending.barrier.key) == pending.barrier.owner

      @config.redis_pool.call("ZSCORE", pending.source, pending.raw) ? :not_applied : :unknown
    end

    # QUARANTINE checks key types before writing: a quarantine key of another
    # type shows that the call did not run, and is not read as a hash.
    def quarantined?(id)
      @config.redis_pool.call("TYPE", Keyspace::QUARANTINE_RAW) == "hash" &&
        Integer(@config.redis_pool.call("HEXISTS", Keyspace::QUARANTINE_RAW, id)) == 1
    end

    def report_unknown(pending)
      @config.logger.warn(
        "SolidJobs promotion outcome unknown for job #{pending.envelope["id"]} from #{pending.source}: " \
        "if it was promoted, it is in READY once without job.enqueued and job.journaled events; " \
        "it is not published again",
      )
    end

    # Limited per set, because a lasting refusal concerns every record.
    def report_refused_check(pending, error)
      subject, result = if pending.is_a?(UnconfirmedQuarantine)
        ["quarantine outcome unknown for entry #{pending.id}", "the entry exists without a job.quarantined event"]
      else
        [
          "promotion outcome unknown for job #{pending.envelope["id"]}",
          "the job is in READY once without job.enqueued and job.journaled events and can run once its " \
          "publication barrier expires",
        ]
      end
      log_limited(
        [:refused_check, pending.class.name, pending.source], :warn,
        "SolidJobs #{subject} from #{pending.source}: Redis refused the check (#{error.class}: #{error.message}). " \
        "If the call ran, #{result}; if not, a member still in its set is tried again",
      )
    end

    # Records a call interrupted by a connection or protocol error for the
    # next tick, then ends this tick.
    def interrupted(pending, error, subject)
      @unconfirmed << pending
      @config.logger.warn(
        "SolidJobs #{subject} was interrupted (#{error.class}); its outcome is checked at the next tick",
      )
      raise error
    end

    def hold(collection, envelope, score)
      channel = envelope.fetch("channel")
      backend = @config.backend_name_for(channel).to_s
      if notice?([:held_job, collection, envelope["id"]])
        Instrumentation.emit(
          @config, :promotion_blocked, envelope,
          backend: backend, source: collection, due_at: due_at(score),
        )
      end
      log_limited(
        [:held, collection], :warn,
        "SolidJobs is holding due jobs in #{collection} whose channel routes away from this Redis keyspace " \
        "(for example job #{envelope["id"]}, channel #{channel.inspect}, backend #{backend}); " \
        "list and release them with SolidJobs::HeldTasks",
      )
      :skipped
    end

    def quarantine(collection, raw, reason, now)
      id = SecureRandom.uuid
      metadata = quarantine_metadata(collection, raw, reason)
      pending = UnconfirmedQuarantine.new(id, metadata, reason, collection)
      result = begin
        evaluate(
          QUARANTINE_SHA, QUARANTINE,
          [collection, Keyspace::QUARANTINE_RAW, Keyspace::QUARANTINE_META],
          [raw, id, JSON.generate(metadata), now],
        )
      rescue SolidRedis::ConnectionError, SolidRedis::ProtocolError => error
        interrupted(pending, error, "quarantine of a malformed member of #{collection}")
      rescue SolidRedis::CommandError => error
        @unconfirmed << pending
        log_limited(
          [:quarantine_error, collection], :error,
          "SolidJobs could not confirm the quarantine of a malformed member of #{collection}: " \
          "#{error.class}: #{error.message}; the next tick checks whether Redis applied it and retries if not",
        )
        return :skipped
      end
      return :gone unless Integer(result) == 1

      announce_quarantine(pending)
      :quarantined
    end

    def announce_quarantine(pending)
      metadata = pending.metadata
      Instrumentation.emit(
        @config, :quarantined,
        {"id" => metadata["job_id"], "channel" => metadata["channel"], "task" => metadata["task"]},
        quarantine_id: pending.id, reason: pending.reason, source: pending.source,
      )
      log_limited(
        [:quarantined, pending.source], :warn,
        "SolidJobs moved a malformed member of #{pending.source} to the quarantine (#{pending.reason}); " \
        "inspect it with SolidJobs::QuarantinedTasks",
      )
    end

    # Only a fixed reason code and identifiers that are valid text are kept:
    # the exact bytes are stored apart, and parser messages can quote them.
    def quarantine_metadata(collection, raw, reason)
      metadata = {
        "source" => collection,
        "reason" => reason,
        "quarantined_ms" => Utilities.realtime_milliseconds,
      }
      parsed = begin
        JSON.parse(raw)
      rescue JSON::ParserError, EncodingError
        nil
      end
      return metadata unless parsed.is_a?(Hash)

      {"job_id" => parsed["id"], "channel" => parsed["channel"], "task" => parsed["task"]}.each do |field, value|
        value = readable(value)
        metadata[field] = value unless value.nil?
      end
      metadata
    end

    def readable(value)
      return value if value.is_a?(Integer)
      return unless value.is_a?(String)

      text = value.encoding == Encoding::UTF_8 ? value : value.dup.force_encoding(Encoding::UTF_8)
      text if text.valid_encoding?
    end

    def encode(envelope)
      JSON.generate(envelope)
    rescue JSON::GeneratorError, EncodingError
      nil
    end

    def due_at(score)
      value = Utilities.redis_score(score)
      value if value.finite?
    rescue ArgumentError, TypeError
      nil
    end

    # PROMOTE and QUARANTINE recognise their own token, so they are safe to
    # repeat.
    def evaluate(sha, script, keys, arguments)
      Utilities.idempotent_call(@config.redis_pool, "EVALSHA", sha, keys.size, *keys, *arguments)
    rescue SolidRedis::CommandError => error
      raise unless error.message.include?("NOSCRIPT")

      Utilities.idempotent_call(@config.redis_pool, "EVAL", script, keys.size, *keys, *arguments)
    end

    def log_limited(key, level, message)
      @config.logger.public_send(level, message) if notice?(key)
    end

    def notice?(key)
      now = Utilities.monotonic_seconds
      last = @notices[key]
      return false if last && now - last < NOTICE_INTERVAL

      @notices[key] = now
      true
    end

    def prune_notices
      now = Utilities.monotonic_seconds
      @notices.delete_if { |_key, noticed_at| now - noticed_at >= NOTICE_INTERVAL }
    end

    def randomized_interval
      average = Float(@config.poll_interval_average)
      average * (0.5 + rand)
    end

    def interruptible_sleep(duration, stop)
      deadline = ::Process.clock_gettime(::Process::CLOCK_MONOTONIC) + duration
      until stop.call || ::Process.clock_gettime(::Process::CLOCK_MONOTONIC) >= deadline
        sleep 0.05
      end
    end
  end
end
