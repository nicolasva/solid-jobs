# frozen_string_literal: true

require "json"
require "securerandom"

module SolidJobs
  # Where the scheduler, the Engines and Recovery put what is not a job, byte
  # for byte. SolidJobs::QuarantinedTasks lists it.
  module Quarantine
    # Moves the oldest entry of a list. KEYS: list, quarantine raw hash,
    # quarantine metadata hash, and for a claimed list the claims of its node.
    # ARGV: entry, quarantine ID, metadata JSON, executor.
    # The entry leaves its list last, because Lua has no rollback. Sent again
    # after a lost reply, the call finds its own ID.
    FROM_LIST = <<~LUA.freeze
      local expected = {"list", "hash", "hash", "hash"}
      for index, key in ipairs(KEYS) do
        local kind = redis.call("type", key)["ok"]
        if kind ~= "none" and kind ~= expected[index] then
          return redis.error_reply("WRONGTYPE SolidJobs quarantine: " .. key .. " is a " .. kind)
        end
      end
      if redis.call("lindex", KEYS[1], -1) == ARGV[1] then
        redis.call("hset", KEYS[2], ARGV[2], ARGV[1])
        redis.call("hset", KEYS[3], ARGV[2], ARGV[3])
        redis.call("rpop", KEYS[1])
        if KEYS[4] and redis.call("exists", KEYS[1]) == 0 then
          redis.call("hdel", KEYS[4], ARGV[4])
        end
        return 1
      end
      return redis.call("hexists", KEYS[2], ARGV[2])
    LUA

    # Puts the oldest entry of a list behind the jobs of its channel. KEYS: list,
    # channel, and for a claimed list the claims of its node. ARGV: entry,
    # executor.
    POSTPONE = <<~LUA.freeze
      if redis.call("lindex", KEYS[1], -1) == ARGV[1] then
        redis.call("lpush", KEYS[2], ARGV[1])
        redis.call("rpop", KEYS[1])
        if KEYS[3] and redis.call("exists", KEYS[1]) == 0 then
          redis.call("hdel", KEYS[3], ARGV[2])
        end
      end
    LUA

    module_function

    # The envelope of a job, or nil with a fixed reason code. Redis reads JSON
    # that Ruby refuses, such as a hundred nested lists.
    def read(raw)
      envelope = JSON.parse(raw)
      return [nil, "not_an_object"] unless envelope.is_a?(Hash)
      return [nil, "missing_id"] unless envelope["id"].is_a?(String) || envelope["id"].is_a?(Numeric)

      [envelope, nil]
    rescue JSON::ParserError, EncodingError
      [nil, "invalid_json"]
    end

    # Why Redis does not take +raw+ for a job. Ruby may well read it: the parser
    # of Redis refuses half of a surrogate pair, for example.
    def reason(raw)
      read(raw).last || "invalid_json"
    end

    # Returns false if another process has moved the entry meanwhile.
    def move(config, list, raw, reason, claims: nil, executor: nil)
      id = SecureRandom.uuid
      metadata = describe(list, raw, reason)
      keys = [list, Keyspace::QUARANTINE_RAW, Keyspace::QUARANTINE_META, claims].compact
      moved = Utilities.idempotent_call(
        config.redis_pool,
        "EVAL", FROM_LIST, keys.size, *keys, raw, id, JSON.generate(metadata), executor.to_s,
      )
      return false unless Integer(moved) == 1

      announce(config, id, metadata)
      true
    end

    # For an entry that Redis refuses to put in the quarantine: this can last, and
    # the jobs of the channel do not wait for it.
    def postpone(config, list, channel, raw, claims: nil, executor: nil)
      keys = [list, channel, claims].compact
      Utilities.idempotent_call(config.redis_pool, "EVAL", POSTPONE, keys.size, *keys, raw, executor.to_s)
    end

    # For an entry that has already left its list.
    def store(config, source, raw, reason)
      id = SecureRandom.uuid
      metadata = describe(source, raw, reason)
      config.redis_pool.pipelined do |pipeline|
        Utilities.idempotent_call(pipeline, "HSET", Keyspace::QUARANTINE_RAW, id, raw)
        Utilities.idempotent_call(pipeline, "HSET", Keyspace::QUARANTINE_META, id, JSON.generate(metadata))
      end
      announce(config, id, metadata)
      true
    end

    def announce(config, id, metadata)
      Instrumentation.emit(
        config, :quarantined,
        {"id" => metadata["job_id"], "channel" => metadata["channel"], "task" => metadata["task"]},
        quarantine_id: id, reason: metadata["reason"], source: metadata["source"],
      )
    end

    # Only a fixed reason code and identifiers that are valid text are kept:
    # the exact bytes are stored apart, and parser messages can quote them.
    def describe(source, raw, reason)
      metadata = {
        "source" => source,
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
  end
end
