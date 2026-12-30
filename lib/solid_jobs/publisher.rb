# frozen_string_literal: true

require "json"
require "securerandom"

module SolidJobs
  class Publisher
    DEFAULT_CHUNK_SIZE = 1_000
    PLANNED_CHUNK_SIZE = 100
    Publication = Data.define(:task, :envelope, :redis_pool)

    def self.publish(envelope)
      new.publish(envelope)
    end

    def self.publish_many(envelope)
      new.publish_many(envelope)
    end

    def initialize(config: nil, configuration: nil)
      selected = config || configuration || SolidJobs.config
      @config = selected.is_a?(SolidRedis::Config) ? Blueprint.new(redis: selected) : selected
    end

    def publish(envelope)
      normalized = normalize(envelope)
      normalized = intercept(normalized)
      return unless normalized

      validate_arguments!(normalized.fetch("arguments"))
      stored = persist([normalized])
      emit_persisted([normalized], stored)
      normalized.fetch("id")
    end

    def publish_many(envelope)
      raise InvalidJobError, "Task envelope must be a Hash" unless envelope.is_a?(Hash)

      source = Utilities.stringify_hash_keys(envelope)
      argument_sets = source.delete("arguments")
      unless argument_sets.respond_to?(:each)
        raise InvalidJobError, "Task 'arguments' must be an Array or Enumerable"
      end

      run_times = source.delete("run_at")
      unless run_times.nil? || run_times.is_a?(Numeric) || run_times.is_a?(Array)
        raise InvalidJobError, "Task 'run_at' must be Numeric or an Array"
      end
      if run_times.is_a?(Array) && argument_sets.respond_to?(:size) && run_times.size != argument_sets.size
        raise InvalidJobError, "Task 'run_at' Array must match the number of argument sets"
      end

      chunk_size = Integer(
        source.delete("chunk_size") || (run_times ? PLANNED_CHUNK_SIZE : DEFAULT_CHUNK_SIZE),
      )
      raise ArgumentError, "chunk_size must be positive" unless chunk_size.positive?

      explicit_id = source.delete("id")
      sets = argument_sets.size if argument_sets.respond_to?(:size)
      if explicit_id.is_a?(Array)
        raise InvalidJobError, "Task 'id' Array must match the number of argument sets" if sets && explicit_id.size != sets
      elsif explicit_id && sets && sets > 1
        raise InvalidJobError, "An explicit id is only valid for a single task: give an Array of them"
      end

      template = normalize(source.merge("arguments" => []))
      template.delete("id")
      ids = []
      argument_sets.each_slice(chunk_size).with_index do |chunk, chunk_index|
        envelopes = chunk.filter_map.with_index do |arguments, index|
          raise InvalidJobError, "Each task's arguments must be an Array" unless arguments.is_a?(Array)

          id = explicit_id.is_a?(Array) ? explicit_id[chunk_index * chunk_size + index] : explicit_id
          item = template.merge("arguments" => arguments, "id" => id || SecureRandom.uuid)
          item["run_at"] = run_times.is_a?(Array) ? run_times[chunk_index * chunk_size + index] : run_times if run_times
          intercepted = intercept(item)
          if intercepted
            validate_arguments!(intercepted.fetch("arguments"))
            ids << intercepted.fetch("id")
          else
            ids << nil
          end
          intercepted
        end
        stored = persist(envelopes)
        emit_persisted(envelopes, stored)
      end
      ids
    end

    # Stores the jobs. Returns the barriers that keep them from starting before
    # their events are out, as [Redis pool, barriers].
    def persist(envelopes)
      return [] if envelopes.empty?

      if defined?(Lab)
        case Lab.mode
        when :capture
          envelopes.each do |envelope|
            Lab.captured_for(Utilities.constantize(envelope.fetch("task"))) << envelope
          end
          return []
        when :execute
          envelopes.each { |envelope| Lab.execute(envelope) }
          return []
        end
      end

      return [[@config.redis_pool, persist_redis(envelopes)]] unless @config.routed?

      envelopes.group_by { |envelope| @config.backend_name_for(envelope.fetch("channel")) }
        .filter_map do |name, group|
          adapter = @config.backend_adapter(name)
          if adapter.is_a?(Backends::Redis)
            pool = adapter.config.redis_pool
            [pool, persist_redis(group, pool)]
          else
            adapter.enqueue_many(group.each { |envelope| envelope["queued_ms"] = Utilities.realtime_milliseconds })
            nil
          end
        end
    end

    def persist_redis(envelopes, redis_pool = @config.redis_pool)
      return [] if envelopes.empty?

      planned, ready = envelopes.partition { |envelope| envelope["run_at"] }
      barriers = []
      expected = []
      replies = redis_pool.pipelined do |pipeline|
        planned.each do |envelope|
          score = envelope.delete("run_at")
          pipeline.call("ZADD", Keyspace::PLANNED, score, JSON.generate(envelope))
          expected << Integer
        end
        barriers = persist_ready(pipeline, ready, expected)
      end
      confirm_replies!(replies, expected)
      barriers
    end

    # The jobs are published by then: an error would make the caller publish
    # them again. +stored+: what #persist returns.
    def release_publications(stored)
      stored.each do |redis_pool, barriers|
        PublicationBarrier.release(redis_pool, barriers)
      rescue SolidRedis::Error => error
        @config.logger.warn(
          "SolidJobs publication barrier release failed; waiting for expiry: #{error.class}: #{error.message}",
        )
      end
    end

    # The envelope of a stored due job, normalized like a new publication but
    # without publish interceptors: they ran when the job was first published
    # (D-05).
    def promotion_envelope(envelope)
      normalized = normalize(envelope)
      normalized.delete("run_at")
      validate_arguments!(normalized.fetch("arguments"))
      normalized
    end

    # Publishes a stored job through the current routing, without publish
    # interceptors (D-05). Used to release a held due job (HeldTask#requeue).
    def republish(envelope)
      normalized = promotion_envelope(envelope)
      stored = persist([normalized])
      emit_persisted([normalized], stored)
      normalized.fetch("id")
    end

    # [envelope, nil] for a member of PLANNED or RETRIES that can be promoted,
    # or [nil, reason] with a fixed reason code. Parser messages are not
    # returned because they can quote payload bytes.
    def promotion_candidate(raw)
      parsed = JSON.parse(raw)
      return [nil, "not_an_object"] unless parsed.is_a?(Hash)

      task = parsed["task"]
      return [nil, "invalid_task"] unless task.is_a?(String) && !task.empty?
      return [nil, "invalid_arguments"] unless parsed["arguments"].is_a?(Array)

      [promotion_envelope(parsed), nil]
    rescue JSON::ParserError, EncodingError
      [nil, "invalid_json"]
    rescue InvalidJobError
      [nil, "invalid_envelope"]
    end

    private

    def emit_persisted(envelopes, stored)
      envelopes.each do |envelope|
        Instrumentation.emit(@config, :enqueued, envelope)
        Instrumentation.emit(@config, :journaled, envelope)
      end
      release_publications(stored)
    end

    def normalize(envelope)
      raise InvalidJobError, "Task envelope must be a Hash" unless envelope.is_a?(Hash)

      item = @config.default_task_options.merge(Utilities.stringify_hash_keys(envelope))
      task = item["task"]
      arguments = item["arguments"]
      unless task.is_a?(Class) || (task.is_a?(String) && !task.empty?)
        raise InvalidJobError, "Task envelope requires a non-empty task"
      end
      raise InvalidJobError, "Task arguments must be an Array" unless arguments.is_a?(Array)

      item["task"] = task.name if task.is_a?(Class)
      item["channel"] = String(item.fetch("channel"))
      item["id"] ||= SecureRandom.uuid
      item["created_ms"] ||= Utilities.realtime_milliseconds
      item
    end

    def intercept(envelope)
      context = Publication.new(envelope.fetch("task"), envelope, @config.redis_pool)
      @config.publish_interceptors.call(context) { envelope }
    end

    # A publication is only acknowledged by replies that fit its commands. Any
    # other one would belong to another request, and says nothing about this
    # one. The replies are not quoted: they may be the data of someone else.
    def confirm_replies!(replies, expected)
      return if replies.size == expected.size && expected.zip(replies).all? { |pattern, reply| pattern === reply }

      raise SolidRedis::ProtocolError, "Redis did not confirm the publication: its replies do not fit the commands"
    end

    # +expected+ receives what each reply has to match.
    def persist_ready(pipeline, envelopes, expected)
      barriers = []
      envelopes.group_by { |envelope| envelope.fetch("channel") }.each do |channel, group|
        pipeline.call("SADD", Keyspace::CHANNELS, channel)
        expected << Integer
        queued_ms = Utilities.realtime_milliseconds
        encoded = group.map do |envelope|
          envelope["queued_ms"] = queued_ms
          envelope[PublicationBarrier::FIELD] = SecureRandom.hex(16)
          JSON.generate(envelope)
        end
        group.zip(encoded).each do |envelope, _payload|
          barrier = PublicationBarrier.prepare(
            publication: envelope.fetch(PublicationBarrier::FIELD),
          )
          PublicationBarrier.mark(pipeline, barrier)
          expected << "OK"
          barriers << barrier
        end
        pipeline.call("LPUSH", Keyspace.channel(channel), *encoded)
        expected << (encoded.size..)
      end
      barriers
    end

    def validate_arguments!(arguments)
      invalid = invalid_json_value(arguments)
      return unless invalid

      message = "Task arguments must contain JSON-native values with string hash keys; found #{invalid.inspect}"
      case @config.on_complex_arguments
      when :raise then raise InvalidArgumentError, message
      when :warn then @config.logger.warn(message)
      end
    end

    def invalid_json_value(value)
      case value
      when nil, true, false, String, Integer, Float
        nil
      when Array
        value.each do |nested|
          invalid = invalid_json_value(nested)
          return invalid if invalid
        end
        nil
      when Hash
        value.each do |key, nested|
          return key unless key.is_a?(String)

          invalid = invalid_json_value(nested)
          return invalid if invalid
        end
        nil
      else
        value
      end
    end
  end
end
