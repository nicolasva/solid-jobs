# frozen_string_literal: true

module SolidJobs
  module Utilities
    module_function

    def stringify_keys(value)
      return stringify_hash_keys(value).transform_values { |nested| stringify_keys(nested) } if value.is_a?(Hash)
      return value.map { |nested| stringify_keys(nested) } if value.is_a?(Array)

      value
    end

    def stringify_hash_keys(hash)
      hash.transform_keys(&:to_s)
    end

    def shareable_copy(value)
      return value if Ractor.shareable?(value)

      copied = case value
      when Hash
        value.each_with_object({}) do |(key, nested), result|
          result[shareable_copy(key)] = shareable_copy(nested)
        end
      when Array
        value.map { |nested| shareable_copy(nested) }
      when String
        value.dup.freeze
      when Symbol, Numeric, true, false, nil
        value
      else
        value.frozen? ? value : value.dup.freeze
      end
      Ractor.make_shareable(copied)
    end

    # A task can change its arguments, and an interceptor those of a task, also deep inside.
    # The next attempt starts from what was published all the same: they are read again from
    # the text of the job, only once it has failed. The other fields stay as they are.
    def restore_arguments(envelope, published)
      original = published ? JSON.parse(published) : {}
      envelope["arguments"] = original["arguments"] if original.key?("arguments")
      envelope
    end

    def constantize(name)
      name.split("::").reject(&:empty?).reduce(Object) { |scope, part| scope.const_get(part, false) }
    end

    def realtime_milliseconds
      ::Process.clock_gettime(::Process::CLOCK_REALTIME, :millisecond)
    end

    def monotonic_seconds
      ::Process.clock_gettime(::Process::CLOCK_MONOTONIC)
    end

    # Sends a write that is safe to repeat: running it twice changes nothing
    # more. Declared as such, it is sent again after a lost reply instead of
    # raising. SolidRedis 1.0 sends every command again and has no such call.
    def idempotent_call(redis, *command)
      redis.respond_to?(:idempotent_call) ? redis.idempotent_call(*command) : redis.call(*command)
    end

    # JSON only takes valid UTF-8, and the message of an error can quote any
    # bytes. Those of an encoding that Ruby cannot convert are read as UTF-8.
    def readable_text(value)
      text = value.to_s
      return text if text.encoding == Encoding::UTF_8 && text.valid_encoding?

      begin
        text = text.encode(Encoding::UTF_8, invalid: :replace, undef: :replace) unless text.encoding == Encoding::BINARY
      rescue Encoding::ConverterNotFoundError
        nil
      end
      text.dup.force_encoding(Encoding::UTF_8).scrub
    end

    # The method #message of an error can raise too. In a Ractor, that of LoadError
    # does when the missing library is one that Ruby used to contain.
    def error_message(error)
      error.message.to_s
    rescue ApplicationFailure
      "(its message cannot be read)"
    end

    # A sorted-set score as returned by Redis, where "inf" and "-inf" are valid.
    def redis_score(value)
      return Float(value) unless value.is_a?(String)

      case value.downcase
      when "inf", "+inf" then Float::INFINITY
      when "-inf" then -Float::INFINITY
      else Float(value)
      end
    end
  end
end
