# frozen_string_literal: true

require "solid_redis"

# Test support only. Puts the retry rules of the next SolidRedis version (D-S1,
# docs/specs/solidredis-remediation/RETRY-SEMANTICS.md §2) on top of 1.0.14:
#
# - a read-only command is sent again;
# - a request that was not completely sent is sent again;
# - a mutation that was sent and got no reply raises a ConnectionError whose
#   #outcome_unknown? is true, unless its caller declared it with
#   #idempotent_call;
# - an error reply that answers a second send has an unknown outcome too.
#
# SOLID_JOBS_RETRY_RULES=next runs the suite with these rules, including the
# worker processes that the tests start (test_helper.rb). Delete this file once
# SolidJobs requires the version that has them.
module SolidRedis
  module NextRetryRules
    READ_ONLY = Ractor.make_shareable(%w[
      BITCOUNT BITPOS DBSIZE ECHO EVALSHA_RO EVAL_RO EXISTS EXPIRETIME GET GETBIT GETRANGE HEXISTS HGET HGETALL HKEYS
      HLEN HMGET HRANDFIELD HSCAN HSTRLEN HVALS INFO KEYS LINDEX LLEN LPOS LRANGE MGET PEXPIRETIME PING PTTL RANDOMKEY
      ROLE SCAN SCARD SDIFF SINTER SINTERCARD SISMEMBER SMEMBERS SMISMEMBER SRANDMEMBER SSCAN STRLEN SUNION TIME TTL TYPE
      XLEN XPENDING XRANGE XREVRANGE ZCARD ZCOUNT ZLEXCOUNT ZMSCORE ZRANDMEMBER ZRANGE ZRANGEBYLEX ZRANGEBYSCORE ZRANK
      ZREVRANGE ZREVRANGEBYSCORE ZREVRANK ZSCAN ZSCORE
    ].to_h { |name| [name, true] })

    def self.read_only?(command)
      READ_ONLY.key?(command.first.to_s.upcase)
    end
  end

  unless Client.method_defined?(:idempotent_call) # the real rules are there
    class Error
      def outcome_unknown?
        @outcome_unknown == true
      end

      def outcome_unknown!
        @outcome_unknown = true
        self
      end
    end

    class Client
      remove_method :call_v, :blocking_call_v, :pipelined, :exchange

      def call_v(command)
        request(command, declared: false)
      end

      def idempotent_call(*command)
        idempotent_call_v(command)
      end

      def idempotent_call_v(command)
        request(command, declared: true)
      end

      def blocking_call_v(timeout, command)
        error = nil
        reply = exchange(RESP.encode(command), replay: false, whole: false) do |connection|
          read_timeout = timeout && timeout.positive? ? timeout + connection.target.read_timeout : nil
          connection.reader.with_timeout(read_timeout) do
            value = connection.reply_to(command)
            error = connection.reader.error
            value
          end
        end
        raise error if error

        reply
      end

      def pipelined(exception: true)
        pipeline = Pipeline.new
        yield pipeline
        commands = pipeline.commands
        return [] if commands.empty?

        read_only = commands.all? { |command| NextRetryRules.read_only?(command) }
        payload = commands.map { |command| RESP.encode(command) }.join
        results = exchange(payload, replay: pipeline.replayable?, read_only: read_only, whole: false) do |connection, uncertain|
          commands.map do |command|
            result = connection.reply_to(command)
            result.outcome_unknown! if uncertain && result.is_a?(CommandError)
            result
          end
        end
        if exception && (error = results.find { |result| result.is_a?(CommandError) })
          raise error
        end

        results
      end

      private

      def request(command, declared:)
        read_only = NextRetryRules.read_only?(command)
        error = nil
        reply = exchange(RESP.encode(command), replay: declared || read_only, read_only: read_only) do |connection, uncertain|
          value = connection.reply_to(command)
          error = connection.reader.error
          error&.outcome_unknown! if uncertain
          value
        end
        raise error if error

        reply
      end

      # Client#exchange of 1.0.14, except for the lines that decide whether the
      # request is sent again. +whole+ is false for a pipeline: once a part of
      # it has left, its first commands may have run.
      def exchange(payload, replay:, read_only: false, whole: true)
        @exclusive.synchronize do
          raise ConnectionError, LOST if @lost

          attempts = 0
          uncertain = false
          begin
            finished = connection = nil
            sending = sent = false
            current = @connection
            connection = current&.ready? ? current : replace(current)
            sending = true
            connection.write(payload)
            sent = true
            reply = yield connection, uncertain
            finished = connection.settle
            reply
          rescue ProtocolError => error
            handle_connection_failure(error, connection)
            uncertain ||= sending && !read_only
            raise(uncertain ? error.outcome_unknown! : error)
          rescue ConnectionError, IO::WaitReadable, IO::WaitWritable, SystemCallError => error
            handle_connection_failure(error, connection)
            unanswered = whole ? sent : sending
            uncertain ||= unanswered && !read_only
            if attempts < config.reconnect_attempts && (replay || !unanswered) && !@lost
              attempts += 1
              retry
            end
            error = ConnectionError.new(error.message) unless error.is_a?(Error)
            raise(uncertain ? error.outcome_unknown! : error)
          ensure
            discard(connection) unless finished
          end
        end
      end

      class Pipeline
        def idempotent_call(*command)
          (@declared ||= {}.compare_by_identity)[command] = true
          @commands << command
          nil
        end

        # True if every command only reads or was declared by the caller.
        def replayable?
          @commands.all? { |command| @declared&.key?(command) || NextRetryRules.read_only?(command) }
        end
      end
    end

    class Pool
      def idempotent_call(*command)
        with { |client| client.idempotent_call_v(command) }
      end
    end
  end
end
