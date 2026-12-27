# frozen_string_literal: true

require "json"
require "socket"

module SolidJobs
  # Takes back the jobs claimed by nodes that are gone.
  #
  # +except+ names a node that the caller knows to be alive, whatever its last
  # beat says. A server that is +starting+ takes back what its own identity left
  # behind, and leaves the nodes of the other hosts to its scheduler. This one
  # keeps in +silent_since+, from one call to the next, since when it finds nodes
  # silent. +report+ receives its errors, which it logs now and then.
  class Recovery < Service::Base
    CLAIMED_PATTERN = "#{Keyspace::PREFIX}:node:*:claimed:*".freeze

    # KEYS: claimed list, channel, publication barrier, claims of the node.
    # ARGV: payload, barrier owner, barrier TTL (ms), executor.
    # The payload is moved as it is: cjson would change its numbers and its
    # empty lists. It leaves the claimed list last, because Lua has no rollback.
    # Sent again after a lost reply, the call finds its own barrier.
    RESTORE_ONE = <<~LUA.freeze
      if redis.call("lindex", KEYS[1], -1) == ARGV[1] then
        redis.call("set", KEYS[3], ARGV[2], "PX", ARGV[3])
        redis.call("rpush", KEYS[2], ARGV[1])
        redis.call("rpop", KEYS[1])
        if redis.call("exists", KEYS[1]) == 0 then
          redis.call("hdel", KEYS[4], ARGV[4])
        end
        return 1
      end
      if redis.call("get", KEYS[3]) == ARGV[2] then
        return 1
      end
      return 0
    LUA

    # Three missed beats, in seconds.
    def self.patience
      3 * Heartbeat::INTERVAL
    end

    # The seconds since the last beat of a node, infinite without any. Redis
    # measures them, because the clocks of two hosts can differ. Only a beat
    # that was cut before its EXPIRE has no time limit.
    def self.silence(config, identity)
      key = Keyspace.node(identity)
      left = Integer(config.redis_pool.call("PTTL", key))
      return Heartbeat::TTL - left / 1_000.0 unless left.negative?

      beat = config.redis_pool.call("HGET", key, "beat")
      beat ? Time.now.to_f - Float(beat) : Float::INFINITY
    end

    def call
      recovered = 0
      nodes = claimed_lists
      @silent_since&.keep_if { |identity, _since| nodes.key?(identity) }
      nodes.each do |identity, lists|
        next if identity == @except || !gone?(identity)

        lists.each do |list, executor|
          recovered += restore(list, identity, executor)
        rescue SolidRedis::CommandError => error
          refused(list, error)
        end
      rescue SolidRedis::CommandError => error
        refused(Keyspace.node(identity), error)
      end
      recovered
    end

    private

    # Its beat has expired. Or its process is no longer on this host, and it has
    # missed three beats: two containers can have the same host name, and each
    # one only sees its own processes.
    def gone?(identity)
      return true if @starting && identity == @config.identity

      silence = Recovery.silence(@config, identity)
      lasting = lasting?(identity, silence)
      return lasting if silence >= Heartbeat::TTL && !@starting

      silence >= Recovery.patience && process_gone?(identity)
    end

    # Whether the scheduler has found this node silent for three beats. All beats
    # vanish at once when the clock of Redis jumps, or when Redis starts again on
    # an old copy, and the servers that live need a moment to beat again.
    def lasting?(identity, silence)
      return true unless @silent_since

      if silence < Heartbeat::TTL / 2
        @silent_since.delete(identity)
        return false
      end
      now = Utilities.monotonic_seconds
      now - (@silent_since[identity] ||= now) >= Recovery.patience
    end

    def process_gone?(identity)
      hostname, pid = identity.split(":", 3)
      return false unless hostname == Socket.gethostname

      ::Process.kill(0, Integer(pid))
      false
    rescue Errno::ESRCH
      true
    rescue Errno::EPERM
      false
    end

    # Only as many jobs as the list has now: a node that is judged dead by
    # mistake goes on taking some.
    def restore(list, identity, executor)
      restored = 0
      Integer(@config.redis_pool.call("LLEN", list)).times do
        payload = @config.redis_pool.call("LINDEX", list, -1)
        break unless payload

        restored += 1 if restore_one(list, payload, Keyspace.claims(identity), executor)
      end
      restored
    end

    def restore_one(list, payload, claims, executor)
      envelope, reason = Quarantine.read(payload)
      reason ||= "missing_channel" unless envelope&.fetch("channel", nil).is_a?(String)
      if reason
        Quarantine.move(@config, list, payload, reason, claims: claims, executor: executor)
        report([:quarantined, list], :warn, "SolidJobs moved an entry of #{list} to the quarantine (#{reason}); " \
                                            "inspect it with SolidJobs::QuarantinedTasks")
        return false
      end

      barrier = PublicationBarrier.prepare(publication: PublicationBarrier.publication_of(envelope, payload))
      moved = Utilities.idempotent_call(
        @config.redis_pool,
        "EVAL", RESTORE_ONE, 4, list, Keyspace.channel(envelope["channel"]), barrier.key, claims,
        payload, barrier.owner, PublicationBarrier::TIMEOUT_MS, executor,
      )
      return false unless Integer(moved) == 1

      Instrumentation.emit(@config, :recovered, envelope)
      release_publication(barrier)
      true
    end

    def release_publication(barrier)
      PublicationBarrier.release(@config.redis_pool, [barrier])
    rescue SolidRedis::ConnectionError, SolidRedis::CommandError => error
      @config.logger.warn(
        "SolidJobs recovery barrier release failed; waiting for expiry: #{error.class}: #{error.message}",
      )
    end

    # A list that Redis refuses to move, or a node that it refuses to judge, does
    # not stop the others.
    def refused(key, error)
      report([:refused, key], :error, "SolidJobs could not give back the jobs of #{key}, they stay there: " \
                                      "#{error.class}: #{error.message}")
    end

    def report(key, level, message)
      @report ? @report.call([:recovery, *key], level, message) : @config.logger.public_send(level, message)
    end

    # The claimed lists of each node, with their executor.
    def claimed_lists
      cursor = "0"
      lists = Hash.new { |hash, identity| hash[identity] = {} }
      loop do
        cursor, found = @config.redis_pool.call(
          "SCAN", cursor, "MATCH", CLAIMED_PATTERN, "COUNT", 100,
        )
        found.each do |list|
          node, executor = list.split(":claimed:", 2)
          lists[node.delete_prefix("#{Keyspace::PREFIX}:node:")][list] = executor
        end
        break if cursor == "0"
      end
      lists
    end
  end
end
