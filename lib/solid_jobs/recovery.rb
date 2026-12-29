# frozen_string_literal: true

require "json"
require "socket"

module SolidJobs
  # Takes back the jobs claimed by nodes that are gone, and abandons those that
  # end their server each time.
  #
  # +except+ names a node that the caller knows to be alive, whatever its last
  # beat says. A server that is +starting+ takes back what its own identity left
  # behind, and leaves the nodes of the other hosts to its scheduler. This one
  # keeps in +silent_since+, from one call to the next, since when it finds nodes
  # silent. +report+ receives its errors, which it logs now and then.
  class Recovery < Service::Base
    CLAIMED_PATTERN = "#{Keyspace::PREFIX}:node:*:claimed:*".freeze

    # How long a crash counts after the last one, in milliseconds.
    MEMORY_MS = 72 * 60 * 60 * 1_000

    # What the discarded tasks and the events say of a job that is abandoned.
    # The versions for other languages write the same.
    ABANDONED = "SolidJobs::TooManyCrashes"

    # Gives one job back to its channel, or abandons it.
    #
    # KEYS: claimed list, channel, publication barrier, claims of the node,
    # attempts.
    # ARGV: payload, barrier owner, barrier TTL (ms), executor, claim token, key of
    # the crashes of the job, time that a crash counts (ms), how many jobs can have
    # caused the end of this claim (empty: the script finds out), then for a job
    # that is abandoned: key of the discarded tasks, time, oldest time and last
    # rank that they keep, time in milliseconds, id of the job.
    # The two keys among them are new here. Redis refuses a whole call for one of
    # its KEYS, and the permissions of an older version do not name them.
    #
    # The jobs that can have ended a server are those that it was running. Not
    # those that it had reserved ahead (+behind+ names the claim that they wait
    # for), nor those that a stop had to interrupt (+stopping+). The first call
    # for a node writes their number into all its claims (+ended_with+), because
    # each call takes one away. If one has no number, the node was judged by
    # mistake and has taken this job since: they are counted again. A crash is a
    # field of the job named after the claim, so it counts once, whatever is sent
    # again or interrupted.
    #
    # The job is only abandoned if it was alone. So another job cannot be the
    # cause, see Claim::RESERVE.
    #
    # The payload is moved as it is: cjson would change its numbers and its
    # empty lists. It leaves the claimed list last, because Lua has no rollback.
    # Sent again after a lost reply, the call finds its own barrier.
    #
    # Replies 0 if there is nothing to do, {1, crashes, jobs} for a job given back
    # and {2, crashes, 1} for an abandoned one. The number of jobs is 0 if this is
    # no crash of the job, and -1 if Redis refuses the key of its crashes: it comes
    # back all the same.
    RESTORE_ONE = <<~LUA.freeze
      local function read(metadata)
        local readable, claim = pcall(cjson.decode, metadata or "")
        if readable and type(claim) == "table" and type(claim["claim_token"]) == "string" then
          return claim
        end
        return {claim_token = ""}
      end

      local function given_back(limit)
        local jobs = limit and redis.pcall("hget", ARGV[6], ARGV[5])
        if type(jobs) == "table" then
          return {1, 0, -1}
        end
        return {1, jobs and redis.call("hlen", ARGV[6]) or 0, tonumber(jobs or 0)}
      end

      -- The job with the reason of its end. Its other fields stay as they are
      -- written. To find the commas between them, the rest is hidden in a copy.
      local function abandoned_job(crashes)
        local function hide(text)
          return string.rep("_", #text)
        end
        local fields = string.match(ARGV[1], "{(.*)}")
        local commas = string.gsub(fields, string.char(92) .. ".", "__")
        commas = string.gsub(commas, '"[^"]*"', hide)
        commas = string.gsub(commas, "%b[]", hide)
        commas = string.gsub(commas, "%b{}", hide)

        local replaced = {
          ["#{PublicationBarrier::FIELD}"] = true,
          exception_type = true,
          exception_message = true,
          last_failed_ms = true,
          crash_count = true
        }
        local job, names, from = {}, {}, 1
        for comma in string.gmatch(commas .. ",", "(),") do
          local field = string.sub(fields, from, comma - 1)
          local name = string.match(field, '"([^"]*)"') or ""
          names[name] = true
          if not replaced[name] then
            table.insert(job, field)
          end
          from = comma + 1
        end
        if not names["first_failed_ms"] then
          table.insert(job, '"first_failed_ms":' .. ARGV[13])
        end
        if not names["failure_count"] then
          table.insert(job, '"failure_count":0')
        end
        table.insert(job, '"exception_type":"#{ABANDONED}"')
        table.insert(job, '"exception_message":"its server has ended ' .. crashes .. ' times while it was running"')
        table.insert(job, '"last_failed_ms":' .. ARGV[13])
        table.insert(job, '"crash_count":' .. crashes)
        return "{" .. table.concat(job, ",") .. "}"
      end

      local claim = read(redis.call("hget", KEYS[4], ARGV[4]))
      if redis.call("lindex", KEYS[1], -1) ~= ARGV[1] or claim["claim_token"] ~= ARGV[5] then
        local owner = redis.call("get", KEYS[3]) or ""
        if owner == ARGV[2] then
          return given_back(true)
        elseif string.sub(owner, 1, #ARGV[2] + 1) == ARGV[2] .. ":" then
          return {2, tonumber(string.sub(owner, #ARGV[2] + 2)), 1}
        end
        return 0
      end

      local limit = claim["max_crashes"]
      local jobs = tonumber(ARGV[8])
      if limit and not jobs then
        local entries, counted = redis.call("hgetall", KEYS[4]), true
        for index = 2, #entries, 2 do
          counted = counted and (string.find(entries[index], '"ended_with":', 1, true)
            or read(entries[index])["claim_token"] == "")
        end
        if not counted then
          local claims, tokens, running = {}, {}, 0
          for index = 1, #entries, 2 do
            local other = read(entries[index + 1])
            if other["claim_token"] ~= "" then
              claims[entries[index]] = other
              tokens[other["claim_token"]] = true
            end
          end
          for _, other in pairs(claims) do
            if other["stopping"] or (other["behind"] and tokens[other["behind"]]) then
              other["ended_with"] = 0
            else
              other["ended_with"] = nil
              running = running + 1
            end
          end
          for executor, other in pairs(claims) do
            other["ended_with"] = other["ended_with"] or running
            redis.call("hset", KEYS[4], executor, cjson.encode(other))
          end
          claim = claims[ARGV[4]]
        end
        jobs = claim["ended_with"]
      end

      local crashes, job
      if limit and jobs > 0 then
        local counted = redis.pcall("hlen", ARGV[6])
        if type(counted) == "number" then
          crashes = counted + 1 - redis.call("hexists", ARGV[6], ARGV[5])
          if jobs == 1 and crashes > limit + (claim["doubt"] or 0) then
            job = abandoned_job(crashes)
          else
            redis.pcall("hset", ARGV[6], ARGV[5], jobs)
            redis.pcall("pexpire", ARGV[6], ARGV[7])
          end
        end
      end

      if job then
        redis.call("zadd", ARGV[9], ARGV[10], job)
        redis.call("zremrangebyscore", ARGV[9], "-inf", ARGV[11])
        redis.call("zremrangebyrank", ARGV[9], 0, ARGV[12])
        redis.call("set", KEYS[3], ARGV[2] .. ":" .. crashes, "PX", ARGV[3])
        redis.call("hdel", KEYS[5], ARGV[14])
        redis.call("del", ARGV[6])
      else
        redis.call("set", KEYS[3], ARGV[2], "PX", ARGV[3])
        redis.call("rpush", KEYS[2], ARGV[1])
      end
      redis.call("rpop", KEYS[1])
      if redis.call("exists", KEYS[1]) == 0 then
        redis.call("hdel", KEYS[4], ARGV[4])
      end
      if claim["suspect"] then
        redis.call("del", KEYS[4] .. ":gate")
      end
      if job then
        return {2, crashes, 1}
      end
      return given_back(limit)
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

        restored += 1 if restore_one(list, payload, identity, executor)
      end
      restored
    end

    def restore_one(list, payload, identity, executor)
      envelope, reason = Quarantine.read(payload)
      reason ||= "missing_channel" unless envelope&.fetch("channel", nil).is_a?(String)
      return set_aside(list, payload, reason, identity, executor) if reason

      claim = read_claim(identity, executor)
      barrier = PublicationBarrier.prepare(publication: PublicationBarrier.publication_of(envelope, payload))
      now = Time.now.to_f
      outcome, crashes, jobs = Array(
        Utilities.idempotent_call(
          @config.redis_pool,
          "EVAL", RESTORE_ONE, 5, list, Keyspace.channel(envelope["channel"]), barrier.key, Keyspace.claims(identity),
          Keyspace::ATTEMPTS,
          payload, barrier.owner, PublicationBarrier::TIMEOUT_MS, executor, claim["claim_token"],
          Keyspace.crashes(envelope["id"]), MEMORY_MS, "", Keyspace::DISCARDED, now, now - @config.discarded_retention,
          -(@config.discarded_limit + 1), Utilities.realtime_milliseconds, envelope["id"],
        ),
      ).map { |number| Integer(number) }
      return false if outcome.zero?

      attributes = {
        node_id: identity, reservation_id: claim["claim_token"], attempt: claim["attempt"],
        **Instrumentation.worker_attributes(executor[/\A\d+/]&.to_i || executor),
      }
      if jobs.negative?
        report([:uncounted], :warn, "SolidJobs cannot count the crashes of its jobs, because Redis refuses the keys " \
                                    "#{Keyspace::CRASHES_PREFIX}*: a job that ends its server each time comes back without a limit")
      elsif jobs.positive?
        Instrumentation.emit(
          @config, :crashed, envelope, **attributes,
          crashes: crashes, max_crashes: claim["max_crashes"], jobs_in_progress: jobs, abandoned: outcome == 2,
        )
      end
      if outcome == 2
        abandoned(envelope, crashes, attributes)
        return false
      end
      Instrumentation.emit(@config, :recovered, envelope)
      release_publication(barrier)
      true
    end

    def set_aside(list, payload, reason, identity, executor)
      Quarantine.move(@config, list, payload, reason, claims: Keyspace.claims(identity), executor: executor)
      report([:quarantined, list], :warn, "SolidJobs moved an entry of #{list} to the quarantine (#{reason}); " \
                                          "inspect it with SolidJobs::QuarantinedTasks")
      false
    end

    def read_claim(identity, executor)
      claim = JSON.parse(@config.redis_pool.call("HGET", Keyspace.claims(identity), executor) || "{}")
      claim.is_a?(Hash) && claim["claim_token"].is_a?(String) ? claim : {"claim_token" => ""}
    rescue JSON::ParserError, EncodingError
      {"claim_token" => ""}
    end

    # The code of the application does not run here: it may be what ends the
    # servers.
    def abandoned(envelope, crashes, attributes)
      reason = "its server has ended #{crashes} times while it was running"
      Instrumentation.emit(
        @config, :dead, envelope, **attributes, error_class: ABANDONED, error_message: reason,
      )
      @config.logger.error(
        "SolidJobs has abandoned job #{envelope["id"]} (#{envelope["task"]}): #{reason}; inspect it with " \
        "SolidJobs::DiscardedTasks",
      )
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
