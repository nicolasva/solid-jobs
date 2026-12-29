# frozen_string_literal: true

require_relative "test_helper"
require_relative "support/redis_test_server"
require_relative "support/redis_fault_proxy"
require "json"
require "logger"
require "stringio"

# A job that ends its server each time comes back +max_crashes+ times, and the
# jobs that this server was running at the same time never pay for it.
class CrashLimitTest < Minitest::Test
  CHANNEL = SolidJobs::Keyspace.channel("default")
  LIMITED_USER = {username: "limited", password: "secret"}.freeze

  # What a server of version 0.11.0 does to take a job, and to give one back.
  OLD_CLAIM = %w[task_id claim_token node_id executor_id channel claimed_at attempt].freeze
  OLD_RESTORE_ONE = <<~LUA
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

  def setup
    super
    SolidJobs.testing!(:disable)
    @log = StringIO.new
    @events = []
    @config = blueprint(RedisTestServer.config)
    @servers = 0
    redis("FLUSHDB")
  end

  def teardown
    redis("ACL", "DELUSER", LIMITED_USER.fetch(:username))
    @others&.each(&:close)
    @config.close
    super
  end

  # --- The limit ------------------------------------------------------------

  def test_a_job_that_ends_its_server_each_time_comes_back_three_times
    raw = push("poison")

    3.times do |crash|
      assert_equal ["poison"], crash_with("poison")
      assert_equal [raw], redis("LRANGE", CHANNEL, 0, -1), "after crash #{crash + 1}"
    end
    assert_equal ["poison"], crash_with("poison")

    assert_empty ready
    assert_equal ["poison"], discarded.map { |job| job["id"] }
  end

  def test_an_abandoned_job_keeps_its_data_and_says_why
    push("poison", "arguments" => [1.5, {"a" => [nil, "é"]}, 10**30], "first_failed_ms" => 5, "failure_count" => 2)
    before = SolidJobs::Utilities.realtime_milliseconds

    3.times { crash_with("poison") }
    reserve("poison")
    assert_equal 0, recover

    job = discarded.fetch(0)
    assert_equal [1.5, {"a" => [nil, "é"]}, 10**30], job["arguments"]
    assert_equal ["default", "CrashingJob", 5, 2, 4], job.values_at("channel", "task", "first_failed_ms", "failure_count", "crash_count")
    assert_equal "SolidJobs::TooManyCrashes", job["exception_type"]
    assert_equal "its server has ended 4 times while it was running", job["exception_message"]
    assert_operator job["last_failed_ms"], :>=, before
    assert_match(/ERROR -- : SolidJobs has abandoned job poison \(CrashingJob\)/, @log.string)
  end

  # A JSON library can change a number, and Ruby refuses to write some of those
  # that it reads.
  def test_the_fields_of_an_abandoned_job_stay_as_they_are_written
    fields = [
      %q( "id" : "poison"), %q("task":"CrashingJob"), %q("channel":"default"),
      %q("arguments":[1.0,1e2,12345678901234567890123,1e999,[],{},{"crash_count":[1,"}"]},"a,\\"b\\\\",",\\u00e9{["]),
      %q("last_failed_ms_":1), %q("":{"exception_type":2}), %q("retry" : null ), %q("a\\"b":"],"),
      %q("options":{"a":1,"crash_count":2,"b":3}),
    ]
    old = ['"exception_type":"Old"', '"crash_count" : 1', '"_solid_jobs_publication":"x"', '"last_failed_ms":3', '"exception_message":"{,"']
    redis("LPUSH", CHANNEL, " {#{fields.zip(old).flatten.compact.join(",")}} ")

    4.times { crash_with("poison") }

    raw = redis("ZRANGE", SolidJobs::Keyspace::DISCARDED, 0, -1).fetch(0)
    now = JSON.parse(raw, allow_nan: true).fetch("last_failed_ms")
    added = [
      %("first_failed_ms":#{now}), %("failure_count":0), %("exception_type":"SolidJobs::TooManyCrashes"),
      %("exception_message":"its server has ended 4 times while it was running"), %("last_failed_ms":#{now}), %("crash_count":4),
    ]
    assert_equal "{#{(fields + added).join(",")}}", raw
  end

  def test_the_discarded_tasks_keep_their_limits
    limits = {discarded_limit: 2, discarded_retention: 60}
    now = Time.now.to_f
    {"old" => now - 61, "third" => now - 3, "second" => now - 2}.each do |id, time|
      redis("ZADD", SolidJobs::Keyspace::DISCARDED, time, JSON.generate("id" => id))
    end
    push("poison")

    4.times { crash_with("poison", recoverer: other(**limits)) }

    assert_equal %w[second poison], discarded.map { |job| job["id"] }

    limits[:discarded_limit] = 10
    redis("ZADD", SolidJobs::Keyspace::DISCARDED, now - 61, JSON.generate("id" => "old"))
    push("poison", "arguments" => ["again"])
    4.times { crash_with("poison", recoverer: other(**limits)) }

    refute_includes discarded.map { |job| job["id"] }, "old"
  end

  def test_an_abandoned_job_leaves_nothing_else_behind
    push("poison")

    4.times { crash_with("poison") }

    assert_equal ["solid_jobs:discarded"], redis("KEYS", "solid_jobs:*") - redis("KEYS", "solid_jobs:publication:*")
  end

  def test_a_discarded_job_that_is_published_again_has_all_its_attempts_again
    push("poison")
    4.times { crash_with("poison") }

    SolidJobs::DiscardedTasks.new(config: @config).first.requeue

    3.times { assert_equal ["poison"], crash_with("poison") }
    assert_equal ["poison"], ready
    crash_with("poison")
    assert_equal ["poison"], discarded.map { |job| job["id"] }
  end

  def test_the_limit_is_the_one_of_the_server_that_ran_the_job
    push("poison")

    2.times { crash_with("poison", config: other(max_crashes: 1)) }

    assert_empty ready
    assert_equal ["poison"], discarded.map { |job| job["id"] }
  end

  def test_no_second_run_with_a_limit_of_zero
    push("poison")

    crash_with("poison", config: other(max_crashes: 0))

    assert_empty ready
    assert_equal [1], discarded.map { |job| job["crash_count"] }
  end

  def test_a_job_comes_back_each_time_without_a_limit
    push("poison")
    config = other(max_crashes: nil)

    12.times { assert_equal ["poison"], crash_with("poison", config: config) }

    assert_equal ["poison"], ready
    assert_empty redis("KEYS", "solid_jobs:crashes:*")
  end

  def test_the_limit_has_to_be_a_number_of_crashes_or_nil
    [-1, 1.5, "3", :none].each { |value| assert_raises(ArgumentError, value.inspect) { @config.max_crashes = value } }
    @config.max_crashes = nil
    @config.max_crashes = 0
    assert_equal 3, SolidJobs::Blueprint.new.max_crashes
  end

  # A server that starts again, whatever its host, finds the count in Redis.
  def test_the_crashes_are_counted_for_three_days_after_the_last_one
    push("poison")

    crash_with("poison")

    key = SolidJobs::Keyspace.crashes("poison")
    assert_equal 1, redis("HLEN", key)
    assert_in_delta 72 * 60 * 60 * 1_000, redis("PTTL", key), 5_000
  end

  def test_a_job_that_ends_well_after_some_crashes_is_not_abandoned
    push("unlucky")
    3.times { crash_with("unlucky") }

    claim = server.take("unlucky")
    assert claim.complete

    assert_empty ready + discarded
    assert_empty redis("HGETALL", SolidJobs::Keyspace::ATTEMPTS)
  end

  # --- Each crash counts once ------------------------------------------------

  def test_a_recovery_that_is_sent_again_counts_the_crash_once
    push("poison")
    (1..3).each do |crashes|
      reserve("poison")
      recover_with_a_lost_reply

      assert_equal ["poison"], ready
      assert_equal crashes, redis("HLEN", SolidJobs::Keyspace.crashes("poison"))
      assert_equal [crashes], events("job.crashed").last(1).map { |event| event[:crashes] }
    end
  end

  def test_an_abandonment_that_is_sent_again_stores_the_job_once
    push("poison")
    3.times { crash_with("poison") }
    reserve("poison")

    recover_with_a_lost_reply(4)

    assert_empty ready
    assert_equal [4], discarded.map { |job| job["crash_count"] }
    assert_equal 1, events("job.dead").size
  end

  def test_recoveries_at_the_same_time_count_each_crash_once
    ids = Array.new(5) { |index| "poison#{index}" }
    ids.each { |id| push(id) }

    (1..4).each do |round|
      ids.each { |id| server(concurrency: 1).take(id) }
      recover_together(6)

      if round < 4
        assert_equal ids, ready.sort, "after round #{round}"
        assert_equal [round], ids.map { |id| redis("HLEN", SolidJobs::Keyspace.crashes(id)) }.uniq
      end
    end

    assert_empty ready
    assert_equal ids, discarded.map { |job| job["id"] }.sort
    assert_equal [ids.size * 3, ids.size], [events("job.recovered").size, events("job.dead").size]
  end

  # The claim has been judged, but the Engine has another one meanwhile: with an
  # identity of its own, a server that starts again uses the same keys.
  def test_a_recovery_only_acts_for_the_claim_that_it_has_judged
    push("poison")
    dead = reserve("poison")
    list = SolidJobs::Keyspace.claimed(dead.identity, 0)
    late = recovery_call(dead.identity, "0")
    assert_equal 1, SolidJobs::Recovery.call(config: @config).result
    dead.take("poison")

    assert_equal [0], late.call.first(1)

    assert_equal 1, redis("LLEN", list)
    assert_equal 1, redis("HLEN", SolidJobs::Keyspace.crashes("poison"))
  end

  # Redis was full, so the script has stopped in the middle.
  def test_a_crash_that_is_already_written_counts_once
    push("poison")
    2.times { crash_with("poison") }
    claim = reserve("poison")
    redis("HSET", SolidJobs::Keyspace.crashes("poison"), claim.claim_token, 1)

    recover

    assert_equal ["poison"], ready
    assert_equal [1, 2, 3], events("job.crashed").map { |event| event[:crashes] }
  end

  # --- What is no crash of the job --------------------------------------------

  def test_the_jobs_of_a_server_that_was_told_to_stop_are_not_the_cause
    push("cut")
    6.times do
      dead = reserve("cut")
      SolidJobs::Claim.stopping(@config, dead.identity, [])
      recover
    end

    assert_equal ["cut"], ready
    assert_empty redis("KEYS", "solid_jobs:crashes:*") + events("job.crashed")
  end

  def test_a_stop_marks_the_jobs_whatever_is_next_to_them
    push("cut")
    dead = reserve("cut")
    redis("HSET", dead.claims_key, "7", "{broken", "8", "5")

    SolidJobs::Claim.stopping(@config, dead.identity, [])
    recover

    assert_equal ["cut"], ready
    assert_empty redis("KEYS", "solid_jobs:crashes:*")
  end

  # Its other Engines have been told to stop because of this one.
  def test_the_job_of_an_engine_that_has_ended_by_itself_is_the_only_cause
    push("poison", "innocent")
    4.times do
      dead = server
      poison = dead.take("poison")
      dead.take("innocent")
      SolidJobs::Claim.stopping(@config, dead.identity, [poison.executor_field])
      recover
    end

    assert_equal ["innocent"], ready
    assert_equal ["poison"], discarded.map { |job| job["id"] }
    assert_empty redis("KEYS", "solid_jobs:crashes:*")
  end

  # The workers of SolidEngine are numbered from 0 too.
  def test_the_end_of_a_worker_of_solid_engine_does_not_accuse_the_job_of_an_engine
    push("job")
    job = SolidJobs::Claim.new(@config, identity: @config.identity, processor_id: 0).next
    conductor = SolidJobs::Conductor.new(config: @config)
    told = ["processor 0", "backend worker 0"].map do |ended|
      conductor.send(:announce_stop, [ended])
      JSON.parse(redis("HGET", job.claims_key, job.executor_field)).key?("stopping")
    end

    assert_equal [false, true], told
  end

  # Node can take a job while the one before still runs.
  def test_a_job_that_was_reserved_ahead_is_not_the_cause
    push("poison", "ahead")
    4.times do
      dead = server
      poison = dead.take("poison")
      ahead = dead.take("ahead")
      change_claim(ahead, "behind" => poison.claim_token)
      recover
    end

    assert_equal ["ahead"], ready
    assert_equal ["poison"], discarded.map { |job| job["id"] }
    assert_empty redis("KEYS", "solid_jobs:crashes:*")
  end

  # A server that is only cut off is taken for dead, and the recovery is cut too.
  def test_the_jobs_in_progress_are_counted_again_when_the_server_has_taken_another_one
    push("first", "second", "other")
    alive = server
    claims = %w[first second].map { |id| alive.take(id) }
    claims.each { |claim| change_claim(claim, "ended_with" => 1) }
    alive.take("other")

    3.times { |executor| recovery_call(alive.identity, executor).call }

    assert_equal [["3"]] * 3, %w[first second other].map { |id| redis("HVALS", SolidJobs::Keyspace.crashes(id)) }
  end

  def test_a_claim_that_cannot_be_read_does_not_change_the_number_of_the_jobs_in_progress
    push("a", "b", "c", "unreadable")
    dead = server(concurrency: 4)
    %w[a b c unreadable].each { |id| dead.take(id) }
    redis("HSET", SolidJobs::Keyspace.claims(dead.identity), "3", "{broken")

    3.times { |executor| recovery_call(dead.identity, executor).call }

    assert_equal [["3"]] * 3, %w[a b c].map { |id| redis("HVALS", SolidJobs::Keyspace.crashes(id)) }
  end

  # The job before it has ended: it is the one that runs.
  def test_a_job_that_waited_for_another_one_counts_once_it_runs
    push("poison")
    4.times { change_claim(reserve("poison"), "behind" => "an earlier claim") && recover }

    assert_equal ["poison"], discarded.map { |job| job["id"] }
  end

  # It was cut off from Redis, and has gone on.
  def test_a_server_that_comes_back_withdraws_the_crash
    push("slow")
    alive = SolidJobs::Engine.new(@config, identity: "host:1:cut", processor_id: 0)
    claim = alive.send(:retrieve)
    recover
    assert_equal 1, redis("HLEN", SolidJobs::Keyspace.crashes("slow"))

    refute alive.send(:complete, claim)

    assert_equal 0, redis("EXISTS", SolidJobs::Keyspace.crashes("slow"))
    assert_equal ["slow"], ready, "it runs again: the end of the first run came too late"
  end

  def test_a_server_that_stops_after_it_was_cut_off_withdraws_the_crash
    push("slow")
    alive = SolidJobs::Engine.new(@config, identity: "host:1:cut", processor_id: 0)
    claim = alive.send(:retrieve)
    recover

    refute alive.send(:requeue, claim)

    assert_equal 0, redis("EXISTS", SolidJobs::Keyspace.crashes("slow"))
    assert_equal ["slow"], ready
  end

  def test_an_engine_goes_on_when_redis_refuses_the_withdrawal
    push("slow")
    alive = SolidJobs::Engine.new(limited("~*", "-hdel"), identity: "host:1:cut", processor_id: 0)
    claim = alive.send(:retrieve)
    recover

    refute alive.send(:requeue, claim)

    assert_equal 1, redis("HLEN", SolidJobs::Keyspace.crashes("slow"))
  end

  def test_a_stop_goes_on_when_redis_refuses_its_marks
    config = limited("~*", "-hgetall")

    SolidJobs::Conductor.new(config: config).send(:announce_stop, [])

    assert_match(/WARN.*could not tell Redis that this server stops: SolidRedis::CommandError: /, @log.string)
  end

  # It has no beat: it looks dead while it works.
  def test_the_jobs_of_a_program_that_takes_them_itself_are_not_counted
    push("job")
    6.times do
      assert_equal "job", SolidJobs::Backends::Redis.new(config: @config).claim("default").envelope["id"]
      assert_equal 1, recover
    end

    assert_equal ["job"], ready
    assert_empty redis("KEYS", "solid_jobs:crashes:*") + events("job.crashed")
  end

  # --- The other jobs ---------------------------------------------------------

  def test_a_job_is_never_abandoned_because_of_the_others
    push("a", "b", "c")

    3.times do
      dead = server
      %w[a b c].each { |id| dead.take(id) }
      recover
    end

    assert_equal %w[a b c], ready.sort
    assert_empty discarded
    assert_equal %w[3 3 3], redis("HVALS", SolidJobs::Keyspace.crashes("a"))
  end

  def test_a_job_that_may_have_ended_its_servers_runs_alone
    push("poison", "innocent")
    crash_together("poison", "innocent", times: 3)
    next_server = server
    push("other")

    first = next_server.take_any
    assert_nil next_server.take_any, "another Engine has taken a job"
    assert_match(/lets job #{first.envelope["id"]} \(CrashingJob\) run alone/, @log.string)
    assert first.complete

    second = next_server.take_any
    assert_equal %w[innocent poison], [first, second].map { |claim| claim.envelope["id"] }.sort
    assert_nil next_server.take_any
    assert second.requeue
    assert next_server.take_any, "the gate is still closed"
  end

  def test_the_poison_job_is_abandoned_once_it_has_run_alone_and_the_others_end
    push("poison", "innocent")
    crash_together("poison", "innocent", times: 3)
    done = []

    4.times do
      break if ready.empty?

      alive = server
      while (claim = alive.take_any)
        id = claim.envelope["id"]
        break if id == "poison"

        claim.complete
        done << id
      end
      recover
    end

    assert_equal ["innocent"], done
    assert_equal [["poison", 4]], discarded.map { |job| job.values_at("id", "crash_count") }
  end

  def test_two_jobs_that_may_have_ended_their_servers_never_run_together
    push("a", "b")
    crash_together("a", "b", times: 3)
    alive = server(alone_ms: 200)
    first = alive.take_any
    push("fresh")
    sleep 0.25

    others = Array.new(3) { alive.take_any }.compact.map { |claim| claim.envelope["id"] }

    assert_equal ["fresh"], others, "the time alone is over: the other jobs run, but not the second suspect"
    assert_equal %w[a b] - [first.envelope["id"]], ready
    assert first.complete
    assert_nil alive.take_any, "it waits for the fresh job"
    assert_equal 4, server.take_any.attempt, "it has lost an attempt"
  end

  def test_a_job_that_has_to_run_alone_waits_for_the_others
    push("a", "b")
    crash_together("a", "b", times: 3)
    alive = server
    push("fresh")
    fresh = alive.take("fresh")

    assert_nil alive.take_any
    push("later")
    assert_nil alive.take_any, "the server takes no other job meanwhile"
    assert fresh.complete
    alone = alive.take_any

    assert_includes %w[a b], alone.envelope["id"]
    assert_equal 4, alone.attempt, "the wait has cost an attempt"
    assert_nil alive.take_any
    assert_equal 1, @log.string.scan("run alone").size
  end

  # The gate is for this job, whatever its channel.
  def test_a_server_that_waits_for_a_job_takes_none_from_its_other_channels
    push("a", "b")
    crash_together("a", "b", times: 3)
    alive = server
    push("fresh")
    fresh = alive.take("fresh")
    assert_nil alive.take_any
    assert fresh.complete
    redis("LPUSH", "#{CHANNEL}2", JSON.generate("id" => "elsewhere", "task" => "CrashingJob", "channel" => "default2"))

    assert_nil alive.claims.first.send(:claim_now, "#{CHANNEL}2")
    assert_includes %w[a b], alive.take_any.envelope["id"]
  end

  def test_a_server_goes_on_when_another_one_has_taken_the_job_it_waits_for
    push("a", "b")
    crash_together("a", "b", times: 3)
    alive = server
    push("fresh")
    fresh = alive.take("fresh")
    assert_nil alive.take_any
    redis("DEL", CHANNEL)
    assert fresh.complete
    push("next", "last")

    assert_equal %w[next last], Array.new(2) { alive.take_any&.envelope&.fetch("id") }
  end

  def test_a_job_that_has_to_run_alone_does_not_wait_for_ever
    push("a", "b")
    crash_together("a", "b", times: 3)
    alive = server(alone_ms: 200)
    push("endless")
    alive.take("endless")

    assert_nil alive.take_any
    sleep 0.25

    assert_includes %w[a b], alive.take_any.envelope["id"]
  end

  # Another crash next to jobs that have only just come: they are not the cause
  # of the first ones, but could be the one of this crash.
  def test_a_job_that_did_not_run_alone_long_enough_has_more_time_the_next_time
    push("slow poison", "b")
    crash_together("slow poison", "b", times: 3)
    times = Array.new(3) do |index|
      alive = server
      alive.take("slow poison")
      gate = "#{SolidJobs::Keyspace.claims(alive.identity)}:gate"
      time = redis("PTTL", gate)
      redis("DEL", gate) # the time is over
      push("fresh#{index}")
      alive.take("fresh#{index}")
      recover
      time
    end

    assert_empty discarded
    [60_000, 120_000, 240_000].zip(times) { |expected, time| assert_in_delta expected, time, 5_000 }
  end

  def test_the_time_alone_has_a_limit
    push("job")
    redis("HSET", SolidJobs::Keyspace.crashes("job"), *Array.new(80) { |index| ["claim#{index}", 2] }.flatten)
    redis("HSET", SolidJobs::Keyspace::ATTEMPTS, "job", 80)
    alive = server

    assert_equal "job", alive.take_any.envelope["id"]
    assert_in_delta 60_000 * 4_096, redis("PTTL", "#{SolidJobs::Keyspace.claims(alive.identity)}:gate"), 5_000
  end

  # Older versions of Redis write only 14 digits of a number by themselves.
  def test_a_job_with_a_large_number_as_its_id_runs_alone_too
    id = 1_234_567_890_123_456
    push(id, "innocent")
    crash_together(id, "innocent", times: 3)
    redis("DEL", CHANNEL)
    push(id, "other")
    alive = server

    assert_equal id, alive.take_any.envelope["id"]
    assert_nil alive.take_any
  end

  # Each worker of the other languages has its own thread or process: the server
  # goes on, and knows the job that has ended it.
  def test_a_job_that_was_the_only_cause_each_time_does_not_have_to_run_alone
    push("poison")
    3.times { crash_with("poison") }
    alive = server
    push("other")

    alive.take("poison")

    assert_equal "other", alive.take_any.envelope["id"]
  end

  def test_a_job_that_a_stop_has_given_back_does_not_have_to_run_alone
    push("job", "other")
    8.times { assert server.take("job").requeue }
    alive = server

    assert_equal 2, Array.new(2) { alive.take_any }.compact.size
  end

  # In this process, a job of SolidEngine can be the cause as well.
  def test_a_server_that_also_works_for_solid_engine_needs_seven_crashes_more
    push("poison")

    10.times { crash_with("poison", mixed: true) }
    assert_equal ["poison"], ready
    crash_with("poison", mixed: true)

    assert_equal [11], discarded.map { |job| job["crash_count"] }
  end

  # --- Events -----------------------------------------------------------------

  def test_the_events_say_what_has_happened
    push("poison")
    dead = nil
    4.times do
      dead = server
      @token = dead.take("poison").claim_token
      recover
    end

    crashed = events("job.crashed")
    assert_equal [1, 2, 3, 4], crashed.map { |event| event[:crashes] }
    assert_equal [false, false, false, true], crashed.map { |event| event[:abandoned] }
    assert_equal 3, events("job.recovered").size
    where = {
      job_id: "poison", queue: "default", job_class: "CrashingJob", node_id: dead.identity, reservation_id: @token,
      attempt: 4, ractor_id: 0, worker_id: 0,
    }
    assert_equal where.merge(crashes: 4, max_crashes: 3, jobs_in_progress: 1, abandoned: true), crashed.last
    assert_equal [where.merge(
      error_class: "SolidJobs::TooManyCrashes", error_message: "its server has ended 4 times while it was running",
    )], events("job.dead")
  end

  # SolidTrace refuses a field that it does not know in an event that it knows.
  def test_the_events_that_already_existed_have_no_new_field
    push("poison")
    4.times { crash_with("poison") }
    known = %i[
      job_id reservation_id node_id ractor_id worker_id thread_id queue job_class attempt error_class error_message
      traceparent duration
    ]

    fields = (events("job.recovered") + events("job.dead")).flat_map(&:keys).uniq

    assert_empty fields - known
  end

  # --- Other versions, other rights ---------------------------------------------

  def test_the_claims_of_an_older_version_come_back_without_a_count
    push("poison")
    8.times do
      claim = reserve("poison")
      metadata = JSON.parse(redis("HGET", claim.claims_key, "0")).slice(*OLD_CLAIM)
      redis("HSET", claim.claims_key, "0", JSON.generate(metadata))
      recover
    end

    assert_equal ["poison"], ready
    assert_empty redis("KEYS", "solid_jobs:crashes:*") + events("job.crashed")
  end

  def test_an_older_version_gives_the_claims_of_this_one_back
    raw = push("poison")
    claim = reserve("poison")

    given = redis(
      "EVAL", OLD_RESTORE_ONE, 4, claim.claimed_key, CHANNEL, "solid_jobs:publication:x", claim.claims_key, raw, "owner", 1, "0",
    )

    assert_equal 1, given
    assert_equal ["poison"], ready
    assert_empty redis("KEYS", "solid_jobs:node:*")
  end

  # The permissions of an older version do not name the new keys.
  def test_a_job_comes_back_when_redis_refuses_to_count_its_crashes
    config = limited("~solid_jobs:[^cq]*", "~solid_jobs:c[lh]*")
    push("poison")

    6.times { crash_with("poison", config: config, recoverer: config) }

    assert_equal ["poison"], ready
    assert_equal 1, @log.string.scan("cannot count the crashes").uniq.size
  end

  def test_a_claim_that_cannot_be_read_does_not_keep_its_job
    push("a", "b", "c", "d")
    dead = server(concurrency: 4)
    %w[a b c d].each { |id| dead.take(id) }
    claims = SolidJobs::Keyspace.claims(dead.identity)
    ["{broken", "[]", "5", '{"claim_token":7,"max_crashes":3}'].each_with_index { |raw, index| redis("HSET", claims, index.to_s, raw) }

    recover

    assert_equal %w[a b c d], ready.sort
    assert_empty redis("KEYS", "solid_jobs:node:*")
  end

  private

  # A server without a beat, on another host: Recovery takes it for dead.
  Server = Struct.new(:identity, :claims, :claimed) do
    # The next job, taken by an Engine that has none.
    def take_any
      claims.each do |claim|
        next if claimed[claim]&.then { |record| record.redis_pool.call("HGET", record.claims_key, record.executor_field)&.include?(record.claim_token) }

        record = claim.send(:claim_now, CHANNEL)
        return record && claimed[claim] = record
      end
      nil
    end

    # This job, which goes in front of the others.
    def take(id)
      pool = claims.first.instance_variable_get(:@redis_pool)
      raw = pool.call("LRANGE", CHANNEL, 0, -1).find { |payload| JSON.parse(payload, allow_nan: true)["id"] == id }
      pool.call("LREM", CHANNEL, 1, raw)
      pool.call("RPUSH", CHANNEL, raw)
      record = take_any
      raise "job #{id} cannot be taken" unless record && record.envelope["id"] == id

      record
    end
  end

  def server(concurrency: 3, config: @config, **options)
    identity = "elsewhere:1:server#{@servers += 1}"
    claims = Array.new(concurrency) { |index| SolidJobs::Claim.new(config, identity: identity, processor_id: index, **options) }
    Server.new(identity, claims, {})
  end

  def reserve(id, **options)
    dead = server(concurrency: 1, **options)
    record = dead.take(id)
    record.define_singleton_method(:identity) { dead.identity }
    record.define_singleton_method(:take) { |*arguments| dead.take(*arguments) }
    record
  end

  # The job runs, its server ends, another one takes it back.
  def crash_with(id, recoverer: @config, **options)
    claim = reserve(id, **options)
    recover(recoverer)
    [claim.envelope["id"]]
  end

  def crash_together(*ids, times:)
    times.times do
      dead = server
      ids.each { |id| dead.take(id) }
      recover
    end
  end

  def recover(config = @config)
    SolidJobs::Recovery.call(config: config).result
  end

  def recover_with_a_lost_reply(call = 1)
    proxy = RedisFaultProxy.new(@config.redis_config.server_url).start
    config = blueprint(SolidRedis::Config.new(url: proxy.url, timeout: 2))
    (@others ||= []) << config
    proxy.drop_next_response_for_argument!("solid_jobs:discarded")
    recover(config)
  ensure
    proxy&.stop
  end

  def recover_together(number)
    configs = Array.new(number) { other }
    go = Queue.new
    threads = configs.map { |config| Thread.new { go.pop && recover(config) } }
    number.times { go << true }
    threads.each(&:join)
  end

  # One call of RESTORE_ONE for the claim that is there now.
  def recovery_call(identity, executor)
    recovery = SolidJobs::Recovery.new(config: @config)
    claim = recovery.send(:read_claim, identity, executor)
    list = SolidJobs::Keyspace.claimed(identity, executor)
    payload = redis("LINDEX", list, -1)
    envelope = JSON.parse(payload)
    keys = [
      list, CHANNEL, "solid_jobs:publication:late", SolidJobs::Keyspace.claims(identity), SolidJobs::Keyspace::ATTEMPTS,
    ]
    arguments = [
      payload, "owner", 1_000, executor, claim["claim_token"], SolidJobs::Keyspace.crashes(envelope["id"]), 1_000, "",
      SolidJobs::Keyspace::DISCARDED, 1, 0, -10, 1_000, envelope["id"],
    ]
    -> { Array(redis("EVAL", SolidJobs::Recovery::RESTORE_ONE, keys.size, *keys, *arguments)) }
  end

  def change_claim(claim, **fields)
    metadata = JSON.parse(redis("HGET", claim.claims_key, claim.executor_field)).merge(fields.transform_keys(&:to_s))
    redis("HSET", claim.claims_key, claim.executor_field, JSON.generate(metadata))
  end

  # The first one is the oldest one. Returns the last one as it is stored.
  def push(*ids)
    more = ids.last.is_a?(Hash) ? ids.pop : {}
    ids.map do |id|
      raw = JSON.generate({"id" => id, "task" => "CrashingJob", "channel" => "default", "arguments" => []}.merge(more))
      redis("LPUSH", CHANNEL, raw)
      raw
    end.last
  end

  def ready
    redis("LRANGE", CHANNEL, 0, -1).map { |raw| JSON.parse(raw, allow_nan: true)["id"] }
  end

  def discarded
    redis("ZRANGE", SolidJobs::Keyspace::DISCARDED, 0, -1).map { |raw| JSON.parse(raw) }
  end

  def redis(*command)
    @config.redis_pool.call(*command)
  end

  def events(name)
    @events.select { |event, _payload| event == name }.map(&:last)
  end

  def blueprint(redis, **settings)
    config = SolidJobs::Blueprint.new(redis: redis, concurrency: 1)
    config.logger = Logger.new(@log)
    events = @events
    config.instrumenter = Object.new.tap do |instrumenter|
      instrumenter.define_singleton_method(:instrument) { |name, payload = nil| events << [name, payload] }
    end
    settings.each { |name, value| config.public_send(:"#{name}=", value) }
    config
  end

  def other(redis = RedisTestServer.config, **settings)
    blueprint(redis, **settings).tap { |config| (@others ||= []) << config }
  end

  def limited(*keys)
    redis("ACL", "SETUSER", LIMITED_USER.fetch(:username), "reset", "on", ">#{LIMITED_USER.fetch(:password)}", "+@all", *keys)
    server = RedisTestServer.config
    other(SolidRedis::Config.new(host: server.host, port: server.port, timeout: 1, **LIMITED_USER))
  end
end
