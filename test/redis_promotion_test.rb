# frozen_string_literal: true

require_relative "test_helper"
require_relative "support/redis_test_server"
require_relative "support/redis_fault_proxy"
require_relative "support/reliability_test_support"
require_relative "support/liveness_test_support"
require "logger"
require "rbconfig"
require "stringio"

class PromotionEventRecorder
  def initialize
    @mutex = Mutex.new
    @events = []
  end

  def instrument(name, payload = nil)
    @mutex.synchronize { @events << [name, payload] }
    yield if block_given?
  end

  def events
    @mutex.synchronize { @events.dup }
  end

  def names_for(job_id)
    events.filter_map { |name, payload| name if payload && payload[:job_id] == job_id }
  end

  def payloads(name)
    events.filter_map { |event, payload| payload if event == name }
  end
end

class PromotionGateInterceptor
  CALLS = "solid-jobs:promotion-interceptor-calls"

  def around(context)
    context.redis_pool.call("INCR", CALLS)
    case context.envelope.fetch("arguments").first
    when "raise-me" then raise "publish interceptors must not run at promotion"
    when "suppress-me" then nil
    else yield
    end
  end
end

class UnavailablePromotionBackend
  attr_reader :calls

  def initialize
    @calls = []
  end

  def enqueue_many(envelopes)
    @calls << envelopes
    raise SolidJobs::Error, "stub backend unavailable"
  end

  def close
    self
  end
end

# P0-B (SJ-R-01): a due job leaves PLANNED or RETRIES only by an atomic move to
# READY or to the quarantine. IDs B1-B29 refer to the P0-B test table of
# docs/specs/solidjobs-0.6.1/IMPLEMENTATION-PLAN.md.
class RedisPromotionTest < Minitest::Test
  include LivenessTestSupport

  PLANNED = SolidJobs::Keyspace::PLANNED
  RETRIES = SolidJobs::Keyspace::RETRIES
  QUARANTINE_RAW = "solid_jobs:quarantine:raw"
  QUARANTINE_META = "solid_jobs:quarantine:meta"
  PAUSED_MARKER = "solid-jobs:promotion-paused"

  # B23-B29 give the timer its own Redis user, whose ACL refuses some calls.
  TIMER_USER = {username: "timer", password: "secret"}.freeze
  WITHOUT_QUARANTINE_KEYS = "~solid_jobs:[^q]*"
  WITHOUT_PROBE_KEYS = ["~solid_jobs:[^p]*", "~#{PLANNED}", "~solid_jobs:publication:*"].freeze

  def setup
    super
    SolidJobs.testing!(:disable)
    @redis_config = RedisTestServer.config
    @log = StringIO.new
    @logger = Logger.new(@log)
    @recorder = PromotionEventRecorder.new
    @configs = []
    @config = blueprint(@redis_config)
    SolidJobs.use_config(@config)
    @config.redis_pool.call("FLUSHDB")
  end

  def teardown
    @config.redis_pool.call("ACL", "DELUSER", TIMER_USER.fetch(:username))
    @configs.each(&:close)
    super
  end

  # B1
  def test_malformed_due_members_are_quarantined_byte_for_byte
    members = {
      "invalid_json" => "{not json",
      "not_an_object" => "[1,2]",
      "invalid_task" => JSON.generate("id" => "no-task", "arguments" => []),
      "invalid_arguments" => JSON.generate(
        "id" => "bad-arguments", "task" => "RedisResultJob", "arguments" => "oops",
      ),
    }
    members.each_value.with_index { |raw, index| plan(raw, score: now - 10 + index) }

    error = capture_error { SolidJobs::Timer.new(@config).enqueue_due }

    assert_equal members.values.sort, quarantined_raw.sort
    assert_empty zmembers(PLANNED)
    assert_empty ready_raw
    assert_nil error
    reasons = quarantine_metadata.to_h { |_id, meta| [meta.fetch("reason"), meta] }
    assert_equal members.keys.sort, reasons.keys.sort
    assert_equal "no-task", reasons.fetch("invalid_task").fetch("job_id")
    assert_equal "bad-arguments", reasons.fetch("invalid_arguments").fetch("job_id")
    assert_equal [PLANNED], reasons.values.map { |meta| meta.fetch("source") }.uniq
    events = @recorder.payloads("job.quarantined")
    assert_equal members.keys.sort, events.map { |payload| payload.fetch(:reason) }.sort
    assert_integrity(%w[no-task bad-arguments])
  end

  # B2
  def test_malformed_member_does_not_stop_the_scheduler
    plan("{not json", score: now - 20)
    plan(envelope("after-malformed"), score: now - 10)

    run_timer(timer_blueprint) do |thread|
      assert wait_for(5) { ready_ids == ["after-malformed"] }, "due job behind a malformed member was not promoted"
      assert thread.alive?, "scheduler thread died"
    end
    assert_equal ["{not json"], quarantined_raw
    assert_integrity(["after-malformed"])
  end

  # B3
  def test_connection_cut_before_transfer_keeps_the_job_due
    raw = plan(envelope("cut-before-transfer"))

    with_proxy_config(reconnect_attempts: 0) do |proxy, config|
      timer = SolidJobs::Timer.new(config)
      before_transfer(timer) { proxy.cut! }

      error = capture_error { timer.enqueue_due }

      assert_kind_of SolidRedis::ConnectionError, error
      assert_equal [raw], zmembers(PLANNED), "a cut connection lost the due job"
      assert_empty ready_raw
      proxy.restore!
      assert_equal 1, timer.enqueue_due
    end
    assert_equal ["cut-before-transfer"], ready_ids
    assert_integrity(["cut-before-transfer"])
  end

  # B4
  def test_promotion_does_not_run_publish_interceptors
    @config.publish_interceptors.use(PromotionGateInterceptor)
    plan(envelope("raise-me"), score: now - 2)
    plan(envelope("suppress-me"), score: now - 1)

    error = capture_error { SolidJobs::Timer.new(@config).enqueue_due }

    assert_equal %w[raise-me suppress-me], ready_ids
    assert_nil error
    assert_nil @config.redis_pool.call("GET", PromotionGateInterceptor::CALLS)
  end

  # B5, with the client replay of SolidRedis (reconnect_attempts > 0)
  def test_lost_promotion_reply_replayed_by_the_client_promotes_once
    plan(envelope("replayed"))

    with_proxy_config(reconnect_attempts: 1) do |proxy, config|
      proxy.drop_next_response_for_argument!(transfer_marker)
      error = capture_error { SolidJobs::Timer.new(config).enqueue_due }

      assert_nil error
      refute proxy.drop_pending?, "the transfer reply was never dropped"
    end
    assert_equal ["replayed"], ready_ids
    assert_empty zmembers(PLANNED)
    assert_equal %w[job.enqueued job.journaled], @recorder.names_for("replayed")
    assert_empty scan_keys("solid_jobs:publication:*")
    assert_integrity(["replayed"])
  end

  # B5, without client replay: the outcome is settled at the next tick
  def test_lost_promotion_reply_is_settled_at_the_next_tick
    plan(envelope("settled"))

    with_proxy_config(reconnect_attempts: 0) do |proxy, config|
      timer = SolidJobs::Timer.new(config)
      proxy.drop_next_response_for_argument!(transfer_marker)

      assert_kind_of SolidRedis::ConnectionError, capture_error { timer.enqueue_due }
      refute proxy.drop_pending?, "the transfer reply was never dropped"
      assert_equal ["settled"], ready_ids, "the job must be in READY once, behind its barrier"
      assert_empty @recorder.names_for("settled")
      assert_equal 1, timer.enqueue_due
    end
    assert_equal ["settled"], ready_ids
    assert_empty zmembers(PLANNED)
    assert_equal %w[job.enqueued job.journaled], @recorder.names_for("settled")
    assert_empty scan_keys("solid_jobs:publication:*")
    assert_integrity(["settled"])
  end

  # B6
  def test_two_timers_promote_each_due_job_once
    ids = Array.new(500) { |index| format("concurrent-%03d", index) }
    @config.redis_pool.pipelined do |pipeline|
      ids.each_with_index do |id, index|
        pipeline.call("ZADD", PLANNED, now - 1_000 + index, JSON.generate(envelope(id)))
      end
    end
    counts = Array.new(2)

    threads = Array.new(2) do |index|
      timer = SolidJobs::Timer.new(timer_blueprint)
      Thread.new { counts[index] = timer.enqueue_due }
    end
    threads.each(&:join)

    assert_equal ids.size, counts.sum
    assert_equal ids, ready_ids.sort
    assert_empty zmembers(PLANNED)
  end

  # B7
  def test_timer_killed_before_transfer_leaves_the_job_due
    raw = plan(envelope("killed"))
    script = File.expand_path("support/promotion_worker.rb", __dir__)
    pid = Process.spawn(RbConfig.ruby, script, @redis_config.server_url, out: File::NULL, err: File::NULL)

    assert wait_for(15) { @config.redis_pool.call("GET", PAUSED_MARKER) == "1" },
      "promotion worker did not reach the transfer step"
    Process.kill("KILL", pid)
    Process.wait(pid)
    pid = nil

    assert_equal [raw], zmembers(PLANNED), "a timer killed before the transfer lost the due job"
    assert_equal 1, SolidJobs::Timer.new(@config).enqueue_due
    assert_equal ["killed"], ready_ids
    assert_integrity(["killed"])
  ensure
    if pid
      Process.kill("KILL", pid) rescue nil
      Process.wait(pid) rescue nil
    end
  end

  # B8
  def test_barrier_left_by_an_interrupted_promoter_delays_reservation_until_expiry
    plan(envelope("barrier-left"))
    override_singleton_method(SolidJobs::PublicationBarrier, :release, ->(*) { 0 }) do
      assert_equal 1, SolidJobs::Timer.new(@config).enqueue_due
    end
    barriers = scan_keys("solid_jobs:publication:*")
    assert_equal 1, barriers.size
    assert_operator @config.redis_pool.call("PTTL", barriers.first), :>, 0

    claim = SolidJobs::Claim.new(@config, identity: "host:1:promotion", processor_id: 1)
    assert_nil claim.next
    @config.redis_pool.call("PEXPIRE", barriers.first, 1)
    assert wait_for(2) { @config.redis_pool.call("EXISTS", barriers.first).zero? }
    reserved = claim.next

    refute_nil reserved
    assert_equal "barrier-left", reserved.envelope.fetch("id")
  end

  # B9
  def test_due_job_routed_to_another_backend_is_held_not_migrated
    stub = UnavailablePromotionBackend.new
    install_stub_backend(@config, "elsewhere", stub)
    held = plan(envelope("held", channel: "elsewhere"), score: now - 2)
    plan(envelope("local"), score: now - 1)
    timer = SolidJobs::Timer.new(@config)

    error = capture_error { timer.enqueue_due }

    assert_empty stub.calls, "the scheduler must not migrate due jobs to another backend"
    assert_nil error
    assert_equal [held], zmembers(PLANNED)
    assert_equal ["local"], ready_ids
    blocked = @recorder.payloads("job.promotion_blocked")
    assert_equal 1, blocked.size
    assert_equal "held", blocked.first.fetch(:job_id)
    assert_equal "elsewhere", blocked.first.fetch(:queue)
    assert_equal "stub", blocked.first.fetch(:backend)
    assert_equal PLANNED, blocked.first.fetch(:source)
    assert_match(/HeldTasks/, @log.string)

    timer.enqueue_due

    assert_equal 1, @recorder.payloads("job.promotion_blocked").size, "promotion_blocked is rate limited per job"
    assert_equal [held], zmembers(PLANNED)
  end

  # B10
  def test_destination_key_of_the_wrong_type_writes_nothing
    @config.redis_pool.call("SET", SolidJobs::Keyspace.channel("blocked"), "not a list")
    blocked = plan(envelope("wrong-type", channel: "blocked"), score: now - 2)
    plan(envelope("other-channel"), score: now - 1)

    error = capture_error { SolidJobs::Timer.new(@config).enqueue_due }

    assert_equal [blocked], zmembers(PLANNED), "a failed promotion lost the due job"
    assert_nil error
    assert_equal "not a list", @config.redis_pool.call("GET", SolidJobs::Keyspace.channel("blocked"))
    refute_includes Array(@config.redis_pool.call("SMEMBERS", SolidJobs::Keyspace::CHANNELS)), "blocked"
    assert_empty scan_keys("solid_jobs:publication:*")
    assert_equal ["other-channel"], ready_ids
    assert_match(/WRONGTYPE/, @log.string)
  end

  # B11
  def test_due_jobs_are_promoted_in_score_order
    plan(envelope("second"), score: now - 2)
    plan(envelope("third"), score: now - 1)
    plan(envelope("first"), score: now - 3)

    assert_equal 3, SolidJobs::Timer.new(@config).enqueue_due
    assert_equal %w[first second third], ready_ids
  end

  # B12
  def test_held_due_jobs_are_listed_then_promoted_when_the_routing_returns
    install_stub_backend(@config, "elsewhere", UnavailablePromotionBackend.new)
    plan(envelope("held-planned", channel: "elsewhere"), score: now - 2)
    plan(envelope("held-retry", channel: "elsewhere"), score: now - 1, key: RETRIES)
    plan(envelope("not-yet-due", channel: "elsewhere"), score: now + 3_600)
    timer = SolidJobs::Timer.new(@config)
    capture_error { timer.enqueue_due }

    held = SolidJobs::HeldTasks.new(config: @config).to_a

    assert_equal %w[held-planned held-retry], held.map(&:id).sort
    assert_equal ["elsewhere"], held.map(&:channel).uniq
    assert_equal [:stub], held.map(&:backend).uniq
    assert_equal [PLANNED, RETRIES].sort, held.map(&:source).sort
    assert(held.all? { |task| task.due_at.is_a?(Time) })
    assert_equal 2, SolidJobs::Counters.new(config: @config).held

    @config.channel_backends = {}

    assert_equal 2, timer.enqueue_due
    assert_equal %w[held-planned held-retry], ready_ids("elsewhere").sort
    assert_equal 0, SolidJobs::Counters.new(config: @config).held
    assert_empty SolidJobs::HeldTasks.new(config: @config).to_a
  end

  # B13
  def test_unexpected_recovery_error_does_not_stop_promotion
    plan(envelope("despite-recovery"))
    config = timer_blueprint
    write_lasting_beat(config.identity)

    override_singleton_method(SolidJobs::Recovery, :call, ->(**) { raise "recovery exploded" }) do
      with_beat_interval(0) do
        run_timer(config) do |thread|
          assert wait_for(5) { ready_ids == ["despite-recovery"] }, "due job not promoted while Recovery fails"
          sleep 0.3
          assert thread.alive?, "scheduler thread died"
        end
      end
    end
    assert_equal 1, @log.string.scan(/recovery exploded/).size, @log.string
  end

  # B14
  def test_late_transfer_leaves_a_rescheduled_identical_member_in_place
    raw = plan(envelope("rescheduled"))
    timer = SolidJobs::Timer.new(@config)
    other = SolidJobs::Timer.new(timer_blueprint)
    later = now + 3_600
    before_transfer(timer) do
      other.enqueue_due
      @config.redis_pool.call("ZADD", PLANNED, later, raw)
    end

    timer.enqueue_due

    members = zmembers_with_scores(PLANNED)
    assert_equal [raw], members.map(&:first)
    assert_in_delta later, members.first.last, 0.001
    assert_equal ["rescheduled"], ready_ids
  end

  # B15
  def test_quarantine_catalog_lists_deletes_and_requeues_entries
    broken = JSON.generate(
      "id" => "fix-me", "task" => "RedisResultJob", "channel" => "default", "arguments" => "oops",
    )
    junk = "{not json"
    plan(broken, score: now - 2)
    plan(junk, score: now - 1)
    capture_error { SolidJobs::Timer.new(@config).enqueue_due }

    catalog = SolidJobs::QuarantinedTasks.new(config: @config)
    entries = catalog.to_a

    assert_equal 2, catalog.size
    assert_equal 2, SolidJobs::Counters.new(config: @config).quarantined
    fixable = entries.find { |entry| entry.job_id == "fix-me" }
    assert_equal broken, fixable.raw
    assert_equal "invalid_arguments", fixable.reason
    assert_equal PLANNED, fixable.source
    assert_equal "default", fixable.channel
    assert_equal "RedisResultJob", fixable.task
    assert_kind_of Time, fixable.quarantined_at
    assert_equal broken, catalog[fixable.id].raw
    report = SolidJobs::IntegrityCheck.call(expected_job_ids: ["fix-me"], config: @config)
    assert_empty report.lost
    assert_equal ["QUARANTINED"], report.states.fetch("fix-me").map { |location| location.fetch(:state) }
    assert_equal 2, report.quarantined.size
    refute report.ok?, "a non-empty quarantine must keep the report red"

    corrected = JSON.parse(broken).merge("arguments" => ["fixed"])
    assert_equal "fix-me", fixable.requeue(corrected)
    junk_entry = entries.find { |entry| entry.raw == junk }
    assert catalog.delete(junk_entry.id)
    refute catalog.delete(junk_entry.id)

    assert_equal ["fix-me"], ready_ids
    assert_equal 0, catalog.size
    assert SolidJobs::IntegrityCheck.call(expected_job_ids: ["fix-me"], config: @config).ok?
  end

  # B16: the deduplication window of a lost promotion reply expires
  def test_unknown_promotion_outcome_past_the_barrier_window_keeps_one_copy
    plan(envelope("window-expired"))

    with_proxy_config(reconnect_attempts: 0) do |proxy, config|
      timer = SolidJobs::Timer.new(config)
      proxy.drop_next_response_for_argument!(transfer_marker)
      assert_kind_of SolidRedis::ConnectionError, capture_error { timer.enqueue_due }
      refute proxy.drop_pending?, "the transfer reply was never dropped"
      scan_keys("solid_jobs:publication:*").each { |key| @config.redis_pool.call("PEXPIRE", key, 1) }
      assert wait_for(2) { scan_keys("solid_jobs:publication:*").empty? }

      assert_equal 0, timer.enqueue_due
    end
    assert_equal ["window-expired"], ready_ids, "past the window the job must stay in READY exactly once"
    assert_empty zmembers(PLANNED)
    assert_empty @recorder.names_for("window-expired")
    assert_match(/outcome unknown.*window-expired/, @log.string)
    assert_integrity(["window-expired"])
  end

  # B17: same Redis keyspace reached through another URL is promoted locally
  def test_redis_backend_alias_of_the_primary_keyspace_is_promoted_locally
    proxy = RedisFaultProxy.new(@redis_config.server_url).start
    @config.backends = {alias: {adapter: :redis, url: proxy.url}}
    @config.channel_backends = {"aliased" => :alias}
    plan(envelope("aliased", channel: "aliased"))

    assert_equal 1, SolidJobs::Timer.new(@config).enqueue_due
    assert_equal ["aliased"], ready_ids("aliased")
    assert_empty zmembers(PLANNED)
    assert_empty @recorder.payloads("job.promotion_blocked")
  ensure
    @config.backends = {}
    proxy&.stop
  end

  # B17: another database of the same server is another keyspace
  def test_redis_backend_on_another_database_is_held
    other = SolidRedis::Config.new(host: "127.0.0.1", port: @redis_config.port, db: 1, timeout: 0.25)
    other_config = blueprint(other)
    other_config.redis_pool.call("FLUSHDB")
    @config.backends = {other_db: {adapter: :redis, url: other.server_url}}
    @config.channel_backends = {"moved" => :other_db}
    raw = plan(envelope("moved", channel: "moved"))

    capture_error { SolidJobs::Timer.new(@config).enqueue_due }

    assert_equal [raw], zmembers(PLANNED), "the scheduler must hold, not migrate, a job routed to another keyspace"
    assert_empty Array(other_config.redis_pool.call("KEYS", "*"))
    assert_equal ["moved"], @recorder.payloads("job.promotion_blocked").map { |payload| payload.fetch(:job_id) }
  ensure
    other_config&.redis_pool&.call("FLUSHDB")
    @config.backends = {}
  end

  # B18: in a running server, the timer runs in the scheduler Ractor
  def test_server_scheduler_ractor_quarantines_and_promotes_due_members
    plan("{not json", score: now - 2)
    plan(envelope("from-scheduler"), score: now - 1)
    config = SolidJobs::Blueprint.new(redis: @redis_config, concurrency: 1)
    config.poll_interval_average = 0.1
    @configs << config

    server = SolidJobs::Conductor.new(config: config).start
    promoted = wait_for(10) { @config.redis_pool.call("GET", "solid-jobs:test-result") == "from-scheduler" }
    server.stop

    assert promoted, "the scheduler Ractor did not promote the due job behind a malformed member"
    assert_empty zmembers(PLANNED)
    assert_equal ["{not json"], quarantined_raw
  ensure
    server&.stop if server&.running?
  end

  # B19: SolidRedis replays a PROMOTE whose reply was lost and the replay gets
  # an error reply, so the error does not tell whether the first call ran. The
  # next tick settles the call.
  def test_lost_promotion_reply_with_a_failed_replay_is_settled_at_the_next_tick
    plan(envelope("replay-refused"))

    with_proxy_config(reconnect_attempts: 1) do |proxy, config|
      timer = SolidJobs::Timer.new(config)
      config.redis_pool.call("PING")
      proxy.drop_next_response_for_argument!(transfer_marker)
      proxy.answer_next_connection_with_error!("LOADING Redis is loading the dataset in memory")

      capture_error { timer.enqueue_due }
      refute proxy.drop_pending?, "the transfer reply was never dropped"
      refute proxy.answer_pending?, "the replay was never answered with an error"
      assert_equal ["replay-refused"], ready_ids, "the first call ran before its reply was lost"
      timer.enqueue_due
    end
    assert_equal %w[job.enqueued job.journaled], @recorder.names_for("replay-refused")
    assert_empty scan_keys("solid_jobs:publication:*"), "the barrier of the promoted job was never released"
    assert_equal ["replay-refused"], ready_ids
    assert_empty zmembers(PLANNED)
    assert_integrity(["replay-refused"])
  end

  # B20: a QUARANTINE whose reply was lost is settled at the next tick
  def test_lost_quarantine_reply_is_settled_at_the_next_tick
    assert_lost_quarantine_reply_settled(reconnect_attempts: 0)
  end

  # B20: the same when the client's replay of the call gets an error reply
  def test_lost_quarantine_reply_with_a_failed_replay_is_settled_at_the_next_tick
    assert_lost_quarantine_reply_settled(
      reconnect_attempts: 1, replay_error: "READONLY You can't write against a read only replica.",
    )
  end

  # B21: a member still in its set shows that the interrupted call did not
  # move it, also when the next tick comes after the 30-second barrier window
  def test_interrupted_call_that_did_not_run_is_settled_after_the_barrier_window
    raw = plan(envelope("late-settlement"))

    with_proxy_config(reconnect_attempts: 0) do |proxy, config|
      timer = SolidJobs::Timer.new(config)
      before_transfer(timer) { proxy.cut! }
      assert_kind_of SolidRedis::ConnectionError, capture_error { timer.enqueue_due }
      assert_equal [raw], zmembers(PLANNED)
      proxy.restore!

      later = SolidJobs::Utilities.monotonic_seconds + 31
      override_singleton_method(SolidJobs::Utilities, :monotonic_seconds, -> { later }) do
        assert_equal 1, timer.enqueue_due
      end
    end
    refute_match(/outcome unknown/, @log.string)
    assert_equal ["late-settlement"], ready_ids
    assert_equal %w[job.enqueued job.journaled], @recorder.names_for("late-settlement")
    assert_integrity(["late-settlement"])
  end

  # B22 (guard): a quarantine call refused because the quarantine hash has
  # another type is settled without blocking the promotion of other jobs
  def test_quarantine_hash_of_another_type_does_not_block_later_ticks
    @config.redis_pool.call("SET", QUARANTINE_RAW, "not a hash")
    plan("{not json")
    plan(envelope("first-tick"))
    timer = SolidJobs::Timer.new(@config)

    assert_equal 1, timer.enqueue_due
    plan(envelope("second-tick"))
    assert_equal 1, timer.enqueue_due

    assert_equal %w[first-tick second-tick], ready_ids
    assert_equal ["{not json"], zmembers(PLANNED)
    assert_equal "not a hash", @config.redis_pool.call("GET", QUARANTINE_RAW)
    assert_match(/WRONGTYPE SolidJobs quarantine/, @log.string)
    refute_match(/outcome unknown/, @log.string, "a key of another type shows that the call did not run")
    assert_empty @recorder.payloads("job.quarantined")
  end

  # B23: an ACL that lists the keys of 0.6.0 refuses QUARANTINE and the check
  # of its outcome at every tick. Valid jobs of both sets are still promoted.
  def test_persistently_refused_quarantine_checks_do_not_stop_promotion
    timer_acl("+@all", WITHOUT_QUARANTINE_KEYS)
    malformed = {RETRIES => "{retrying", PLANNED => "{planned"}
    malformed.each { |key, raw| plan(raw, score: now - 10, key: key) }
    timer = SolidJobs::Timer.new(timer_blueprint(timer_redis))

    valid = Array.new(5) do |tick|
      ids = ["retry-#{tick}", "planned-#{tick}"]
      plan(envelope(ids.first), key: RETRIES)
      plan(envelope(ids.last))

      assert_equal 2, timer.enqueue_due, "tick #{tick} did not promote the valid jobs"
      assert_equal 2, unconfirmed(timer).size, "the records of refused calls accumulate"
      ids
    end.flatten

    assert_equal valid, ready_ids
    valid.each { |id| assert_equal %w[job.enqueued job.journaled], @recorder.names_for(id) }
    assert_empty scan_keys("solid_jobs:publication:*")
    malformed.each { |key, raw| assert_equal [raw], zmembers(key) }
    assert_empty quarantined_raw
    assert_empty @recorder.payloads("job.quarantined")
    assert_integrity(valid)

    warnings = ->(key) { @log.string.scan(/quarantine outcome unknown .* from #{key}: .*NOPERM/).size }
    assert_equal [1, 1], malformed.keys.map(&warnings), "one warning per set and minute"
    later = SolidJobs::Utilities.monotonic_seconds + 61
    override_singleton_method(SolidJobs::Utilities, :monotonic_seconds, -> { later }) { timer.enqueue_due }
    assert_equal [2, 2], malformed.keys.map(&warnings), "the warning is repeated while the refusal lasts"
  end

  # B23, in the scheduler loop
  def test_scheduler_loop_keeps_promoting_after_a_refused_quarantine_check
    timer_acl("+@all", WITHOUT_QUARANTINE_KEYS)
    plan("{not json", score: now - 10)

    run_timer(timer_blueprint(timer_redis)) do |thread|
      assert wait_for(5) { @log.string.match?(/outcome unknown|promotion failed/) }, "no check was refused"
      plan(envelope("after-refusal"))
      assert wait_for(5) { ready_ids == ["after-refusal"] }, "due job not promoted after a refused check"
      assert thread.alive?, "scheduler thread died"
    end
    refute_match(/promotion failed/, @log.string)
  end

  # B24: Redis refuses the check of a promotion that ran. Its record is
  # dropped; the job is in READY once and can be reserved after its barrier.
  def test_committed_promotion_with_a_refused_check_stays_executable
    timer_acl("+@all", "~solid_jobs:*")
    plan(envelope("committed"))

    with_proxy_config(reconnect_attempts: 0, **TIMER_USER) do |proxy, config|
      timer = SolidJobs::Timer.new(config)
      proxy.drop_next_response_for_argument!(transfer_marker)
      assert_kind_of SolidRedis::ConnectionError, capture_error { timer.enqueue_due }
      refute proxy.drop_pending?, "the transfer reply was never dropped"
      timer_acl("-get")
      plan(envelope("next"))

      assert_equal 1, timer.enqueue_due, "the refused check stopped the promotion of the next job"
      assert_empty unconfirmed(timer)
      timer_acl("+get")
      assert_equal 0, timer.enqueue_due
    end
    assert_match(/promotion outcome unknown for job committed .*NOPERM/, @log.string)
    assert_equal %w[committed next], ready_ids
    assert_empty zmembers(PLANNED)
    assert_empty @recorder.names_for("committed")
    assert_equal %w[job.enqueued job.journaled], @recorder.names_for("next")
    assert_reservable_only_after_its_barrier("committed")
    assert_integrity(%w[committed next])
  end

  # B24: the same for a quarantine that ran: its entry is kept and listed
  def test_committed_quarantine_with_a_refused_check_keeps_its_entry
    timer_acl("+@all", "~solid_jobs:*")
    plan("{not json")
    @config.redis_pool.call("SCRIPT", "LOAD", SolidJobs::Timer::QUARANTINE)

    with_proxy_config(reconnect_attempts: 0, **TIMER_USER) do |proxy, config|
      timer = SolidJobs::Timer.new(config)
      proxy.drop_next_response_for_argument!(SolidJobs::Timer::QUARANTINE_SHA)
      assert_kind_of SolidRedis::ConnectionError, capture_error { timer.enqueue_due }
      refute proxy.drop_pending?, "the quarantine reply was never dropped"
      timer_acl("-hexists")
      plan(envelope("next"))

      assert_equal 1, timer.enqueue_due, "the refused check stopped the promotion of the next job"
      assert_empty unconfirmed(timer)
    end
    assert_match(/quarantine outcome unknown .*NOPERM/, @log.string)
    assert_equal ["{not json"], SolidJobs::QuarantinedTasks.new(config: @config).map(&:raw)
    assert_empty zmembers(PLANNED)
    assert_empty @recorder.payloads("job.quarantined")
    assert_equal ["next"], ready_ids
  end

  # B25: checks refused before and after promotions that ran do not stop
  # these from being confirmed, once
  def test_refused_checks_do_not_stop_the_settlement_of_other_records
    timer_acl("+@all", WITHOUT_QUARANTINE_KEYS)
    plan("{retrying", score: now - 4, key: RETRIES)
    plan(envelope("from-retries"), score: now - 3, key: RETRIES)
    plan(envelope("from-planned"), score: now - 2)
    plan("{planned", score: now - 1)
    promotion = SolidJobs::Timer::Unconfirmed
    quarantine = SolidJobs::Timer::UnconfirmedQuarantine

    with_proxy_config(reconnect_attempts: 1, **TIMER_USER) do |proxy, config|
      timer = SolidJobs::Timer.new(config)
      lose_transfer_replies(timer, proxy, times: 2)
      assert_equal 0, timer.enqueue_due
      assert_equal [quarantine, promotion, promotion, quarantine], unconfirmed(timer).map(&:class)
      assert_empty @recorder.events

      assert_equal 2, timer.enqueue_due, "a refused check stopped the settlement of the other records"
      2.times { assert_equal 0, timer.enqueue_due }
    end
    %w[from-retries from-planned].each do |id|
      assert_equal %w[job.enqueued job.journaled], @recorder.names_for(id)
    end
    assert_equal %w[from-retries from-planned], ready_ids
    assert_empty scan_keys("solid_jobs:publication:*"), "a confirmed promotion kept its barrier"
    assert_integrity(%w[from-retries from-planned])
  end

  # B26: PROMOTE and the first command of its check (GET) are refused at
  # every tick, until the ACL is repaired
  def test_refused_promotions_are_promoted_once_after_the_acl_is_repaired
    assert_refused_promotions_promoted_once_after_repair("resetkeys", "~solid_jobs:[^p]*", "~#{PLANNED}")
  end

  # B26: the same when the second command of the check (ZSCORE) is refused
  def test_refused_member_checks_are_promoted_once_after_the_acl_is_repaired
    assert_refused_promotions_promoted_once_after_repair("-zscore")
  end

  # B27: more refused members than one tick skips. The records stay bounded,
  # and the valid jobs behind these members are still promoted.
  def test_unconfirmed_records_stay_bounded_beyond_the_skip_limit
    timer_acl("+@all", WITHOUT_QUARANTINE_KEYS)
    limit = SolidJobs::Timer::SKIP_LIMIT
    first = now - 5_000
    @config.redis_pool.pipelined do |pipeline|
      [RETRIES, PLANNED].each do |key|
        (limit + 50).times { |index| pipeline.call("ZADD", key, first + index, "{#{index}") }
      end
    end
    plan(envelope("behind-retries"), key: RETRIES)
    plan(envelope("behind-planned"))
    timer = SolidJobs::Timer.new(timer_blueprint(timer_redis))

    ticks = Array.new(4) { [timer.enqueue_due, unconfirmed(timer).size] }

    assert_equal [[0, 2 * limit], [2, 100], [0, 2 * limit], [0, 100]], ticks
    assert_equal %w[behind-retries behind-planned], ready_ids
    %w[behind-retries behind-planned].each do |id|
      assert_equal %w[job.enqueued job.journaled], @recorder.names_for(id)
    end
  end

  # B28: a connection error during the settlement ends the tick. It keeps the
  # record being checked and those after it; the refused one before is dropped.
  def test_connection_error_during_the_settlement_keeps_the_records
    assert_records_kept_after(SolidRedis::ConnectionError) { |proxy| proxy.cut! }
  end

  # B28: the same for a protocol error (a reply that is not RESP)
  def test_protocol_error_during_the_settlement_keeps_the_records
    assert_records_kept_after(SolidRedis::ProtocolError) do |proxy|
      proxy.cut!
      proxy.restore!
      proxy.answer_next_connection_with!("?\r\n")
    end
  end

  # B29: Redis refuses the probe key that compares the keyspace of a backend
  # with the primary one. The due jobs of that backend are held, in both sets;
  # every other due job is promoted, at every tick.
  def test_refused_keyspace_probe_holds_only_the_jobs_of_that_backend
    timer_acl("+@all", *WITHOUT_PROBE_KEYS)
    assert_only_aliased_jobs_held_until_repair(primary: timer_redis)
  end

  # B29, with the refusal on the Redis user of the backend
  def test_refused_keyspace_probe_read_holds_only_the_jobs_of_that_backend
    timer_acl("+@all", *WITHOUT_PROBE_KEYS)
    assert_only_aliased_jobs_held_until_repair(primary: @redis_config, credentials: TIMER_USER.values.join(":") + "@")
  end

  # B29: a connection error during the comparison is not a refusal. It ends
  # the tick, the job is not held, and the next tick promotes it.
  def test_connection_error_during_the_keyspace_probe_holds_no_job
    plan(envelope("aliased", channel: "aliased"))

    with_proxy_config(reconnect_attempts: 0) do |proxy, config|
      config.backends = {alias: {adapter: :redis, url: @redis_config.server_url}}
      config.channel_backends = {"aliased" => :alias}
      timer = SolidJobs::Timer.new(config)
      before_command(config, "SET") { proxy.cut! }

      assert_kind_of SolidRedis::ConnectionError, capture_error { timer.enqueue_due }
      proxy.restore!
      assert_equal 1, timer.enqueue_due
    end
    assert_equal ["aliased"], ready_ids("aliased")
    assert_equal %w[job.enqueued job.journaled], @recorder.names_for("aliased")
    assert_empty scan_keys("solid_jobs:probe:*")
  end

  private

  def assert_only_aliased_jobs_held_until_repair(primary:, credentials: "")
    proxy = RedisFaultProxy.new(@redis_config.server_url).start
    config = timer_blueprint(primary)
    config.backends = {alias: {adapter: :redis, url: proxy.url.sub("://", "://#{credentials}")}}
    config.channel_backends = {"aliased" => :alias}
    in_doubt = {RETRIES => "retry-in-doubt", PLANNED => "planned-in-doubt"}
    in_doubt.each { |key, id| plan(envelope(id, channel: "aliased"), score: now - 100, key: key) }
    timer = SolidJobs::Timer.new(config)

    valid = Array.new(3) do |tick|
      ids = ["retry-#{tick}", "planned-#{tick}"]
      plan(envelope(ids.first), key: RETRIES)
      plan(envelope(ids.last))

      assert_equal 2, timer.enqueue_due, "tick #{tick} did not promote the valid jobs"
      ids
    end.flatten

    assert_equal valid, ready_ids
    assert_empty ready_raw("aliased")
    in_doubt.each_key { |key| assert_equal 1, zmembers(key).size }
    assert_equal in_doubt.values, @recorder.payloads("job.promotion_blocked").map { |payload| payload.fetch(:job_id) }
    assert_equal 1, @log.string.scan(/could not compare the keyspace of Redis backend alias .*NOPERM/).size
    assert_empty scan_keys("solid_jobs:probe:*")
    assert_empty unconfirmed(timer)

    timer_acl("~solid_jobs:*")
    assert_equal 0, timer.enqueue_due, "the result of the comparison is kept for 30 seconds"
    later = SolidJobs::Utilities.monotonic_seconds + 31
    override_singleton_method(SolidJobs::Utilities, :monotonic_seconds, -> { later }) do
      assert_equal 2, timer.enqueue_due, "the keyspaces are compared again after 30 seconds"
    end
    assert_equal in_doubt.values, ready_ids("aliased")
    valid.each { |id| assert_equal %w[job.enqueued job.journaled], @recorder.names_for(id) }
    in_doubt.each_value do |id|
      assert_equal %w[job.promotion_blocked job.enqueued job.journaled], @recorder.names_for(id)
    end
    assert_integrity(valid + in_doubt.values)
  ensure
    proxy&.stop
  end

  def assert_lost_quarantine_reply_settled(reconnect_attempts:, replay_error: nil)
    plan("{not json")
    @config.redis_pool.call("SCRIPT", "LOAD", SolidJobs::Timer::QUARANTINE)

    with_proxy_config(reconnect_attempts: reconnect_attempts) do |proxy, config|
      timer = SolidJobs::Timer.new(config)
      config.redis_pool.call("PING")
      proxy.drop_next_response_for_argument!(SolidJobs::Timer::QUARANTINE_SHA)
      proxy.answer_next_connection_with_error!(replay_error) if replay_error

      capture_error { timer.enqueue_due }
      refute proxy.drop_pending?, "the quarantine reply was never dropped"
      refute proxy.answer_pending?, "the replay was never answered with an error"
      assert_equal ["{not json"], quarantined_raw, "the first call ran before its reply was lost"
      timer.enqueue_due
    end
    events = @recorder.payloads("job.quarantined")
    assert_equal ["invalid_json"], events.map { |payload| payload.fetch(:reason) }
    assert_equal quarantine_metadata.map(&:first), events.map { |payload| payload.fetch(:quarantine_id) }
    assert_empty zmembers(PLANNED)
  end

  def assert_refused_promotions_promoted_once_after_repair(*rules)
    timer_acl("+@all", "~solid_jobs:*", *rules)
    retries = Array.new(3) { |index| "retry-#{index}" }
    planned = Array.new(3) { |index| "planned-#{index}" }
    retries.each_with_index { |id, index| plan(envelope(id), score: now - 10 + index, key: RETRIES) }
    planned.each_with_index { |id, index| plan(envelope(id), score: now - 10 + index) }
    timer = SolidJobs::Timer.new(timer_blueprint(timer_redis))

    5.times do
      assert_equal 0, timer.enqueue_due
      assert_equal 6, unconfirmed(timer).size, "the records of refused calls accumulate"
    end
    assert_empty ready_raw
    assert_empty @recorder.events
    [RETRIES, PLANNED].each do |key|
      assert_equal 1, @log.string.scan(/promotion outcome unknown for job .* from #{key}: .*NOPERM/).size
    end
    timer_acl("+@all", "~solid_jobs:*")

    assert_equal 6, timer.enqueue_due
    assert_equal 0, timer.enqueue_due
    assert_empty unconfirmed(timer)
    (retries + planned).each { |id| assert_equal %w[job.enqueued job.journaled], @recorder.names_for(id) }
    assert_equal retries + planned, ready_ids
    assert_integrity(retries + planned)
  end

  def assert_records_kept_after(error_class)
    timer_acl("+@all", WITHOUT_QUARANTINE_KEYS)
    plan("{retrying", key: RETRIES)
    plan(envelope("kept"), score: now - 2)
    plan("{planned", score: now - 1)

    with_proxy_config(reconnect_attempts: 1, **TIMER_USER) do |proxy, config|
      timer = SolidJobs::Timer.new(config)
      lose_transfer_replies(timer, proxy)
      assert_equal 0, timer.enqueue_due
      _refused, *following = unconfirmed(timer)
      assert_equal 2, following.size
      before_command(config, "GET") { yield proxy }

      assert_kind_of error_class, capture_error { timer.enqueue_due }
      refute proxy.answer_pending?
      assert_equal following, unconfirmed(timer), "a transport error dropped an unconfirmed record"
      assert_empty @recorder.events

      proxy.restore!
      assert_equal 1, timer.enqueue_due
      assert_equal 0, timer.enqueue_due
    end
    assert_equal %w[job.enqueued job.journaled], @recorder.names_for("kept")
    assert_equal ["kept"], ready_ids
    assert_empty scan_keys("solid_jobs:publication:*")
    assert_integrity(["kept"])
  end

  # The barrier of a dropped record still holds its job back, then expires.
  def assert_reservable_only_after_its_barrier(id)
    ready = ready_raw.map { |raw| JSON.parse(raw) }.find { |job| job.fetch("id") == id }
    barrier = SolidJobs::Keyspace.publication(ready.fetch(SolidJobs::PublicationBarrier::FIELD))
    assert_includes 1..SolidJobs::PublicationBarrier::TIMEOUT_MS, @config.redis_pool.call("PTTL", barrier)
    claims = Array.new(ready_raw.size) { |index| SolidJobs::Claim.new(@config, identity: "host:1:promotion", processor_id: index) }
    taken = claims.map { |claim| claim.next&.envelope&.fetch("id") }
    refute_includes taken, id, "reservable before the expiry of its barrier"
    assert_nil taken.last, "the other jobs do not wait for this barrier"

    @config.redis_pool.call("PEXPIRE", barrier, 1)
    assert wait_for(2) { @config.redis_pool.call("EXISTS", barrier).zero? }
    assert_equal id, claims.last.next&.envelope&.fetch("id")
  end

  # Creates the timer's Redis user, or changes its rules.
  def timer_acl(*rules)
    username, password = TIMER_USER.values_at(:username, :password)
    @config.redis_pool.call("ACL", "SETUSER", username, "on", ">#{password}", *rules)
  end

  def timer_redis
    SolidRedis::Config.new(url: @redis_config.server_url, timeout: 0.5, **TIMER_USER)
  end

  def unconfirmed(timer)
    timer.instance_variable_get(:@unconfirmed).dup
  end

  def blueprint(redis)
    config = SolidJobs::Blueprint.new(redis: redis, concurrency: 1)
    config.logger = @logger
    config.instrumenter = @recorder
    @configs << config
    config
  end

  def timer_blueprint(redis = @redis_config)
    config = blueprint(redis)
    config.poll_interval_average = 0.05
    config
  end

  def now
    Time.now.to_f
  end

  def envelope(id, channel: "default")
    {
      "id" => id,
      "task" => "RedisResultJob",
      "channel" => channel,
      "arguments" => [id],
      "max_failures" => 0,
      "created_ms" => 1,
    }
  end

  def plan(member, score: now - 1, key: PLANNED)
    raw = member.is_a?(String) ? member : JSON.generate(member)
    @config.redis_pool.call("ZADD", key, score, raw)
    raw
  end

  def zmembers(key)
    Array(@config.redis_pool.call("ZRANGE", key, 0, -1))
  end

  def zmembers_with_scores(key)
    Array(@config.redis_pool.call("ZRANGE", key, 0, -1, "WITHSCORES")).each_slice(2).map do |raw, score|
      [raw, Float(score)]
    end
  end

  def ready_raw(channel = "default")
    Array(@config.redis_pool.call("LRANGE", SolidJobs::Keyspace.channel(channel), 0, -1)).reverse
  end

  def ready_ids(channel = "default")
    ready_raw(channel).map { |raw| JSON.parse(raw).fetch("id") }
  end

  def quarantined_raw
    Array(@config.redis_pool.call("HVALS", QUARANTINE_RAW))
  end

  def quarantine_metadata
    Array(@config.redis_pool.call("HGETALL", QUARANTINE_META)).each_slice(2).map do |id, raw|
      [id, JSON.parse(raw)]
    end
  end

  def scan_keys(pattern)
    cursor = "0"
    keys = []
    loop do
      cursor, found = @config.redis_pool.call("SCAN", cursor, "MATCH", pattern)
      keys.concat(found)
      break if cursor == "0"
    end
    keys
  end

  def assert_integrity(expected_ids)
    report = SolidJobs::IntegrityCheck.call(expected_job_ids: expected_ids, config: @config)
    assert_empty report.lost, "lost jobs: #{report.lost.inspect}"
    assert_empty report.duplicates, "duplicated jobs: #{report.duplicates.inspect}"
  end

  def capture_error
    yield
    nil
  rescue StandardError => error
    error
  end

  def wait_for(timeout)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout
    loop do
      return true if yield
      return false if Process.clock_gettime(Process::CLOCK_MONOTONIC) >= deadline

      sleep 0.01
    end
  end

  def run_timer(config)
    stop = false
    timer = SolidJobs::Timer.new(config)
    thread = Thread.new { timer.run(stop: -> { stop }) }
    thread.report_on_exception = false
    yield thread
  ensure
    stop = true
    begin
      thread&.join(5)
    rescue StandardError
      nil
    end
  end

  def with_proxy_config(reconnect_attempts:, **options)
    proxy = RedisFaultProxy.new(@redis_config.server_url).start
    redis = SolidRedis::Config.new(url: proxy.url, timeout: 0.5, reconnect_attempts: reconnect_attempts, **options)
    yield proxy, timer_blueprint(redis)
  ensure
    proxy&.stop
  end

  # The next transfers run, but their replies are lost and the client's
  # replays get an error reply, so their outcome is left to the next tick.
  def lose_transfer_replies(timer, proxy, times: 1)
    marker = transfer_marker
    before_transfer(timer, times: times) do
      proxy.drop_next_response_for_argument!(marker)
      proxy.answer_next_connection_with_error!("LOADING Redis is loading the dataset in memory")
    end
  end

  # Runs the hook once, just before this configuration sends +command+.
  def before_command(config, command, &hook)
    fired = false
    config.redis_pool.singleton_class.prepend(
      Module.new do
        define_method(:call) do |*arguments|
          if !fired && arguments.first == command
            fired = true
            hook.call
          end
          super(*arguments)
        end
      end,
    )
  end

  # Runs the hook just before the timer moves each of the next +times+ due
  # jobs: at Timer#promote after the fix, at the timer's
  # Publisher#persist_redis on HEAD (after its destructive POP_DUE). Only
  # this instance is affected.
  def before_transfer(timer, times: 1, &hook)
    target, seam = if timer.respond_to?(:promote, true)
      [timer, :promote]
    else
      [timer.instance_variable_get(:@publisher), :persist_redis]
    end
    remaining = times
    target.singleton_class.prepend(
      Module.new do
        define_method(seam) do |*arguments, **options, &block|
          if remaining.positive?
            remaining -= 1
            hook.call
          end
          super(*arguments, **options, &block)
        end
      end,
    )
  end

  # The request whose reply B5 and B16 drop: the PROMOTE script after the fix
  # (preloaded, so that EVALSHA runs it), the POP_DUE of PLANNED on HEAD.
  def transfer_marker
    return SolidJobs::Keyspace::PLANNED unless defined?(SolidJobs::Timer::PROMOTE_SHA)

    @config.redis_pool.call("SCRIPT", "LOAD", SolidJobs::Timer::PROMOTE)
    SolidJobs::Timer::PROMOTE_SHA
  end

  def override_singleton_method(object, name, implementation)
    singleton = object.singleton_class
    original = singleton.instance_method(name) if singleton.method_defined?(name, false)
    singleton.send(:remove_method, name) if original
    singleton.send(:define_method, name, &implementation)
    yield
  ensure
    singleton.send(:remove_method, name)
    singleton.send(:define_method, name, original) if original
  end

  def install_stub_backend(config, channel, backend)
    config.channel_backends = {channel => :stub}
    config.instance_variable_get(:@backend_adapters)[:stub] = backend
  end
end
