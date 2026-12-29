# frozen_string_literal: true

require_relative "test_helper"
require_relative "support/redis_test_server"
require "json"
require "logger"
require "stringio"

class ClaimedCountJob
  include SolidJobs::Task

  RUNS = "solid-jobs:claimed-runs"

  def execute_task(*)
    SolidJobs.config.redis_pool.call("INCR", RUNS)
  end
end

# How an Engine takes a job: from a channel that also holds something else than
# jobs, after a call that Redis has run too late, and while its channels are
# paused. IDs refer to docs/specs/solidjobs-0.6.1/IMPLEMENTATION-PLAN.md.
class ClaimTest < Minitest::Test
  CHANNEL = SolidJobs::Keyspace.channel("default")
  CLAIMED = SolidJobs::Keyspace.claimed("host:1:x", 0)
  CLAIMS = SolidJobs::Keyspace.claims("host:1:x")

  # Another Redis user for the Engine under test.
  ENGINE_USER = {username: "engine", password: "secret"}.freeze

  # What a channel can hold instead of a job, with the reason given in the
  # quarantine. Redis and Ruby do not refuse the same JSON: Ruby stops at 100
  # nested levels, and Redis does not read half of a surrogate pair.
  UNREADABLE = {
    "{broken" => "invalid_json",
    "\xFF\xFE" => "invalid_json",
    '{"id":"half","task":"ClaimedCountJob","arguments":["\ud800"]}' => "invalid_json",
    '{"id":"deep","task":"ClaimedCountJob","arguments":%s1%s}' % ["[" * 101, "]" * 101] => "invalid_json",
    "[]" => "not_an_object",
    "null" => "not_an_object",
    '"text"' => "not_an_object",
    '{"task":"ClaimedCountJob","arguments":[]}' => "missing_id",
    '{"id":null,"task":"ClaimedCountJob","arguments":[]}' => "missing_id",
    '{"id":["list"],"task":"ClaimedCountJob","arguments":[]}' => "missing_id",
  }.transform_keys(&:b).freeze

  def setup
    super
    SolidJobs.testing!(:disable)
    @config = SolidJobs::Blueprint.new(redis: RedisTestServer.config, concurrency: 1)
    @config.logger = Logger.new(@log = StringIO.new)
    SolidJobs.use_config(@config)
    redis("FLUSHDB")
  end

  def teardown
    @server&.stop if @server&.running?
    @restricted&.close
    redis("ACL", "DELUSER", ENGINE_USER.fetch(:username))
    @config.close
    super
  end

  # --- Entries that are not jobs (C-7, C-8) ----------------------------------

  # The entry was destroyed, or killed each Engine that met it.
  def test_an_entry_that_is_not_a_job_goes_to_the_quarantine
    UNREADABLE.each_key.with_index { |raw, index| push(raw, job("good-#{index}")) }

    taken = take_all

    assert_equal Array.new(UNREADABLE.size) { |index| "good-#{index}" }, taken
    assert_quarantined(UNREADABLE)
    assert_empty redis("KEYS", "*claim*")
  end

  def test_an_entry_that_is_not_a_job_goes_to_the_quarantine_without_reliable_fetch
    @config.reliable_fetch = false
    UNREADABLE.each_key.with_index { |raw, index| push(raw, job("good-#{index}")) }

    taken = take_all

    assert_equal Array.new(UNREADABLE.size) { |index| "good-#{index}" }, taken
    assert_quarantined(UNREADABLE)
  end

  def test_the_quarantine_of_an_entry_is_announced
    events = record_events
    push('{"task":"ClaimedCountJob","channel":"default","arguments":[]}')
    push("{broken", "{broken", "{broken")

    take_all

    announced = events.filter_map { |name, payload| payload if name == "job.quarantined" }
    assert_equal %w[invalid_json invalid_json invalid_json missing_id], announced.map { |payload| payload.fetch(:reason) }.sort
    assert_equal [CHANNEL], announced.map { |payload| payload.fetch(:source) }.uniq
    assert_equal 1, @log.string.scan(/to the quarantine/).size, "one warning per minute is enough"
  end

  # A server used to lose one Engine for each job without an ID, until none was
  # left.
  def test_a_server_goes_on_after_a_job_without_an_id
    push(*Array.new(3) { '{"task":"ClaimedCountJob","channel":"default","arguments":[]}' }, job("good"))

    @server = SolidJobs::Conductor.new(config: @config).start
    wait_until(10) { redis("GET", ClaimedCountJob::RUNS) == "1" }

    assert_equal [{processed: 1, failed: 0}], @server.stop
    assert_equal 3, SolidJobs::QuarantinedTasks.new(config: @config).size
  end

  # The quarantine only takes the oldest entry of a list.
  def test_an_entry_that_is_not_a_job_waits_behind_the_jobs_of_a_publication
    push(job("waiting", SolidJobs::PublicationBarrier::FIELD => "unfinished"), "{broken", job("next"))
    redis("SET", "#{SolidJobs::Keyspace::PUBLICATION_PREFIX}unfinished", "owner", "PX", SolidJobs::PublicationBarrier::TIMEOUT_MS)

    assert_equal ["next"], take_all
    assert_equal 0, SolidJobs::QuarantinedTasks.new(config: @config).size
    redis("DEL", "#{SolidJobs::Keyspace::PUBLICATION_PREFIX}unfinished")

    assert_equal ["waiting"], take_all
    assert_quarantined("{broken" => "invalid_json")
  end

  # --- An entry whose quarantine is refused (N-08) ---------------------------

  # An ACL that lists the keys of 0.6.0 refuses the quarantine until somebody
  # corrects it. The jobs behind the entry do not wait for that.
  def test_a_refused_quarantine_does_not_stop_the_jobs_of_the_channel
    deep = UNREADABLE.keys.find { |raw| raw.include?("deep") }
    {true => ["{broken", deep], false => ["{broken", "[]"]}.each do |reliable, entries|
      redis("FLUSHDB")
      push(entries.first, job("first"), entries.last, job("second"))
      @log.truncate(0)
      claims = claimer(without_quarantine(reliable_fetch: reliable))

      assert_equal %w[first second], take(claims, calls: 6)

      assert_equal entries.sort, redis("LRANGE", CHANNEL, 0, -1).sort, "the entries have to stay in their channel"
      assert_empty redis("KEYS", "*claim*")
      assert_equal 1, @log.string.scan(/could not move an entry .* NOPERM/).size, "one error per minute is enough"

      redis("ACL", "SETUSER", ENGINE_USER.fetch(:username), "~*")
      assert_empty take(claims, calls: 4)
      assert_quarantined(entries.to_h { |raw| [raw, SolidJobs::Quarantine.reason(raw)] })
      assert_equal 0, redis("LLEN", CHANNEL)
    end
  end

  def test_a_refused_quarantine_does_not_hide_the_other_channels
    [true, false].each do |reliable|
      redis("FLUSHDB")
      redis("LPUSH", SolidJobs::Keyspace.channel("urgent"), "{broken")
      push(job("first"), job("second"))
      config = without_quarantine(reliable_fetch: reliable, channels: %w[urgent default], channel_order: :priority)

      assert_equal %w[first second], take(claimer(config), calls: 2)
    end
  end

  # --- A reservation that Redis runs late (N-07, C-22) -----------------------

  # The Engine gave up waiting, and has taken a job meanwhile. A second one
  # would hide the first: its completion was refused, and nobody ran the other
  # one before the end of the server.
  def test_a_late_reservation_takes_nothing_while_the_engine_has_a_job
    push(job("first"), job("second"))
    claims = claimer
    first = claims.next

    assert_equal 0, late_reservation

    assert first.complete, "the first reservation was replaced"
    assert_equal ["second"], take_all(claims)
    assert_empty redis("KEYS", "*claim*")
  end

  # Redis runs it between two jobs: the Engine takes this job next.
  def test_a_late_reservation_is_taken_over_by_its_engine
    events = record_events
    push(job("first"), job("second"))
    claims = claimer
    claims.next.complete
    late_reservation

    second = claims.next

    assert_equal "second", second.envelope.fetch("id")
    assert_equal ["late-token", 1], [second.claim_token, second.attempt]
    reserved = events.filter_map { |name, payload| payload if name == "job.reserved" }
    assert_equal [["first", 1], ["second", 1]], reserved.map { |payload| payload.values_at(:job_id, :attempt) }
    assert second.complete
    assert_empty redis("KEYS", "*claim*")
  end

  # A program that uses the backend without an Engine can ask too early.
  # The scripts look at the text of a claim first. Another program can write it
  # with other spaces.
  def test_a_claim_is_found_whatever_its_spaces
    %i[complete requeue].each do |settle|
      push(job("job"))
      claim = SolidJobs::Claim.new(@config, identity: "host:1:spaces", processor_id: 0).next
      metadata = JSON.parse(redis("HGET", claim.claims_key, "0"))
      redis("HSET", claim.claims_key, "0", JSON.generate(metadata, space: " "))

      assert claim.public_send(settle)
      assert_empty redis("KEYS", "solid_jobs:node:*")
    end
  end

  def test_the_redis_backend_gives_no_second_job_before_the_end_of_the_first
    push(job("first"), job("second"))
    backend = SolidJobs::Backends::Redis.new(config: @config)
    first = backend.claim("default")

    assert_nil backend.claim("default")

    assert backend.ack(first), "the first reservation was replaced"
    assert_equal "second", backend.claim("default").envelope.fetch("id")
  ensure
    backend.close
  end

  # --- Keys of another type (C-12) -------------------------------------------

  def test_a_job_stays_in_its_channel_when_redis_cannot_store_its_reservation
    [CLAIMED, CLAIMS, SolidJobs::Keyspace::ATTEMPTS].each do |key|
      redis("FLUSHDB")
      push(job("kept"))
      redis("SET", key, "neither a list nor a hash")

      assert_raises(SolidRedis::CommandError, key) { claimer.next }

      assert_equal [job("kept")], redis("LRANGE", CHANNEL, 0, -1), key
      assert_equal key == CLAIMED ? 1 : 0, redis("EXISTS", CLAIMED), key
    end
  end

  # --- Paused channels (C01) -------------------------------------------------

  # The result of the pause was taken for a job, which ended the Engine.
  def test_an_engine_whose_channels_are_all_paused_takes_nothing
    redis("SADD", SolidJobs::Keyspace::PAUSED_CHANNELS, "default")
    push(job("waiting"))
    claims = claimer

    assert_nil claims.next
    redis("DEL", SolidJobs::Keyspace::PAUSED_CHANNELS)
    claims.instance_variable_set(:@paused_refresh_at, 0.0) # instead of 5 seconds

    assert_equal ["waiting"], take_all(claims)
  end

  def test_a_server_goes_on_when_its_channels_are_resumed
    redis("SADD", SolidJobs::Keyspace::PAUSED_CHANNELS, "default")
    push(job("waiting"))
    @server = SolidJobs::Conductor.new(config: @config).start
    sleep 0.5
    assert_nil redis("GET", ClaimedCountJob::RUNS)
    redis("DEL", SolidJobs::Keyspace::PAUSED_CHANNELS)

    wait_until(15) { redis("GET", ClaimedCountJob::RUNS) == "1" }

    assert_equal [{processed: 1, failed: 0}], @server.stop
  end

  private

  def redis(*command)
    @config.redis_pool.call(*command)
  end

  def job(id, more = {})
    JSON.generate({"id" => id, "task" => "ClaimedCountJob", "arguments" => [], "channel" => "default"}.merge(more))
  end

  # The first one is the oldest one.
  def push(*entries)
    redis("LPUSH", CHANNEL, *entries)
  end

  def claimer(config = @config)
    SolidJobs::Claim.new(config, identity: "host:1:x", processor_id: 0)
  end

  # The same Redis, with a user that has no right to the quarantine.
  def without_quarantine(**settings)
    redis(
      "ACL", "SETUSER", ENGINE_USER.fetch(:username), "reset", "on", ">#{ENGINE_USER.fetch(:password)}",
      "+@all", "~solid_jobs:[^q]*",
    )
    server = RedisTestServer.config
    @restricted&.close
    @restricted = SolidJobs::Blueprint.new(
      redis: SolidRedis::Config.new(host: server.host, port: server.port, timeout: 1, **ENGINE_USER), concurrency: 1,
    )
    @restricted.logger = @config.logger
    settings.each { |name, value| @restricted.public_send(:"#{name}=", value) }
    @restricted
  end

  # The IDs of the jobs that some calls give, each one completed at once.
  def take(claims, calls:)
    Array.new(calls) { claims.next&.tap(&:complete)&.envelope&.fetch("id") }.compact
  end

  # Completes all jobs that can be taken, and returns their IDs.
  def take_all(claims = claimer)
    ids = []
    loop do
      waiting = redis("LLEN", CHANNEL)
      claim = claims.next
      if claim
        ids << claim.envelope.fetch("id")
        assert claim.complete
      elsif redis("LLEN", CHANNEL) == waiting
        return ids
      end
    end
  end

  # The call of an Engine that Redis has received long after it was sent.
  def late_reservation
    redis(
      "EVAL", SolidJobs::Claim::RESERVE, 4, CHANNEL, CLAIMED, CLAIMS, SolidJobs::Keyspace::ATTEMPTS,
      "late-token", "host:1:x", 0, Time.now.to_f, SolidJobs::Keyspace::PUBLICATION_PREFIX, 3,
    )
  end

  def assert_quarantined(expected)
    entries = SolidJobs::QuarantinedTasks.new(config: @config).to_a
    assert_equal expected.transform_keys(&:b).sort, entries.map { |entry| [entry.raw.b, entry.reason] }.sort
  end

  def record_events
    [].tap do |events|
      @config.instrumenter = Object.new.tap do |instrumenter|
        instrumenter.define_singleton_method(:instrument) { |name, payload| events << [name, payload] }
      end
    end
  end

  def wait_until(timeout)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout
    until yield
      raise "condition not reached in #{timeout}s" if Process.clock_gettime(Process::CLOCK_MONOTONIC) >= deadline

      sleep 0.01
    end
  end
end
