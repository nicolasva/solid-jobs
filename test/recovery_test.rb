# frozen_string_literal: true

require_relative "test_helper"
require_relative "support/redis_test_server"
require_relative "support/redis_fault_proxy"
require_relative "support/reliability_test_support"
require "logger"
require "socket"
require "stringio"

class CountedRunJob
  include SolidJobs::Task

  RUNS = "solid-jobs:runs"

  def execute_task(duration)
    SolidJobs.config.redis_pool.call("INCR", RUNS)
    sleep duration
  end
end

# SJ-R-04: Recovery takes back the jobs of a node without a beat. So a server
# must have a beat before one of its Engines can claim a job, and must keep it
# until it stops. IDs R04c and R04f refer to
# docs/specs/solidjobs-0.6.1/IMPLEMENTATION-PLAN.md, J6 to
# docs/specs/solidredis-remediation/RETRY-SEMANTICS.md.
class RecoveryTest < Minitest::Test
  # Another Redis user for the server under test, whose ACL refuses one command.
  SERVER_USER = {username: "server", password: "secret"}.freeze

  def setup
    super
    SolidJobs.testing!(:disable)
    @redis_config = RedisTestServer.config
    @config = blueprint(@redis_config)
    SolidJobs.use_config(@config)
    @config.redis_pool.call("FLUSHDB")
  end

  def teardown
    @server&.stop if @server&.running?
    @config.redis_pool.call("ACL", "DELUSER", SERVER_USER.fetch(:username))
    @others&.each(&:close)
    @config.close
    super
  end

  # R04c: the scheduler looks for abandoned jobs as soon as the server has
  # started. A first beat that comes late must not make it take back a job
  # that this server is running.
  def test_a_server_never_runs_its_own_job_twice_when_its_first_beat_is_late
    proxy = RedisFaultProxy.new(@redis_config.server_url).start
    config = other(SolidRedis::Config.new(url: proxy.url, timeout: 5, reconnect_attempts: 0))
    config.poll_interval_average = 0.05
    publish("CountedRunJob", 0.4)
    proxy.delay_next_request_for_argument!("HLEN", 1.0)

    @server = SolidJobs::Conductor.new(config: config).start
    wait_until(8) { runs.positive? && claimed.empty? && ready.zero? }

    refute proxy.late_request_pending?, "the first beat was not delayed"
    assert_equal 1, runs
  ensure
    @server&.stop if @server&.running?
    proxy&.stop
  end

  # Without a beat, every job that this server runs looks abandoned: it would
  # run again and again.
  def test_a_server_that_cannot_write_its_first_beat_does_not_start
    config = other(restricted("-hlen"))
    config.poll_interval_average = 0.05
    publish("CountedRunJob", 0.4)

    error = failed_start(config)

    refute_nil error, "the server started without a beat"
    assert_match(/NOPERM/, [error, error.cause].compact.map(&:message).join(" "))
    assert_equal 0, runs
    assert_equal 1, ready
  end

  # R04f: the heartbeat boots first. If another component then fails to boot,
  # the node must not stay in the list of live nodes.
  def test_an_aborted_start_leaves_no_node_and_claims_nothing
    config = other(restricted("-ping"))
    publish("CountedRunJob", 0)

    error = failed_start(config)

    refute_nil error, "the start was not aborted"
    assert_empty redis("SMEMBERS", SolidJobs::Keyspace::NODES)
    assert_equal 0, redis("EXISTS", SolidJobs::Keyspace.node(config.identity))
    assert_empty claimed
    assert_equal 1, ready
  end

  # The scheduler of a running server knows that its node is alive, even if
  # its last beat expired: a suspended process, or a blocked heartbeat.
  def test_the_scheduler_never_takes_back_the_jobs_of_its_own_node
    publish("CountedRunJob", 0)
    refute_nil SolidJobs::Claim.new(@config, identity: @config.identity, processor_id: 0).next
    dead = "#{Socket.gethostname}:999999:dead"
    redis("LPUSH", SolidJobs::Keyspace.claimed(dead, 0), envelope("abandoned"))

    run_scheduler_until { ready.positive? }

    assert_equal ["abandoned"], ready_ids
    assert_equal [SolidJobs::Keyspace.claimed(@config.identity, 0)], claimed
  end

  # The guard above only concerns a running server: a start still recovers
  # what a previous server of the same process left behind, here with an Engine
  # that the new server does not have.
  def test_a_start_takes_back_the_jobs_left_by_a_previous_server_of_this_process
    publish("CountedRunJob", 0)
    refute_nil SolidJobs::Claim.new(@config, identity: @config.identity, processor_id: 5).next
    assert_equal 0, ready

    @server = SolidJobs::Conductor.new(config: @config).start
    wait_until(8) { runs.positive? && claimed.empty? }

    assert_equal 1, runs
  end

  # N-02, R04e: a job of a version before 0.5.0, or written by another program,
  # has no publication field. Decoded and encoded again by Redis, its big
  # numbers lose digits and its empty lists become empty objects.
  def test_recovery_gives_a_job_back_byte_for_byte
    payloads = [
      '{"task":"AnyJob","id":"numbers","channel":"default","arguments":[12345678901234567,0.30000000000000004,1.0,1e3]}',
      '{"channel":"default","arguments":[[],{"list":[]},{},null],"task":"AnyJob","id":"empty"}',
      '{ "id": "text", "channel": "default", "task": "AnyJob", "arguments": ["\\u00e9/\\/ \u00e9"] }',
      JSON.generate("id" => "current", "channel" => "default", "task" => "AnyJob", "arguments" => [2**60, []],
                    SolidJobs::PublicationBarrier::FIELD => "0123456789abcdef"),
    ]
    payloads.each_with_index do |payload, index|
      redis("LPUSH", SolidJobs::Keyspace.claimed("#{Socket.gethostname}:999999:dead", index), payload)
    end

    assert_equal payloads.size, SolidJobs::Recovery.call(config: @config).result

    assert_equal payloads.sort, redis("LRANGE", SolidJobs::Keyspace.channel("default"), 0, -1).sort
    assert_empty redis("KEYS", "#{SolidJobs::Keyspace::PUBLICATION_PREFIX}*")
    claims = SolidJobs::Claim.new(@config, identity: "host:1:x", processor_id: 0)
    expected = payloads.to_h { |payload| JSON.parse(payload).values_at("id", "arguments") }
    assert_equal expected, Array.new(payloads.size) { claims.next.tap(&:complete).envelope.values_at("id", "arguments") }.to_h
  end

  # The instrumenter, which can be slow, is only called once the server runs.
  def test_a_silent_beat_writes_the_node_without_an_observation
    observations = []
    @config.instrumenter = Object.new.tap do |instrumenter|
      instrumenter.define_singleton_method(:instrument) { |name, _payload| observations << name }
    end
    heartbeat = SolidJobs::Heartbeat.new(@config, identity: "node-1", started_at: 1.0, concurrency: 1)

    heartbeat.beat(silent: true)

    assert_equal ["node-1"], redis("SMEMBERS", SolidJobs::Keyspace::NODES)
    assert_in_delta Time.now.to_f, Float(redis("HGET", SolidJobs::Keyspace.node("node-1"), "beat")), 5
    assert_operator redis("TTL", SolidJobs::Keyspace.node("node-1")), :>, 0
    assert_empty observations
  end

  def test_a_start_observes_the_process_once
    @config.instrumenter = RedisTelemetryInstrumenter

    @server = SolidJobs::Conductor.new(config: @config).start
    wait_until(5) { observations("process.observed").positive? }
    sleep 0.3

    assert_equal 1, observations("process.observed")
  end

  # J6: such a reply (LOADING after a restart of Redis, for example) must not
  # end the heartbeat of a server that goes on running jobs.
  def test_the_heartbeat_survives_an_error_reply_of_redis
    config = other(restricted("+hlen"))
    with_beat_interval(0.1) do
      @server = SolidJobs::Conductor.new(config: config).start
      wait_until(5) { beat(config).positive? }
      change_acl("-hlen")
      sleep 0.4
      last = beat(config)
      sleep 0.4
      assert_equal last, beat(config), "Redis did not refuse the beat"
      change_acl("+hlen")

      wait_until(5) { beat(config) > last }
      assert_equal [{processed: 0, failed: 0}], @server.stop
    end
  end

  def test_a_stop_succeeds_although_redis_refuses_to_remove_the_node
    @server = SolidJobs::Conductor.new(config: other(restricted("-srem"))).start

    assert_equal [{processed: 0, failed: 0}], @server.stop
  end

  private

  # The heartbeat reads this constant each time, in its Ractor.
  def with_beat_interval(seconds)
    interval = SolidJobs::Heartbeat::INTERVAL
    replace_beat_interval(seconds)
    yield
  ensure
    replace_beat_interval(interval)
  end

  def replace_beat_interval(seconds)
    SolidJobs::Heartbeat.send(:remove_const, :INTERVAL)
    SolidJobs::Heartbeat.const_set(:INTERVAL, seconds)
  end

  def beat(config)
    Float(redis("HGET", SolidJobs::Keyspace.node(config.identity), "beat") || 0)
  end

  def observations(name)
    redis("LRANGE", RedisTelemetryInstrumenter::KEY, 0, -1).count { |raw| JSON.parse(raw).fetch("name") == name }
  end

  def blueprint(redis)
    config = SolidJobs::Blueprint.new(redis: redis, concurrency: 1)
    config.logger = Logger.new(@log = StringIO.new)
    config
  end

  def other(redis)
    config = blueprint(redis)
    (@others ||= []) << config
    config
  end

  # The same Redis, with a user that cannot run one command.
  def restricted(rule)
    change_acl("reset", "on", ">#{SERVER_USER.fetch(:password)}", "~*", "&*", "+@all", rule)
    SolidRedis::Config.new(
      host: @redis_config.host, port: @redis_config.port, timeout: 1, reconnect_attempts: 0, **SERVER_USER,
    )
  end

  def change_acl(*rules)
    redis("ACL", "SETUSER", SERVER_USER.fetch(:username), *rules)
  end

  def redis(*command)
    @config.redis_pool.call(*command)
  end

  def publish(task, *arguments)
    SolidJobs::Publisher.new(config: @config).publish(
      "task" => task, "arguments" => arguments, "channel" => "default", "max_failures" => 0,
    )
  end

  def envelope(id)
    JSON.generate("id" => id, "task" => "CountedRunJob", "arguments" => [0], "channel" => "default")
  end

  def runs
    Integer(redis("GET", CountedRunJob::RUNS) || 0)
  end

  def ready
    redis("LLEN", SolidJobs::Keyspace.channel("default"))
  end

  def ready_ids
    redis("LRANGE", SolidJobs::Keyspace.channel("default"), 0, -1).map { |raw| JSON.parse(raw).fetch("id") }
  end

  def claimed
    redis("KEYS", "#{SolidJobs::Keyspace::PREFIX}:node:*:claimed:*")
  end

  def run_scheduler_until
    @config.poll_interval_average = 0.05
    stop = false
    thread = Thread.new { SolidJobs::Timer.new(@config).run(stop: -> { stop }) }
    wait_until(5) { yield }
    sleep 0.2
  ensure
    stop = true
    thread&.join(5)
  end

  # The error of a start that must fail, or nil if the server started.
  def failed_start(config)
    reported = Thread.report_on_exception
    Thread.report_on_exception = false
    @server = SolidJobs::Conductor.new(config: config).start
    nil
  rescue StandardError => error
    error
  ensure
    Thread.report_on_exception = reported
  end

  def wait_until(timeout)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout
    until yield
      raise "condition not reached in #{timeout}s" if Process.clock_gettime(Process::CLOCK_MONOTONIC) >= deadline

      sleep 0.01
    end
  end
end
