# frozen_string_literal: true

require_relative "test_helper"
require_relative "support/redis_test_server"
require_relative "support/redis_fault_proxy"
require_relative "support/reliability_test_support"
require_relative "support/liveness_test_support"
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
# until it stops. IDs R04a to R04f and C-11 refer to
# docs/specs/solidjobs-0.6.1/IMPLEMENTATION-PLAN.md, J6 to
# docs/specs/solidredis-remediation/RETRY-SEMANTICS.md.
class RecoveryTest < Minitest::Test
  include LivenessTestSupport

  # Another Redis user for the server under test, whose ACL refuses one command.
  SERVER_USER = {username: "server", password: "secret"}.freeze

  # What a claimed list can hold instead of a job, with the reason given in the
  # quarantine.
  UNREADABLE = {
    "{broken" => "invalid_json",
    "\xFF\xFE" => "invalid_json",
    '{"id":"deep","channel":"default","arguments":%s1%s}' % ["[" * 101, "]" * 101] => "invalid_json",
    "[1]" => "not_an_object",
    '{"channel":"default"}' => "missing_id",
    '{"id":"lost"}' => "missing_channel",
  }.transform_keys(&:b).freeze

  # Asked in each test: macOS can change the name of the host during a run.
  def dead = @dead ||= "#{Socket.gethostname}:999999:dead".freeze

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
    claim_of(dead, "abandoned")
    write_lasting_beat

    with_beat_interval(0) do
      run_scheduler do
        wait_until(5) { ready.positive? }
        redis("DEL", SolidJobs::Keyspace.node(@config.identity))
        sleep 0.2
      end
    end

    assert_equal ["abandoned"], ready_ids
    assert_equal [SolidJobs::Keyspace.claimed(@config.identity, 0)], claimed
  end

  # --- Who is gone ----------------------------------------------------------

  # R04b: two containers can have the same host name, and each one only sees its
  # own processes. Such a server was taken for a dead one at once.
  def test_a_server_whose_process_is_not_visible_is_gone_after_three_beats
    claim_of(dead, "job")

    {0 => 0, 14 => 0, 16 => 1}.each do |silence, recovered|
      write_beat(dead, silence: silence)
      assert_equal recovered, recover, "silent for #{silence} s"
    end
    assert_equal ["job"], ready_ids
  end

  def test_a_server_of_this_host_whose_process_runs_is_only_gone_with_its_beat
    running = "#{Socket.gethostname}:#{Process.pid}:running"
    claim_of(running, "job")

    write_beat(running, silence: 59)
    assert_equal 0, recover
    redis("DEL", SolidJobs::Keyspace.node(running))
    assert_equal 1, recover
  end

  # Only Redis measures the silence of a server: a host whose clock was one
  # minute late lost all its jobs.
  def test_the_clocks_of_the_hosts_do_not_matter
    claim_of("other-host:1:late", "late")
    claim_of("other-host:1:early", "early")
    claim_of(dead, "gone")

    write_beat("other-host:1:late", late: 120)
    write_beat("other-host:1:early", late: -120)
    write_beat(dead, silence: 16, late: -120)

    assert_equal 1, recover
    assert_equal ["gone"], ready_ids
  end

  # The connection was cut between the two commands of the first beat.
  def test_a_beat_without_an_expiry_does_not_last_for_ever
    {"other-host:1:recent" => 0, "other-host:1:old" => 61}.each do |identity, silence|
      claim_of(identity, identity)
      redis("HSET", SolidJobs::Keyspace.node(identity), "beat", Time.now.to_f - silence)
    end

    assert_equal 1, recover
    assert_equal ["other-host:1:old"], ready_ids
  end

  # After an outage of Redis that is longer than the life of a beat, all
  # servers look dead. Each one took back the jobs that the others were still
  # running.
  def test_servers_that_were_cut_from_redis_keep_their_jobs
    proxy = RedisFaultProxy.new(@redis_config.server_url).start
    servers = []
    with_beat_interval(0.5) do
      configs = Array.new(2) { behind(proxy) }
      configs.each { |config| servers << SolidJobs::Conductor.new(config: config).start }
      2.times { publish("CountedRunJob", 4) }
      wait_until(5) { runs == 2 }

      proxy.cut!
      sleep 0.3
      configs.each { |config| redis("DEL", SolidJobs::Keyspace.node(config.identity)) }
      proxy.restore!
      wait_until(20) { claimed.empty? && ready.zero? }

      assert_equal 2, runs
      assert_equal 2, servers.flat_map(&:stop).sum { |result| result.fetch(:processed) }
    end
  ensure
    servers.each { |server| server.stop if server.running? }
    proxy.stop
  end

  # The others need the time to beat again, after a start as after an outage.
  def test_a_scheduler_waits_for_three_beats_before_it_judges_the_others
    proxy = RedisFaultProxy.new(@redis_config.server_url).start
    config = behind(proxy)
    write_lasting_beat(config.identity)
    with_beat_interval(0.3) do
      claim_of("other-host:1:dead", "first")
      started = monotonic
      run_scheduler(config) do
        wait_until(5) { ready_ids == ["first"] }
        assert_operator monotonic - started, :>=, 0.9

        proxy.cut!
        wait_until(5) { @log.string.include?("poll failed") }
        claim_of("other-host:1:dead", "second")
        restored = monotonic
        proxy.restore!
        wait_until(5) { ready_ids == %w[first second] }
        assert_operator monotonic - restored, :>=, 0.9
      end
    end
  ensure
    proxy.stop
  end

  # Its own beats do not arrive, so those of the others may not arrive either.
  def test_a_scheduler_without_a_beat_judges_nobody
    claim_of("other-host:1:dead", "abandoned")
    with_beat_interval(0.1) do
      run_scheduler do
        sleep 1
        assert_equal 0, ready
        write_lasting_beat
        wait_until(5) { ready == 1 }
      end
    end
  end

  # N-35: all beats vanish at once when Redis starts again on an old copy, or
  # when its clock jumps. The server whose own beat came back first took back
  # the jobs that the others were still running.
  def test_a_scheduler_gives_a_beat_that_has_vanished_the_time_to_come_back
    alive = "other-host:1:alive"
    claim_of(alive, "running")
    write_beat(alive)
    claim_of(dead, "abandoned")
    write_beat(dead, silence: 16)
    write_lasting_beat
    with_beat_interval(0.5) do
      run_scheduler do
        wait_until(8) { ready == 1 } # it judges the others from now on
        redis("DEL", SolidJobs::Keyspace.node(alive))
        sleep 0.5
        write_beat(alive)
        sleep 1.1
        assert_equal ["abandoned"], ready_ids

        redis("DEL", SolidJobs::Keyspace.node(alive))
        vanished = monotonic
        wait_until(8) { ready == 2 }
        assert_operator monotonic - vanished, :>=, 1.5
      end
    end
  end

  # Another container with the same host name also lives without a process that
  # is visible here.
  def test_a_scheduler_does_not_believe_a_vanished_beat_because_no_process_is_visible
    claim_of(dead, "job")

    assert_equal 0, look
    write_beat(dead, silence: 16)
    assert_equal 1, look
  end

  # The beat of a server that crashes is old before it expires: a scheduler that
  # looks on does not wait any longer. It forgets a server that beats again, and
  # one that has no more jobs.
  def test_a_server_that_was_found_silent_is_gone_with_its_beat
    dead = "other-host:1:dead"
    claim_of(dead, "job")

    [4, 31].each do |last|
      write_beat(dead, silence: 31)
      assert_equal 0, look
      @silent_since.transform_values! { |since| since - 15 }
      write_beat(dead, silence: last)
      assert_equal 0, look
      redis("DEL", SolidJobs::Keyspace.node(dead))
      assert_equal last == 31 ? 1 : 0, look, "silent for #{last} s at last"
    end
    look
    assert_empty @silent_since
  end

  # After an outage, the servers of the other hosts have no beat yet.
  def test_a_start_leaves_the_servers_of_other_hosts_to_its_scheduler
    claim_of("other-host:1:dead", "far")
    claim_of(dead, "near")
    @config.poll_interval_average = 3_600

    @server = SolidJobs::Conductor.new(config: @config).start
    wait_until(8) { runs == 1 && ready.zero? }
    sleep 0.3

    assert_equal 1, runs
    assert_equal ["far"], ids(SolidJobs::Keyspace.claimed("other-host:1:dead", 0))
    assert_equal 1, recover
  end

  # --- What it moves --------------------------------------------------------

  # R04a: the first unreadable entry was destroyed, and stopped the recovery of
  # the others.
  def test_an_unreadable_claim_goes_to_the_quarantine_and_the_others_come_back
    UNREADABLE.each_key.with_index do |raw, index|
      claim_of(dead, "first-#{index}", index)
      redis("LPUSH", SolidJobs::Keyspace.claimed(dead, index), raw)
      claim_of(dead, "last-#{index}", index)
    end

    assert_equal 2 * UNREADABLE.size, recover

    assert_equal %w[first last].product([*0...UNREADABLE.size]).map { |pair| pair.join("-") }.sort, ready_ids.sort
    assert_empty claimed
    entries = SolidJobs::QuarantinedTasks.new(config: @config).to_a
    assert_equal UNREADABLE.sort, entries.map { |entry| [entry.raw.b, entry.reason] }.sort
    assert_match(/moved an entry of \S+ to the quarantine/, @log.string)
  end

  # Redis refuses one of the moves. The job was destroyed, and the server that
  # wanted to recover it did not start.
  def test_a_job_that_redis_refuses_stays_claimed_and_the_others_come_back
    redis("SET", SolidJobs::Keyspace.channel("odd"), "not a list")
    claim_of(dead, "refused", 0, channel: "odd")
    claim_of(dead, "free", 1)

    @server = SolidJobs::Conductor.new(config: @config).start
    wait_until(8) { runs == 1 }

    assert_equal ["refused"], ids(SolidJobs::Keyspace.claimed(dead, 0))
    assert_match(/could not give back the jobs of \S+:claimed:0/, @log.string)
  end

  # A user whose commands are allowed one by one may lack the one that tells how
  # long a node has been silent: the server still starts and runs its jobs.
  def test_a_server_starts_when_redis_refuses_to_judge_the_other_nodes
    claim_of(dead, "left")
    publish("CountedRunJob", 1)

    @server = SolidJobs::Conductor.new(config: other(restricted("-pttl"))).start
    wait_until(8) { runs == 1 }

    assert_equal ["left"], ids(SolidJobs::Keyspace.claimed(dead, 0))
    assert_match(/could not give back the jobs of \S+:dead, they stay there: .*NOPERM/, @log.string)
  end

  # R04d: a server that was only slow goes on, and takes another job while its
  # node is recovered. Its reservation was erased: only the server knew the job,
  # and could not complete it.
  def test_a_reservation_made_during_the_recovery_is_kept
    owner = SolidJobs::Claim.new(@config, identity: "other-host:1:slow", processor_id: 0)
    publish("CountedRunJob", 1)
    first = owner.next
    second = nil
    publish("CountedRunJob", 2)
    on_event("job.recovered") { second ||= owner.next }

    assert_equal 1, recover

    assert_equal [2], second.envelope.fetch("arguments")
    refute first.complete
    assert second.complete, "the reservation was erased"
    assert_equal [first.envelope.fetch("id")], ready_ids
    assert_empty claimed
  end

  # C-11: sent again, the call finds that it has already moved the job. The job
  # had to wait for the end of its barrier.
  def test_a_lost_reply_to_a_restoration_gives_each_job_back_once
    proxy = RedisFaultProxy.new(@redis_config.server_url).start
    config = other(SolidRedis::Config.new(url: proxy.url, timeout: 1, reconnect_attempts: 1))
    recovered = []
    config.instrumenter = instrumenter { |name, payload| recovered << payload.fetch(:job_id) if name == "job.recovered" }
    %w[a b].each { |id| claim_of(dead, id) }
    proxy.drop_next_response_for_argument!(SolidJobs::Recovery::RESTORE_ONE)

    assert_equal 2, SolidJobs::Recovery.call(config: config).result

    refute proxy.drop_pending?
    assert_equal %w[a b], recovered
    assert_equal %w[a b], ready_ids.sort
    assert_empty redis("KEYS", "#{SolidJobs::Keyspace::PUBLICATION_PREFIX}*")
    assert_empty claimed
  ensure
    proxy.stop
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
    payloads.each_with_index { |payload, index| redis("LPUSH", SolidJobs::Keyspace.claimed(dead, index), payload) }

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

  # A job that this server has taken and not finished.
  def claim_of(identity, id, executor = 0, channel: "default")
    redis("LPUSH", SolidJobs::Keyspace.claimed(identity, executor), envelope(id, channel: channel))
  end

  def recover
    SolidJobs::Recovery.call(config: @config).result
  end

  # One look of a scheduler, which remembers since when it finds servers silent.
  def look
    SolidJobs::Recovery.call(config: @config, silent_since: @silent_since ||= {}).result
  end

  # A server that reaches Redis through this proxy.
  def behind(proxy)
    other(SolidRedis::Config.new(url: proxy.url, timeout: 1, reconnect_attempts: 0)).tap do |config|
      config.poll_interval_average = 0.05
    end
  end

  def instrumenter(&block)
    Object.new.tap { |object| object.define_singleton_method(:instrument, &block) }
  end

  def on_event(expected)
    @config.instrumenter = instrumenter { |name, _payload| yield if name == expected }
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

  def envelope(id, channel: "default")
    JSON.generate("id" => id, "task" => "CountedRunJob", "arguments" => [0], "channel" => channel)
  end

  def runs
    Integer(redis("GET", CountedRunJob::RUNS) || 0)
  end

  def ready
    redis("LLEN", SolidJobs::Keyspace.channel("default"))
  end

  def ready_ids
    ids(SolidJobs::Keyspace.channel("default"))
  end

  def ids(list)
    redis("LRANGE", list, 0, -1).map { |raw| JSON.parse(raw).fetch("id") }
  end

  def claimed
    redis("KEYS", "#{SolidJobs::Keyspace::PREFIX}:node:*:claimed:*")
  end

  # The scheduler of a server without its other components.
  def run_scheduler(config = @config)
    config.poll_interval_average = 0.05
    stop = false
    thread = Thread.new { SolidJobs::Timer.new(config).run(stop: -> { stop }) }
    yield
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

  def monotonic
    Process.clock_gettime(Process::CLOCK_MONOTONIC)
  end

  def wait_until(timeout)
    deadline = monotonic + timeout
    until yield
      raise "condition not reached in #{timeout}s" if monotonic >= deadline

      sleep 0.01
    end
  end
end
