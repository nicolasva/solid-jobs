# frozen_string_literal: true

require_relative "test_helper"
require_relative "support/redis_test_server"
require_relative "support/redis_fault_proxy"
require "logger"
require "stringio"

# What the application code of these tests has done, and what it does next.
module FailureProbe
  RUNS = "solid-jobs:runs"

  class << self
    attr_accessor :events, :before, :block_on

    def reset
      @events = Queue.new
      @before = {}
      @block_on = nil
    end

    # An instrumenter that can hang on one event, as a slow exporter does.
    # +before+ holds what the test does at the time of an event.
    def instrument(name, payload = nil)
      return unless payload&.key?(:job_id)

      @before[name]&.call
      @events << [name, payload.fetch(:job_id)]
      sleep 30 if name == @block_on
    end
  end
end

class CountedJob
  include SolidJobs::Task

  def execute_task(duration = 0)
    SolidJobs.config.redis_pool.call("INCR", FailureProbe::RUNS)
    sleep duration
  end
end

class CountedFailingJob
  include SolidJobs::Task

  def execute_task
    SolidJobs.config.redis_pool.call("INCR", FailureProbe::RUNS)
    raise "expected failure"
  end
end

# The messages of real errors quote file names, binary data, text in Latin-1.
# Each one with what is stored. Ruby has no converter for Windows-1258.
class UnreadableMessageJob < CountedFailingJob
  MESSAGES = {
    "UTF-8" => ["caf\xE9", "caf\uFFFD"],
    "BINARY" => ["caf\u00E9 \xE9".b, "caf\u00E9 \uFFFD"],
    "ISO-8859-1" => ["caf\xE9".dup.force_encoding("ISO-8859-1"), "caf\u00E9"],
    "Windows-1258" => ["caf\xE9".dup.force_encoding("Windows-1258"), "caf\uFFFD"],
  }.freeze

  def execute_task(encoding)
    super()
  rescue RuntimeError
    raise MESSAGES.fetch(encoding).first
  end
end

class NotANumberDelayJob < CountedFailingJob
  def self.retry_delay_callback(*) = Float::NAN
end

class EndlessDelayJob < CountedFailingJob
  def self.retry_delay_callback(*) = Float::INFINITY
end

class RaisingDelayJob < CountedFailingJob
  retry_delay { |_failure_count, _error, _envelope| raise KeyError, "no delay for this error" }
end

class RaisingFinalFailureJob < CountedFailingJob
  after_final_failure { |_envelope, _error| raise KeyError, "nobody to tell" }
end

# What a task can raise besides an ordinary error, with what is stored.
class HostileJob < CountedJob
  Strange = Class.new(Exception)
  Silent = Class.new(StandardError) { def message = raise("no message") }
  STORED = {
    "missing method" => ["NotImplementedError", "not written"],
    "endless" => ["SystemStackError", "stack level too deep"],
    "syntax" => ["SyntaxError", /syntax/],
    "missing file" => ["LoadError", /cannot load such file/],
    "memory" => ["NoMemoryError", "failed to allocate memory"],
    "strange" => ["HostileJob::Strange", "not an ordinary error"],
    "silent" => ["HostileJob::Silent", "(its message cannot be read)"],
    "exit" => ["SystemExit", "exit"],
  }.freeze

  def execute_task(what)
    super()
    case what
    when "missing method" then raise NotImplementedError, "not written"
    when "endless" then recurse
    when "syntax" then eval("def")
    when "missing file" then require "a_file_that_does_not_exist"
    when "memory" then raise NoMemoryError, "failed to allocate memory"
    when "strange" then raise Strange, "not an ordinary error"
    when "silent" then raise Silent
    when "exit" then exit
    end
  end

  def recurse = recurse
end

class HostileCallbacksJob < CountedFailingJob
  retry_delay { |_failure_count, _error, _envelope| raise NotImplementedError, "no delay" }
  after_final_failure { |_envelope, _error| raise NotImplementedError, "no alert" }
end

# Puts into its arguments what JSON refuses, then fails.
class SpoilingJob < CountedFailingJob
  SPOILS = {"number" => Float::NAN, "text" => "caf\xE9"}.freeze

  def execute_task(list, what)
    list << SPOILS.fetch(what)
    super()
  end
end

# Changes everything that it can reach in its arguments, then fails. Its callbacks do the same.
class ChangingJob < CountedFailingJob
  SEEN = Queue.new

  retry_delay { |failure_count, _error, envelope| note("delay #{failure_count}", envelope["arguments"]) && 60 }
  after_final_failure { |envelope, _error| note("final #{envelope["failure_count"]}", envelope["arguments"]) }

  def self.note(place, arguments)
    SEEN << [place, JSON.generate(arguments)]
    list, hash, text = arguments
    list.first << 2
    list << "more"
    hash["deep"]["list"].clear
    hash["deep"]["text"] << "!"
    hash.delete("key")
    text.replace("other")
    arguments << "one more"
  end

  def execute_task(*arguments)
    self.class.note("run", arguments)
    super()
  end
end

class ReadingInterceptor
  def around(execution)
    execution.envelope["tenant"] = {"name" => "acme"}
    execution.envelope["arguments"].first << "readable"
    yield
  end
end

class AnyArgumentsJob < CountedJob
  def execute_task(*) = super()
end

autoload :UnloadableJob, File.join(__dir__, "a_file_that_does_not_exist")

# Its callbacks last until they are interrupted.
class SlowCallbackJob < CountedFailingJob
  STARTED = "solid-jobs:callback-started"

  retry_delay { |_failure_count, _error, _envelope| wait_in_callback }
  after_final_failure { |_envelope, _error| wait_in_callback }

  def self.wait_in_callback
    SolidJobs.config.redis_pool.call("INCR", STARTED)
    sleep 30
  end
end

# J2, J3, J4 and J6 of docs/specs/solidredis-remediation/RETRY-SEMANTICS.md:
# what a lost reply, an error reply of Redis or the end of the shutdown timeout
# may do to an Engine and to its job. The Engine runs in a thread of the test,
# on its own Redis user or behind a proxy; the test looks at Redis directly.
class RedisFailureTest < Minitest::Test
  CHANNEL = SolidJobs::Keyspace.channel("default")
  RETRIES = SolidJobs::Keyspace::RETRIES
  DISCARDED = SolidJobs::Keyspace::DISCARDED

  def setup
    super
    SolidJobs.testing!(:disable)
    FailureProbe.reset
    @redis_config = RedisTestServer.config
    @direct = @redis_config.new_client
    @direct.call("FLUSHDB")
    @proxy = RedisFaultProxy.new(@redis_config.server_url).start
    @log = StringIO.new
    configure(reconnect_attempts: 0)
    @control = Queue.new
  end

  def teardown
    accept_writes
    @control << :stop
    @thread&.join(5)
    @thread&.kill
    @config.close
    @proxy.stop
    @direct.close
    super
  end

  # --- J6: an error reply of Redis does not end an Engine -------------------

  def test_an_engine_survives_an_error_reply_to_its_claim
    start_engine
    3.times do
      @proxy.answer_next_connection_with_error!("LOADING Redis is loading the dataset in memory")
      @proxy.cut!
      @proxy.restore!
      wait_until { !@proxy.answer_pending? }
    end
    sleep 0.3
    publish("CountedJob")

    wait_until { runs == 1 && settled? }

    assert_equal({processed: 1, failed: 0}, stop_engine)
  end

  # Redis answers reads but refuses writes: a replica, a full disk, missing
  # replicas. The job has run; looking at its claim again would run it again.
  def test_a_job_does_not_run_again_while_redis_refuses_its_acknowledgement
    publish("CountedJob", 0.3)
    start_engine
    wait_until { runs == 1 }
    refuse_writes
    sleep 1
    assert_equal 1, runs
    accept_writes
    wait_until { settled? }

    assert_equal({processed: 1, failed: 0}, stop_engine)
    assert_equal 1, runs
    assert_match(/could not settle/, @log.string)
  end

  def test_a_failed_job_is_retried_once_although_redis_refused_the_retry_at_first
    id = publish("CountedFailingJob", max_failures: 1)
    refuse_when("job.failed") { start_engine }
    sleep 0.5
    accept_writes
    wait_until { settled? }

    assert_equal({processed: 0, failed: 1}, stop_engine)
    assert_equal 1, runs
    assert_equal [id], ids(@direct.call("ZRANGE", RETRIES, 0, -1))
    assert_equal 1, events("job.retry_scheduled", id)
  end

  def test_a_job_is_discarded_once_although_redis_refused_it_at_first
    id = publish("CountedFailingJob")
    refuse_when("job.failed") { start_engine }
    sleep 0.5
    accept_writes
    wait_until { settled? }

    assert_equal({processed: 0, failed: 1}, stop_engine)
    assert_equal 1, runs
    assert_equal [id], ids(@direct.call("ZRANGE", DISCARDED, 0, -1))
    assert_equal 1, events("job.dead", id)
  end

  # N-10: JSON refuses a message that is not valid UTF-8.
  def test_an_unreadable_error_message_ends_neither_the_job_nor_the_engine
    start_engine
    UnreadableMessageJob::MESSAGES.each do |encoding, (_message, stored)|
      retried = publish("UnreadableMessageJob", encoding, max_failures: 1)
      discarded = publish("UnreadableMessageJob", encoding)
      {RETRIES => retried, DISCARDED => discarded}.each do |set, id|
        payload = nil
        wait_until { payload = @direct.call("ZRANGE", set, 0, -1).map { |raw| JSON.parse(raw) }.find { |job| job["id"] == id } }
        assert_equal stored, payload.fetch("exception_message"), encoding
      end
    end
    wait_until { settled? }

    assert_equal({processed: 0, failed: 8}, stop_engine)
  end

  # The retry is in Redis, its reply is lost: the same retry is written again,
  # not another one.
  def test_a_lost_reply_to_the_retry_neither_ends_the_engine_nor_doubles_the_retry
    id = publish("CountedFailingJob", max_failures: 1)
    @proxy.drop_next_response_for_argument!(RETRIES)
    start_engine
    wait_until { settled? }

    assert_equal({processed: 0, failed: 1}, stop_engine)
    refute @proxy.drop_pending?
    assert_equal 1, runs
    assert_equal [id], ids(@direct.call("ZRANGE", RETRIES, 0, -1))
    assert_empty ready
  end

  def test_a_paused_engine_gives_its_claim_back_once_redis_accepts_it
    id = publish("CountedJob")
    refuse_when("job.reserved") { start_engine(quiet: true) }
    sleep 0.4
    assert_empty ready
    accept_writes
    wait_until { ready == [id] }

    assert_equal({processed: 0, failed: 0}, stop_engine)
    assert_equal 0, runs
    assert_empty claimed
  end

  # Nothing can be settled any more: the claim is left to Recovery.
  def test_a_stopping_engine_does_not_wait_for_redis
    id = publish("CountedJob", 0.2)
    start_engine
    wait_until { runs == 1 }
    refuse_writes
    sleep 0.4
    started = monotonic
    result = stop_engine

    assert_operator monotonic - started, :<, 2
    assert_equal({processed: 0, failed: 0}, result)
    accept_writes
    assert_equal [id], ids(claimed)
    SolidJobs::Recovery.call(config: @config)
    assert_equal [id], ready
  end

  # The RPUSH of unreliable fetch is not safe to repeat.
  def test_an_unreliable_requeue_is_never_repeated
    @config.reliable_fetch = false
    id = publish("CountedJob")
    refuse_when("job.reserved") { start_engine(quiet: true) }
    wait_until { @log.string.include?(id) }
    accept_writes
    sleep 0.3

    assert_equal({processed: 0, failed: 0}, stop_engine)
    assert_empty ready
    assert_match(/may be lost/, @log.string)
  end

  # Redis would refuse NaN for ever, and never reach an infinite due time.
  def test_a_retry_delay_that_is_not_finite_falls_back_to_the_default_delay
    %w[NotANumberDelayJob EndlessDelayJob].each { |task| publish(task, max_failures: 1) }
    start_engine
    wait_until { settled? && ready.empty? && @direct.call("ZCARD", RETRIES) == 2 }

    scores = @direct.call("ZRANGE", RETRIES, 0, -1, "WITHSCORES").each_slice(2).map { |_raw, score| Float(score) }
    assert scores.all? { |score| score.between?(Time.now.to_f, Time.now.to_f + 60) }, scores.inspect
    assert_equal({processed: 0, failed: 2}, stop_engine)
    assert_match(/NotANumberDelayJob returned the retry delay NaN/, @log.string)
    assert_match(/EndlessDelayJob returned the retry delay Infinity/, @log.string)
  end

  # --- R02c: a callback of the task that raises ------------------------------

  def test_a_retry_delay_that_raises_falls_back_to_the_default_delay
    id = publish("RaisingDelayJob", max_failures: 1)
    start_engine
    wait_until { settled? }

    ((raw, score)) = @direct.call("ZRANGE", RETRIES, 0, -1, "WITHSCORES").each_slice(2).to_a
    assert_equal id, JSON.parse(raw).fetch("id")
    assert_in_delta Time.now.to_f + 11.25, Float(score), 5
    assert_equal({processed: 0, failed: 1}, stop_engine)
    assert_match(/retry_delay_callback of RaisingDelayJob failed for job #{id}: KeyError: no delay for this error/, @log.string)
  end

  def test_a_final_failure_that_raises_does_not_prevent_the_task_from_being_discarded
    id = publish("RaisingFinalFailureJob")
    start_engine
    wait_until { settled? }

    assert_equal [id], ids(@direct.call("ZRANGE", DISCARDED, 0, -1))
    assert_equal({processed: 0, failed: 1}, stop_engine)
    assert_equal 1, events("job.dead", id)
    assert_match(/final_failure_callback of RaisingFinalFailureJob failed for job #{id}: KeyError: nobody to tell/, @log.string)
  end

  def test_no_exception_of_a_task_ends_the_engine
    raise_in_a_task(HostileJob::STORED.keys - ["exit"])
  end

  # Alone, because it ended the whole process: here, an Engine is a thread.
  def test_a_task_that_calls_exit_does_not_end_the_engine
    raise_in_a_task(["exit"])
  end

  def test_no_exception_of_a_callback_ends_the_engine
    retried = publish("HostileCallbacksJob", max_failures: 1)
    discarded = publish("HostileCallbacksJob")
    start_engine
    wait_until { settled? }

    assert_equal({processed: 0, failed: 2}, stop_engine)
    assert_equal [retried], ids(@direct.call("ZRANGE", RETRIES, 0, -1))
    assert_equal [discarded], ids(@direct.call("ZRANGE", DISCARDED, 0, -1))
    assert_match(/retry_delay_callback of HostileCallbacksJob failed for job #{retried}: NotImplementedError: no delay/, @log.string)
    assert_match(/final_failure_callback of HostileCallbacksJob failed for job #{discarded}: NotImplementedError: no alert/, @log.string)
  end

  # The class is looked for twice: to run the task, then for its callbacks.
  def test_a_task_whose_file_cannot_be_loaded_does_not_end_the_engine
    retried = publish("UnloadableJob", max_failures: 1)
    discarded = publish("UnloadableJob")
    publish("CountedJob")
    start_engine
    wait_until { settled? }

    assert_equal({processed: 1, failed: 2}, stop_engine)
    stored = [RETRIES, DISCARDED].map { |set| @direct.call("ZRANGE", set, 0, -1).map { |raw| JSON.parse(raw) } }
    assert_equal [[retried, "LoadError"], [discarded, "LoadError"]], stored.map { |(job)| job.values_at("id", "exception_type") }
    refute_match(/callback/, @log.string, "it is not known whether it has one")
  end

  def test_an_instrumenter_that_ends_a_job_before_it_starts_does_not_end_the_engine
    FailureProbe.before["job.started"] = -> { raise NoMemoryError, "failed to allocate memory" }
    task_id = publish("CountedJob")
    start_engine
    wait_until { @direct.call("ZCARD", DISCARDED) == 1 && claimed.empty? }

    assert_equal({processed: 0, failed: 1}, stop_engine)
    assert_equal [task_id], ids(@direct.call("ZRANGE", DISCARDED, 0, -1))
    assert_equal 0, runs
  end

  # --- Data that ended an Engine, or that a job changes into such data --------

  # Another program can have written them.
  def test_a_failed_job_whose_retry_options_cannot_be_read_does_not_end_the_engine
    many = push("max_failures" => "many")
    week = push("retry_within" => "a week")
    often = push("max_failures" => 1, "failure_count" => "often")
    start_engine
    wait_until { settled? }

    assert_equal({processed: 0, failed: 3}, stop_engine)
    assert_equal [many, week], ids(@direct.call("ZRANGE", DISCARDED, 0, -1))
    assert_equal [[often, 1]], stored(RETRIES).map { |job| job.values_at("id", "failure_count") }
    assert_equal [many, week], @log.string.scan(/cannot read the retry options of job (\S+), it is not retried/).flatten
  end

  def test_a_failed_job_that_has_spoiled_its_arguments_is_stored_as_it_was_published
    {RETRIES => 1, DISCARDED => 0}.each do |set, max_failures|
      published = SpoilingJob::SPOILS.keys.to_h { |what| [publish("SpoilingJob", ["a"], what, max_failures: max_failures), what] }
      start_engine
      wait_until { settled? }

      assert_equal({processed: 0, failed: 2}, stop_engine)
      jobs = stored(set)
      assert_equal published, jobs.to_h { |job| [job["id"], job["arguments"].last] }
      jobs.each do |job|
        assert_equal [["a"], 1, "RuntimeError", "expected failure"],
          [job["arguments"].first, *job.values_at("failure_count", "exception_type", "exception_message")]
        refute_includes job, SolidJobs::PublicationBarrier::FIELD
      end
      @control.clear
    end
  end

  # The arguments of ChangingJob.
  CHANGED = [[[1]], {"key" => 1.5, "deep" => {"list" => [nil, true], "text" => "caf\u00E9"}}, "text"].freeze

  # Each attempt starts from what was published. What SolidJobs counts goes on.
  def test_a_failed_job_is_tried_again_with_the_arguments_that_were_published
    ChangingJob::SEEN.clear
    id = publish("ChangingJob", *CHANGED, max_failures: 2)
    first_failure = nil
    [[RETRIES, 1], [RETRIES, 2], [DISCARDED, 3]].each do |set, failure_count|
      start_engine
      wait_until { settled? && stored(set).any? }
      stop_engine
      @control.clear
      job = stored(set).first
      first_failure ||= job["first_failed_ms"]

      assert_equal [id, CHANGED, failure_count, first_failure, "RuntimeError"],
        job.values_at("id", "arguments", "failure_count", "first_failed_ms", "exception_type")
      next if set == DISCARDED

      raw = @direct.call("ZRANGE", RETRIES, 0, 0).first # as the scheduler does
      @direct.call("ZREM", RETRIES, raw)
      @direct.call("LPUSH", CHANNEL, raw)
    end

    seen = Array.new(ChangingJob::SEEN.size) { ChangingJob::SEEN.pop }
    assert_equal ["run", "delay 1", "run", "delay 2", "run", "final 3"], seen.map(&:first)
    assert_equal [JSON.generate(CHANGED)], seen.map(&:last).uniq
    assert_equal 3, runs
  end

  def test_the_arguments_are_kept_when_redis_loses_a_reply_or_refuses_the_retry
    lost = publish("ChangingJob", *CHANGED, max_failures: 1)
    @proxy.drop_next_response_for_argument!(RETRIES)
    start_engine
    wait_until { settled? }

    assert_equal [[lost, CHANGED]], stored(RETRIES).map { |job| job.values_at("id", "arguments") }
    stop_engine
    @control.clear
    @direct.call("DEL", RETRIES)
    refused = publish("ChangingJob", *CHANGED, max_failures: 1)
    refuse_when("job.failed") { start_engine }
    sleep 0.3
    accept_writes
    wait_until { settled? }

    assert_equal [[refused, CHANGED, 1]], stored(RETRIES).map { |job| job.values_at("id", "arguments", "failure_count") }
    assert_equal 2, runs
  end

  # What an interceptor adds to the job stays. What it does to the arguments, such as a
  # secret that it makes readable, only concerns this attempt.
  def test_an_interceptor_can_change_the_job_but_not_the_stored_arguments
    @config.execute_interceptors.use(ReadingInterceptor)
    publish("SpoilingJob", ["secret"], "number", max_failures: 1)
    start_engine
    wait_until { settled? }

    job = stored(RETRIES).first
    assert_equal [["secret"], "number"], job["arguments"]
    assert_equal({"name" => "acme"}, job["tenant"])
  end

  # A program that takes its jobs itself.
  def test_the_adapter_of_redis_gives_a_job_back_with_its_arguments
    id = publish("ChangingJob", *CHANGED)
    backend = SolidJobs::Backends::Redis.new(config: @config)
    claim = backend.claim("default")
    ChangingJob.note("run", claim.envelope["arguments"])
    claim.envelope["tenant"] = "acme"
    backend.retry_job(claim, delay: 5)

    assert_equal [[id, CHANGED, "acme"]], stored(RETRIES).map { |job| job.values_at("id", "arguments", "tenant") }
    assert_empty ready
  ensure
    backend&.close
  end

  # What the Engine tells the heartbeat about a job has one level more than the job. JSON
  # writes a hundred of them.
  def test_a_job_whose_arguments_are_nested_almost_too_deeply_runs
    id = publish("AnyArgumentsJob", 97.times.reduce([]) { |inner, _| [inner] })
    start_engine
    wait_until { settled? }

    assert_equal({processed: 1, failed: 0}, stop_engine)
    assert_equal({"id" => id, "task" => "AnyArgumentsJob", "channel" => "default"}, reported_work.fetch("envelope"))
  end

  # What stops an Engine is an error too. It is not one of the callback.
  def test_an_interruption_during_a_callback_gives_the_job_back
    [1, 0].each do |max_failures|
      id = publish("SlowCallbackJob", max_failures: max_failures)
      @direct.call("DEL", SlowCallbackJob::STARTED)
      start_engine
      wait_until { @direct.call("GET", SlowCallbackJob::STARTED) == "1" }
      interrupt

      assert_equal({processed: 0, failed: 0}, finish_engine)
      assert_equal [id], ready
      assert_empty claimed
      assert_equal [0, 0], [RETRIES, DISCARDED].map { |set| @direct.call("ZCARD", set) }
      refute_match(/SlowCallbackJob failed/, @log.string)
      @direct.call("DEL", CHANNEL)
      configure(reconnect_attempts: 0)
      @control = Queue.new
    end
  end

  # --- J3: a shutdown timeout interrupts the application, not Redis ---------

  def test_an_interruption_during_the_acknowledgement_does_not_cut_it
    id = publish("CountedJob")
    @proxy.delay_next_request_for_argument!(SolidJobs::Claim::ACK_SHA, 0.4)
    start_engine
    wait_until { !@proxy.late_request_pending? }
    interrupt

    assert_equal({processed: 1, failed: 0}, finish_engine)
    assert_equal 1, runs
    assert_empty ready
    assert_empty claimed
    assert_empty @direct.call("HGETALL", SolidJobs::Keyspace::ATTEMPTS), id
  end

  def test_an_interruption_during_the_retry_does_not_cut_it
    id = publish("CountedFailingJob", max_failures: 1)
    @proxy.delay_next_request_for_argument!(RETRIES, 0.4)
    start_engine
    wait_until { !@proxy.late_request_pending? }
    interrupt

    assert_equal({processed: 0, failed: 1}, finish_engine)
    assert_equal [id], ids(@direct.call("ZRANGE", RETRIES, 0, -1))
    assert_empty ready
    assert_empty claimed
  end

  # Redis accepts the end of the claim but not the retry: completing the claim
  # would lose the job.
  def test_an_interruption_while_redis_refuses_the_retry_keeps_the_claim
    id = publish("CountedFailingJob", max_failures: 1)
    @direct.call("ACL", "SETUSER", "default", "-zadd")
    start_engine
    wait_until { @log.string.include?("could not settle") }
    interrupt

    assert_equal({processed: 0, failed: 0}, finish_engine)
    assert_equal [id], ids(claimed)
    assert_empty ready
    assert_equal 0, @direct.call("ZCARD", RETRIES)
  ensure
    @direct.call("ACL", "SETUSER", "default", "+zadd")
  end

  def test_an_interruption_after_the_retry_does_not_put_the_job_in_its_channel_too
    id = publish("CountedFailingJob", max_failures: 1)
    FailureProbe.block_on = "job.retry_scheduled"
    start_engine
    wait_until { events("job.retry_scheduled", id) == 1 }
    interrupt

    assert_equal({processed: 0, failed: 1}, finish_engine)
    assert_equal [id], ids(@direct.call("ZRANGE", RETRIES, 0, -1))
    assert_empty ready
    assert_empty claimed
  end

  def test_an_interruption_after_the_job_has_finished_does_not_run_it_again
    id = publish("CountedJob")
    FailureProbe.block_on = "job.completed"
    start_engine
    wait_until { events("job.completed", id) == 1 }
    interrupt

    assert_equal({processed: 1, failed: 0}, finish_engine)
    assert_empty ready
    assert_empty claimed
  end

  def test_an_interruption_before_the_retry_is_written_gives_the_job_back
    id = publish("CountedFailingJob", max_failures: 1)
    FailureProbe.block_on = "job.failed"
    start_engine
    wait_until { events("job.failed", id) == 1 }
    interrupt

    assert_equal({processed: 0, failed: 0}, finish_engine)
    assert_equal [id], ready
    assert_equal 0, @direct.call("ZCARD", RETRIES)
  end

  # The Engine sets and clears @busy with the same lock: an interruption that
  # is raised without it can reach the Engine after its job, during a claim.
  def test_an_interruption_is_raised_before_the_job_can_end
    engine = SolidJobs::Engine.new(@config, identity: "host:1:x", processor_id: 0)
    lock = engine.instance_variable_get(:@state_mutex)
    owned = nil
    runner = Object.new
    runner.define_singleton_method(:raise) { |*| owned = lock.owned? }
    engine.instance_variable_set(:@runner, runner)
    engine.instance_variable_set(:@busy, true)

    engine.interrupt_current

    assert_equal true, owned
  end

  # --- J2: what may be sent again, and what may not -------------------------

  def test_only_calls_that_are_safe_to_repeat_are_declared_idempotent
    declared = []
    plain = []
    spy_on(@config.redis_pool, declared, plain)
    publish("CountedJob")
    publish("CountedFailingJob", max_failures: 1)
    publish("CountedFailingJob")
    @direct.call("ZADD", SolidJobs::Keyspace::PLANNED, 1, "not a job")
    start_engine
    wait_until { runs == 3 && settled? && ready.empty? }
    stop_engine
    spy_on(@config.redis_pool, declared, plain) # the Engine has closed the first pool
    SolidJobs::Timer.new(@config).enqueue_due(Time.now.to_f + 3_600) # promotes the retry
    claim = SolidJobs::Claim.new(@config, identity: "host:1:y", processor_id: 0).next
    claim.requeue
    @direct.call("LPUSH", SolidJobs::Keyspace.claimed("host:1:z", 0), @direct.call("LINDEX", CHANNEL, 0), "not a job")
    SolidJobs::Recovery.call(config: @config)
    SolidJobs::Backends::Redis.new(config: @config).retry_job(claim)
    SolidJobs::RetryingTasks.new(config: @config).first.remove
    SolidJobs::Channel.new("default", config: @config).first.remove

    assert_equal(
      %w[ACK FROM_LIST PROMOTE QUARANTINE RELEASE REQUEUE RESTORE_ONE ZADD:retries ZADD:discarded ZREM ZREMRANGEBYRANK
         ZREMRANGEBYSCORE].sort,
      declared.uniq.sort,
    )
    assert_empty plain & declared
    assert_empty %w[RESERVE LPUSH LREM] - plain
  end

  def test_a_beat_and_the_removal_of_a_node_are_safe_to_repeat_except_for_the_counters
    declared = []
    plain = []
    spy_on(@config.redis_pool, declared, plain)
    heartbeat = SolidJobs::Heartbeat.new(@config, identity: "host:1:x", started_at: 1.0, concurrency: 1)
    heartbeat.beat(work: {"0" => "{}"}, processed: 1, failed: 1)
    heartbeat.cleanup

    assert_equal %w[DEL EXPIRE HSET SADD SREM], declared.uniq.sort
    assert_equal %w[HLEN INCRBY], plain.uniq.sort
  end

  # --- What SolidRedis 2.0 no longer sends again ----------------------------

  # SolidRedis 1.0 published the job a second time, and the caller was told
  # nothing.
  def test_a_lost_reply_to_a_publication_raises_and_stores_the_job_once
    configure(reconnect_attempts: 1)
    @proxy.drop_next_response_for!("LPUSH")

    error = assert_raises(SolidRedis::ConnectionError) { publish("CountedJob") }

    refute @proxy.drop_pending?
    assert_predicate error, :outcome_unknown?
    assert_equal 1, ready.size
  end

  # With SolidRedis 1.0, the Engine took a second job, and nobody ran the first
  # one before the end of the server.
  def test_a_lost_reply_to_a_reservation_leaves_no_job_behind
    configure(reconnect_attempts: 1)
    3.times { publish("CountedJob") }
    @proxy.drop_next_response_for_argument!(@direct.call("SCRIPT", "LOAD", SolidJobs::Claim::RESERVE))
    start_engine
    wait_until { runs == 3 && settled? }

    assert_equal({processed: 3, failed: 0}, stop_engine)
    refute @proxy.drop_pending?
  end

  # N-07: the Engine gives up waiting and asks again, then Redis runs the first
  # call. The job that it took stayed behind until the end of the server.
  def test_a_reservation_that_redis_runs_late_leaves_no_job_behind
    @direct.call("SCRIPT", "LOAD", SolidJobs::Claim::RESERVE)
    10.times { publish("CountedJob", 0.1) }
    @proxy.delay_next_request_for_argument!(SolidJobs::Claim::RESERVE_SHA, 0.8) # the Engine waits for 0.5 s
    start_engine
    wait_until { runs == 10 && settled? }

    assert_equal({processed: 10, failed: 0}, stop_engine)
    refute @proxy.late_request_pending?
    refute_match(/rejected stale completion/, @log.string)
  end

  # --- J4: the replies of a publication -------------------------------------

  def test_a_publication_with_the_replies_of_another_request_is_not_a_success
    [
      ["OK", 1, 1], [1, "OK"], [1, "OK", 0], [1, "OK", "OK"], [1, nil, 1], [1, "OK", 1, 1], ["bob", "secret", "x"], [],
    ].each do |replies|
      publisher = SolidJobs::Publisher.new(config: config_with_replies(replies))

      error = assert_raises(SolidRedis::ProtocolError, replies.inspect) do
        publisher.publish("task" => "CountedJob", "arguments" => [], "channel" => "default")
      end
      refute_match(/bob|secret/, error.message)
    end
    assert_empty Array.new(FailureProbe.events.size) { FailureProbe.events.pop }
  end

  def test_a_planned_publication_with_the_reply_of_another_request_is_not_a_success
    publisher = SolidJobs::Publisher.new(config: config_with_replies(["bob"]))

    assert_raises(SolidRedis::ProtocolError) do
      publisher.publish("task" => "CountedJob", "arguments" => [], "channel" => "default", "run_at" => 1.0)
    end
  end

  # The job is published by then: an error would make the caller publish it
  # again. The barrier expires by itself.
  def test_a_publication_is_a_success_whatever_happens_to_the_release_of_its_barrier
    failure = nil
    %i[call idempotent_call].each do |name|
      @config.redis_pool.define_singleton_method(name) { |*| raise failure, "release refused" }
    end
    [SolidRedis::ConnectionError, SolidRedis::CommandError, SolidRedis::ProtocolError, SolidRedis::ClosedError].each do |error|
      failure = error
      id = publish("CountedJob")

      assert_equal id, ready.first
      assert_match(/barrier release failed.*#{error}/, @log.string)
    end
  end

  private

  def configure(reconnect_attempts:)
    @config&.close
    @config = SolidJobs::Blueprint.new(
      redis: SolidRedis::Config.new(url: @proxy.url, timeout: 0.5, reconnect_attempts: reconnect_attempts), concurrency: 1,
    )
    @config.logger = Logger.new(@log)
    @config.shutdown_timeout = 0.1
    SolidJobs.use_config(@config)
  end

  def publish(task, *arguments, max_failures: 0)
    SolidJobs::Publisher.new(config: @config).publish(
      "task" => task, "arguments" => arguments, "channel" => "default", "max_failures" => max_failures,
    )
  end

  def push(fields)
    id = SecureRandom.uuid
    job = {"id" => id, "task" => "CountedFailingJob", "arguments" => [], "channel" => "default"}.merge(fields)
    @direct.call("LPUSH", CHANNEL, JSON.generate(job))
    id
  end

  def stored(set) = @direct.call("ZRANGE", set, 0, -1).map { |raw| JSON.parse(raw) }

  # The last job that the Engine has told the heartbeat about.
  def reported_work
    message = Array.new(@heartbeat.size) { @heartbeat.pop }.reverse.find { |kind,| kind == :work }
    JSON.parse(message.fetch(2))
  end

  def raise_in_a_task(cases)
    cases.each { |what| publish("HostileJob", what) }
    start_engine
    wait_until { settled? }

    assert_equal({processed: 0, failed: cases.size}, stop_engine)
    stored = @direct.call("ZRANGE", DISCARDED, 0, -1).map { |raw| JSON.parse(raw) }.to_h do |job|
      [job["arguments"].first, job.values_at("exception_type", "exception_message")]
    end
    assert_equal cases.sort, stored.keys.sort
    cases.each do |what|
      HostileJob::STORED.fetch(what).zip(stored.fetch(what)) { |expected, text| assert_operator expected, :===, text, what }
    end
  end

  def start_engine(quiet: false)
    @config.instrumenter = FailureProbe
    @heartbeat = Queue.new
    @heartbeat.define_singleton_method(:send) { |message| push(message) }
    @engine = SolidJobs::Engine.new(@config, identity: "host:1:x", processor_id: 0, heartbeat: @heartbeat)
    if quiet
      # Paused between the claim and the execution.
      claims = @engine.instance_variable_get(:@claims)
      control = @control
      claims.define_singleton_method(:next) { super().tap { |claim| control << :quiet if claim } }
    end
    @thread = Thread.new do
      Thread.current.report_on_exception = false
      @engine.run(control: @control)
    end
  end

  # Redis refuses writes from the first event +name+ on.
  def refuse_when(name)
    client = @redis_config.new_client # the Engine calls it, in its own thread
    FailureProbe.before[name] = -> { refuse_writes(client) }
    yield
    wait_until { @log.string.include?("NOREPLICAS") || !@thread.alive? }
  ensure
    FailureProbe.before.delete(name)
    client&.close
  end

  def refuse_writes(client = @direct)
    client.call("CONFIG", "SET", "min-replicas-to-write", "1")
  end

  def accept_writes
    @direct.call("CONFIG", "SET", "min-replicas-to-write", "0")
  end

  # What the listener of the Conductor does after the shutdown timeout.
  def interrupt
    @control << :stop
    @engine.interrupt_current
  end

  def stop_engine
    @control << :stop
    finish_engine
  end

  def finish_engine
    assert @thread.join(5), "the Engine did not stop"
    @thread.value
  end

  def runs = Integer(@direct.call("GET", FailureProbe::RUNS) || 0)
  def ready = ids(@direct.call("LRANGE", CHANNEL, 0, -1))
  def ids(raws) = raws.map { |raw| JSON.parse(raw).fetch("id") }
  def monotonic = Process.clock_gettime(Process::CLOCK_MONOTONIC)

  def claimed
    @direct.call("LRANGE", SolidJobs::Keyspace.claimed("host:1:x", 0), 0, -1)
  end

  def settled?
    raise "the Engine has ended: #{@thread.value.inspect}" unless @thread.alive?

    # In this order: a job goes from the second list to the first one.
    runs.positive? && ready.empty? && claimed.empty?
  end

  def events(name, id)
    seen = Array.new(FailureProbe.events.size) { FailureProbe.events.pop }
    seen.each { |event| FailureProbe.events << event }
    seen.count([name, id])
  end

  def config_with_replies(replies)
    pool = Object.new
    pool.define_singleton_method(:pipelined) do |&block|
      block.call(Class.new { def call(*) = nil }.new)
      replies
    end
    config = SolidJobs::Blueprint.new(redis: @redis_config)
    config.instrumenter = FailureProbe
    config.define_singleton_method(:redis_pool) { pool }
    config
  end

  # Records how each mutation is sent, by the name of its script or command.
  def spy_on(pool, declared, plain)
    scripts = {
      SolidJobs::Claim => %i[RESERVE ACK REQUEUE REGISTER], SolidJobs::Timer => %i[PROMOTE QUARANTINE],
      SolidJobs::Recovery => %i[RESTORE_ONE], SolidJobs::PublicationBarrier => %i[RELEASE],
      SolidJobs::Quarantine => %i[FROM_LIST],
    }.flat_map do |owner, names|
      names.flat_map { |name| [owner.const_get(name), Digest::SHA1.hexdigest(owner.const_get(name))].map { |key| [key, name.to_s] } }
    end.to_h
    label = lambda do |command|
      case command.first
      when "EVAL", "EVALSHA" then scripts.fetch(command[1])
      when "ZADD" then "ZADD:#{command[1].delete_prefix("solid_jobs:")}"
      else command.first
      end
    end
    recorder = lambda do |forward|
      Module.new do
        define_method(:call) { |*command| plain << label.call(command); forward ? super(*command) : super(*command) }
        define_method(:idempotent_call) { |*command| declared << label.call(command); method(:call).super_method.call(*command) }
      end
    end
    pool.singleton_class.prepend(recorder.call(true))
    pool.singleton_class.prepend(
      Module.new do
        define_method(:pipelined) do |**options, &block|
          super(**options) do |pipeline|
            pipeline.singleton_class.prepend(recorder.call(false))
            block.call(pipeline)
          end
        end
      end,
    )
  end

  def wait_until(timeout = 5)
    deadline = monotonic + timeout
    until yield
      raise "condition not reached in #{timeout}s\n#{@log.string.lines.last(5).join}" if monotonic >= deadline

      sleep 0.01
    end
  end
end
