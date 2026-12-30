# frozen_string_literal: true

require "test_helper"
require "tmpdir"
require_relative "support/cli_process"
require_relative "support/redis_test_server"
require_relative "support/solid_engine_socket"

ENV["SOLID_JOBS_TEST_OUT"] ||= File.join(Dir.tmpdir, "solid-jobs-out-#{Process.pid}.txt")

# Conformance tests against a real solid-engine-server binary.
# Set SOLID_ENGINE_BIN to run them; they are skipped otherwise.
class SolidEngineBackendTest < Minitest::Test
  BIN = ENV["SOLID_ENGINE_BIN"]

  def setup
    super

    skip "SOLID_ENGINE_BIN not set" unless BIN && File.executable?(BIN)
    @dir = Dir.mktmpdir("solid-engine-test")
    @sock = File.join(@dir, "engine.sock")
    File.write(File.join(@dir, "engine.toml"), <<~TOML)
      [server]
      unix_socket = "#{@sock}"
      tcp_addr = "127.0.0.1:0"
    TOML
    @pid = spawn(BIN, "--config", File.join(@dir, "engine.toml"), out: File::NULL, err: File::NULL)
    SolidEngineSocket.wait(@sock)
    @backend = SolidJobs::Backends::SolidEngine.new(url: "unix://#{@sock}")
  end

  def teardown
    @backend&.close
    if @pid
      Process.kill("TERM", @pid)
      Process.wait(@pid)
    end
    FileUtils.remove_entry(@dir) if @dir
    super
  end

  def envelope(extra = {})
    { "task" => "Demo", "arguments" => [1], "channel" => "default" }.merge(extra)
  end

  def wait_for(job, state)
    Timeout.timeout(20) { sleep 0.02 until @backend.job(job)[:state] == state }
  end

  def test_enqueue_claim_ack
    result = @backend.enqueue(envelope)
    refute result[:duplicate]
    lease = @backend.claim
    assert_equal [1], lease.envelope["arguments"]
    assert_equal result[:id], lease.envelope["id"]
    assert @backend.ack(lease)
    assert_equal :completed, @backend.job(result[:id])[:state]
    assert_nil @backend.claim
  end

  def test_idempotent_enqueue
    id = SecureRandom.uuid
    @backend.enqueue(envelope("id" => id))
    assert @backend.enqueue(envelope("id" => id))[:duplicate]
  end

  def test_nack_retries_and_stale_ack_is_rejected
    @backend.enqueue(envelope)
    first = @backend.claim
    @backend.nack(first, delay: 0)
    error = assert_raises(SolidJobs::Backends::SolidEngine::Error) { @backend.ack(first) }
    assert_equal :stale_reservation, error.code
    second = @backend.claim
    assert_equal 2, second.attempts
    assert_operator second.fencing_token, :>, first.fencing_token
  end

  def test_schedule_extend_cancel_and_stats
    scheduled = @backend.schedule(envelope, run_at: Time.now.to_f + 60)
    assert_nil @backend.claim
    assert_equal :scheduled, @backend.job(scheduled[:id])[:state]
    @backend.cancel(scheduled[:id])
    assert_equal :cancelled, @backend.job(scheduled[:id])[:state]

    @backend.enqueue(envelope)
    lease = @backend.claim(lease_ms: 1_000)
    assert_operator @backend.extend_lease(lease, lease_ms: 60_000), :>, lease.lease_deadline - 1
    stats = @backend.stats
    assert_equal 1, stats[:claimed]
    assert_equal 2, stats[:pushed]
  end

  def test_blueprint_selects_backend
    config = SolidJobs::Blueprint.new
    assert_nil config.engine_backend
    config.backend = :solid_engine
    config.url = "unix://#{@sock}"
    assert config.engine_backend.ping
  end

  class Recorder
    include SolidJobs::Task
    task_options channel: "bulk", max_failures: 1
    RESULTS = Queue.new

    def execute_task(value)
      RESULTS << value
      raise "boom" if value == "fail"
    end
  end

  def routed_config(mode = :thread)
    SolidJobs::Blueprint.new(channels: %w[bulk]).tap do |config|
      config.logger = Logger.new(File::NULL)
      config.concurrency = 1
      config.retry_base_delay = 0.01
      config.backends = {redis: {adapter: :solid_redis}, engine: {adapter: :solid_engine, url: "unix://#{@sock}"}}
      config.backend = :redis
      config.channel_backends = {"bulk" => :engine}
      config.execution_mode = mode
    end
  end

  def test_channel_routing_and_worker_end_to_end
    config = routed_config
    assert config.routed?
    assert_empty config.redis_channel_entries
    SolidJobs.testing!(:disable)
    SolidJobs.use_config(config)
    Recorder.enqueue("ok")
    conductor = SolidJobs::Conductor.new(config: config).start
    assert_equal "ok", Timeout.timeout(5) { Recorder::RESULTS.pop }
    Recorder.enqueue("fail")
    2.times { assert_equal "fail", Timeout.timeout(5) { Recorder::RESULTS.pop } }
    sleep 0.3
    stats = config.backend_adapter(:engine).stats
    assert_equal 1, stats[:dead]
    assert_equal 1, stats[:completed]
    conductor.stop
  ensure
    SolidJobs.reset!
  end

  class FileRecorder
    include SolidJobs::Task
    task_options channel: "bulk", max_failures: 0
    PATH = ENV.fetch("SOLID_JOBS_TEST_OUT", "").freeze

    def execute_task(value)
      File.open(PATH, "a") { |file| file.flock(File::LOCK_EX); file.puts(value) }
    end
  end

  def test_ractor_workers_with_one_engine_client_each
    out = ENV.fetch("SOLID_JOBS_TEST_OUT")
    FileUtils.rm_f(out)
    config = routed_config(:ractor)
    config.concurrency = 2
    SolidJobs.testing!(:disable)
    SolidJobs.use_config(config)
    values = (1..20).to_a
    values.each { |value| FileRecorder.enqueue(value) }
    conductor = SolidJobs::Conductor.new(config: config).start
    Timeout.timeout(20) { sleep 0.05 until File.exist?(out) && File.readlines(out).size >= values.size }
    results = conductor.stop
    assert_equal values, File.readlines(out).map(&:to_i).sort
    assert_equal values.size, results.sum { |r| r[:processed] }
    assert_equal values.size, config.backend_adapter(:engine).stats[:completed]
  ensure
    FileUtils.rm_f(out) if out
    SolidJobs.reset!
  end

  class ClaimReader
    include SolidJobs::Task
    FOUND = "solid-jobs:test:claims"

    def execute_task
      redis = SolidJobs.config.redis_pool
      redis.call("RPUSH", FOUND, *redis.call("KEYS", "solid_jobs:node:*:claims").flat_map { |key| redis.call("HVALS", key) })
    end
  end

  # A job of SolidEngine can end this server too, see Claim::DOUBT.
  def test_the_claims_in_redis_say_that_their_server_also_works_for_solid_engine
    config = SolidJobs::Blueprint.new(redis: RedisTestServer.config, channels: %w[default bulk], concurrency: 1)
    config.logger = Logger.new(File::NULL)
    config.backends = {engine: {adapter: :solid_engine, url: "unix://#{@sock}"}}
    config.channel_backends = {"bulk" => :engine}
    config.max_crashes = 5
    config.redis_pool.call("FLUSHDB")
    SolidJobs.testing!(:disable)
    SolidJobs.use_config(config)
    ClaimReader.enqueue
    conductor = SolidJobs::Conductor.new(config: config).start

    claim = Timeout.timeout(10) { sleep 0.05 until (found = config.redis_pool.call("LPOP", ClaimReader::FOUND)); found }

    assert_equal [7, 5], JSON.parse(claim).values_at("doubt", "max_crashes")
  ensure
    conductor&.stop
    SolidJobs.reset!
  end

  # Both callbacks are blocks, as in the README.
  class BlockCallbacksJob
    include SolidJobs::Task

    retry_delay do |failure_count, error, envelope|
      record("retry_delay", failure_count, error.message, envelope.fetch("id"))
      0
    end
    after_final_failure do |envelope, error|
      record("after_final_failure", error.message, envelope.fetch("id"))
    end

    def self.record(*call)
      File.open(FileRecorder::PATH, "a") { |file| file.puts(call.join(" ")) }
    end

    def execute_task = raise("expected failure")
  end

  class RaisingDelayJob < BlockCallbacksJob
    def self.retry_delay_callback(*) = raise(KeyError, "no delay for this error")
  end

  class NotANumberDelayJob < BlockCallbacksJob
    def self.retry_delay_callback(*) = Float::NAN
  end

  # For example the time left until a limit of another service, which is over.
  class PastDelayJob < BlockCallbacksJob
    def self.retry_delay_callback(*) = -0.5
  end

  class RaisingFinalFailureJob < BlockCallbacksJob
    def self.final_failure_callback(*) = raise(KeyError, "nobody to tell")
  end

  # Neither ends the worker, which is alone here: the last job has to run.
  def test_the_callbacks_of_a_task_run_in_each_execution_mode_and_never_end_a_worker
    conductor = nil
    SolidJobs.testing!(:disable)
    %i[thread ractor].each do |mode|
      FileUtils.rm_f(FileRecorder::PATH)
      config = routed_config(mode)
      SolidJobs.use_config(config)
      conductor = SolidJobs::Conductor.new(config: config).start
      ids = [BlockCallbacksJob, RaisingDelayJob, NotANumberDelayJob, PastDelayJob, RaisingFinalFailureJob].to_h do |task|
        [task, task.with_options(channel: "bulk", max_failures: 1).enqueue]
      end
      ids.each_value { |id| wait_for(id, :dead) }
      wait_for(FileRecorder.enqueue("next"), :completed)
      results = conductor.stop

      id = ids.fetch(BlockCallbacksJob)
      calls = File.readlines(FileRecorder::PATH, chomp: true).select { |line| line.include?(id) }
      assert_equal "retry_delay 1 expected failure #{id}", calls.first, mode
      assert_equal ["after_final_failure expected failure #{id}"], calls.grep(/after_final_failure/), mode
      assert_equal [1, 10], %i[processed failed].map { |count| results.sum { |result| result[count] } }, mode
    end
  ensure
    conductor&.stop if conductor&.running?
    FileUtils.rm_f(FileRecorder::PATH)
    SolidJobs.reset!
  end

  # What a task can raise besides an ordinary error.
  class HostileJob
    include SolidJobs::Task
    task_options channel: "bulk", max_failures: 0
    Silent = Class.new(StandardError) { def message = raise("no message") }

    def execute_task(what)
      case what
      when "missing method" then raise NotImplementedError, "not written"
      when "endless" then recurse
      when "silent" then raise Silent
      when "exit" then exit
      end
    end

    def recurse = recurse
  end

  class HostileCallbacksJob < BlockCallbacksJob
    def self.retry_delay_callback(*) = raise(NotImplementedError, "no delay")
    def self.final_failure_callback(*) = raise(NotImplementedError, "no alert")
  end

  # The next job still runs, although there is a single worker. As a thread, `exit`
  # even ended the whole process.
  def test_nothing_that_a_task_raises_ends_a_worker_in_each_execution_mode
    conductor = nil
    SolidJobs.testing!(:disable)
    %i[ractor thread].each do |mode|
      config = routed_config(mode)
      SolidJobs.use_config(config)
      conductor = SolidJobs::Conductor.new(config: config).start
      ids = ["missing method", "endless", "silent", "exit"].map { |what| HostileJob.enqueue(what) }
      ids << HostileCallbacksJob.with_options(channel: "bulk", max_failures: 0).enqueue
      ids.each { |id| wait_for(id, :dead) }
      wait_for(FileRecorder.enqueue("next"), :completed)
      results = conductor.stop

      assert_equal [1, 5], %i[processed failed].map { |count| results.sum { |result| result[count] } }, mode
    end
  ensure
    conductor&.stop if conductor&.running?
    FileUtils.rm_f(FileRecorder::PATH)
    SolidJobs.reset!
  end

  class LastingRecorder
    include SolidJobs::Task
    task_options channel: "bulk", max_failures: 0

    def execute_task(seconds) = sleep(seconds)
  end

  def test_a_server_whose_start_fails_stops_after_its_jobs
    SolidJobs.testing!(:disable)
    %i[thread ractor].each do |mode|
      config = routed_config(mode)
      SolidJobs.use_config(config)
      job = LastingRecorder.enqueue(0.5)
      config.on(:startup) do
        wait_for(job, :claimed)
        raise "broken hook"
      end
      assert_raises(RuntimeError) { SolidJobs::Conductor.new(config: config).start }

      assert_equal :completed, @backend.job(job)[:state], "#{mode}: the job was cut"
      next_job = LastingRecorder.enqueue(0)
      sleep 0.3
      assert_equal :ready, @backend.job(next_job)[:state], "#{mode}: a worker goes on"
      @backend.cancel(next_job)
    end
  ensure
    SolidJobs.reset!
  end

  # Not a single connection, not even for a signal.
  def test_the_command_works_without_redis
    redis = TCPServer.new("127.0.0.1", 0)
    File.write(application = File.join(@dir, "application.rb"), <<~RUBY)
      SolidJobs.configure do |config|
        config.backend = :solid_engine
        config.url = "unix://#{@sock}"
      end

      class CommandJob
        include SolidJobs::Task

        def execute_task = nil
      end
    RUBY
    command = CliProcess.solid_jobs(
      "--require", application, "--concurrency", "1", "--timeout", "2",
      env: {"REDIS_URL" => "redis://127.0.0.1:#{redis.local_address.ip_port}/0"},
    ).start
    wait_for(@backend.enqueue(envelope("task" => "CommandJob", "arguments" => []))[:id], :completed)
    command.signal("TSTP")
    sleep 1 # until its worker knows it
    job = @backend.enqueue(envelope("task" => "CommandJob", "arguments" => []))[:id]
    sleep 0.5
    assert_equal :ready, @backend.job(job)[:state], "a paused server takes no job"
    command.signal("TERM")

    result = command.wait(timeout: 20)
    assert_equal 0, result.exitstatus, result.stderr
    assert_equal :wait_readable, redis.accept_nonblock(exception: false), "the server has asked Redis"
  ensure
    command&.cleanup
    redis&.close
  end

  def test_execution_mode_is_validated
    assert_raises(ArgumentError) { SolidJobs::Blueprint.new.execution_mode = :fork }
  end

  def test_contract_capabilities
    assert @backend.supports?(:fencing_tokens)
    assert_equal 0, @backend.recover
    redis = SolidJobs::Backends::Redis.new(config: SolidJobs::Blueprint.new)
    refute redis.supports?(:fencing_tokens)
    assert_raises(SolidJobs::Backends::NotSupported) { redis.get_job("x") }
  end
end
