# frozen_string_literal: true

require_relative "test_helper"
require_relative "support/cli_process"
require_relative "support/redis_test_server"
require "json"
require "logger"
require "stringio"
require "tempfile"

class LastingJob
  include SolidJobs::Task

  STARTED = "solid-jobs:lasting:started"
  ENDED = "solid-jobs:lasting:ended"

  def execute_task(duration)
    SolidJobs.config.redis_pool.call("INCR", STARTED)
    sleep duration
    SolidJobs.config.redis_pool.call("INCR", ENDED)
  end
end

# An instrumenter that needs more time for an event of the heartbeat than an
# Engine needs for a job.
class SlowObserver
  def self.instrument(name, _payload)
    sleep 0.01 if name == "ractor.observed"
  end
end

# How a server lives and ends (SJ-C-04). On Ruby 3.3 and 3.4, a thread that ends
# in a Ractor can freeze it: a heartbeat in the middle of the work, an Engine at
# the stop. See SolidJobs::RactorSupport.
class ConductorLifecycleTest < Minitest::Test
  APPLICATION = File.expand_path("support/lifecycle_application.rb", __dir__)
  RACTOR_SPY = File.expand_path("support/ractor_spy.rb", __dir__)

  def setup
    super
    SolidJobs.testing!(:disable)
    @redis_config = RedisTestServer.config
    @config = SolidJobs::Blueprint.new(redis: @redis_config, concurrency: 2)
    @config.logger = Logger.new(@log = StringIO.new)
    SolidJobs.use_config(@config)
    redis("FLUSHDB")
  end

  def teardown
    @command&.cleanup
    @server&.stop if @server&.running?
    @config.close
    super
  end

  # With a host name, Ruby 3.4 and later start threads for each connection,
  # except on Linux once the server has turned that off.
  REDIS_HOST = RUBY_PLATFORM.include?("darwin") ? "127.0.0.1" : "localhost"

  def test_the_ractors_of_a_working_server_start_no_thread
    200.times { publish("LifecycleJob", 0.02) }
    spy = Tempfile.new("solid-jobs-ractors-")
    start_command(
      "--concurrency", "2",
      ruby: ["-r", RACTOR_SPY], redis: @redis_config.server_url.sub("127.0.0.1", REDIS_HOST),
      env: {"RACTOR_SPY" => spy.path, "BEAT_INTERVAL" => "0.05"},
    )
    wait_until(20) { count("solid-jobs:lifecycle") == 200 }
    sleep 1

    listeners = 3 # one for each Engine, one for the scheduler
    assert_equal listeners, spy.read.lines.size, -> { spy.tap(&:rewind).read }
    assert_operator Time.now.to_f - beat(@command.node_identity(@config.redis_pool)), :<, 1, "the heartbeat stands still"
  ensure
    spy&.close!
  end

  # Without a beat, another server takes the jobs of this one after a minute.
  def test_the_heartbeat_goes_on_when_it_receives_more_messages_than_it_can_handle
    @config.instrumenter = SlowObserver
    250.times { publish("LastingJob", 0) }
    with_beat_interval(0.1) do
      @server = SolidJobs::Conductor.new(config: @config).start
      first_beat = beat(@config.identity)
      sleep 1.5 # it has messages for 5 s

      assert_operator beat(@config.identity) - first_beat, :>, 0.8
    end
  end

  def test_a_stop_ends_with_the_job_in_progress_and_not_with_the_timeout
    @config.shutdown_timeout = 6
    publish("LastingJob", 0.5)
    @server = SolidJobs::Conductor.new(config: @config).start
    wait_until(5) { count(LastingJob::STARTED) == 1 }

    results = nil
    elapsed = seconds { results = @server.stop }

    assert_equal 1, results.sum { |result| result.fetch(:processed) }
    assert_equal 1, count(LastingJob::ENDED)
    assert_operator elapsed, :<, 4
  end

  # The job in progress belongs to this server until it has ended.
  def test_the_heartbeat_goes_on_until_the_last_job_has_ended
    @config.shutdown_timeout = 5
    publish("LastingJob", 1.2)
    with_beat_interval(0.1) do
      @server = SolidJobs::Conductor.new(config: @config).start
      wait_until(5) { count(LastingJob::STARTED) == 1 }
      stopping_since = Time.now.to_f
      stop = Thread.new { @server.stop }
      sleep 0.8
      last_beat = beat(@config.identity)
      stop.join

      assert_operator last_beat - stopping_since, :>, 0.4
      assert_empty redis("SMEMBERS", SolidJobs::Keyspace::NODES)
    end
  end

  def test_a_server_that_works_can_be_stopped_again_and_again
    @config.shutdown_timeout = 4
    100.times { publish("LastingJob", 0.005) }
    8.times do |cycle|
      started = count(LastingJob::STARTED)
      50.times { publish("LastingJob", 0.005) }
      server = SolidJobs::Conductor.new(config: @config).start
      wait_until(5) { count(LastingJob::STARTED) > started + 5 }
      results = nil
      elapsed = seconds { results = server.stop }

      assert_operator elapsed, :<, 4, "stop #{cycle}: #{@log.string.lines.last}"
      assert_equal 2, results.compact.size
    end
  end

  private

  def start_command(*arguments, env: {}, ruby: [], redis: @redis_config.server_url)
    @command = CliProcess.ruby(
      *ruby, "-I", CliProcess::LIB, CliProcess::EXE, "--require", APPLICATION, *arguments,
      env: {"REDIS_URL" => redis}.merge(env),
    ).start
  end

  # The server reads this constant each time.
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

  def publish(task, *arguments)
    SolidJobs::Publisher.new(config: @config).publish(
      "task" => task, "arguments" => arguments, "channel" => "default", "max_failures" => 0,
    )
  end

  def beat(identity)
    Float(redis("HGET", SolidJobs::Keyspace.node(identity), "beat") || 0)
  end

  def count(key)
    Integer(redis("GET", key) || 0)
  end

  def redis(*command)
    @config.redis_pool.call(*command)
  end

  def wait_until(timeout)
    deadline = monotonic + timeout
    until yield
      flunk "nothing happened within #{timeout} s: #{@command&.result&.stdout}#{@log.string}" if monotonic >= deadline

      sleep 0.01
    end
  end

  def seconds
    started = monotonic
    yield
    monotonic - started
  end

  def monotonic = Process.clock_gettime(Process::CLOCK_MONOTONIC)
end
