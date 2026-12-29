# frozen_string_literal: true

require_relative "test_helper"
require_relative "support/cli_process"
require_relative "support/redis_test_server"
require "json"

# Real servers, and jobs that end them. The rules themselves are in
# crash_limit_test.rb.
class DeadlyJobTest < Minitest::Test
  APPLICATION = File.expand_path("support/deadly_application.rb", __dir__)

  def setup
    super
    SolidJobs.testing!(:disable)
    @config = SolidJobs::Blueprint.new(redis: RedisTestServer.config, concurrency: 1)
    redis("FLUSHDB")
  end

  def teardown
    @command&.cleanup
    @config.close
    super
  end

  # The long job is running each of the first three times.
  def test_a_job_that_kills_its_server_is_abandoned_and_the_others_end
    publish("LongJob", 3)
    deadly = publish("DeadlyJob", "server")
    deaths = 0
    until count("ended") == 1 && discarded.any?
      start_command
      deaths += 1 if @command.wait_for(timeout: 30) { count("ended") == 1 && discarded.any? }.nil?
      assert_operator deaths, :<=, 4, @command.result.stdout
      next unless @command.exited?

      assert_equal "KILL", @command.result.signal, @command.result.stdout
      @command.cleanup
      silence_the_servers
    end

    assert_equal [4, 3, 1], [deaths, count("together"), count("alone")]
    assert_equal [[deadly, "SolidJobs::TooManyCrashes", 4]],
      discarded.map { |job| job.values_at("id", "exception_type", "crash_count") }
    end_of_the_command(0)
    assert_empty redis("KEYS", "solid_jobs:node:*")
  end

  # Such a server stops by itself, and its other Engines end their jobs.
  def test_a_job_that_ends_its_engine_is_abandoned_as_well
    deadly = publish("DeadlyJob", "engine")
    4.times do |crash|
      publish("LongJob", 0.5)
      start_command
      result = @command.wait(timeout: 30)
      assert_equal 1, result.exitstatus, result.stdout
      assert_equal [crash + 1, crash + 1], [count("together"), count("ended")], "the job of the other Engine was cut"
      @command.cleanup
    end
    start_command
    wait_until { discarded.any? }

    assert_equal [[deadly, 4]], discarded.map { |job| job.values_at("id", "crash_count") }
    end_of_the_command(0)
    assert_equal 4, count("together")
  end

  # A supervisor that does not wait long enough ends the server in the middle of
  # its stop.
  def test_the_jobs_of_a_server_that_is_killed_during_its_stop_are_not_counted
    job = publish("LongJob", 60)
    start_command
    wait_until { count("started") == 1 }
    @command.signal("TERM")
    wait_until { redis("HVALS", claims.first).all? { |claim| JSON.parse(claim)["stopping"] } }
    @command.signal("KILL")
    @command.wait(timeout: 5)
    silence_the_servers

    assert_equal 1, SolidJobs::Recovery.call(config: @config).result
    assert_equal [job], redis("LRANGE", "solid_jobs:channel:default", 0, -1).map { |raw| JSON.parse(raw)["id"] }
    assert_empty redis("KEYS", "solid_jobs:crashes:*")
  end

  private

  def start_command
    @command = CliProcess.ruby(
      "-I", CliProcess::LIB, CliProcess::EXE, "--require", APPLICATION, "--concurrency", "2", "--timeout", "10",
      env: {"REDIS_URL" => @config.redis_config.server_url},
    ).start
  end

  def end_of_the_command(status)
    @command.signal("TERM")
    result = @command.wait(timeout: 15)
    refute result.timed_out, result.stdout
    assert_equal status, result.exitstatus, result.stdout
  end

  # As if their last beat were old.
  def silence_the_servers
    redis("SMEMBERS", SolidJobs::Keyspace::NODES).each { |identity| redis("DEL", SolidJobs::Keyspace.node(identity)) }
  end

  def claims = redis("KEYS", "solid_jobs:node:*:claims")

  def discarded
    redis("ZRANGE", SolidJobs::Keyspace::DISCARDED, 0, -1).map { |raw| JSON.parse(raw) }
  end

  def publish(task, *arguments)
    SolidJobs::Publisher.new(config: @config).publish(
      "task" => task, "arguments" => arguments, "channel" => "default", "max_failures" => 25,
    )
  end

  def redis(*command) = @config.redis_pool.call(*command)

  def count(event) = Integer(redis("GET", "solid-jobs:deadly:#{event}") || 0)

  def wait_until(timeout: 30)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout
    until yield
      if Process.clock_gettime(Process::CLOCK_MONOTONIC) >= deadline
        flunk "nothing happened within #{timeout} s: #{@command&.result&.stdout}"
      end

      sleep 0.01
    end
  end
end
