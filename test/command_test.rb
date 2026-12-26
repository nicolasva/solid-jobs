# frozen_string_literal: true

require_relative "test_helper"
require_relative "support/cli_process"
require_relative "support/redis_fault_proxy"
require_relative "support/redis_test_server"
require "stringio"

# exe/solid-jobs as the README starts it, in a process of its own (SJ-C-01).
class CommandTest < Minitest::Test
  APPLICATION = File.expand_path("support/command_application.rb", __dir__)
  # Its main loop looks for a signal every half second.
  SEVERAL_ROUNDS = 1.6

  def setup
    super
    SolidJobs.testing!(:disable)
    redis = RedisTestServer.config
    @config = SolidJobs::Blueprint.new(redis: redis)
    @config.redis_pool.call("FLUSHDB")
    @command = CliProcess.solid_jobs(
      "--require", APPLICATION, "--concurrency", "1", "--timeout", "2",
      env: {"REDIS_URL" => redis.server_url},
    )
  end

  def teardown
    @command.cleanup
    @config.close
    super
  end

  def test_the_command_works_until_a_signal_ends_it
    start_command
    assert_still_running
    publish(0.5)
    wait_until { count("started") == 1 }
    @command.signal("TERM")

    assert_clean_end
    assert_equal 1, count("completed"), "it did not wait for its job"
  end

  def test_the_command_obeys_the_signals_sent_to_its_node
    node = SolidJobs::Node.new(start_command, config: @config)
    signals = SolidJobs::Keyspace.node_signals(node.identity)
    node.request_control(:pause)
    wait_until { @config.redis_pool.call("LLEN", signals).zero? }
    sleep 0.3 # until the Engine knows it
    publish(0)
    assert_still_running
    assert_equal 0, count("started"), "a paused server takes no job"
    node.request_control(:shutdown)

    assert_clean_end
  end

  def test_an_outage_of_redis_does_not_end_the_command
    start_command
    RedisTestServer.interrupt
    assert_still_running
    RedisTestServer.restart
    publish(0)
    wait_until { count("completed") == 1 }
    @command.signal("TERM")

    result = assert_clean_end
    assert_equal 1, result.stdout.scan("Redis control signals failed").size, result.stdout
  end

  def test_each_outage_of_redis_is_reported_once
    proxy = RedisFaultProxy.new(@config.redis_config.server_url).start
    log = StringIO.new
    server = server_with(SolidRedis::Config.new(url: proxy.url, reconnect_attempts: 0), log)
    2.times do |outages|
      assert_equal outages, log.string.scan("Redis control signals failed").size
      assert_nil server.next_control_signal
      proxy.cut!
      3.times { assert_nil server.next_control_signal }
      proxy.restore!
    end

    assert_equal 2, log.string.scan("Redis control signals failed").size
  ensure
    server&.config&.close
    proxy&.stop
  end

  # Nothing listens on port 1: a question to Redis fails, and is logged.
  def test_a_server_without_a_redis_channel_never_asks_redis
    log = StringIO.new
    server = server_with(SolidRedis::Config.new(host: "127.0.0.1", port: 1), log)
    server.config.backend = :solid_engine

    assert_nil server.next_control_signal
    assert_empty log.string

    server.config.backend = :redis
    assert_nil server.next_control_signal
    assert_includes log.string, "Redis control signals failed"
  ensure
    server&.config&.close
  end

  private

  # Not started: only for the questions that the command asks it.
  def server_with(redis, log)
    config = SolidJobs::Blueprint.new(redis: redis)
    config.logger = Logger.new(log)
    SolidJobs::Conductor.new(config: config)
  end

  # Returns the identity of its node, once the server has started.
  def start_command
    @command.start
    assert @command.wait_for(timeout: 20) { count("starts") == 1 },
      -> { "the command did not start: #{@command.result.stderr}" }
    @command.node_identity(@config.redis_pool)
  end

  def assert_still_running
    @command.wait_for(timeout: SEVERAL_ROUNDS) { false }
    refute @command.exited?, -> { "the command ended by itself: #{@command.result.stderr}" }
  end

  def assert_clean_end
    result = @command.wait(timeout: 40)
    refute result.timed_out, -> { "the command did not end: #{result.stdout}" }
    assert_equal 0, result.exitstatus, result.stderr
    assert_empty @config.redis_pool.call("SMEMBERS", SolidJobs::Keyspace::NODES)
    result
  end

  def publish(duration)
    SolidJobs::Publisher.new(config: @config)
      .publish("task" => "CommandJob", "arguments" => [duration], "channel" => "default")
  end

  def wait_until(&condition)
    assert @command.wait_for(timeout: 10, &condition), -> { "#{@command.result.stdout}#{@command.result.stderr}" }
  end

  def count(event)
    @config.redis_pool.call("HGET", "solid-jobs:command", event).to_i
  end
end
