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
    @config = SolidJobs::Blueprint.new(redis: RedisTestServer.config)
    @config.redis_pool.call("FLUSHDB")
  end

  def teardown
    @command&.cleanup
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

  def test_the_application_is_loaded_in_the_environment_of_the_command_line
    start_command("--environment", "production", env: {"RAILS_ENV" => "test", "RACK_ENV" => nil})

    assert_equal "production production", @config.redis_pool.call("HGET", "solid-jobs:command", "environment")
  end

  # Nothing has started yet.
  def test_a_signal_while_the_application_loads_ends_the_command_at_once
    launch_command(env: {"LOAD_SECONDS" => "30"})
    wait_until { count("loads") == 1 }
    @command.signal("TERM")

    assert_equal "TERM", @command.wait(timeout: 10).signal
  end

  def test_a_signal_while_a_component_starts_is_obeyed_after_the_start
    proxy = RedisFaultProxy.new(@config.redis_config.server_url).start
    proxy.delay_next_request_for_argument!("busy", 1) # in the first beat
    launch_command(env: {"REDIS_URL" => proxy.url})
    wait_until { !proxy.late_request_pending? }
    @command.signal("TERM")

    assert_clean_end
  ensure
    proxy&.stop
  end

  # By then, the Engines work.
  def test_a_signal_during_a_hook_of_the_start_does_not_cut_a_job
    publish(1)
    launch_command(env: {"HOOK_SECONDS" => "1.5"})
    wait_until { count("started") == 1 }
    @command.signal("TERM")

    assert_clean_end
    assert_equal 1, count("completed"), "the job was cut"
  end

  # Some supervisors send it twice.
  def test_a_second_signal_does_not_cut_a_job
    start_command
    publish(0.5)
    wait_until { count("started") == 1 }
    %w[TERM TERM INT].each do |name|
      @command.signal(name)
      sleep 0.1
    end

    assert_clean_end
    assert_equal 1, count("completed"), "the job was cut"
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
    2.times { node.request_control(:shutdown) } # Redis can receive it twice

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

  def launch_command(*options, env: {})
    @command = CliProcess.solid_jobs(
      "--require", APPLICATION, "--concurrency", "1", "--timeout", "2", *options,
      env: {"REDIS_URL" => @config.redis_config.server_url}.merge(env),
    ).start
  end

  # Returns the identity of its node, once the server has started.
  def start_command(...)
    launch_command(...)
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
