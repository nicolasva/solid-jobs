# frozen_string_literal: true

require_relative "test_helper"
require_relative "support/cli_process"
require_relative "support/redis_test_server"
require_relative "support/solid_engine_socket"
require "json"
require "logger"
require "stringio"

# Keeps the event in Redis: it comes from another Ractor.
module DegradedRecorder
  EVENTS = "solid-jobs:supervised:events"

  def self.instrument(name, payload)
    SolidJobs.config.redis_pool.call("RPUSH", EVENTS, JSON.generate(payload)) if name == "worker.degraded"
  end
end

class SupervisedJob
  include SolidJobs::Task

  def execute_task(way)
    Thread.exit if way == "exit"
    SolidJobs.config.redis_pool.call("INCR", "solid-jobs:supervised:ended")
  end
end

# What a server does when one of its parts ends by itself (SJ-C-03). It went on
# without this part, and still said that it was running. When it had no Engine
# left, it did nothing more, and its node looked alive.
class SupervisionTest < Minitest::Test
  APPLICATION = File.expand_path("support/supervised_application.rb", __dir__)
  ENGINE = ENV["SOLID_ENGINE_BIN"]

  def setup
    super
    SolidJobs.testing!(:disable)
    @config = SolidJobs::Blueprint.new(redis: RedisTestServer.config, concurrency: 2)
    @config.logger = Logger.new(@log = StringIO.new)
    redis("FLUSHDB")
  end

  def teardown
    @command&.cleanup
    @server&.stop
    stop_solid_engine
    @config.close
    super
  end

  # --- The command: a supervisor starts it again ----------------------------

  def test_the_command_ends_when_an_engine_has_ended_and_loses_no_job
    start_command
    publish("LastingJob", 1.5)
    wait_until { count("started") == 1 }
    quitting = publish("QuittingJob")
    result = end_of_the_command

    assert_equal 1, count("ended"), "the job of the other Engine was cut"
    assert_match(/processor \d has ended by itself while it was handling job #{quitting} \(QuittingJob\): no error/, result.stdout)
    assert_empty redis("SMEMBERS", SolidJobs::Keyspace::NODES)

    start_command # the next one
    wait_until { count("ended") == 2 }
    @command.signal("TERM")

    assert_equal 0, @command.wait(timeout: 15).exitstatus, @command.result.stdout
    assert_equal 2, count("quitting")
    assert_empty redis("KEYS", "solid_jobs:node:*")
  end

  # An unexpected error, between two jobs.
  def test_the_command_ends_when_a_defect_has_ended_an_engine_without_a_job
    start_command("--concurrency", "1", env: {"BROKEN_CLAIMS" => "true"})
    publish("LastingJob", 0)
    wait_until { count("ended") == 1 }
    ask_for_a_death
    result = end_of_the_command

    assert_match(/processor \d has ended by itself: KeyError: a defect: .*supervised_application\.rb:\d+/, result.stdout)
  end

  # Each Engine sends it messages, and ended at the next one.
  def test_the_command_ends_when_its_heartbeat_has_ended
    %w[raise exit].each do |way|
      redis("FLUSHDB")
      start_command(env: {"DEADLY" => "process.observed,#{way}", "BEAT_INTERVAL" => "0.1"})
      publish("LastingJob", 1)
      wait_until { count("started") == 1 }
      ask_for_a_death
      result = end_of_the_command

      assert_match(/heartbeat has ended by itself: #{way == "exit" ? "no error" : "Interrupt: from the instrumenter"}/, result.stdout)
      refute_match(/processor \d/, result.stdout, "it takes the Engines with it")
      assert_equal 1, count("ended"), "a job was cut"
      assert_empty redis("KEYS", "solid_jobs:node:*:claimed:*"), "a job runs again"
    end
  end

  def test_the_command_ends_when_its_scheduler_has_ended
    start_command(env: {"DEADLY" => "job.enqueued,exit"})
    ask_for_a_death
    publish("LastingJob", 0, run_at: Time.now.to_f + 0.1)

    assert_match(/scheduler has ended by itself: no error/, end_of_the_command.stdout)
  end

  def test_the_command_ends_when_a_worker_of_solid_engine_has_ended
    each_execution_mode do |mode|
      publish_to_solid_engine("LastingJob", 1)
      wait_until { count("started") == 1 }
      quitting = publish_to_solid_engine("QuittingJob")
      result = end_of_the_command

      assert_equal 1, count("ended"), "#{mode}: the job of the other worker was cut"
      assert_match(/backend worker \d has ended by itself while it was handling job #{quitting} \(QuittingJob\)/, result.stdout, mode)
    end
  end

  # A hook of the application receives the server, and can stop it later.
  def test_the_command_ends_without_an_error_when_the_application_has_stopped_the_server
    start_command(env: {"STOPS_THE_SERVER" => "true"})
    result = @command.wait(timeout: 15)

    refute result.timed_out, "the command goes on without its server"
    assert_equal 0, result.exitstatus, result.stdout
    refute_match(/ERROR/, result.stdout)
  end

  # --- What does not end it -------------------------------------------------

  # Ruby raises the signals in the main thread only, and no job runs there.
  def test_a_signal_that_a_job_of_solid_engine_raises_only_ends_this_job
    start_solid_engine
    start_command("--concurrency", "1", env: {"ENGINE_URL" => @engine_url, "EXECUTION_MODE" => "thread"})
    %w[InterruptingJob TerminatingJob].each { |job| publish_to_solid_engine(job) }
    publish_to_solid_engine("LastingJob", 0)
    wait_until { count("ended") == 1 }
    @command.signal("TERM")
    result = @command.wait(timeout: 15)

    assert_equal 0, result.exitstatus, result.stdout
    refute_match(/by itself/, result.stdout)
  end

  def test_a_signal_that_a_job_raises_only_ends_this_job
    interrupting = publish("InterruptingJob")
    start_command("--concurrency", "1")
    publish("LastingJob", 0)
    wait_until { count("ended") == 1 }

    discarded = redis("ZRANGE", SolidJobs::Keyspace::DISCARDED, 0, -1).map { |job| JSON.parse(job) }
    assert_equal [[interrupting, "Interrupt", "from the job"]],
      discarded.map { |job| job.values_at("id", "exception_type", "exception_message") }
    @command.signal("TERM")
    assert_equal 0, @command.wait(timeout: 15).exitstatus, @command.result.stdout
  end

  # In a thread of the main Ractor, the end of the new process passes through the worker.
  def test_the_end_of_a_process_that_a_job_forks_is_not_the_end_of_a_worker
    start_solid_engine
    start_command(env: {"ENGINE_URL" => @engine_url, "EXECUTION_MODE" => "thread"})
    publish_to_solid_engine("ForkingJob")
    wait_until { count("ended") == 1 }
    sleep 1 # the command looks every half second
    @command.signal("TERM")
    result = @command.wait(timeout: 15)

    assert_equal 0, result.exitstatus, result.stdout
    refute_match(/by itself/, result.stdout)
  end

  # Ruby 4.0 took the thread that extends the lease for the one that runs the jobs: this
  # worker did not wait, it ended with "deadlock; recursive locking".
  def test_a_job_can_end_while_its_lease_is_being_extended
    start_solid_engine
    start_command("--concurrency", "1", env: {"ENGINE_URL" => @engine_url, "EXECUTION_MODE" => "ractor", "LEASE_MS" => "3000"})
    publish_to_solid_engine("LastingJob", 1.5) # the extension leaves after a second
    wait_until { count("started") == 1 }
    Process.kill("STOP", @engine)
    wait_until { count("ended") == 1 }
    sleep 0.2
    Process.kill("CONT", @engine)
    publish_to_solid_engine("LastingJob", 0)
    wait_until { count("ended") >= 2 }
    @command.signal("TERM")
    result = @command.wait(timeout: 15)

    assert_equal 0, result.exitstatus, result.stdout
    refute_match(/by itself/, result.stdout)
  end

  # --- A program that runs a Conductor itself -------------------------------

  def test_a_conductor_that_has_lost_an_engine_says_so_and_goes_on_until_its_stop
    @config.instrumenter = DegradedRecorder
    @server = SolidJobs::Conductor.new(config: @config).start
    assert_predicate @server, :running?
    quitting = publish("SupervisedJob", "exit")
    wait_until { !@server.running? }
    publish("SupervisedJob", "return")
    wait_until { count("ended") == 1 }
    @server.quiet
    results = @server.stop

    assert_equal [{processed: 1, failed: 0}], results.compact
    lost = results.index(nil)
    assert_equal ["processor #{lost}"], @server.abandoned
    assert_equal(
      [{"job_id" => quitting, "queue" => "default", "job_class" => "SupervisedJob", "node_id" => @config.identity,
        "component" => "processor #{lost}", "ractor_id" => lost, "worker_id" => lost}],
      redis("LRANGE", DegradedRecorder::EVENTS, 0, -1).map { |event| JSON.parse(event) },
    )
    assert_empty @server.stop
    assert_raises(IOError, "its pipes stay open") { @server.instance_variable_get(:@orders).give(:stop) }
    assert_includes assert_raises(SolidJobs::Error) { @server.start }.message, "processor #{lost} did not end as it should"
  end

  def test_a_conductor_whose_heartbeat_has_ended_can_be_quiet
    server = SolidJobs::Conductor.new(config: @config)
    orders = SolidJobs::Orders.new
    ended = Ractor.new { nil }
    SolidJobs::RactorSupport.value(ended)
    {started: true, orders: orders, heartbeat: ended}.each { |name, value| server.instance_variable_set(:"@#{name}", value) }

    assert_same server, server.quiet
  ensure
    orders&.close
  end

  def test_a_conductor_that_loses_nothing_gives_no_alarm
    @config.instrumenter = DegradedRecorder
    2.times do |round|
      @server = SolidJobs::Conductor.new(config: @config).start
      publish("SupervisedJob", "return")
      wait_until { count("ended") == round + 1 }

      assert_predicate @server, :running?
      @server.stop
      refute_predicate @server, :running?
      assert_empty @server.abandoned
    end
    assert_equal 0, redis("LLEN", DegradedRecorder::EVENTS)
    refute_match(/by itself/, @log.string)
  end

  # Ruby ends the parts of a program that ends without a stop. None of them can tell
  # it from Thread.exit.
  def test_an_end_without_an_error_names_a_forgotten_stop
    orders = SolidJobs::Orders.new
    @config.instrumenter = SolidJobs::NullInstrumenter
    Thread.new do
      SolidJobs::Supervision.call(orders.to_ractor, @config, "scheduler") { Thread.exit }
    end.join

    assert_match(/scheduler has ended by itself: no error, .* Thread\.exit, .* without Conductor#stop$/, @log.string)
  ensure
    orders&.close
  end

  private

  # Its supervisor would start another one now.
  def end_of_the_command
    result = @command.wait(timeout: 15)
    @command.cleanup

    refute result.timed_out, -> { "the server goes on: #{result.stdout}" }
    assert_equal 1, result.exitstatus, -> { "#{result.stdout}#{result.stderr}" }
    ended = result.stdout.scan(/SolidJobs (.+?) has ended by itself/).flatten
    refute_empty ended, result.stdout
    assert_equal ended.sort, result.stdout[/SolidJobs ends with status 1 because of (.+)$/, 1].to_s.split(", ").sort
    result
  end

  def start_command(*arguments, env: {})
    @command = CliProcess.ruby(
      "-I", CliProcess::LIB, CliProcess::EXE, "--require", APPLICATION, "--concurrency", "2", "--timeout", "5", *arguments,
      env: {"REDIS_URL" => @config.redis_config.server_url}.merge(env),
    ).start
  end

  def ask_for_a_death = redis("SET", "solid-jobs:supervised:death", 1)

  def each_execution_mode
    %w[ractor thread].each do |mode|
      redis("FLUSHDB")
      start_solid_engine
      start_command(env: {"ENGINE_URL" => @engine_url, "EXECUTION_MODE" => mode})
      yield mode
    ensure
      stop_solid_engine
    end
  end

  def start_solid_engine
    skip "SOLID_ENGINE_BIN not set" unless ENGINE && File.executable?(ENGINE)
    @directory = Dir.mktmpdir("se-sup-", "/tmp")
    socket = File.join(@directory, "engine.sock")
    File.write(File.join(@directory, "engine.toml"), "[server]\nunix_socket = \"#{socket}\"\n")
    @engine = spawn(ENGINE, "--config", File.join(@directory, "engine.toml"), out: File::NULL, err: File::NULL)
    SolidEngineSocket.wait(socket)
    @engine_url = "unix://#{socket}"
  end

  def stop_solid_engine
    return unless @engine

    Process.kill("KILL", @engine)
    Process.wait(@engine)
    @engine = nil
    FileUtils.remove_entry(@directory)
  end

  def publish_to_solid_engine(task, *arguments)
    client = SolidJobs::Backends::SolidEngine.new(url: @engine_url)
    client.enqueue({"task" => task, "arguments" => arguments, "channel" => "default", "max_failures" => 0}).fetch(:id)
  ensure
    client&.close
  end

  def publish(task, *arguments, run_at: nil)
    SolidJobs::Publisher.new(config: @config).publish({
      "task" => task, "arguments" => arguments, "channel" => "default", "max_failures" => 0, "run_at" => run_at,
    }.compact)
  end

  def redis(*command) = @config.redis_pool.call(*command)

  def count(event) = Integer(redis("GET", "solid-jobs:supervised:#{event}") || 0)

  def wait_until(timeout: 15)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout
    until yield
      if Process.clock_gettime(Process::CLOCK_MONOTONIC) >= deadline
        flunk "nothing happened within #{timeout} s: #{@command&.result&.stdout}#{@log.string}"
      end

      sleep 0.01
    end
  end
end
