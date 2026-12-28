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

# Ends its Engine, see "Failure boundaries" in docs/reliability.md.
class InterruptingJob
  include SolidJobs::Task

  def execute_task = raise(Interrupt, "from the job")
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

  def test_the_ractors_of_a_working_server_start_no_thread_and_wait_with_select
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
    ended = nil
    @config.on(:shutdown) { ended = count(LastingJob::ENDED) }
    @config.shutdown_timeout = 6
    publish("LastingJob", 0.5)
    @server = SolidJobs::Conductor.new(config: @config).start
    wait_until(5) { count(LastingJob::STARTED) == 1 }

    results = nil
    elapsed = seconds { results = @server.stop }

    assert_equal 1, results.sum { |result| result.fetch(:processed) }
    assert_equal 1, ended, "the hook of the shutdown comes after the last job"
    assert_operator elapsed, :<, 4
    assert_empty @server.abandoned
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
    descriptors = []
    8.times do |cycle|
      started = count(LastingJob::STARTED)
      50.times { publish("LastingJob", 0.005) }
      server = SolidJobs::Conductor.new(config: @config).start
      wait_until(5) { count(LastingJob::STARTED) > started + 5 }
      results = nil
      elapsed = seconds { results = server.stop }

      assert_operator elapsed, :<, 4, "stop #{cycle}: #{@log.string.lines.last}"
      assert_equal [], server.abandoned
      assert_equal 2, results.compact.size
      GC.start
      descriptors << Dir.children("/dev/fd").size
    end
    assert_operator descriptors.last, :<=, descriptors.first, "a stop leaves something open: #{descriptors}"
  end

  def test_a_server_that_was_stopped_can_start_again
    @server = SolidJobs::Conductor.new(config: @config)
    processed = Array.new(2) do |round|
      @server.start
      publish("LastingJob", 0)
      wait_until(5) { count(LastingJob::ENDED) == round + 1 }
      @server.stop.sum { |result| result.fetch(:processed) }
    end

    assert_equal [1, 1], processed
  end

  def test_a_second_start_is_refused_and_the_server_works_on
    @server = SolidJobs::Conductor.new(config: @config).start
    assert_raises(SolidJobs::Error) { @server.start }
    publish("LastingJob", 0.5)
    wait_until(5) { count(LastingJob::STARTED) == 1 }

    assert_equal 1, @server.stop.sum { |result| result.fetch(:processed) }
  end

  # Before Ruby 4.0, a Ractor only has room for one waiting thread. The one that waited
  # for the orders of the server was lost once a job had waited for another Ractor: the
  # server gave this Engine up, and cut its job.
  def test_an_engine_stops_at_once_after_a_job_has_waited_for_another_ractor
    ["a Ractor", "a library", "a constant"].each do |what|
      redis("FLUSHDB")
      3.times { publish("LifecycleJob", 0.1) }
      publish("WaitingJob", what)
      80.times { publish("LifecycleJob", 0.1) }
      start_command("--concurrency", "1", "--timeout", "5", env: {"STOP_GRACE" => "0.3"})
      wait_until(20) { count("solid-jobs:lifecycle") >= 6 }
      taken = count("solid-jobs:lifecycle")
      result = stop_command

      assert_equal 0, result.exitstatus, "#{what}: #{result.stdout}"
      assert_operator count("solid-jobs:lifecycle") - taken, :<, 20, "it goes on with the next jobs, #{what}"
    end
  end

  def test_an_engine_is_quiet_after_a_job_has_waited_for_another_ractor
    publish("LifecycleJob", 0.3)
    publish("WaitingJob", "a Ractor")
    publish("LifecycleJob", 0)
    start_command("--concurrency", "1")
    wait_until(20) { count("solid-jobs:lifecycle") == 2 }
    @command.signal("TSTP")
    node = SolidJobs::Keyspace.node(@command.node_identity(@config.redis_pool))
    wait_until(20) { redis("HGET", node, "quiet") == "true" }
    publish("LifecycleJob", 0)
    sleep 1

    assert_equal 2, count("solid-jobs:lifecycle")
    assert_equal 0, stop_command.exitstatus
  end

  # Only those that take jobs obey this order.
  def test_the_scheduler_of_a_quiet_server_still_gives_planned_jobs_to_their_channel
    @server = SolidJobs::Conductor.new(config: @config).start
    @server.quiet
    sleep 0.3
    publish("LastingJob", 0, run_at: Time.now.to_f + 0.2)
    wait_until(10) { redis("LLEN", channel) == 1 }
    sleep 0.3

    assert_equal 0, count(LastingJob::STARTED)
  end

  # Each Engine got the order as a message. One that had ended refused it, and this error
  # stopped the server.
  def test_a_server_can_be_quiet_although_an_engine_has_ended
    publish("InterruptingJob")
    capture_subprocess_io do # Ruby shows what has ended the Engine
      @server = SolidJobs::Conductor.new(config: @config).start
      wait_until(5) { @server.ractors.any? { |ractor| !accepts_messages?(ractor) } }
    end
    @server.quiet
    sleep 0.5
    publish("LastingJob", 0)
    sleep 0.5

    assert_equal 0, count(LastingJob::STARTED)
  end

  def test_a_job_that_waits_for_another_ractor_for_ever_goes_back_to_its_channel
    publish("WaitingJob", "the end of time")
    start_command("--concurrency", "1", "--timeout", "0.5")
    wait_until(20) { count("solid-jobs:waiting") == 1 }
    result = stop_command

    assert_equal 0, result.exitstatus, result.stdout
    assert_equal 1, redis("LLEN", channel)
  end

  def test_the_scheduler_stops_after_an_instrumenter_has_waited_for_another_ractor
    publish("LifecycleJob", 0)
    start_command(
      "--concurrency", "1", "--timeout", "5", env: {"WAITING_INSTRUMENTER" => "true", "STOP_GRACE" => "0.3"},
    )
    wait_until(20) { count("solid-jobs:lifecycle") == 1 }
    publish("LifecycleJob", 0, run_at: Time.now.to_f + 0.5)
    wait_until(20) { count("solid-jobs:lifecycle") == 2 && count("solid-jobs:waiting") == 1 }
    result = stop_command

    assert_equal 0, result.exitstatus, result.stdout
  end

  # With execution_mode = :thread, the jobs of SolidEngine run in the Ractor that waits
  # for the end of the Engines: only one of the two waits ended, or none.
  def test_a_server_stops_although_a_job_in_a_thread_waits_for_another_ractor
    orders = SolidJobs::Orders.new
    server = SolidJobs::Conductor.new(config: @config)
    job = Thread.new { sleep 0.3; SolidJobs::RactorSupport.value(Ractor.new { sleep 0.3 }) }
    assume_started(
      server, ractors: [listener(orders, lasts: 1)], heartbeat: Ractor.new { Ractor.receive }, orders: orders,
    )
    server.instance_variable_set(:@backend_threads, [job])
    stop = Thread.new { server.stop }

    assert stop.join(10), "the stop never ends"
    assert_equal [{processed: 1, failed: 0}], stop.value
    assert_empty server.abandoned
  end

  # A thread that was cut in such a wait spoiled the next wait of the server.
  def test_a_server_stops_although_a_job_in_a_thread_waits_for_another_ractor_for_ever
    server = SolidJobs::Conductor.new(config: @config, stop_grace: 0.5)
    @config.shutdown_timeout = 0.1
    ever = Ractor.new { Ractor.receive }
    job = Thread.new { SolidJobs::RactorSupport.value(ever) }
    assume_started(server, ractors: [], heartbeat: Ractor.new { Ractor.receive.tap { sleep 0.3 } })
    server.instance_variable_set(:@backend_threads, [job])
    stop = Thread.new { server.stop }

    assert stop.join(10), "the stop never ends"
    assert_equal ["backend worker 0"], server.abandoned
    refute job.alive?, "the job goes on"
  ensure
    ever&.send(:end)
  end

  # The main Ractor loads the library, although it waits for the end of the Engine.
  def test_a_job_can_still_load_a_library_during_the_stop
    publish("LateJob", 1)
    start_command("--concurrency", "1", "--timeout", "5")
    wait_until(20) { count("solid-jobs:lifecycle") == 1 }
    result = stop_command

    assert_equal 0, result.exitstatus, result.stdout
    assert_equal 0, redis("LLEN", channel)
    # An older Ruby can refuse to load a library in a Ractor.
    assert_equal 0, redis("ZCARD", SolidJobs::Keyspace::DISCARDED) if RUBY_VERSION >= "3.4"
  end

  # The Engines work before the last steps of a start.
  def test_a_server_whose_start_fails_stops_after_its_jobs
    @config.channels = %w[default other]
    @config.channel_backends = {"other" => :unknown}
    publish("LastingJob", 0.5)

    assert_kind_of SolidJobs::ConfigurationError, assert_failed_start(Ractor::RemoteError).cause
  end

  def test_a_server_whose_hook_fails_stops_after_its_jobs
    failure = -> { raise "broken hook" }
    @config.on(:startup) do
      wait_until(5) { count(LastingJob::STARTED) == 1 }
      failure.call
    end
    publish("LastingJob", 0.5)

    assert_equal "broken hook", assert_failed_start(RuntimeError).message
    assert_equal 1, count(LastingJob::ENDED)

    failure = -> { exit 3 }
    redis("FLUSHDB")
    publish("LastingJob", 0.5)

    assert_equal 3, assert_failed_start(SystemExit).status
    assert_equal 1, count(LastingJob::ENDED)
  end

  # Ctrl-C in a program that runs a Conductor itself, while all components wait.
  def test_a_start_that_is_interrupted_ends_at_once
    SolidJobs::StartupBarrier.define_singleton_method(:new) do |*arguments|
      super(*arguments).tap { |barrier| barrier.define_singleton_method(:run!) { raise Interrupt } }
    end
    elapsed = seconds do
      assert_failed_start(Interrupt)
      @config.backends = {engine: {adapter: :solid_engine, url: "unix:///nowhere"}}
      @config.backend = :engine
      assert_failed_start(Interrupt)
    end

    assert_operator elapsed, :<, 15 # a stop would wait for them for 30 s
  ensure
    SolidJobs::StartupBarrier.singleton_class.remove_method(:new)
  end

  # Before 0.6.2, each of them had the whole time for itself, four times.
  def test_all_components_have_the_same_deadline
    server = SolidJobs::Conductor.new(config: @config, stop_grace: 0.2)
    @config.shutdown_timeout = 0.3
    deaf = Array.new(10) { Ractor.new { loop { break if Ractor.receive == :end } } }
    assume_started(server, ractors: deaf.first(8), scheduler: deaf[8], heartbeat: deaf[9])

    results = nil
    elapsed = seconds { results = server.stop }

    assert_operator elapsed, :<, 3
    assert_equal [nil] * 8, results
    components = [*Array.new(8) { |index| "processor #{index}" }, "scheduler", "heartbeat"]
    assert_equal components, server.abandoned
    components.each { |name| assert_includes @log.string, "SolidJobs #{name} did not stop; abandoning it" }
    refute server.running?
    error = assert_raises(SolidJobs::Error) { server.start }
    assert_includes error.message, "processor 0"
  ensure
    deaf&.each { |ractor| ractor.send(:end) }
  end

  def test_an_engine_that_had_failed_does_not_keep_the_others_from_ending
    failed = Ractor.new do
      Thread.current.report_on_exception = false
      raise ArgumentError, "broken Engine"
    end
    orders = SolidJobs::Orders.new
    sound = listener(orders)
    heartbeat = Ractor.new { Ractor.receive }
    server = SolidJobs::Conductor.new(config: @config)
    wait_until(5) { !accepts_messages?(failed) }
    assume_started(server, ractors: [failed, sound], heartbeat: heartbeat, orders: orders)

    assert_equal [nil, {processed: 1, failed: 0}], server.stop
    assert_equal ["processor 0"], server.abandoned
    assert_match(/processor 0 had failed: .*broken Engine/, @log.string)
    refute accepts_messages?(heartbeat), "the heartbeat goes on"
  end

  # Its Ractor was busy until then, for example in a library that lets no thread run.
  def test_an_abandoned_component_still_hears_the_stop
    server = SolidJobs::Conductor.new(config: @config, stop_grace: 1)
    @config.shutdown_timeout = 0.1
    orders = SolidJobs::Orders.new
    late = listener(orders, busy: true)
    assume_started(server, ractors: [late], heartbeat: Ractor.new { Ractor.receive }, orders: orders)

    assert_equal [nil], server.stop
    assert_equal ["processor 0"], server.abandoned
    GC.start
    late.send(:go_on)
    assert_equal({processed: 1, failed: 0}, SolidJobs::RactorSupport.value(late))
  end

  # Ruby waits for every Ractor before the process ends.
  def test_the_command_ends_although_a_component_does_not
    publish("EndlessJob")
    start_command("--concurrency", "1", "--timeout", "0.2", env: {"STOP_GRACE" => "0.3"})
    wait_until(20) { count("solid-jobs:lifecycle") == 1 }
    # Unlike a signal, this request waits until the command can obey it.
    SolidJobs::Node.new(@command.node_identity(@config.redis_pool), config: @config).request_control(:shutdown)
    result = @command.wait(timeout: 15)

    refute result.timed_out, "the process stays"
    assert_equal 1, result.exitstatus, result.stderr
    assert_includes result.stdout, "SolidJobs processor 0 did not stop; abandoning it"
    assert_includes result.stdout, "the application has said goodbye"
  end

  def test_the_command_ends_although_its_start_has_failed_and_a_component_does_not_end
    publish("EndlessJob")
    start_command(
      "--concurrency", "1", "--timeout", "0.2", env: {"STOP_GRACE" => "0.3", "BROKEN_HOOK" => "true"},
    )
    result = @command.wait(timeout: 30)

    refute result.timed_out, "the process stays"
    assert_equal 1, result.exitstatus
    assert_includes result.stderr, "broken hook"
    assert_includes result.stdout, "SolidJobs processor 0 did not stop; abandoning it"
  end

  # A buffer would hold it back. On macOS, each beat empties this buffer.
  def test_a_message_of_the_command_is_in_its_output_at_once
    publish("LifecycleJob", 0)
    start_command("--concurrency", "1", env: {"BEAT_INTERVAL" => "60"})
    wait_until(20) { count("solid-jobs:lifecycle") == 1 }
    sleep 0.5
    @command.signal("TTIN")

    wait_until(10) { @command.result.stdout.match?(/INFO -- : Thread \d+: /) }
  end

  private

  def assert_failed_start(error)
    @config.on(:shutdown) { flunk "the server had not started" }
    server = SolidJobs::Conductor.new(config: @config)
    raised = assert_raises(error) { server.start }

    refute server.running?
    assert_empty server.abandoned
    assert_equal count(LastingJob::STARTED), count(LastingJob::ENDED), "a job was cut"
    assert_empty redis("KEYS", "solid_jobs:node*")
    raised
  end

  def start_command(*arguments, env: {}, ruby: [], redis: @redis_config.server_url)
    @command = CliProcess.ruby(
      *ruby, "-I", CliProcess::LIB, CliProcess::EXE, "--require", APPLICATION, *arguments,
      env: {"REDIS_URL" => redis}.merge(env),
    ).start
  end

  def stop_command
    @command.signal("TERM")
    @command.wait(timeout: 15).tap { @command.cleanup }
  end

  # Hears the stop, goes on for a while (+lasts+), then ends with this result. A busy one
  # first waits for a message.
  def listener(orders, busy: false, lasts: 0)
    Ractor.new(orders.to_ractor, busy, lasts) do |pipes, wait, rest|
      Ractor.receive if wait
      heard = Queue.new
      thread = SolidJobs::Orders.listen(pipes) { |order| heard << order }
      order = heard.pop
      sleep rest
      SolidJobs::RactorSupport.end_thread(thread)
      {processed: 1, failed: 0} if order == :stop
    end
  end

  def assume_started(server, ractors:, heartbeat:, scheduler: nil, orders: SolidJobs::Orders.new)
    {started: true, ractors: ractors, scheduler: scheduler, heartbeat: heartbeat, orders: orders}.each do |name, value|
      server.instance_variable_set(:"@#{name}", value)
    end
  end

  def accepts_messages?(ractor)
    ractor.send(:nothing)
    true
  rescue Ractor::ClosedError
    false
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

  def publish(task, *arguments, run_at: nil)
    SolidJobs::Publisher.new(config: @config).publish({
      "task" => task, "arguments" => arguments, "channel" => "default", "max_failures" => 0, "run_at" => run_at,
    }.compact)
  end

  def channel = SolidJobs::Keyspace.channel("default")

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
