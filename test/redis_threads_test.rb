# frozen_string_literal: true

require_relative "test_helper"
require_relative "support/cli_process"
require_relative "support/redis_test_server"
require "json"
require "logger"
require "stringio"
require "tempfile"

# What these jobs use cannot be shared between Ractors, as in most applications.
module Unshareable
  LOCK = Mutex.new
  SEEN = [] # rubocop:disable Style/MutableConstant

  def self.see(*event) = LOCK.synchronize { SEEN << event }
end

class UnshareableJob
  include SolidJobs::Task

  def execute_task(number) = Unshareable.see(:job, number, Ractor.current.equal?(Ractor.main), task_id)
end

class ClosureJob
  include SolidJobs::Task

  calls = [] # a local variable of the class: its blocks cannot run in a Ractor
  define_singleton_method(:calls) { calls }
  SolidJobs.config.logger = Logger.new(File::NULL)
  task_options max_failures: 0
  after_final_failure { |_, error| calls << error.message }

  def execute_task = raise("no")
end

class PatientJob
  include SolidJobs::Task

  def execute_task(duration, stubborn = false)
    Unshareable.see(:started)
    sleep duration
    Unshareable.see(:ended)
  rescue SolidJobs::ExecutionHalt
    Unshareable.see(:halted)
    raise unless stubborn

    begin
      sleep
    ensure
      Unshareable.see(:cut)
    end
  end
end

# Never gives the lock of Ruby back by itself.
class ComputingJob
  include SolidJobs::Task

  class << self
    attr_accessor :enough
  end

  def execute_task
    limit = now + 30
    nil until self.class.enough || now > limit
    Unshareable.see(:ended)
  end

  private

  def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
end

class QuittingThreadJob
  include SolidJobs::Task

  def execute_task = Thread.exit
end

class NotingInterceptor
  def initialize(notes) = @notes = notes

  def around(_execution)
    @notes << :before
    yield
  ensure
    @notes << :after
  end
end

class NotingInstrumenter
  attr_reader :events

  def initialize = @events = Queue.new
  def instrument(name, payload = nil) = @events << [name, payload]
end

# The channels of Redis with config.redis_execution_mode = :thread.
class RedisThreadsTest < Minitest::Test
  APPLICATION = File.expand_path("support/threads_application.rb", __dir__)

  def setup
    super
    SolidJobs.testing!(:disable)
    @config = SolidJobs::Blueprint.new(redis: RedisTestServer.config, concurrency: 3)
    @config.logger = Logger.new(@log = StringIO.new)
    @config.poll_interval_average = 0.1
    SolidJobs.use_config(@config)
    redis("FLUSHDB")
    Unshareable::SEEN.clear
  end

  def teardown
    @command&.cleanup
    @server&.stop
    @config.close
    super
  end

  def test_the_mode_is_validated_and_ractors_stay_the_default
    assert_equal :ractor, @config.redis_execution_mode
    @config.redis_execution_mode = "thread"

    assert_equal :thread, @config.redis_execution_mode
    assert_equal :ractor, @config.execution_mode, "the mode of SolidEngine is another setting"
    assert_raises(ArgumentError) { @config.redis_execution_mode = :fork }
  end

  # A server that already runs its jobs of SolidEngine in threads keeps its Ractors for Redis.
  def test_the_mode_of_solid_engine_does_not_change_that_of_redis
    @config.execution_mode = :thread
    @server = SolidJobs::Conductor.new(config: @config).start

    assert_equal 3, @server.ractors.size
  end

  def test_jobs_run_in_the_main_ractor_with_what_cannot_be_shared
    start
    ids = Array.new(50) { |number| UnshareableJob.enqueue(number) }
    planned = UnshareableJob.enqueue_after(0.2, 50)
    wait_until(10) { seen(:job).size == 51 }

    assert_equal (0..50).to_a, seen(:job).map { |event| event[1] }.sort
    assert seen(:job).all? { |event| event[2] }
    assert_equal [*ids, planned].sort, seen(:job).map(&:last).sort
    assert_empty @server.ractors
    assert_equal 51, stop.sum { |result| result.fetch(:processed) }
    assert_equal "51", redis("GET", SolidJobs::Keyspace::PROCESSED)
    assert_empty redis("KEYS", "solid_jobs:node*"), "the server leaves nothing behind"
  end

  def test_interceptors_instrumenter_and_logger_of_the_application_are_used_as_they_are
    notes = Queue.new
    @config.execute_interceptors.use(NotingInterceptor, notes)
    @config.instrumenter = NotingInstrumenter.new
    start
    UnshareableJob.enqueue(1)
    names = []
    wait_until(5) { names << @config.instrumenter.events.pop.first until @config.instrumenter.events.empty?; names.include?("job.acknowledged") }

    assert_equal %i[before after], [notes.pop, notes.pop]
    assert_includes names, "process.observed"
    ClosureJob.enqueue
    wait_until(5) { ClosureJob.calls.any? }

    assert_equal ["no"], ClosureJob.calls
  end

  def test_a_stop_waits_for_the_job_in_progress
    start
    PatientJob.enqueue(0.6)
    wait_until(5) { seen(:started).any? }
    elapsed = seconds { stop }

    assert_equal [[:started], [:ended]], Unshareable::SEEN
    assert_operator elapsed, :<, 3
    assert_empty @server.abandoned
    assert_equal 0, channel_size
  end

  def test_a_job_that_is_too_long_for_the_stop_goes_back_to_its_channel
    @config.shutdown_timeout = 0.3
    start
    PatientJob.enqueue(30)
    wait_until(5) { seen(:started).any? }
    elapsed = seconds { stop }

    assert_equal [[:started], [:halted]], Unshareable::SEEN
    assert_operator elapsed, :<, 4
    assert_empty @server.abandoned
    assert_equal 1, channel_size
  end

  # Its thread must not work on once the heartbeat has ended: another server takes the job.
  def test_a_job_that_refuses_to_stop_is_cut_and_its_server_says_so
    @config.shutdown_timeout = 0.2
    start(stop_grace: 0.5)
    PatientJob.enqueue(30, true)
    wait_until(5) { seen(:started).any? }
    stop

    assert_equal [[:started], [:halted], [:cut]], Unshareable::SEEN
    assert_equal 1, @server.abandoned.size
    assert_match(/processor \d did not stop/, @log.string)
    assert_equal 1, SolidJobs::Recovery.call(config: @config, starting: true).result
    assert_equal 1, channel_size
  end

  def test_the_end_of_one_thread_is_reported_and_the_others_go_on
    start
    QuittingThreadJob.enqueue
    wait_until(5) { !@server.running? }
    UnshareableJob.enqueue(1)
    wait_until(5) { seen(:job).any? }
    @server.quiet
    results = stop

    assert_equal 1, results.compact.sum { |result| result.fetch(:processed) }
    assert_equal ["processor #{results.index(nil)}"], @server.abandoned
    assert_match(/processor \d has ended by itself while it was handling job .* \(QuittingThreadJob\)/, @log.string)
  end

  def test_a_quiet_server_takes_no_more_jobs_and_still_beats
    with_beat_interval(0.1) do
      start
      @server.quiet
      sleep 0.4
      UnshareableJob.enqueue(1)
      first = beat
      sleep 0.6

      assert_empty Unshareable::SEEN
      assert_equal "true", redis("HGET", SolidJobs::Keyspace.node(@config.identity), "quiet")
      assert_operator beat, :>, first
    end
  end

  # Another server takes the jobs of one that has missed three beats.
  def test_the_heartbeat_goes_on_while_the_jobs_compute
    with_beat_interval(0.2) do
      start
      ComputingJob.enough = false
      ComputingJob.enqueue_many(Array.new(3) { [] })
      sleep 0.5
      gaps = []
      limit = Time.now.to_f + 3
      gaps << Time.now.to_f - beat while Time.now.to_f < limit

      ComputingJob.enough = true
      wait_until(5) { seen(:ended).size == 3 }
      assert_operator gaps.max, :<, 5, "with a beat every 5 s, 15 s would be too long"
    end
  end

  def test_a_server_can_start_again_and_a_failed_start_leaves_nothing
    server = start
    server.stop
    server.start
    UnshareableJob.enqueue(1)
    wait_until(5) { seen(:job).any? }
    server.stop
    threads = Thread.list.size
    @config.on(:startup) { raise "broken hook" }

    assert_raises(RuntimeError) { server.start }
    assert_equal threads, Thread.list.size
    assert_empty redis("KEYS", "solid_jobs:node*")
  end

  def test_a_server_that_stops_again_and_again_leaves_nothing_open
    open = Array.new(8) do |round|
      server = start
      10.times { |number| UnshareableJob.enqueue(number) }
      wait_until(5) { seen(:job).size == 10 * (round + 1) }
      server.stop
      GC.start
      [Dir.children("/dev/fd").size, Thread.list.size]
    end

    assert_equal open[2], open.last, open.inspect
  end

  def test_active_job_on_ractors_is_announced_at_the_start_and_explained_by_each_failure
    with_active_job(:solid_jobs) do
      @server = SolidJobs::Conductor.new(config: @config).start
      SolidJobs::RailsAdapter::AdapterTask.enqueue({"job_class" => "Any"})
      wait_until(5) { redis("ZCARD", SolidJobs::Keyspace::RETRIES) == 1 }
    end

    assert_match(/WARN.*Active Job.*redis_execution_mode = :thread/, @log.string)
    assert_match(/redis_execution_mode = :thread/, redis("ZRANGE", SolidJobs::Keyspace::RETRIES, 0, 0).first)
  end

  def test_active_job_in_threads_needs_no_warning_and_runs
    with_active_job(:solid_jobs) do |calls|
      start
      SolidJobs::RailsAdapter::AdapterTask.enqueue({"job_class" => "Any"})
      wait_until(5) { calls.any? }

      assert_equal "Any", calls.first["job_class"]
    end
    refute_match(/WARN/, @log.string)
  end

  def test_an_application_with_another_adapter_gets_no_warning
    with_active_job(:async) do
      SolidJobs::Conductor.new(config: @config).start.stop
      ActiveJob::Base.singleton_class.undef_method(:queue_adapter_name) # as in old versions
      SolidJobs::Conductor.new(config: @config).start.stop
    end

    refute_match(/Active Job/, @log.string)
  end

  def test_the_program_has_an_option_and_a_line_in_its_file
    [[["--redis-execution-mode", "thread"], ""], [[], "redis_execution_mode: thread\n"]].each do |arguments, yaml|
      file = Tempfile.new(["solid-jobs", ".yml"])
      file.write("concurrency: 2\n#{yaml}")
      file.close
      redis("FLUSHDB")
      @command = CliProcess.solid_jobs(
        "--require", APPLICATION, "--config", file.path, *arguments, env: {"REDIS_URL" => @config.redis_config.server_url},
      ).start
      SolidJobs.enqueue("WhereJob", [])
      place = @command.wait_for(timeout: 10) { redis("GET", "solid-jobs:where") }
      @command.signal("TERM")
      result = @command.wait(timeout: 10)

      assert_equal "main", place, result.stdout + result.stderr
      assert_equal 0, result.exitstatus
    ensure
      @command.cleanup
    end
  end

  private

  def start(**options)
    @config.redis_execution_mode = :thread
    @server = SolidJobs::Conductor.new(config: @config, **options).start
  end

  def stop = @server.stop
  def seen(name) = Unshareable::SEEN.select { |event| event.first == name }
  def redis(...) = @config.redis_pool.call(...)
  def channel_size = redis("LLEN", SolidJobs::Keyspace.channel("default"))
  def beat = Float(redis("HGET", SolidJobs::Keyspace.node(@config.identity), "beat"))

  # Only what SolidJobs asks of Active Job. The real one is in the trial of docs/specs/active-job-redis.
  def with_active_job(adapter)
    known = defined?(::ActiveJob) ? ::ActiveJob : nil
    Object.send(:remove_const, :ActiveJob) if known
    calls = Queue.new
    base = Class.new
    base.define_singleton_method(:queue_adapter_name) { adapter.to_s }
    base.define_singleton_method(:execute) { |data| calls << data }
    Object.const_set(:ActiveJob, Module.new).const_set(:Base, base)
    require "solid_jobs/rails_adapter"
    seen = []
    calls.define_singleton_method(:any?) { !empty? }
    calls.define_singleton_method(:first) { seen[0] ||= pop }
    yield calls
  ensure
    Object.send(:remove_const, :ActiveJob)
    Object.const_set(:ActiveJob, known) if known
  end

  def with_beat_interval(seconds)
    interval = SolidJobs::Heartbeat::INTERVAL
    replace_interval(seconds)
    yield
  ensure
    replace_interval(interval)
  end

  def replace_interval(seconds)
    SolidJobs::Heartbeat.send(:remove_const, :INTERVAL)
    SolidJobs::Heartbeat.const_set(:INTERVAL, seconds)
  end

  def seconds
    started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    yield
    Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
  end

  def wait_until(limit)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + limit
    until yield
      flunk("waited for #{limit} s; #{@log.string}") if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
      sleep 0.01
    end
  end
end
