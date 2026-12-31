# frozen_string_literal: true

require "minitest/autorun"
require "json"
require "pg"
require_relative "../support/cli_process"
require_relative "../support/throwaway_postgresql"
# `rake test:rails` runs this file, with one of the gemfiles rails_*.gemfile.
ENV["RAILS_ENV"] = "production"
ENV["TRIAL_PLACE"] = PLACE = Dir.mktmpdir("sjrails", "/tmp")
Minitest.after_run { FileUtils.rm_rf(PLACE) }
POSTGRESQL = ThrowawayPostgresql.shared
ENV["PGHOST"] = POSTGRESQL.directory
DATABASE = POSTGRESQL.connect
DATABASE.exec("CREATE DATABASE archive")
ARCHIVE = PG.connect(**POSTGRESQL.options, dbname: "archive")
require "rails" # before SolidJobs, as in a Rails application
require "solid_jobs"
require_relative "../support/redis_test_server"
ENV["REDIS_URL"] = RedisTestServer.config.server_url
SolidJobs.config.redis = RedisTestServer.config
require_relative "application/config/environment"
DATABASE.exec("CREATE TABLE notes (id bigserial PRIMARY KEY, name text, value text, pid int); CREATE TABLE people (id bigserial PRIMARY KEY, name text)")
ARCHIVE.exec("CREATE TABLE copies (id bigserial PRIMARY KEY, value text)")

# A Rails application whose jobs run on the channels of Redis, in threads: Active Job, Active Record
# with two databases, Action Mailer. This process enqueues, exe/solid-jobs runs the jobs. SERVER
# gives more options to each server.
class RailsApplicationTest < Minitest::Test
  APPLICATION = File.expand_path("application", __dir__)

  def setup
    SolidJobs.redis { |redis| redis.call("FLUSHDB") }
    DATABASE.exec("TRUNCATE notes, people")
    ARCHIVE.exec("TRUNCATE copies")
    FileUtils.rm_rf("#{PLACE}/mails")
  end

  def teardown = @server&.cleanup

  def test_jobs_with_records_callbacks_and_times
    person = Person.create!(name: "Ada")
    GreetJob.perform_later(person, at: Time.current)
    GreetJob.set(wait: 0.3).perform_later(person, at: Date.current)
    ActiveJob.perform_all_later(Array.new(30) { GreetJob.new(person, at: Time.current) })
    start
    wait_until { count("after") == 32 }

    assert_equal ["Ada ActiveSupport::TimeWithZone"] * 31 + ["Ada Date"], values("greeted").sort
    assert_equal 32, count("before")
    assert_clean_stop
    assert_equal "32", SolidJobs.redis_pool.call("GET", SolidJobs::Keyspace::PROCESSED)
  end

  def test_mails_that_are_delivered_later
    Greeter.hello(Person.create!(name: "ada")).deliver_later
    start
    wait_until { File.exist?("#{PLACE}/mails/ada@example.test") }

    assert_includes File.read("#{PLACE}/mails/ada@example.test"), "Hello ada"
  end

  # What a job has left in Current must not reach the next one of the same thread.
  def test_current_attributes_do_not_pass_from_one_job_to_the_next
    10.times { |number| CurrentJob.perform_later(number) }
    10.times { |number| CopyingTask.enqueue(number) }
    start("--concurrency", "1")
    wait_until { count("current") == 10 && count("task current") == 10 }

    assert_equal ["nil"], (values("current") + values("task current")).uniq
  end

  # However the job ends, and its callbacks included.
  def test_current_attributes_do_not_pass_after_a_failure
    ways = %w[error signal exit recursion].flat_map { |way| [way, nil] }
    ways.each_with_index do |way, number|
      LeavingJob.perform_later(number, way)
      LeavingTask.enqueue(number, way)
    end
    start("--concurrency", "1")
    # One line for each job, and one for each callback of the four tasks that fail.
    wait_until { count("left") == 20 && retries.size == 8 }

    assert_equal ["nil"], values("left").uniq
    assert_equal %w[Interrupt RuntimeError SystemExit SystemStackError] * 2, retries.map { |job| job["exception_type"] }.sort_by { |name| name }.each_slice(2).to_a.transpose.flatten
    assert_clean_stop
  end

  def test_current_attributes_of_two_jobs_at_the_same_time
    40.times { |number| (number.even? ? LeavingJob : LeavingTask).then { |job| job == LeavingJob ? job.perform_later(number, "wait") : job.enqueue(number, "wait") } }
    start
    wait_until { count("own") == 40 }

    assert_equal ["nil"], values("left").uniq
    assert_equal ["true"], values("own").uniq
  end

  # Two processes on one connection would read the answers of each other.
  def test_each_process_has_its_own_connections_also_after_the_death_of_another
    start("--processes", "3", "--concurrency", "2", env: {"USES_CONNECTIONS" => "1"})
    first = values("first process").first.split
    sessions = lambda do |processes|
      60.times { SessionJob.perform_later }
      wait_until { SolidJobs.redis_pool.call("LLEN", "solid_jobs:channel:default").zero? && values("session").map(&:to_i).uniq.size >= processes }
      values("session").uniq.map(&:split)
    end
    sessions.call(3)
    victim = Integer(values("session").first.split.first)
    Process.kill("KILL", victim)
    found = sessions.call(4)

    (1..3).each do |place| # PostgreSQL, its second database, Redis
      owners = found.group_by { |session| session[place] }.transform_values { |list| list.map(&:first).uniq }
      assert_empty owners.select { |_, pids| pids.size > 1 }
      refute_includes owners.keys, first[place], "the connection of the first process"
    end
    refute_includes found.map(&:first), first.first
    assert_operator count("before"), :>=, 4
    assert_clean_stop
    assert_equal 0, retries.size
  end

  # A thread that keeps its connection takes it from the others, in each database.
  def test_connections_go_back_to_their_pools
    20.times { |number| CopyingJob.perform_later(number) && CopyingTask.enqueue(number) }
    start
    wait_until { copies == 40 }
    sleep 0.3
    PoolJob.perform_later
    wait_until { count("held") == 1 }

    assert_equal ["0"], values("held")
  end

  def test_retries_and_refusals
    start
    %w[division argument other exit].each { |way| FailingJob.perform_later(way) }
    person = Person.create!(name: "gone")
    GreetJob.perform_later(person, at: Time.current)
    person.destroy
    wait_until { count("attempt") == 6 && retries.size == 4 }

    assert_equal ["argument 1", "division 1", "division 2", "division 3", "exit 1", "other 1"], values("attempt").sort
    assert_equal ["no"], values("discarded")
    # Those that Active Job gives up go on with the retries of SolidJobs.
    assert_equal %w[ActiveJob::DeserializationError RuntimeError SystemExit ZeroDivisionError],
      retries.map { |job| job["exception_type"] }.sort
  end

  # Active Job counts the errors in the data that it receives. SolidJobs keeps them as they were
  # published: `retry_on` would give up too soon at the next attempts.
  def test_a_failed_job_is_tried_again_with_what_was_published
    EditingJob.perform_later("text")
    start
    wait_until { retries.size == 1 }
    job = retries.first["arguments"].first

    assert_equal ["text!"], values("edited")
    assert_equal ["text"], job["arguments"]
    assert_equal({}, job["exception_executions"])
    SolidJobs.redis_pool.call("ZADD", SolidJobs::Keyspace::RETRIES, "XX", 0, SolidJobs.redis_pool.call("ZRANGE", SolidJobs::Keyspace::RETRIES, 0, 0).first)
    wait_until { count("edited") == 2 }

    assert_equal ["text!"], values("edited").uniq
  end

  # `retry_on` publishes the job anew: Rails takes the arguments as the job has left them, with
  # each adapter. A job can count on it, so SolidJobs does not change it.
  def test_retry_on_publishes_the_arguments_that_the_job_has_now
    EditingAgainJob.perform_later("text")
    start
    wait_until { retries.size == 1 }

    assert_equal ["text!", "text!!"], values("edited again")
    assert_equal ["text!"], retries.first["arguments"].first["arguments"], "what `retry_on` had published"
  end

  def test_a_job_that_is_enqueued_in_a_transaction_can_wait_for_its_commit
    waiting = Class.new(CopyingJob) { self.enqueue_after_transaction_commit = true }
    Object.const_set(:WaitingCopyJob, waiting)
    Note.transaction do
      waiting.perform_later(1)
      raise ActiveRecord::Rollback
    end
    Note.transaction do
      waiting.perform_later(2)

      assert_equal 0, SolidJobs.redis_pool.call("LLEN", "solid_jobs:channel:default")
    end

    assert_equal 1, SolidJobs.redis_pool.call("LLEN", "solid_jobs:channel:default")
  end

  def test_a_job_that_the_stop_cuts_leaves_no_half_transaction
    start(env: {"SHUTDOWN" => "0.5"})
    3.times { LastingJob.perform_later(30, transaction: true) }
    wait_until { count("started") == 3 }
    assert_clean_stop

    assert_equal 0, count("inside")
    assert_equal 3, SolidJobs.redis_pool.call("LLEN", "solid_jobs:channel:default")
  end

  def test_a_job_with_steps_stops_between_two_of_them_and_goes_on_in_the_next_server
    return unless defined?(ActiveJob::Continuable) # since Rails 8.1

    StepsJob.perform_later(60)
    start(env: {"SHUTDOWN" => "10"})
    wait_until { count("line") > 5 }
    stopping = now
    assert_clean_stop

    assert_operator now - stopping, :<, 2.5, "the job has not stopped at a step"
    assert_operator count("line"), :<, 60
    start
    wait_until { count("finished") == 1 }

    assert_equal (0...60).to_a, values("line").map(&:to_i).sort
    assert_equal 1, count("prepared")
  end

  # In development, a job runs the code of its file at this moment.
  def test_the_code_is_reloaded_in_development
    application = "#{PLACE}/application"
    FileUtils.cp_r(APPLICATION, application)
    start(application: application, env: {"RAILS_ENV" => "development"})
    ReloadedJob.perform_later
    ReloadedTask.enqueue
    wait_until { count("version") == 1 && count("task version") == 1 }
    sleep 1.1 # the time of a file
    %w[job task].each do |kind|
      file = "#{application}/app/jobs/reloaded_#{kind}.rb"
      File.write(file, File.read(file).sub("first", "second"))
    end
    ReloadedJob.perform_later
    wait_until { count("version") == 2 }
    ReloadedTask.enqueue
    wait_until { count("task version") == 2 }

    assert_equal %w[first second], values("version")
    assert_equal %w[first second], values("task version")
  ensure
    FileUtils.rm_rf(application)
  end

  def test_a_task_alone_is_reloaded_in_development
    application = "#{PLACE}/application"
    FileUtils.cp_r(APPLICATION, application)
    start(application: application, env: {"RAILS_ENV" => "development"})
    ReloadedTask.enqueue
    wait_until { count("task version") == 1 }
    sleep 1.1
    file = "#{application}/app/jobs/reloaded_task.rb"
    File.write(file, File.read(file).sub("first", "second"))
    ReloadedTask.enqueue
    wait_until { count("task version") == 2 }

    assert_equal %w[first second], values("task version")
  ensure
    FileUtils.rm_rf(application)
  end

  def test_a_pool_that_is_too_small_is_announced_at_the_start
    start(env: {"POOL" => "2"})

    assert_match(/WARN.*2 connections.*4 threads/, log)
    assert_clean_stop
    start

    refute_match(/WARN|ERROR/, log)
  end

  def test_jobs_go_on_after_an_outage_of_the_database
    start
    10.times { |number| CopyingJob.perform_later(number) }
    wait_until { count("copied") == 10 }
    DATABASE.exec("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE pid <> pg_backend_pid() AND backend_type = 'client backend' AND datname = 'postgres'")
    sleep 0.2
    10.times { |number| CopyingJob.perform_later(10 + number) }
    wait_until { count("copied") >= 20 }

    assert_equal 20, count("copied") - retries.size
  end

  # Bundler.require looks for a file that has the name of the gem.
  def test_the_gemfile_needs_no_option
    program = 'require "rails"; require "solid-jobs"; print SolidJobs::Railtie.superclass'

    assert_equal "Rails::Railtie", IO.popen([RbConfig.ruby, "-W0", *$LOAD_PATH.map { |path| "-I#{path}" }, "-e", program], err: %i[child out], &:read)
  end

  private

  def start(*arguments, application: APPLICATION, env: {})
    @server&.cleanup
    @server = CliProcess.solid_jobs(
      "--require", "#{application}/config/environment.rb", *ENV["SERVER"].to_s.split, *arguments, env: env,
    ).start
    wait_until(20) { @server.exited? || SolidJobs.redis_pool.call("SCARD", SolidJobs::Keyspace::NODES).positive? }
    refute @server.exited?, -> { log }
  end

  def assert_clean_stop
    @server.signal("TERM")
    result = @server.wait(timeout: 20)

    assert_equal 0, result.exitstatus, -> { result.stdout + result.stderr }
  end

  def log = @server.result.then { |result| result.stdout + result.stderr }
  def values(name) = DATABASE.exec_params("SELECT value FROM notes WHERE name = $1 ORDER BY id", [name]).column_values(0)
  def count(name) = values(name).size
  def copies = Integer(ARCHIVE.exec("SELECT count(*) FROM copies").getvalue(0, 0))
  def retries = SolidJobs.redis_pool.call("ZRANGE", SolidJobs::Keyspace::RETRIES, 0, -1).map { |job| JSON.parse(job) }
  def now = Process.clock_gettime(Process::CLOCK_MONOTONIC)

  def wait_until(limit = 15)
    deadline = now + limit
    until yield
      flunk("waited for #{limit} s\n#{log}\n#{DATABASE.exec("SELECT name, value FROM notes").values.last(12)}") if now > deadline
      sleep 0.02
    end
  end
end
