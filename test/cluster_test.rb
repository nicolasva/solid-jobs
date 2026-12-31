# frozen_string_literal: true

require_relative "test_helper"
require_relative "support/cli_process"
require_relative "support/redis_test_server"

# exe/solid-jobs --processes N, see SolidJobs::Cluster.
class ClusterTest < Minitest::Test
  APPLICATION = File.expand_path("support/cluster_application.rb", __dir__)
  NODES = SolidJobs::Keyspace::NODES

  def setup
    super
    SolidJobs.testing!(:disable)
    @config = SolidJobs::Blueprint.new(redis: RedisTestServer.config)
    SolidJobs.use_config(@config)
    redis("FLUSHDB")
  end

  def teardown
    @command&.cleanup
    @config.close
    super
  end

  def test_the_application_is_loaded_once_and_all_processes_work
    start(3)
    60.times { publish("WhereJob", 0.05) }
    wait_until { said("ended").size == 60 }

    assert_equal [@command.pid], pids("loaded")
    assert_equal ["#{@command.pid} 1", "#{@command.pid} 2", "#{@command.pid} 3"], said("forked").sort
    assert_equal workers.sort, pids("ended").uniq.sort
    refute_includes workers, @command.pid
    assert_equal 3, redis("SCARD", NODES)
    assert_end 0
    assert_equal "60", redis("GET", SolidJobs::Keyspace::PROCESSED)
    assert_empty redis("KEYS", "solid_jobs:node*")
    assert_empty alive
  end

  # Nobody else would give its jobs back before 15 seconds.
  def test_a_process_that_dies_is_replaced_and_its_jobs_go_back_at_once
    start(2, "--concurrency", "2")
    4.times { publish("WhereJob", 1.5) }
    wait_until { said("started").size == 4 }
    victim, other = pids("started").uniq
    Process.kill("KILL", victim)
    wait_until(5) { said("ended").size == 4 && workers.size == 2 }

    assert_equal 6, said("started").size, "the two jobs of the other process were not cut"
    assert_includes workers, other
    refute_includes workers, victim
    assert_equal 2, redis("SCARD", NODES), "the dead one is no longer in the list"
    assert_match(/process #{victim} has ended .*signal KILL.*another one starts/, log)
    assert_end 0
  end

  # The limit of crashes holds, although nobody has started the server again.
  def test_a_job_that_kills_each_process_is_set_aside
    start(2)
    deadly = publish("DeadlyJob", 100)
    wait_until(25) { redis("ZCARD", SolidJobs::Keyspace::DISCARDED) == 1 }

    assert_includes redis("ZRANGE", SolidJobs::Keyspace::DISCARDED, 0, 0).first, deadly
    assert_equal 4, said("deadly").size
    publish("WhereJob")
    wait_until { said("ended").size == 1 }
    assert_end 0
  end

  # As with a call in C that keeps the lock of Ruby: no other server may take the job
  # meanwhile. The other one here only knows what Redis says.
  def test_the_first_process_beats_for_a_silent_one_then_kills_it
    start(1, env: {"FROZEN" => "7"})
    publish("FreezingJob")
    wait_until { said("frozen").size == 1 }
    node = SolidJobs::Keyspace.node(redis("SMEMBERS", NODES).first)
    redis("EXPIRE", node, 8) # as if the last beat were 52 seconds old
    sleep 5

    assert_operator redis("TTL", node), :>, 45
    wait_until(10) { said("thawed").size == 1 }
    assert_match(/is killed: no sign of life for [78] s/, log)
    assert_equal 2, said("frozen").size
    assert_end 0
  end

  def test_the_stop_ends_the_jobs_in_progress_or_gives_them_back
    start(2, "--timeout", "1")
    publish("WhereJob", 0.6)
    publish("WhereJob", 30)
    wait_until { said("started").size == 2 }
    assert_end 0

    assert_equal 1, said("ended").size
    assert_equal 1, redis("LLEN", SolidJobs::Keyspace.channel("default"))
    assert_empty alive
  end

  # Ctrl-C reaches the whole group.
  def test_an_interruption_from_the_terminal
    start(2)
    publish("WhereJob", 0.5)
    wait_until { said("started").size == 1 }
    Process.kill("INT", -@command.pid)
    result = @command.wait(timeout: 10)

    assert_equal 0, result.exitstatus, result.stdout + result.stderr
    assert_equal 1, said("ended").size
  end

  # The whole machine was suspended, for example. Meanwhile another server has taken the job and
  # done it: what the first ones say of it later is refused.
  def test_servers_that_come_back_too_late_cannot_settle_the_job_of_another
    start(2)
    publish("WhereJob", 1)
    wait_until { said("started").size == 1 }
    frozen = [@command.pid, *workers]
    frozen.each { |pid| Process.kill("STOP", pid) }
    another_server_does_the_job
    frozen.reverse_each { |pid| Process.kill("CONT", pid) }
    wait_until { said("ended").size == 2 } # at least once
    wait_until { log.include?("Claim fencing rejected stale completion") }

    assert_settled_once
    assert_end 0
    assert_settled_once
  end

  # The first process kills its frozen one, whose job has another owner since.
  def test_the_first_process_does_not_give_back_what_another_server_has_taken
    start(1, env: {"FROZEN" => "6"})
    publish("WhereJob", 1)
    wait_until { said("started").size == 1 }
    victim = workers.first
    Process.kill("STOP", victim)
    another_server_does_the_job
    wait_until { log.include?("process #{victim} has ended") }
    wait_until { redis("SCARD", NODES) == 1 && !workers.include?(victim) }
    sleep 0.5

    assert_equal 1, said("ended").size
    assert_settled_once
    assert_end 0
  end

  # Without the first one, nobody would ever stop them.
  def test_the_processes_stop_when_the_first_one_has_gone
    start(2)
    publish("WhereJob", 1)
    wait_until { said("started").size == 1 }
    left = workers
    Process.kill("KILL", @command.pid)
    wait_until { left.none? { |pid| running?(pid) } }

    assert_equal 1, said("ended").size
    assert_empty redis("KEYS", "solid_jobs:node*")
  end

  def test_a_quiet_cluster_takes_no_more_jobs
    start(2)
    @command.signal("TSTP")
    wait_until { redis("SMEMBERS", NODES).all? { |node| redis("HGET", SolidJobs::Keyspace.node(node), "quiet") == "true" } }
    publish("WhereJob")
    sleep 0.5

    assert_empty said("started")
    assert_end 0
  end

  # As a single server does.
  def test_a_start_that_fails_ends_everything
    result = launch(2, env: {"BROKEN_START" => "0"}).wait(timeout: 15)

    assert_equal 1, result.exitstatus, result.stdout + result.stderr
    assert_match(/could not start/, result.stdout)
    assert_match(/broken start/, result.stderr)
    assert_empty redis("KEYS", "solid_jobs:node*")
  end

  # Later, a start that fails is tried again, more and more rarely.
  def test_a_replacement_that_fails_is_tried_again
    start(2, env: {"BROKEN_START" => "2"})
    Process.kill("KILL", workers.first)
    wait_until { log.scan("another one starts in").size == 2 }

    assert_equal ["1", "2"], log.scan(/starts in (\d+) s/).flatten
    redis("SET", "starts", -100)
    wait_until { workers.size == 2 }
    publish("WhereJob")
    wait_until { said("ended").size == 1 }
    assert_end 0
  end

  # The button of the web page stops one server: this place stays empty.
  def test_a_process_that_was_asked_to_stop_is_not_replaced
    start(2)
    redis("LPUSH", SolidJobs::Keyspace.node_signals(redis("SMEMBERS", NODES).first), "TERM")
    wait_until { workers.size == 1 }
    sleep 1

    assert_equal 1, workers.size
    refute @command.exited?
    redis("LPUSH", SolidJobs::Keyspace.node_signals(redis("SMEMBERS", NODES).first), "TERM")

    assert_equal 0, @command.wait(timeout: 10).exitstatus
  end

  def test_an_outage_of_redis_does_not_end_it
    start(2)
    victim = workers.first
    RedisTestServer.interrupt
    sleep 0.5
    Process.kill("KILL", victim)
    sleep 1.5
    RedisTestServer.restart
    publish("WhereJob")
    wait_until(20) { said("ended").size == 1 && redis("SCARD", NODES) == 2 }
    assert_end 0
  end

  def test_what_cannot_be_forked_is_refused
    result = CliProcess.solid_jobs("--processes", "2", env: environment).start.wait(timeout: 10)

    assert_equal 1, result.exitstatus
    assert_match(/--processes needs threads: set config\.redis_execution_mode = :thread/, result.stderr)
    result = CliProcess.solid_jobs("--processes", "0", env: environment).start.wait(timeout: 10)

    assert_match(/must be positive/, result.stderr)
  end

  private

  # As if the beats had expired: Redis then lets anybody take the job back.
  def another_server_does_the_job
    redis("SMEMBERS", NODES).each { |node| redis("DEL", SolidJobs::Keyspace.node(node)) }

    assert_equal 1, SolidJobs::Recovery.call(config: @config).result
    other = CliProcess.solid_jobs("--require", APPLICATION, "--redis-execution-mode", "thread", "--concurrency", "1", env: environment).start
    wait_until { said("ended").size == 1 }
    other.signal("TERM")

    assert_equal 0, other.wait(timeout: 10).exitstatus
  ensure
    other&.cleanup
  end

  def assert_settled_once
    assert_equal 0, redis("LLEN", SolidJobs::Keyspace.channel("default"))
    assert_equal 0, redis("ZCARD", SolidJobs::Keyspace::RETRIES)
    assert_empty redis("KEYS", "solid_jobs:node:*:claimed:*")
    assert_operator redis("GET", SolidJobs::Keyspace::PROCESSED).to_i, :<=, 1
  end

  def environment = {"REDIS_URL" => @config.redis_config.server_url}

  def launch(processes, *arguments, env: {})
    @command = CliProcess.solid_jobs(
      "--require", APPLICATION, "--processes", processes.to_s, "--redis-execution-mode", "thread",
      "--concurrency", "2", "--timeout", "5", *arguments, env: environment.merge(env),
    ).start
  end

  def start(processes, ...)
    launch(processes, ...)
    wait_until { redis("SCARD", NODES) == processes && log.include?("watches") }
    sleep 0.3 # each one has installed its signals before its first beat, and says then that it works
  end

  def assert_end(status)
    @command.signal("TERM")
    result = @command.wait(timeout: 20)

    refute result.timed_out, result.stdout
    assert_equal status, result.exitstatus, result.stdout + result.stderr
  end

  def workers = `pgrep -P #{@command.pid}`.split.map(&:to_i)
  def alive = pids("forked").empty? ? [] : `pgrep -g #{@command.pid}`.split
  def running?(pid) = !["", "Z"].include?(`ps -o stat= -p #{pid}`.strip[0].to_s)

  def log = @command.result.stdout
  def said(event) = redis("LRANGE", "said:#{event}", 0, -1)
  def pids(event) = said(event).map(&:to_i)
  def redis(...) = @config.redis_pool.call(...)

  def publish(task, *arguments)
    SolidJobs::Publisher.new(config: @config).publish("task" => task, "arguments" => arguments, "channel" => "default")
  end

  def wait_until(limit = 10)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + limit
    until yield
      flunk("waited for #{limit} s: #{log}#{@command.result.stderr}") if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
      sleep 0.02
    end
  end
end
