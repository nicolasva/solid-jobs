# frozen_string_literal: true

require_relative "test_helper"
require_relative "support/cli_process"
require_relative "support/redis_fault_proxy"
require_relative "support/redis_test_server"
require "logger"
require "stringio"
require "tempfile"

class NamedRedisJob
  include SolidJobs::Task

  RUNS = "solid-jobs:named:runs"

  def execute_task(value)
    SolidJobs.config.redis_pool.call("RPUSH", RUNS, value)
  end
end

# A Redis of `config.backends` with its own `url:` (N-28, B01). The jobs go where
# the configuration says. A server only reads the Redis of `config.redis`: it
# does not start with a channel whose jobs it would never run.
class NamedRedisTest < Minitest::Test
  READY = SolidJobs::Keyspace.channel("default")
  PLANNED = SolidJobs::Keyspace::PLANNED
  READER = "reader"

  # Runs a block during an event: after the job is stored, before its barrier is
  # released.
  class During
    def initialize(event, &block)
      @event = event
      @block = block
    end

    def instrument(name, _payload = nil)
      @block.call if name == @event
    end
  end

  def setup
    super
    SolidJobs.testing!(:disable)
    @redis = RedisTestServer.config
    @other = SolidRedis::Config.new(url: @redis.server_url.sub(%r{/0\z}, "/1"), timeout: 0.25)
    @client = @redis.new_client
    @other_client = @other.new_client
    @client.call("FLUSHALL")
    @configs = []
    @log = StringIO.new
    @config = blueprint(@redis)
    SolidJobs.use_config(@config)
  end

  def teardown
    @server&.stop if @server&.running?
    @configs.each(&:close)
    @client.call("ACL", "DELUSER", READER)
    [@client, @other_client].each(&:close)
    super
  end

  def test_the_url_of_the_default_backend_is_respected
    choose(@other.server_url)

    NamedRedisJob.enqueue(1)
    NamedRedisJob.enqueue_many([[2], [3]])
    NamedRedisJob.enqueue_after(60, 4)

    assert_equal [0, 0], stored(@client), "jobs went to the Redis of the server"
    assert_equal [3, 1], stored(@other_client)
  end

  def test_a_server_refuses_a_channel_that_it_would_never_run
    each_choice(@other.server_url) do |choice|
      starts = 0
      @config.on(:startup) { starts += 1 }
      @server = SolidJobs::Conductor.new(config: @config)

      error = assert_raises(SolidJobs::ConfigurationError, choice) { @server.start }

      assert_match(/another Redis.*default \(backend :main, #{@other.server_url}\)/, error.message, choice)
      assert_includes error.message, "reads #{@redis.server_url}"
      refute_predicate @server, :running?
      assert_equal [0, []], [starts, @client.call("KEYS", "*")], "it must leave nothing behind"

      @config.backends = {}
      @config.backend = :redis
      @config.channel_backends = {}
      assert_runs_a_job("the same server starts once the configuration is right")
    end
  end

  def test_a_server_runs_the_jobs_of_its_redis_under_another_address
    proxy = RedisFaultProxy.new(@redis.server_url).start
    each_choice(proxy.url) { |choice| assert_runs_a_job(choice) }
  ensure
    proxy&.stop
  end

  # Its options go with it, such as the parameters of TLS and the timeouts.
  def test_the_address_of_the_server_means_its_connections
    each_choice(@redis.server_url) do |choice|
      @config.redis_pool.call("PING")
      before = connections
      NamedRedisJob.enqueue(1)

      assert_equal [1, 0], stored(@client), choice
      assert_equal before, connections, "#{choice}: a second connection to the same Redis"
    end
  end

  def test_another_user_of_the_same_address_has_its_own_connections
    @client.call("ACL", "SETUSER", READER, "on", ">secret", "+@all", "~*")
    each_choice(with_reader(@redis.server_url)) do |choice|
      NamedRedisJob.enqueue(1)

      assert_equal [1, 0], stored(@client), choice
      assert_match(/ user=#{READER} /, @client.call("CLIENT", "LIST"), choice)
    end
  end

  # A server that has worked until now must not stay down because of a doubt.
  def test_a_server_starts_when_the_two_redis_cannot_be_compared
    proxy = RedisFaultProxy.new(@redis.server_url).start
    @client.call("ACL", "SETUSER", READER, "on", ">secret", "+@all", "~solid_jobs:[^p]*")
    {"NOPERM" => with_reader(proxy.url), "ConnectionError" => "redis://127.0.0.1:1/0"}.each do |reason, url|
      each_choice(url) do |choice|
        start

        assert_predicate @server, :running?, "#{reason}, #{choice}"
        assert_match(/could not compare the keyspace of Redis backend main .*#{reason}.* does not run its jobs/, @log.string)
      end
    end
  ensure
    proxy&.stop
  end

  def test_a_channel_of_another_server_does_not_keep_this_one_from_starting
    @config.backends = {main: {adapter: :solid_redis, url: @other.server_url}}
    @config.channel_backends = {"elsewhere" => :main}

    NamedRedisJob.with_options("channel" => "elsewhere").enqueue(1)

    assert_equal 1, @other_client.call("LLEN", SolidJobs::Keyspace.channel("elsewhere"))
    assert_runs_a_job("its own channel is in its own Redis")
    assert_empty @log.string
  end

  def test_the_refusal_does_not_show_a_password
    @client.call("ACL", "SETUSER", READER, "on", ">secret", "+@all", "~*")
    choose(with_reader(@other.server_url))

    error = assert_raises(SolidJobs::ConfigurationError) { start }

    assert_includes error.message, @other.server_url
    refute_match(/secret|#{READER}/, error.message + @log.string)
  end

  def test_the_command_says_why_it_does_not_start
    application = Tempfile.new(["named_redis", ".rb"])
    application.write(<<~RUBY)
      SolidJobs.configure do |config|
        config.backends = {main: {adapter: :solid_redis, url: #{@other.server_url.inspect}}}
        config.backend = :main
      end
    RUBY
    application.close
    command = CliProcess.solid_jobs(
      "--require", application.path, "--concurrency", "1", env: {"REDIS_URL" => @redis.server_url},
    )

    result = command.start.wait(timeout: 10)

    refute result.timed_out, "the command serves a channel that it cannot read"
    assert_equal 1, result.exitstatus
    assert_match(/another Redis.*default \(backend :main, #{@other.server_url}\)/, result.stderr)
  ensure
    command&.cleanup
    application&.unlink
  end

  # The configuration has changed while a job was waiting.
  def test_the_due_jobs_of_the_former_redis_are_held
    NamedRedisJob.enqueue_after(0.01, 1)
    sleep 0.02
    choose(@other.server_url)
    @log.truncate(0)

    assert_equal 0, SolidJobs::Timer.new(@config).enqueue_due
    assert_equal [[0, 1], [0, 0]], [stored(@client), stored(@other_client)]
    assert_equal [:main], SolidJobs::HeldTasks.new(config: @config).map(&:backend)
  end

  def test_a_job_of_a_named_redis_does_not_start_before_its_events_are_out
    each_choice(@other.server_url) do |choice|
      reader = SolidJobs::Claim.new(blueprint(@other), identity: "host:1:x", processor_id: 0)
      reader.define_singleton_method(:sleep) { |_seconds| nil }
      early = []
      @config.instrumenter = During.new("job.journaled") { early << reader.next }

      id = NamedRedisJob.enqueue(1)

      assert_equal [nil], early, "#{choice}: taken before its events"
      assert_equal id, reader.next&.envelope&.fetch("id"), choice
    end
  end

  # The job is stored by then: an error would make the caller publish it again.
  def test_a_publication_to_a_named_redis_is_a_success_whatever_happens_to_the_release_of_its_barrier
    each_choice(@other.server_url) do |choice|
      adapter = @config.backend_adapter(:main)
      %i[call idempotent_call].each do |name|
        adapter.config.redis_pool.define_singleton_method(name) { |*| raise SolidRedis::ConnectionError, "release refused" }
      end

      id = NamedRedisJob.enqueue(1)
      other_id = adapter.enqueue({"task" => "NamedRedisJob", "arguments" => [2], "channel" => "default"}).fetch(:id)

      jobs = @other_client.call("LRANGE", READY, 0, -1).map { |raw| JSON.parse(raw).fetch("id") }
      assert_equal [other_id, id], jobs, choice
      assert_equal 2, @log.string.scan(/barrier release failed.*release refused/).size, choice
    end
  end

  private

  def blueprint(redis)
    SolidJobs::Blueprint.new(redis: redis, concurrency: 1).tap do |config|
      config.logger = Logger.new(@log)
      config.poll_interval_average = 0.1
      config.shutdown_timeout = 2.0
      @configs << config
    end
  end

  def choose(url)
    @config.backends = {main: {adapter: :solid_redis, url: url}}
    @config.backend = :main
  end

  # A named Redis is used by default, or for the channel only.
  def each_choice(url)
    ["a route", "the default backend"].each do |choice|
      @client.call("FLUSHALL")
      @log.truncate(0)
      @log.rewind
      @config = blueprint(@redis)
      SolidJobs.use_config(@config)
      choose(url)
      if choice == "a route"
        @config.backend = :redis
        @config.channel_backends = {"default" => :main}
      end
      yield choice
      @server&.stop if @server&.running?
    end
  end

  def start
    @server = SolidJobs::Conductor.new(config: @config).start
  end

  def assert_runs_a_job(message)
    NamedRedisJob.enqueue("done")
    start
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 10
    until @client.call("LRANGE", NamedRedisJob::RUNS, 0, -1) == ["done"]
      flunk message if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline

      sleep 0.02
    end
  end

  # The number of jobs that are ready, and planned.
  def stored(client)
    [client.call("LLEN", READY), client.call("ZCARD", PLANNED)]
  end

  def connections
    @client.call("CLIENT", "LIST").lines.size
  end

  def with_reader(url)
    url.sub("://", "://#{READER}:secret@")
  end
end
