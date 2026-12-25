# frozen_string_literal: true

require_relative "test_helper"
require_relative "support/redis_test_server"
require_relative "support/redis_fault_proxy"
require "logger"
require "stringio"

class RequeueGateInterceptor
  def around(context)
    context.envelope.fetch("arguments").first == "suppress-me" ? nil : yield
  end
end

# J7 of docs/specs/solidredis-remediation/RETRY-SEMANTICS.md (gap R03b): a
# stored job that is requeued by hand is published first and removed
# afterwards, so that no failure can lose it.
class CatalogRequeueTest < Minitest::Test
  READY = SolidJobs::Keyspace.channel("default")

  def setup
    super
    SolidJobs.testing!(:disable)
    @redis_config = RedisTestServer.config
    @direct = @redis_config.new_client
    @direct.call("FLUSHDB")
    @proxy = RedisFaultProxy.new(@redis_config.server_url).start
    @config = SolidJobs::Blueprint.new(
      redis: SolidRedis::Config.new(url: @proxy.url, timeout: 0.5, reconnect_attempts: 0), concurrency: 1,
    )
    @config.logger = Logger.new(StringIO.new)
    SolidJobs.use_config(@config)
  end

  def teardown
    @direct.call("CONFIG", "SET", "maxmemory", "0")
    @config.close
    @proxy.stop
    @direct.close
    super
  end

  def test_a_requeued_job_moves_once
    sources.each do |key, tasks|
      store(key, "job-1")

      assert_equal "job-1", tasks.first.requeue, key
      assert_equal [["job-1"], []], [ready, stored(key)], key
      @direct.call("FLUSHDB")
    end
  end

  def test_a_job_whose_publication_never_reaches_redis_stays_where_it_is
    sources.each do |key, tasks|
      store(key, "job-1")
      task = tasks.first
      @proxy.lose_next_request_for_argument!("LPUSH")

      assert_raises(SolidRedis::ConnectionError) { task.requeue }
      refute @proxy.lost_request_pending?
      assert_equal [[], ["job-1"]], [ready, stored(key)], key
      @direct.call("FLUSHDB")
    end
  end

  # A Redis that is full still removes a job, but refuses to store it.
  def test_a_job_whose_publication_is_refused_stays_where_it_is
    sources.each do |key, tasks|
      store(key, "job-1")
      task = tasks.first
      @direct.call("CONFIG", "SET", "maxmemory", "1")

      error = assert_raises(SolidRedis::CommandError) { task.requeue }
      assert_match(/OOM/, error.message)
      assert_equal [[], ["job-1"]], [ready, stored(key)], key
      @direct.call("CONFIG", "SET", "maxmemory", "0")
      @direct.call("FLUSHDB")
    end
  end

  # The publication ran, but nobody can know it: twice is better than never.
  def test_a_job_whose_publication_is_unanswered_is_never_lost
    store(SolidJobs::Keyspace::RETRIES, "job-1")
    task = SolidJobs::RetryingTasks.new(config: @config).first
    @proxy.drop_next_response_for!("LPUSH")

    assert_raises(SolidRedis::ConnectionError) { task.requeue }
    assert_equal [["job-1"], ["job-1"]], [ready, stored(SolidJobs::Keyspace::RETRIES)]
  end

  def test_a_job_whose_publication_is_suppressed_stays_where_it_is
    @config.publish_interceptors.use(RequeueGateInterceptor)
    store(SolidJobs::Keyspace::DISCARDED, "job-1", "suppress-me")

    assert_nil SolidJobs::DiscardedTasks.new(config: @config).first.requeue
    assert_equal [[], ["job-1"]], [ready, stored(SolidJobs::Keyspace::DISCARDED)]
  end

  def test_requeue_all_moves_every_job_once
    20.times { |index| store(SolidJobs::Keyspace::DISCARDED, "job-#{index}") }

    SolidJobs::DiscardedTasks.new(config: @config).requeue_all

    assert_equal Array.new(20) { |index| "job-#{index}" }.sort, ready.sort
    assert_empty stored(SolidJobs::Keyspace::DISCARDED)
  end

  # A job that waits in its channel is moved to the end of the line.
  def test_a_ready_job_that_is_requeued_stays_there_once
    %w[job-1 job-2].each { |id| @direct.call("LPUSH", READY, envelope(id)) }

    first = SolidJobs::Channel.new("default", config: @config).find { |task| task.id == "job-1" }
    assert_equal "job-1", first.requeue

    assert_equal %w[job-1 job-2], ready
  end

  private

  def sources
    {
      SolidJobs::Keyspace::PLANNED => SolidJobs::PlannedTasks.new(config: @config),
      SolidJobs::Keyspace::RETRIES => SolidJobs::RetryingTasks.new(config: @config),
      SolidJobs::Keyspace::DISCARDED => SolidJobs::DiscardedTasks.new(config: @config),
    }
  end

  def envelope(id, *arguments)
    JSON.generate("id" => id, "task" => "RequeuedJob", "arguments" => arguments, "channel" => "default")
  end

  def store(key, id, *arguments)
    @direct.call("ZADD", key, Time.now.to_f + 3_600, envelope(id, *arguments))
  end

  def stored(key) = ids(@direct.call("ZRANGE", key, 0, -1))
  def ready = ids(@direct.call("LRANGE", READY, 0, -1))
  def ids(raws) = raws.map { |raw| JSON.parse(raw).fetch("id") }
end
