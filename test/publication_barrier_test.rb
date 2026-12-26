# frozen_string_literal: true

require_relative "test_helper"
require_relative "support/redis_test_server"
require "socket"

# N-12: a barrier that nobody releases (the publisher died, or Redis refused
# the release) delays its own job only, not the whole channel. And a claim
# that comes during a publication, as those of an idle Engine do, changes
# nothing to the order of the jobs.
class PublicationBarrierTest < Minitest::Test
  # Runs a block once, during an event. job.enqueued comes in the middle of a
  # publication, job.recovered in the middle of a recovery: after the job is in
  # its channel, before its barrier is released.
  class During
    def initialize(event, &block)
      @event = event
      @block = block
    end

    def instrument(name, _payload = nil)
      block, @block = @block, nil if name == @event
      block&.call
    end
  end

  def setup
    super
    SolidJobs.testing!(:disable)
    @config = SolidJobs::Blueprint.new(redis: RedisTestServer.config, concurrency: 1)
  end

  def teardown
    @config.close
    super
  end

  def test_a_barrier_that_stays_only_delays_its_own_job
    with_both_kinds_of_claims do
      waiting, *others = publish(4)
      hold([waiting])

      assert_equal others, take(5)
      assert_equal [waiting], ready

      newer = publish(2)
      release([waiting])
      assert_equal [waiting, *newer], take(4), "the job has lost its place"
    end
  end

  def test_the_barriers_of_several_publishers_do_not_stop_the_channel
    with_both_kinds_of_claims do
      jobs = publish(12)
      waiting = jobs.values_at(0, 1, 4, 9)
      hold(waiting)

      assert_equal jobs - waiting, take(9)
      assert_equal waiting, ready
    end
  end

  def test_a_claim_during_a_publication_does_not_change_the_order
    [1, 6, 50].each do |size|
      with_both_kinds_of_claims do
        taken = nil
        jobs = publish(size, instrumenter: During.new("job.enqueued") { taken = take(3) })

        assert_empty taken, "a job was taken before the end of its publication"
        assert_equal jobs, take(size + 1), "#{size} jobs"
      end
    end
  end

  # More jobs than a claim looks at.
  def test_an_abandoned_batch_goes_behind_the_other_jobs
    with_both_kinds_of_claims do
      batch = publish(50)
      others = publish(3)
      hold(batch)
      assert_empty take(4), "a publication can take this long"
      assert_equal batch + others, ready

      hold(batch, since: 6_000)
      assert_equal others, take(6)
      assert_equal batch.sort, ready.sort

      release(batch)
      assert_equal batch.sort, take(51).sort
    end
  end

  # With or without a publication field: see N-02 in recovery_test.rb.
  def test_a_recovered_job_is_not_taken_before_its_event
    [{}, {SolidJobs::PublicationBarrier::FIELD => "0123456789abcdef"}].each do |field|
      with_both_kinds_of_claims do
        taken = nil
        @config.instrumenter = During.new("job.recovered") { taken = take(2) }
        abandon(field.merge("id" => "recovered", "task" => "AnyJob", "arguments" => [], "channel" => "default"))

        assert_equal 1, SolidJobs::Recovery.call(config: @config).result
        assert_equal [], taken, "the job was taken before job.recovered"
        assert_equal ["recovered"], take(2)
      end
    end
  end

  # Such an entry is only destroyed once it is the oldest one, as before
  # (C02). It must not stop the channel earlier.
  def test_an_unreadable_entry_behind_a_waiting_job_changes_nothing
    with_both_kinds_of_claims do
      waiting = publish(1)
      hold(waiting)
      @config.redis_pool.call("LPUSH", channel, "{not json")
      others = publish(2)

      assert_equal others, take(3)
      assert_equal 2, @config.redis_pool.call("LLEN", channel)
    end
  end

  private

  def with_both_kinds_of_claims
    [true, false].each do |reliable|
      @config.redis_pool.call("FLUSHDB")
      @config.reliable_fetch = reliable
      @claims = SolidJobs::Claim.new(@config, identity: "host:1:x", processor_id: 0)
      # A claim that finds nothing sleeps before it answers.
      @claims.define_singleton_method(:sleep) { |_seconds| nil }
      yield
    end
  end

  def publish(size, instrumenter: SolidJobs::NullInstrumenter)
    config = SolidJobs::Blueprint.new(redis: RedisTestServer.config)
    config.instrumenter = instrumenter
    SolidJobs::Publisher.new(config: config)
      .publish_many("task" => "AnyJob", "arguments" => Array.new(size) { [] }, "channel" => "default")
  ensure
    config&.close
  end

  # Leaves a job in the hands of a server that is gone.
  def abandon(job)
    @config.redis_pool.call("LPUSH", SolidJobs::Keyspace.claimed("#{Socket.gethostname}:999999:dead", 0), JSON.generate(job))
  end

  # Puts the barriers of the jobs back, as if they had never been released.
  # +since+: how long ago they were published, in milliseconds.
  def hold(ids, since: 0)
    each_barrier(ids) { |key| @config.redis_pool.call("SET", key, "nobody", "PX", SolidJobs::PublicationBarrier::TIMEOUT_MS - since) }
  end

  def release(ids)
    each_barrier(ids) { |key| @config.redis_pool.call("DEL", key) }
  end

  def each_barrier(ids)
    waiting = payloads.select { |job| ids.include?(job.fetch("id")) }
    assert_equal ids.size, waiting.size
    waiting.each { |job| yield SolidJobs::Keyspace.publication(job.fetch(SolidJobs::PublicationBarrier::FIELD)) }
  end

  # The jobs that +attempts+ claims get.
  def take(attempts)
    Array.new(attempts) do
      claim = @claims.next
      claim.envelope.fetch("id") if claim&.complete
    end.compact
  end

  def channel = SolidJobs::Keyspace.channel("default")

  # The oldest first.
  def payloads = @config.redis_pool.call("LRANGE", channel, 0, -1).reverse.map { |raw| JSON.parse(raw) }
  def ready = payloads.map { |job| job.fetch("id") }
end
