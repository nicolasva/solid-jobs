# frozen_string_literal: true

require_relative "test_helper"
require "logger"
require "stringio"

class LeasedJob
  include SolidJobs::Task

  def execute_task(duration)
    sleep duration
  end
end

# Hands out its leases one after the other, and notes what the worker does with
# them. +errors+: what the next calls of a method raise.
class LeasedBackend
  Lease = Struct.new(:id, :envelope, :reservation_id, :attempt)

  attr_reader :calls

  def initialize(durations, refused: [], errors: {}, options: {})
    @leases = durations.map.with_index do |duration, id|
      envelope = {"id" => id.to_s, "task" => "LeasedJob", "arguments" => [duration], "channel" => "default", **options}
      Lease.new(id, envelope, "reservation-#{id}", 1)
    end
    @refused = refused
    @errors = errors
    @calls = []
  end

  def supports?(capability) = capability == :lease_extension
  def lease_ms = 90

  def claim(_channel)
    raise_next(:claim)
    @leases.shift.tap { |lease| note(:claim, lease) if lease }
  end

  def extend_lease(lease)
    note(:extend, lease)
    raise "stale" if @refused.include?(lease.id)
  end

  def ack(lease) = settle(:ack, lease)
  def fail_job(lease) = settle(:fail, lease)
  def close = @calls << [:close]
  def done? = @leases.empty? && (ids(:claim) - ids(:ack, :fail)).empty? && @errors.values.all?(&:empty?)
  def extensions(id) = @calls.select { |name, lease_id| name == :extend && lease_id == id }

  private

  def ids(*names) = @calls.filter_map { |name, id| id if names.include?(name) }

  def settle(name, lease)
    note(name, lease)
    raise_next(name)
  end

  def note(name, lease)
    @calls << [name, lease.id, Thread.current]
  end

  def raise_next(name)
    error = @errors[name]&.shift
    raise error if error
  end
end

# The lease of a job that lasts is extended while it runs. A worker has one
# thread for that, not one for each job: see SolidJobs::RactorSupport.
class BackendWorkerTest < Minitest::Test
  def test_one_thread_extends_the_lease_of_every_job_until_it_ends
    backend = run_worker(LeasedBackend.new([0.15, 0.15]))

    2.times { |id| assert_operator backend.extensions(id).size, :>=, 2 }
    keepers = (backend.extensions(0) + backend.extensions(1)).map(&:last).uniq
    assert_equal 1, keepers.size
    refute_equal Thread.current, keepers.first
    refute keepers.first.alive?
    second = backend.calls.index { |name, id| name == :claim && id == 1 }
    assert_equal backend.extensions(0), backend.calls.first(second).select { |name,| name == :extend }
    assert_equal [:close], backend.calls.last
  end

  def test_a_refused_extension_only_concerns_the_job_in_progress
    backend = run_worker(LeasedBackend.new([0.15, 0.15], refused: [0]))

    assert_equal 1, backend.extensions(0).size
    assert_operator backend.extensions(1).size, :>=, 2
  end

  # Ruby raises it in the main thread for Ctrl-C, where a program can run a worker. It is
  # no failure of the job, which is delivered again once its lease has ended.
  def test_an_interrupt_ends_the_worker_and_settles_nothing
    assert_same Thread.main, Thread.current
    backend = LeasedBackend.new([30])
    signal = Thread.new do
      sleep 0.01 until backend.calls.any? { |name,| name == :extend }
      Process.kill("INT", Process.pid)
    end

    assert_raises(Interrupt) { run_worker(backend) }
    signal.join
    assert_equal %i[claim close extend], backend.calls.map(&:first).uniq.sort
  end

  # Because it has too much to do, because it stops, or for a reason of its own. What
  # it has not settled is asked again, as long as the lease lasts.
  def test_what_the_engine_refuses_does_not_end_the_worker
    refusals = %i[overloaded shutting_down internal].map { |code| SolidJobs::Backends::SolidEngine::Error.new(code, "try later") }
    backend = run_worker(LeasedBackend.new([0, 0], errors: {claim: refusals.dup, ack: refusals.first(1)}))

    calls = backend.calls.filter_map { |name, id| [name, id] unless name == :extend }
    assert_equal [[:claim, 0], [:ack, 0], [:ack, 0], [:claim, 1], [:ack, 1], [:close, nil]], calls
    assert_equal 1, @log.string.scan("claim failed, retrying: ").size, @log.string
  end

  # The name of the engine cannot be found for a while, or another program has published
  # something else than a job.
  def test_a_claim_that_fails_does_not_end_the_worker
    errors = [SocketError.new("no address"), JSON::ParserError.new("not an envelope"), EncodingError.new("no text")]
    backend = run_worker(LeasedBackend.new([0], errors: {claim: errors, ack: [SocketError.new("no address")]}))

    assert_equal [[:claim, 0], [:ack, 0], [:close, nil]], backend.calls.map { |name, id| [name, id] }
    assert_equal ["claim failed", "settlement failed"], @log.string.scan(/claim failed|settlement failed/)
  end

  def test_a_failed_job_whose_retry_options_cannot_be_read_does_not_end_the_worker
    [{"max_failures" => "many"}, {"retry_within" => "a week"}].each do |options|
      backend = run_worker(LeasedBackend.new(["no duration"], options: options), failed: 1)

      assert_equal [[:claim, 0], [:fail, 0], [:close, nil]], backend.calls.map { |name, id| [name, id] }
      assert_includes @log.string, "cannot read the retry options of job 0, it is not retried"
    end
  end

  private

  def run_worker(backend, failed: 0)
    config = SolidJobs::Blueprint.new
    config.logger = Logger.new(@log = StringIO.new)
    config.define_singleton_method(:build_backend) { |_name| backend }
    worker = SolidJobs::Backends::Worker.new(config: config, backend_name: :leased, channels: {"default" => 1})
    worker.run(stop: -> { backend.done? })
    assert_equal failed, worker.failed
    backend
  end
end
