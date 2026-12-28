# frozen_string_literal: true

require_relative "test_helper"
require "logger"

class LeasedJob
  include SolidJobs::Task

  def execute_task(duration)
    sleep duration
  end
end

# Hands out its leases one after the other, and notes what the worker does with
# them.
class LeasedBackend
  Lease = Struct.new(:id, :envelope, :reservation_id, :attempt)

  attr_reader :calls

  def initialize(durations, refused: [])
    @leases = durations.map.with_index do |duration, id|
      envelope = {"id" => id.to_s, "task" => "LeasedJob", "arguments" => [duration], "channel" => "default"}
      Lease.new(id, envelope, "reservation-#{id}", 1)
    end
    @refused = refused
    @calls = []
  end

  def supports?(capability) = capability == :lease_extension
  def lease_ms = 90

  def claim(_channel)
    @leases.shift.tap { |lease| note(:claim, lease) if lease }
  end

  def extend_lease(lease)
    note(:extend, lease)
    raise "stale" if @refused.include?(lease.id)
  end

  def ack(lease) = note(:ack, lease)
  def close = @calls << [:close]
  def done? = @leases.empty? && @calls.count { |name,| name == :ack } == @calls.count { |name,| name == :claim }
  def extensions(id) = @calls.select { |name, lease_id| name == :extend && lease_id == id }

  private

  def note(name, lease)
    @calls << [name, lease.id, Thread.current]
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

  # Ruby raises it in the main thread for Ctrl-C. It is no failure of the job,
  # which is delivered again once its lease has ended.
  def test_an_interrupt_ends_the_worker_and_settles_nothing
    backend = LeasedBackend.new([30])
    worker = Thread.new { run_worker(backend) }
    worker.report_on_exception = false
    sleep 0.01 until backend.calls.any? { |name,| name == :extend }
    worker.raise(Interrupt)

    assert_raises(Interrupt) { worker.join }
    assert_equal %i[claim close extend], backend.calls.map(&:first).uniq.sort
  end

  private

  def run_worker(backend)
    config = SolidJobs::Blueprint.new
    config.logger = Logger.new(File::NULL)
    config.define_singleton_method(:build_backend) { |_name| backend }
    worker = SolidJobs::Backends::Worker.new(config: config, backend_name: :leased, channels: {"default" => 1})
    worker.run(stop: -> { backend.done? })
    assert_equal 0, worker.failed
    backend
  end
end
