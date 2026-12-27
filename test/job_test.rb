# frozen_string_literal: true

require_relative "test_helper"
require "logger"
require "stringio"

class HardJob
  include SolidJobs::Task
  task_options channel: "critical", max_failures: 5

  attr_reader :performed

  def execute_task(*args)
    self.class.performed << args
  end

  def self.performed
    @performed ||= []
  end
end

class CallbacksJob
  include SolidJobs::Task

  retry_delay { |failure_count, error, envelope| [name, failure_count, error.message, envelope.fetch("id")] }
  after_final_failure { |envelope, error| [name, envelope.fetch("id"), error.message] }
end

class MethodCallbackJob
  include SolidJobs::Task

  def self.delay(failure_count, *) = failure_count * 10
end

# An object with a method that depends on what it holds.
class DelayTable
  def initialize(delays) = @delays = delays
  def delay(failure_count, *) = @delays.fetch(failure_count)
end

class JobTest < Minitest::Test
  def setup
    super
    HardJob.clear_captured
    HardJob.performed.clear
  end

  def test_enqueue_stores_solid_jobs_envelope
    task_id = HardJob.enqueue(1, "two")
    payload = HardJob.captured.fetch(0)

    assert_match(/\A[0-9a-f]{8}-[0-9a-f-]{27}\z/, task_id)
    assert_equal task_id, payload["id"]
    assert_equal "HardJob", payload["task"]
    assert_equal "critical", payload["channel"]
    assert_equal [1, "two"], payload["arguments"]
    assert_kind_of Integer, payload["created_ms"]
  end

  def test_enqueue_after_schedules_job
    before = Time.now.to_f
    HardJob.enqueue_after(60, 1)

    assert_operator HardJob.captured.fetch(0)["run_at"], :>=, before + 59
  end

  def test_execute_executes_job
    SolidJobs.testing!(:execute) { HardJob.enqueue("execute") }

    assert_equal [["execute"]], HardJob.performed
  end

  # A server calls them in a Ractor. Ruby refuses there a method that was
  # defined with an ordinary block.
  def test_the_callbacks_of_a_task_can_be_called_in_a_ractor
    ractor = Ractor.new do
      error = RuntimeError.new("expected")
      envelope = {"id" => "x"}
      [CallbacksJob.retry_delay_callback(2, error, envelope), CallbacksJob.final_failure_callback(envelope, error)]
    end

    assert_equal(
      [["CallbacksJob", 2, "expected", "x"], ["CallbacksJob", "x", "expected"]], SolidJobs::RactorSupport.value(ractor),
    )
  end

  # Such a block still works where jobs run in threads.
  def test_a_callback_that_cannot_run_in_a_ractor_is_kept_and_reported
    delays = ["secret", 5]
    task = Class.new { include SolidJobs::Task }
    line = __LINE__ + 1
    log = log_of { task.retry_delay { |failure_count, _error, _envelope| delays.fetch(failure_count) } }
    delays[1] = 8

    assert_equal 8, task.retry_delay_callback(1, nil, {})
    assert_match(/WARN.*retry_delay block of #<Class:.*#{File.basename(__FILE__)}:#{line}\) cannot run in a Ractor: the default delay/, log)
    refute_match(/secret/, log)
    assert_equal 1, log.lines.size
  end

  # Ruby 3 does not look at the object of a method that is used as a block, and
  # Ruby 4.0 refuses all of them.
  def test_a_method_of_an_object_that_can_change_is_not_shared_between_ractors
    table = DelayTable.new([0, 5])
    task = Class.new { include SolidJobs::Task }
    log = log_of { task.after_final_failure(&table.method(:delay)) }

    assert_equal 5, task.final_failure_callback(1, nil)
    assert_match(/after_final_failure block of/, log)
  end

  def test_a_method_of_the_class_can_be_the_block_of_a_callback
    log_of { MethodCallbackJob.retry_delay(&MethodCallbackJob.method(:delay)) }

    assert_equal 20, MethodCallbackJob.retry_delay_callback(2, nil, {})
  end

  def test_the_block_of_a_callback_is_not_changed
    task = Class.new { include SolidJobs::Task }
    handler = task.class_eval { proc { |failure_count, _error, _envelope| failure_count * 10 } }
    task.retry_delay(&handler)

    assert_equal 20, task.retry_delay_callback(2, nil, {})
    refute Ractor.shareable?(handler)
  end

  def test_rejects_non_json_arguments
    error = assert_raises(SolidJobs::InvalidArgumentError) do
      HardJob.enqueue(Time.now)
    end

    assert_match(/JSON-native/, error.message)
  end

  private

  def log_of
    output = StringIO.new
    SolidJobs.config.logger = Logger.new(output)
    yield
    output.string
  end
end
