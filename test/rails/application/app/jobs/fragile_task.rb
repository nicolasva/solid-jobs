# frozen_string_literal: true

class FragileTask
  include SolidJobs::Task
  include Fragile

  def execute_task(...) = work(...)
end
