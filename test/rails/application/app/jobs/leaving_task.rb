# frozen_string_literal: true

class LeavingTask
  include SolidJobs::Task
  include Leaving

  retry_delay do |*|
    Note.write("left", Current.person.inspect)
    Current.person = "the callback"
    60
  end

  def execute_task(...) = leave(...)
end
