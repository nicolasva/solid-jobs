# frozen_string_literal: true

class ReloadedTask
  include SolidJobs::Task

  def execute_task = Note.write("task version", "first")
end
