# frozen_string_literal: true

# Not a job of Active Job: SolidJobs runs it directly.
class CopyingTask
  include SolidJobs::Task

  def execute_task(number)
    Current.person = number unless Note.write("task current", Current.person.inspect).nil?
    Copy.create!(value: number)
  end
end
