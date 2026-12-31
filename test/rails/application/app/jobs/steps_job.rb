# frozen_string_literal: true

# A job that Rails 8.1 can stop between two steps, then resume.
class StepsJob < ApplicationJob
  if defined?(ActiveJob::Continuable)
    include ActiveJob::Continuable

    self.resume_options = {wait: 0}
  end

  def perform(count)
    step(:prepare) { Note.write("prepared") }
    step(:lines, start: 0) do |step|
      (step.cursor...count).each do |number|
        Note.write("line", number)
        sleep 0.05
        step.advance!
      end
    end
    step(:finish) { Note.write("finished") }
  end
end
