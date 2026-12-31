# frozen_string_literal: true

# Changes its own argument, then fails.
class EditingJob < ApplicationJob
  retry_on(ZeroDivisionError, attempts: 1) { |_, error| raise error }

  def perform(text)
    Note.write("edited", text << "!")
    1 / 0
  end
end
