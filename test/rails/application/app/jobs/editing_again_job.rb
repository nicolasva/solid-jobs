# frozen_string_literal: true

class EditingAgainJob < ApplicationJob
  retry_on ZeroDivisionError, wait: ->(_) { 0.1 }, attempts: 2

  def perform(text)
    Note.write("edited again", text << "!")
    1 / 0
  end
end
