# frozen_string_literal: true

class FailingJob < ApplicationJob
  retry_on ZeroDivisionError, wait: ->(_) { 0.1 }, attempts: 3
  discard_on(ArgumentError) { |_, error| Note.write("discarded", error.message) }

  def perform(way)
    Note.write("attempt", "#{way} #{executions}")
    case way
    when "argument" then raise(ArgumentError, "no")
    when "exit" then exit
    when "other" then raise("no")
    else 1 / 0
    end
  end
end
