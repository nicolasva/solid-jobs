# frozen_string_literal: true

# Says what the former job has left, and leaves something.
class CurrentJob < ApplicationJob
  def perform(number)
    Note.write("current", Current.person.inspect)
    Current.person = number
  end
end
