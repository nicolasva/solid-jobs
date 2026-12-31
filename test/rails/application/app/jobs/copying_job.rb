# frozen_string_literal: true

class CopyingJob < ApplicationJob
  def perform(number)
    Note.write("copied", number)
    Copy.create!(value: number)
  end
end
