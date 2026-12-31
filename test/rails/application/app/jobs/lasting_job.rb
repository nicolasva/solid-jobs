# frozen_string_literal: true

class LastingJob < ApplicationJob
  def perform(seconds, transaction: false)
    Note.write("started")
    return finish(seconds) unless transaction

    Note.transaction { finish(seconds) }
  end

  private

  def finish(seconds)
    Note.write("inside")
    sleep seconds
    Note.write("ended")
  end
end
