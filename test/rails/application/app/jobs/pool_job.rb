# frozen_string_literal: true

# How many connections are taken, that of this job left out.
class PoolJob < ApplicationJob
  def perform
    Note.connection_pool.with_connection do
      Note.write("held", [Note, Copy].sum { |model| model.connection_pool.stat[:busy] } - 1)
    end
  end
end
