# frozen_string_literal: true

# What the jobs have done.
class Note < ApplicationRecord
  def self.write(name, value = nil) = create!(name: name, value: value.to_s, pid: Process.pid)
end
