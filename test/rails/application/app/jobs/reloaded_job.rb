# frozen_string_literal: true

class ReloadedJob < ApplicationJob
  def perform = Note.write("version", "first")
end
