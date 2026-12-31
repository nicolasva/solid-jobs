# frozen_string_literal: true

class LeavingJob < ApplicationJob
  include Leaving
  def perform(...) = leave(...)
end
