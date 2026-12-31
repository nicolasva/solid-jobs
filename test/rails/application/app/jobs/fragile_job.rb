# frozen_string_literal: true

class FragileJob < ApplicationJob
  include Fragile

  def perform(...) = work(...)
end
