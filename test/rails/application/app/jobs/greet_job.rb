# frozen_string_literal: true

class GreetJob < ApplicationJob
  before_perform { Note.write("before") }
  after_perform { Note.write("after") }

  def perform(person, at:) = Note.write("greeted", "#{person.name} #{at.class}")
end
