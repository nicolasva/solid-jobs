# frozen_string_literal: true

class Greeter < ActionMailer::Base
  def hello(person) = mail(to: "#{person.name}@example.test", from: "app@example.test", subject: "Hello", body: "Hello #{person.name}")
end
