# frozen_string_literal: true

# Says what the former job or task has left in Current, leaves something, then ends in its way.
module Leaving
  def leave(number, way)
    Note.write("left", Current.person.inspect)
    Current.person = number
    case way
    when "error" then raise("no")
    when "signal" then raise(Interrupt, "from the job")
    when "exit" then exit
    when "recursion" then leave_no_place
    when "wait"
      sleep 0.05
      Note.write("own", (Current.person == number).to_s)
    end
  end

  private

  def leave_no_place = [leave_no_place]
end
