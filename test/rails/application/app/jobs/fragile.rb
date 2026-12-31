# frozen_string_literal: true

# For the trials with faults. Checks that its nested arguments are those that were published,
# changes them, then fails one time out of two.
module Fragile
  def self.arguments(number) = [number, {"list" => [[1], [nil]], "text" => "text", "deep" => {"text" => "é"}}]

  private

  def work(*arguments)
    number, nested = arguments
    Note.write("corrupted", arguments.to_json) unless arguments == Fragile.arguments(number)
    nested["list"].first << 2
    nested["text"] << "!"
    nested["deep"]["text"].replace("other")
    nested.delete("deep")
    raise "one time out of two" if rand < 0.5

    Note.write("copied", number)
  end
end
