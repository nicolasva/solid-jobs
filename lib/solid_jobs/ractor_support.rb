# frozen_string_literal: true

module SolidJobs
  # A Ractor of the server starts and ends no thread while it works. On Ruby 3.3
  # and 3.4, a thread that ends can take the next one of its Ractor with it:
  # Ruby marks that one as running, but no native thread runs it, and the Ractor
  # stands still for ever (corrected in Ruby 4.0,
  # https://github.com/ruby/ruby/commit/ef2bb61018).
  module RactorSupport
    module_function

    def value(ractor)
      ractor.respond_to?(:value) ? ractor.value : ractor.take
    end

    # Ends the second thread of a Ractor that has finished its work. The caller
    # sleeps meanwhile: Thread#join would wake it up at the very moment when the
    # other thread ends.
    def end_thread(thread)
      thread.kill
      sleep 0.05 while thread.alive?
    end
  end
end
