# frozen_string_literal: true

module SolidJobs
  class Error < StandardError; end
  class InvalidJobError < ArgumentError; end
  class InvalidArgumentError < InvalidJobError; end
  class ConfigurationError < Error; end
  class ExecutionHalt < Error; end

  # For `rescue`: whatever the code of the application raises, also `exit` or an
  # endless recursion. It ends the job, never what runs it. ExecutionHalt and the end
  # of a forked process do not come from the application. Nor do the signals in the
  # main Ractor, the only one where Ruby raises them.
  module ApplicationFailure
    def self.===(error)
      return false if ExecutionHalt === error || ForkGuard::EndOfFork === error

      !(SignalException === error && Ractor.current.equal?(Ractor.main))
    end
  end
end
