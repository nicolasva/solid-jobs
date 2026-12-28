# frozen_string_literal: true

module SolidJobs
  class Error < StandardError; end
  class InvalidJobError < ArgumentError; end
  class InvalidArgumentError < InvalidJobError; end
  class ConfigurationError < Error; end
  class ExecutionHalt < Error; end

  # For `rescue`: whatever the code of the application raises, also `exit` or an
  # endless recursion. It ends the job, never what runs it. ExecutionHalt, the end
  # of a forked process and the signals do not come from the application.
  module ApplicationFailure
    def self.===(error) = !(ExecutionHalt === error || ForkGuard::EndOfFork === error || SignalException === error)
  end
end
