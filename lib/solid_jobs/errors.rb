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
  # main thread of the process, the only one where Ruby raises them. No server runs a job
  # there, but a program that calls Backends::Worker#run itself can.
  module ApplicationFailure
    def self.===(error)
      return false if ExecutionHalt === error || ForkGuard::EndOfFork === error

      !(SignalException === error && main_thread?)
    end

    # Each Ractor has a Thread.main.
    def self.main_thread? = Ractor.current.equal?(Ractor.main) && Thread.current.equal?(Thread.main)
    private_class_method :main_thread?
  end
end
