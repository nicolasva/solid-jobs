# frozen_string_literal: true

require_relative "test_helper"
require "solid_jobs/console"

class CLITest < Minitest::Test
  def test_parses_server_options
    options = SolidJobs::Console.new.parse(
      %w[--concurrency 8 --channel critical,3 --channel default --environment production --timeout 15],
    )

    assert_equal 8, options[:concurrency]
    assert_equal [["critical", 3], "default"], options[:channels]
    assert_equal "production", options[:environment]
    assert_equal 15.0, options[:timeout]
  end

  # The program loads SolidJobs before the application, thus before Rails: the railtie
  # must still be there when Rails starts. `rails.rb` stands for the gem.
  def test_a_rails_application_finds_the_railtie
    Dir.mktmpdir do |directory|
      File.write("#{directory}/rails.rb", "module Rails; class Railtie; def self.initializer(*, **) = nil; end; end")
      File.write("#{directory}/application.rb", "print [SolidJobs.const_defined?(:Railtie), Object.const_defined?(:Rails)]; $stdout.flush; exit!(0)")
      program = "Gem.loaded_specs['railties'] = true if ARGV.shift == 'rails'; require 'solid_jobs/console'; SolidJobs::Console.new.run"
      paths = [directory, *$LOAD_PATH].map { |path| "-I#{path}" }
      results = %w[rails none].map do |kind|
        IO.popen([RbConfig.ruby, "-W0", *paths, "-rsolid_jobs", "-e", program, kind, "--require", "#{directory}/application"], err: %i[child out], &:read)
      end

      assert_equal ["[true, true]", "[false, false]"], results
    end
  end

  class BrokenServer
    attr_reader :stopped

    def start
      self
    end

    def running? = true

    def next_control_signal
      raise "broken"
    end

    def stop
      @stopped = true
    end
  end

  def test_whatever_ends_the_main_loop_stops_the_server
    server = BrokenServer.new
    SolidJobs::Conductor.define_singleton_method(:new) { |**| server }

    assert_raises(RuntimeError) { SolidJobs::Console.new.run([]) }
    assert server.stopped
  ensure
    SolidJobs::Conductor.singleton_class.remove_method(:new)
  end
end
