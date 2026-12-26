# frozen_string_literal: true

# Loaded before exe/solid-jobs by conductor_lifecycle_test.rb: adds a line to the
# file RACTOR_SPY for each thing that can freeze a Ractor other than the main one,
# see SolidJobs::RactorSupport.
module RactorSpy
  def self.watch(owner, *names)
    spy = Module.new
    names.each do |name|
      spy.module_eval(<<~RUBY, __FILE__, __LINE__ + 1)
        def #{name}(...)
          RactorSpy.report(:#{name}, caller(1, 4))
          super
        end
      RUBY
    end
    owner.prepend(spy)
  end

  def self.report(name, callers)
    return if Ractor.current == Ractor.main
    # Socket.tcp, with which SolidRedis connects, waits in this way.
    return if name == :wait_writable && callers.first.include?("/socket.rb:")

    File.write(ENV.fetch("RACTOR_SPY"), "#{name}: #{callers.join(" < ")}\n", mode: "a")
  end

  watch(Thread.singleton_class, :new)
  watch(IO, :gets, :read, :readpartial) if RUBY_VERSION.start_with?("3.3.", "3.4.")
  watch(IO, :wait, :wait_readable, :wait_writable) if RUBY_VERSION.start_with?("3.3.")
end
