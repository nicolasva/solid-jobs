# frozen_string_literal: true

$LOAD_PATH.unshift(File.expand_path("../../lib", __dir__))

require "solid_jobs"

# Runs one promotion pass that stops at the transfer step, after the due job
# was selected and before it is moved (P0-B, B7). The test SIGKILLs this
# process once the marker key is set.
redis = SolidRedis::Config.new(url: ARGV.fetch(0), timeout: 0.25, reconnect_attempts: 2)
config = SolidJobs::Blueprint.new(redis: redis, concurrency: 1)
SolidJobs.use_config(config)
timer = SolidJobs::Timer.new(config)
target, seam = if timer.respond_to?(:promote, true)
  [timer, :promote]
else
  [timer.instance_variable_get(:@publisher), :persist_redis]
end
pause = Module.new do
  define_method(seam) do |*arguments, **options, &block|
    config.redis_pool.call("SET", "solid-jobs:promotion-paused", "1")
    sleep 60
    super(*arguments, **options, &block)
  end
end
target.singleton_class.prepend(pause)
timer.enqueue_due
