# frozen_string_literal: true

require_relative "test_helper"

# Everything that is packaged is published with each release. docs/ also holds
# audits and specifications, which are not.
class PackagingTest < Minitest::Test
  ROOT = File.expand_path("..", __dir__)

  def test_the_gem_only_contains_what_its_users_need
    others = files.grep_v(%r{\A(exe/|lib/.+\.rb\z)})

    assert_equal %w[
      CHANGELOG.md LICENSE.txt README.md app/jobs/solid_jobs_generic_executor.rb docs/reliability.md script/warm_worker.rb
    ], others.sort
  end

  # 0.5.0 and 0.6.0 left out a file that lib/ loads (SJ-G-01).
  def test_the_gem_contains_every_file_that_its_code_loads
    loaded = files.grep(/\.rb\z/).flat_map do |file|
      File.read(File.join(ROOT, file)).scan(/require_relative "([^"]+)"/).map do |(path)|
        "#{File.expand_path(path, File.dirname(File.join(ROOT, file))).delete_prefix("#{ROOT}/")}.rb"
      end
    end

    assert_includes loaded, "app/jobs/solid_jobs_generic_executor.rb"
    assert_empty loaded - files
  end

  private

  def files
    @files ||= Dir.chdir(ROOT) { Gem::Specification.load("solid-jobs.gemspec").files }
  end
end
