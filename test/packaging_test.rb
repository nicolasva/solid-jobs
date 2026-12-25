# frozen_string_literal: true

require_relative "test_helper"

# Everything that is packaged is published with each release. docs/ also holds
# audits and specifications, which are not.
class PackagingTest < Minitest::Test
  ROOT = File.expand_path("..", __dir__)

  def test_the_gem_only_contains_what_its_users_need
    files = Dir.chdir(ROOT) { Gem::Specification.load("solid-jobs.gemspec").files }
    others = files.grep_v(%r{\A(exe/|lib/.+\.rb\z)})

    assert_equal %w[CHANGELOG.md LICENSE.txt README.md docs/reliability.md], others.sort
  end
end
