# frozen_string_literal: true

require "ripper"
require_relative "test_helper"

# Guards the suite against tests that exist in the source but never run
# (N-03): a test method defined inside another method body, for example in an
# ensure clause, is never collected by Minitest, and a duplicated name
# silently replaces the earlier test.
class TestInventoryTest < Minitest::Test
  TEST_FILES = Dir[File.expand_path("**/*_test.rb", __dir__)].sort.freeze

  class Scanner
    def initialize(path)
      @path = path
      @entries = []
    end

    def call
      tree = Ripper.sexp(File.read(@path), @path)
      raise "#{@path} cannot be parsed" unless tree

      walk(tree, [], false)
      @entries
    end

    private

    def walk(node, scope, in_method)
      return unless node.is_a?(Array)

      case node.first
      when :class, :module
        node.drop(2).each { |child| walk(child, scope + [constant_name(node[1])], in_method) }
      when :sclass
        node.drop(1).each { |child| walk(child, scope + ["(singleton)"], in_method) }
      when :def
        record(node[1], scope, in_method)
        node.drop(2).each { |child| walk(child, scope, true) }
      when :defs
        node.drop(1).each { |child| walk(child, scope, true) }
      else
        node.each { |child| walk(child, scope, in_method) }
      end
    end

    def record(identifier, scope, in_method)
      name = identifier[1]
      return unless name.start_with?("test_")

      @entries << {
        file: @path,
        line: identifier.dig(2, 0),
        scope: scope.join("::"),
        name: name,
        nested: in_method,
      }
    end

    def constant_name(node)
      constants = []
      collect = lambda do |item|
        next unless item.is_a?(Array)

        item.first == :@const ? constants << item[1] : item.each(&collect)
      end
      collect.call(node)
      constants.join("::")
    end
  end

  def test_scanner_reads_every_test_file
    refute_empty TEST_FILES
    assert_includes inventory.map { |entry| entry[:name] }, "test_scanner_reads_every_test_file"
  end

  def test_no_test_method_is_defined_inside_another_method
    nested = inventory.select { |entry| entry[:nested] }

    assert_empty nested.map { |entry| describe(entry) },
      "test methods defined inside another method are never collected by Minitest"
  end

  def test_every_test_method_belongs_to_a_class
    orphans = inventory.select { |entry| entry[:scope].empty? }

    assert_empty orphans.map { |entry| describe(entry) }
  end

  def test_test_method_names_are_unique_per_class
    duplicates = inventory.reject { |entry| entry[:nested] }
      .group_by { |entry| [entry[:scope], entry[:name]] }
      .values
      .select { |entries| entries.size > 1 }

    assert_empty duplicates.map { |entries| entries.map { |entry| describe(entry) }.join(" and ") },
      "a duplicated test name silently replaces the earlier test"
  end

  def test_loaded_test_classes_collect_every_scanned_method
    missing = inventory.reject { |entry| entry[:nested] || entry[:scope].empty? }.filter_map do |entry|
      klass = loaded_class(entry[:scope])
      next unless klass.is_a?(Class) && klass < Minitest::Runnable

      describe(entry) unless klass.runnable_methods.include?(entry[:name])
    end

    assert_empty missing
  end

  private

  def inventory
    @inventory ||= TEST_FILES.flat_map { |path| Scanner.new(path).call }
  end

  def loaded_class(name)
    Object.const_get(name)
  rescue NameError
    nil
  end

  def describe(entry)
    "#{entry[:scope]}##{entry[:name]} (#{entry[:file].delete_prefix("#{File.dirname(__dir__)}/")}:#{entry[:line]})"
  end
end
