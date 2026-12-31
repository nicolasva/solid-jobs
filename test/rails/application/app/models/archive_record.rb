# frozen_string_literal: true

class ArchiveRecord < ActiveRecord::Base
  self.abstract_class = true
  connects_to database: {writing: :archive, reading: :archive}
end
