# frozen_string_literal: true

require "fileutils"
require "open3"
require "rbconfig"

# A scratch Rails app on disk for task_hooks_test.rb: a Rakefile, a
# Gemfile pinned to one Rails minor version, and a config/application.rb
# that loads this checkout's trellis/pg after `rails` as Bundler.require
# does. Every Trellis::Instance#migrate it runs appends a line to
# $CLAIMS_LOG, which is how the test counts claims.
class TaskHooksApp
  LIB = File.expand_path("../../lib", __dir__)

  # `ruby -e` helpers: the Rails minor versions this box can install offline
  # are the test's business; this only builds the files.
  attr_reader :dir, :name

  def multi? = @multi

  def initialize(dir, rails:, info:, name:, multi: false)
    @dir = dir
    @rails = rails
    @info = info
    @name = name
    @multi = multi
  end

  def write
    write_file("Gemfile", gemfile)
    write_file("Rakefile", "require_relative \"config/application\"\nRails.application.load_tasks\n")
    write_file("config/application.rb", application)
    write_file("config/environment.rb", "require_relative \"application\"\nRails.application.initialize!\n")
    write_file("config/database.yml", database_yml)
    write_file("config/initializers/claims.rb", claims_initializer)
    # Trellis refuses a Ruby schema dump, and an empty structure loads anywhere.
    write_file("db/structure.sql", "-- empty\n")
    write_file("db/queue_structure.sql", "-- empty\n") if @multi
    # One migration, so the database has a schema_migrations table: without
    # one, Rails keeps reloading the structure into a database it has set up.
    paths = @multi ? %w[db/migrate db/queue_migrate] : %w[db/migrate]
    paths.each do |path|
      write_file("#{path}/20260101000000_noop.rb",
                 "class Noop < ActiveRecord::Migration[#{@rails}]\n  def change; end\nend\n")
    end
    self
  end

  # `bundle install --local`: the gems are on this box already.
  def bundle_install
    run({}, "bundle", "install", "--local", "--quiet")
  end

  # Runs `rake <args>` in the app: [stdout+stderr, exit status]. `env` adds
  # to the environment (RAILS_ENV, CLAIMS_LOG, ...).
  def rake(*args, env: {})
    run({ "SECRET_KEY_BASE_DUMMY" => "1", "DISABLE_DATABASE_ENVIRONMENT_CHECK" => "1" }.merge(env),
        "bundle", "exec", "rake", *args)
  end

  private

  def run(env, *cmd)
    out, status = Open3.capture2e(
      # The app has its own, new lockfile, so CI's BUNDLE_FROZEN (set for the
      # suite's own Gemfile) is off here, and so is the suite's BUNDLE_LOCKFILE,
      # which `bundle exec` sets and would send this install into its lock. A
      # relative BUNDLE_PATH (CI's vendor/bundle) is the suite's, not the app's,
      # so it is made absolute.
      { "BUNDLE_GEMFILE" => File.join(dir, "Gemfile"), "BUNDLE_LOCKFILE" => File.join(dir, "Gemfile.lock"),
        "BUNDLE_FROZEN" => "false", "BUNDLE_DEPLOYMENT" => "false",
        "BUNDLE_PATH" => ENV["BUNDLE_PATH"] && File.expand_path(ENV["BUNDLE_PATH"]), "RUBYOPT" => nil, "RUBYLIB" => nil }.merge(env),
      *cmd, chdir: dir
    )
    [out, status]
  end

  def write_file(path, content)
    full = File.join(dir, path)
    FileUtils.mkdir_p(File.dirname(full))
    File.write(full, content)
  end

  # Stdlib gems older Rails versions need beside Ruby 3.4+; Rails 8 and later
  # depend on what they use, and CI vendors only those.
  def extras
    return "" if Gem::Version.new(@rails) >= Gem::Version.new("8.0")

    %w[bigdecimal mutex_m base64 drb].map { |g| "gem \"#{g}\"" }.join("\n      ")
  end

  def gemfile
    <<~RUBY
      source "https://rubygems.org"
      gem "activerecord", "~> #{@rails}.0"
      gem "railties", "~> #{@rails}.0"
      gem "rake"
      gem "pg", "~> 1.1"
      #{extras}
    RUBY
  end

  # The multi-database app requires trellis/pg before active_record/railtie,
  # the order in which Rake::Task#enhance would hook nothing.
  def application
    requires = ["require \"active_record/railtie\"", "$LOAD_PATH.unshift #{LIB.inspect}", "require \"trellis/pg\""]
    requires.rotate!(1) if @multi
    requires = requires.join("\n")
    <<~RUBY
      require "logger"
      require "rails"
      #{requires}

      class ScratchApp < Rails::Application
        config.root = __dir__ + "/.."
        config.eager_load = false
        config.logger = Logger.new(nil)
        config.secret_key_base = "test"
        config.active_support.to_time_preserves_timezone = :zone if Rails.gem_version < Gem::Version.new("8.1")
        dump = ENV.fetch("DUMP_DATABASE", "primary")
        suffix = dump == "primary" ? "" : "_\#{dump}"
        config.trellis.connect = {
          url: "host=#{@info.fetch('host')} port=#{@info.fetch('port')} user=#{@info.fetch('user')} " \\
               "dbname=#{@name}\#{suffix}_\#{Rails.env}"
        }
        config.trellis.dump_database = dump
        config.active_record.schema_format = :sql
        config.trellis.task_hooks = false if ENV["TASK_HOOKS"] == "0"
      end
    RUBY
  end

  def database_yml
    connection = ->(indent) { ["adapter: postgresql", "host: #{@info.fetch('host')}", "port: #{@info.fetch('port')}", "username: #{@info.fetch('user')}"].map { |l| "#{indent}#{l}\n" }.join }
    %w[development test production].map do |env|
      if @multi
        "#{env}:\n  primary:\n#{connection.call('    ')}    database: #{@name}_#{env}\n" \
          "  queue:\n#{connection.call('    ')}    database: #{@name}_queue_#{env}\n    migrations_paths: db/queue_migrate\n"
      else
        "#{env}:\n#{connection.call('  ')}  database: #{@name}_#{env}\n"
      end
    end.join
  end

  # One line per Railtie.migrate_all (the claim path), and a failing one when FAIL_MIGRATE is set.
  def claims_initializer
    <<~RUBY
      module CountClaims
        def migrate_all
          database = Thread.current[Trellis::Railtie::WORKING_ON]
          File.open(ENV.fetch("CLAIMS_LOG"), "a") { |f| f.puts "\#{database&.env_name || Rails.env}" }
          raise "migrate failed on purpose" if ENV["FAIL_MIGRATE"]

          super
        end
      end
      Trellis::Railtie.singleton_class.prepend(CountClaims)
    RUBY
  end
end
