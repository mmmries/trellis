# frozen_string_literal: true

require "rake"
require "tmpdir"
require "minitest/mock"
require "test_helper"
require_relative "support/rails_app"
require_relative "support/task_hooks_app"
require "trellis/task_hooks"

# Trellis::TaskHooks: the Rails database tasks run Trellis's `migrate`.
# The first half is the logic, in-process: which tasks are hooked and
# which databases each touches. The second half runs `rake` in a scratch
# app on each Rails minor version and counts claims (every Railtie.migrate_all).
class TaskHooksTest < Minitest::Test
  include TrellisTestCase

  Hooks = Trellis::TaskHooks
  Tasks = ActiveRecord::Tasks::DatabaseTasks

  def setup
    super
    Hooks.instance_variable_get(:@done).clear
    @saved = ENV.values_at("SKIP_TEST_DATABASE", "DATABASE_URL")
    ENV.delete("SKIP_TEST_DATABASE")
    ENV.delete("DATABASE_URL")
  end

  def teardown
    ENV["SKIP_TEST_DATABASE"], ENV["DATABASE_URL"] = @saved
    TrellisTestApp.config.trellis.connect = nil
    TrellisTestApp.config.trellis.dump_database = "primary"
    TrellisTestApp.config.trellis.task_hooks = true
    Hooks.instance_variable_get(:@done).clear
    super
  end

  HOOKED = %w[
    db:migrate db:migrate:up db:migrate:down db:migrate:redo db:migrate:primary db:migrate:up:primary
    db:migrate:down:primary db:migrate:redo:primary db:rollback db:rollback:primary db:prepare
    db:schema:load db:schema:load:primary db:test:prepare db:test:load_schema db:test:load_schema:primary
    db:migrate:statuses db:migrate:up:reset_log
  ].freeze
  NOT_HOOKED = %w[
    db:migrate:status db:migrate:status:primary db:migrate:reset db:create db:drop db:setup db:reset
    db:schema:dump db:seed db:test:purge db:test:load db:version db:schema:cache:dump trellis:migrate
  ].freeze

  def test_the_hooked_tasks_are_the_ones_that_move_a_database_between_schema_versions
    assert_equal [], HOOKED.reject { |name| Hooks.hooked?(name) }
    assert_equal [], NOT_HOOKED.select { |name| Hooks.hooked?(name) }
  end

  def test_a_task_touches_the_dump_database_of_the_environments_it_walks
    configs = configurations(%w[development test production], %w[primary queue])

    assert_equal [%w[development primary]], selected("db:migrate", "development", configs)
    assert_equal [%w[development primary]], selected("db:rollback", "development", configs)
    assert_equal [%w[production primary]], selected("db:migrate:redo", "production", configs)
    # Only the schema load and prepare tasks walk development and test.
    assert_equal [%w[development primary], %w[test primary]], selected("db:prepare", "development", configs)
    assert_equal [%w[development primary], %w[test primary]], selected("db:schema:load", "development", configs)
    assert_equal [%w[production primary]], selected("db:prepare", "production", configs)
    # db:test:* always work on test, whatever the running environment is.
    assert_equal [%w[test primary]], selected("db:test:prepare", "development", configs)
    assert_equal [%w[test primary]], selected("db:test:load_schema", "production", configs)
  end

  def test_rails_own_switches_keep_prepare_out_of_the_test_database
    configs = configurations(%w[development test], %w[primary])

    ENV["SKIP_TEST_DATABASE"] = "1"
    assert_equal [%w[development primary]], selected("db:prepare", "development", configs)
    ENV.delete("SKIP_TEST_DATABASE")
    ENV["DATABASE_URL"] = "postgresql://localhost/x"
    assert_equal [%w[development primary]], selected("db:schema:load", "development", configs)
  end

  def test_a_task_on_a_database_trellis_does_not_use_does_nothing
    configs = configurations(%w[development test], %w[primary queue])

    assert_equal [], selected("db:migrate:queue", "development", configs)
    assert_equal [], selected("db:migrate:up:queue", "development", configs)
    assert_equal [], selected("db:rollback:queue", "development", configs)
    assert_equal [], selected("db:schema:load:queue", "development", configs)
    assert_equal [], selected("db:test:load_schema:queue", "development", configs)
    assert_equal [%w[development primary]], selected("db:migrate:primary", "development", configs)

    TrellisTestApp.config.trellis.dump_database = "queue"
    assert_equal [%w[development queue]], selected("db:migrate", "development", configs)
    assert_equal [%w[development queue]], selected("db:migrate:down:queue", "development", configs)
    assert_equal [], selected("db:migrate:primary", "development", configs)
    assert_equal [%w[development queue], %w[test queue]], selected("db:prepare", "development", configs)
  end

  def test_an_environment_without_the_database_is_skipped
    configs = configurations(%w[development], %w[primary])

    assert_equal [%w[development primary]], selected("db:prepare", "development", configs)
    assert_equal [], selected("db:test:prepare", "development", configs)
  end

  # Once per database per process: the schema load hook's own migrate counts.
  def test_a_database_is_claimed_once_per_process
    configs = configurations(%w[development test], %w[primary])
    claims = []
    migrate_all = -> { claims << Trellis::Railtie.send(:elsewhere_database)&.env_name }
    TrellisTestApp.config.trellis.connect = { url: "x" }

    Trellis::Railtie.stub(:migrate_all, migrate_all) do
      databases = Hooks.databases("db:prepare", configurations: configs, env: "development")
      databases.each { |db| Hooks.claim(db) }
      databases.each { |db| Hooks.claim(db) }
      Hooks.claim(configs.configs_for(env_name: "test", name: "primary"))
      assert_equal 2, claims.size

      # A schema load claims again however often the process has: it queued
      # definitions to restore.
      claims.clear
      Hooks.claim(configs.configs_for(env_name: "development", name: "primary"), force: true)
      assert_equal 1, claims.size
      # And what it claimed, the task's hook then skips.
      Hooks.instance_variable_get(:@done).clear
      Hooks.claim(configs.configs_for(env_name: "test", name: "primary"), force: true)
      claims.clear
      Hooks.claim(configs.configs_for(env_name: "test", name: "primary"))
      assert_empty claims
    end
  end

  def test_the_hook_runs_after_the_task_and_only_when_it_succeeded
    result = hooked_run(%w[db:prepare db:migrate])
    assert_equal %i[db:prepare migrate_all db:migrate], result.fetch(:events)
    assert_equal 1, result.fetch(:claims).size, "once per database per process"

    failing = hooked_run(%w[db:prepare], fail: "db:prepare")
    assert_equal :task_failed, failing.fetch(:error)
    assert_empty failing.fetch(:claims)
  end

  def test_the_hook_fails_the_task_when_migrate_fails
    result = hooked_run(%w[db:migrate], migrate_fails: true)

    assert_instance_of RuntimeError, result.fetch(:error)
    assert_equal "boom", result.fetch(:error).message
  end

  def test_the_hook_is_off_with_task_hooks_false_or_no_trellis_config
    TrellisTestApp.config.trellis.task_hooks = false
    assert_empty hooked_run(%w[db:migrate]).fetch(:claims)

    TrellisTestApp.config.trellis.task_hooks = true
    TrellisTestApp.config.trellis.connect = nil
    assert_empty hooked_run(%w[db:migrate], connect: false).fetch(:claims)
  end

  def test_a_dry_run_claims_nothing
    assert_empty hooked_run(%w[db:migrate], dry_run: true).fetch(:claims)
  end

  # One scratch app per Rails minor version: TRELLIS_RAILS_VERSIONS names them
  # (default: the version this suite runs on). A version whose gems this box
  # doesn't have fails the test rather than skipping, so a missing one shows.
  def self.rails_versions
    ENV.fetch("TRELLIS_RAILS_VERSIONS", Gem::Version.new(Rails.version).segments.first(2).join(".")).split(",")
  end

  rails_versions.each do |version|
    define_method("test_the_rake_tasks_claim_the_instance_on_rails_#{version.tr('.', '_')}") do
      scratch_app(version, multi: false) { |app| assert_claims_on(app) }
      scratch_app(version, multi: true) { |app| assert_claims_on(app) }
    end
  end

  private

  # What the Rails tasks run Trellis's migrate for, as `rake` runs them: zero
  # pending migrations throughout. Each case is [env, task, databases claimed].
  CASES = [
    ["production", "db:prepare", %w[production]],
    ["production", "db:migrate", %w[production]],
    ["production", "db:rollback", %w[production], {}, :single],
    ["production", "db:schema:load", %w[production]],
    ["development", "db:prepare", %w[development test]],
    # The load restores each database's definitions through the same claim; the
    # hook after it must not claim either again.
    ["development", "db:schema:load", %w[development test]],
    ["development", "db:migrate", %w[development]],
    ["development", "db:test:prepare", %w[test]],
    # off_in's default environment: the hooks run there too.
    ["test", "db:prepare", %w[test]],
    ["test", "db:migrate", %w[test]],
    # Tasks that aren't migrations, and a database Trellis doesn't use.
    ["production", "db:migrate:status", %w[]],
    ["production", "db:version", %w[]],
    # Named tasks exist in a multi-database app only.
    ["production", "db:migrate:primary", %w[production], {}, true],
    ["production", "db:rollback:primary", %w[production], {}, true],
    ["production", "db:migrate:queue", %w[], {}, true],
    # A dump_database other than primary: its database in each environment.
    ["development", "db:prepare", %w[development test], { "DUMP_DATABASE" => "queue" }, true],
    ["production", "db:migrate:queue", %w[production], { "DUMP_DATABASE" => "queue" }, true],
    ["production", "db:migrate:primary", %w[], { "DUMP_DATABASE" => "queue" }, true],
    ["production", "db:rollback:queue", %w[], {}, true]
  ].freeze

  def assert_claims_on(app)
    CASES.each do |env, task, expected, extra, multi|
      next unless run_case?(app, env, task, multi)

      log = File.join(app.dir, "claims.log")
      FileUtils.rm_f(log)
      # A settled database first: the case's own run has nothing pending. A
      # schema load wants an empty one.
      settle = [%w[db:drop db:create]]
      settle << %w[db:prepare db:abort_if_pending_migrations] unless task.start_with?("db:schema:load")
      settle.each do |tasks|
        out, status = app.rake(*tasks, env: { "RAILS_ENV" => env, "TASK_HOOKS" => "0", "CLAIMS_LOG" => File::NULL }.merge(extra || {}))
        assert status.success?, "settling for #{task} (#{tasks.join(' ')}):\n#{out}"
      end
      out, status = app.rake(task, env: { "RAILS_ENV" => env, "CLAIMS_LOG" => log }.merge(extra || {}))
      assert status.success?, "#{env} #{task} failed:\n#{out}"
      assert_equal expected.sort, claimed(log),
                   "#{env} #{task}: #{out}"
    end

    assert_hooks_off(app)
    assert_failing_migrate_fails_the_task(app)
  end

  # The multi-database app adds the named tasks to what the single one
  # covers; it repeats only the two tasks Kamal and Heroku run.
  def run_case?(app, env, task, only)
    return only != true unless app.multi?
    return true if only == true

    only.nil? && env == "production" && %w[db:prepare db:migrate].include?(task)
  end

  def assert_hooks_off(app)
    log = File.join(app.dir, "claims.log")
    FileUtils.rm_f(log)
    out, status = app.rake("db:prepare", env: { "RAILS_ENV" => "production", "TASK_HOOKS" => "0", "CLAIMS_LOG" => log })
    assert status.success?, out
    assert_empty claimed(log), "task_hooks = false still claimed"
  end

  def assert_failing_migrate_fails_the_task(app)
    log = File.join(app.dir, "claims.log")
    out, status = app.rake("db:migrate", env: { "RAILS_ENV" => "production", "CLAIMS_LOG" => log, "FAIL_MIGRATE" => "1" })
    refute status.success?, "a failing migrate left the task green"
    assert_includes out, "migrate failed on purpose"
  end

  def claimed(log)
    File.exist?(log) ? File.readlines(log, chomp: true).sort : []
  end

  def scratch_app(version, multi:)
    Dir.mktmpdir("trellis-task-hooks") do |dir|
      name = "th#{Process.pid}_#{version.tr('.', '')}#{multi ? 'm' : 's'}"
      app = TaskHooksApp.new(dir, rails: version, info: TestCluster.info, name: name, multi: multi).write
      out, status = app.bundle_install
      flunk "Rails #{version} isn't installable here:\n#{out}" unless status.success?
      begin
        yield app
      ensure
        admin = TestCluster.pg
        admin.exec("select datname from pg_database where datname like '#{name}%'").each do |row|
          admin.exec("drop database if exists #{row.fetch('datname')} with (force)")
        end
        admin.close
      end
    end
  end

  # [[env, name], ...] of the configs `task` touches.
  def selected(task, env, configurations)
    Hooks.databases(task, configurations: configurations, env: env).map { |db| [db.env_name, db.name] }
  end

  def configurations(environments, names)
    hash = environments.to_h do |env|
      [env, names.to_h { |name| [name, { "adapter" => "postgresql", "database" => "#{name}_#{env}" }] }]
    end
    ActiveRecord::DatabaseConfigurations.new(hash)
  end

  # Runs `tasks` in a fresh Rake application whose db tasks are stubs, with
  # Hooks installed and Railtie.migrate_all recording. Returns the claims and
  # the error the run raised, if any.
  def hooked_run(tasks, fail: nil, migrate_fails: false, connect: true, dry_run: false)
    TrellisTestApp.config.trellis.connect = { url: "x" } if connect
    ENV.delete("SKIP_TEST_DATABASE")
    events = []
    error = nil
    migrate_all = lambda do
      raise "boom" if migrate_fails

      events << :migrate_all
    end
    Hooks.install
    app = Rake::Application.new
    Rake.with_application(app) do
      app.options.dryrun = dry_run
      %w[db:prepare db:migrate].each do |name|
        Rake::Task.define_task(name) do
          events << name.to_sym
          raise "task failed" if name == fail
        end
      end
      saved = Tasks.env
      Tasks.env = "production"
      begin
        ActiveRecord::Base.stub(:configurations, configurations(%w[production], %w[primary])) do
          Trellis::Railtie.stub(:migrate_all, migrate_all) do
            capture_io { tasks.each { |name| Rake::Task[name].invoke } }
          end
        end
      rescue RuntimeError => e
        error = e.message == "task failed" ? :task_failed : e
      ensure
        Tasks.env = saved
      end
    end
    { claims: events.select { |event| event == :migrate_all }, events: events, error: error }
  end
end
