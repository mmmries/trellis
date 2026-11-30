# frozen_string_literal: true

require "set"

module Trellis
  # Runs Trellis's `migrate` after the Rails database tasks that move a
  # database between schema versions, whether or not a migration was pending.
  # The instance belongs to the version that last ran `migrate`, so a gem-only
  # bump (nothing pending) has to claim it too, and `db:prepare`, which Kamal
  # and the generated Dockerfile run at every boot, never invokes the
  # `db:migrate` task.
  #
  # Installed by the Railtie unless `config.trellis.task_hooks = false`.
  # The hook runs after a task's own actions and only if they succeeded, and
  # a failing `migrate` fails the task. It acts on the
  # `config.trellis.dump_database` of each environment the task touches
  # (`db:prepare` in development touches test too), through
  # Railtie.migrate_all, which is how the schema load hook reaches another
  # environment's database. A task on a database Trellis doesn't use does
  # nothing. It runs in `off_in` environments too, like the migration
  # helpers.
  #
  # Once per database per process: the schema load hook (SchemaDump.restore)
  # claims through the same path, so a load followed by the task's own hook
  # migrates once.
  #
  # Rake-level only: a caller that skips Rake (DatabaseTasks.prepare_all from
  # `rails runner`) isn't covered.
  module TaskHooks
    # Each task the hooks cover. A database-named variant captures the name.
    TASKS = [
      /\Adb:migrate(?::(?:up|down|redo))?\z/,
      /\Adb:migrate:(?:(?:up|down|redo):)?(?!(?:up|down|redo|status|reset)\z)(\w+)\z/,
      /\Adb:rollback\z/,
      /\Adb:rollback:(\w+)\z/,
      /\Adb:prepare\z/,
      /\Adb:schema:load\z/,
      /\Adb:schema:load:(\w+)\z/,
      /\Adb:test:(?:prepare|load_schema)\z/,
      /\Adb:test:load_schema:(\w+)\z/
    ].freeze

    # Prepended to Rake::Task. Not `enhance`: that installs nothing for a
    # task that isn't defined yet, and the Railtie's rake_tasks block runs
    # before ActiveRecord's when the app requires trellis/pg ahead of
    # active_record/railtie.
    module AfterExecute
      def execute(args = nil)
        result = super
        TaskHooks.run(name) unless ::Rake.application.options.dryrun
        result
      end
    end

    @done = Set.new
    @mutex = Mutex.new

    class << self
      # Idempotent. True once Rake::Task runs the hooks.
      def install
        return false unless defined?(::Rake::Task)

        ::Rake::Task.prepend(AfterExecute) unless ::Rake::Task < AfterExecute
        true
      end

      # Migrates every configured instance of each database `task_name` left
      # behind, unless the task isn't one of the hooked ones, Trellis isn't
      # configured, or the app turned the hooks off.
      def run(task_name)
        return unless hooked?(task_name) && enabled?

        databases(task_name).each { |db_config| claim(db_config) }
      end

      def hooked?(task_name)
        TASKS.any? { |pattern| pattern.match?(task_name) }
      end

      # Migrates every configured instance in db_config's database, and
      # records that this process has: the one claim path, for the task hooks
      # and the schema load (which passes `force`: a load queues definitions
      # to restore however often the process migrated before). Without
      # `force`, a database this process already claimed is skipped.
      def claim(db_config, force: false)
        claimed = @mutex.synchronize { @done.add?(key(db_config)) }
        return unless claimed || force

        Railtie.working_on(db_config) { Railtie.migrate_all }
      end

      def enabled?
        app = ::Rails.application or return false
        return false if app.config.trellis.task_hooks == false

        !Railtie.connect_options.nil? || !Railtie.instance_options.empty?
      end

      # The config.trellis.dump_database configs `task_name` touches: one per
      # environment it walks, limited to the database the task names
      # (`db:migrate:<name>`). `configurations` and `env` are Rails' own.
      def databases(task_name, configurations: ::ActiveRecord::Base.configurations,
                    env: ::ActiveRecord::Tasks::DatabaseTasks.env)
        require "trellis/schema_dump"
        wanted = SchemaDump.dump_database
        named = TASKS.filter_map { |pattern| pattern.match(task_name)&.captures&.first }.first
        return [] if named && named != wanted

        environments(task_name, env.to_s).filter_map do |environment|
          configurations.configs_for(env_name: environment, name: wanted)
        end
      end

      private

      def key(db_config)
        [db_config.env_name.to_s, db_config.name.to_s]
      end

      # The environments a task walks: Rails' each_current_environment, which
      # only the schema load and prepare tasks use, adds test to development.
      def environments(task_name, env)
        return ["test"] if task_name.start_with?("db:test:")

        walks = task_name.match?(/\Adb:(prepare|schema:load)/)
        walks && env == "development" && !ENV["SKIP_TEST_DATABASE"] && !ENV["DATABASE_URL"] ? [env, "test"] : [env]
      end
    end
  end
end
