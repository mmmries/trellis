# frozen_string_literal: true

require "stringio"
require "test_helper"
require_relative "support/rails_app"
require "trellis/leave_task"

# `rails trellis:rollback` and `rails trellis:uninstall` (Trellis::LeaveTask,
# over Trellis::Instance#rollback and #uninstall), each test on a database of
# its own in the shared cluster.
class LeaveTest < Minitest::Test
  include TrellisTestCase

  @serial = 0
  def self.next_id = (@serial += 1)

  # A terminal: answers `gets` with `line`.
  class Terminal < StringIO
    def tty? = true
  end

  def setup
    super
    @admin = TestCluster.pg
    @database = "leave_#{self.class.next_id}_#{Process.pid}"
    @admin.exec("create database #{@database}")
    @dsn = TestCluster.dsn.sub(/dbname=\S+/, "dbname=#{@database}")
    @pg = PG.connect(@dsn)
    @pg.exec("create table leave_widgets (id integer primary key, price integer)")
    @pg.exec("insert into leave_widgets values (1, 10), (2, 20)")
    TrellisTestApp.config.trellis.connect = { url: @dsn }
    Trellis::Railtie.with_handle do |trellis|
      trellis.define("TRANSFORM leave_prices FROM leave_widgets SELECT price AS price")
    end
  end

  def teardown
    TrellisTestApp.config.trellis.connect = nil
    @pg&.close
    @admin.exec("drop database if exists #{@database} with (force)")
    @admin.close
    super
  end

  def test_rollback_empties_the_target_and_queues_the_definition_and_migrate_restores_it
    out = StringIO.new
    Trellis::LeaveTask.run(:rollback, to: "0.2.0", confirm: "yes", input: StringIO.new, output: out)
    assert_includes out.string, "Empties the targets"
    assert_includes out.string, "public.leave_prices"
    assert_includes out.string, "rolled back: 1 definitions queued"

    assert_equal [["0"]], @pg.exec("select count(*) from leave_prices").values
    assert_equal [["restore_queue"]],
                 @pg.exec("select table_name from information_schema.tables where table_schema = 'trellis'").values

    Trellis::Railtie.migrate_all
    worker = Trellis::Instance.connect(url: @dsn, staging: true, drain_threads: 1)
    begin
      eventually("leave_prices rebuilt") do
        worker.status("leave_prices")&.status == :live &&
          @pg.exec("select price from leave_prices order by 1").values == [["10"], ["20"]]
      end
    ensure
      worker.shutdown
    end
  end

  def test_uninstall_leaves_nothing_of_trellis
    out = StringIO.new
    Trellis::LeaveTask.run(:uninstall, confirm: "yes", input: StringIO.new, output: out)
    assert_includes out.string, "Drops the targets"
    assert_includes out.string, "uninstalled"

    left = @pg.exec(<<~SQL).values
      select to_regnamespace('trellis') is not null,
             to_regclass('public.leave_prices') is not null,
             exists (select 1 from pg_trigger where tgrelid = 'leave_widgets'::regclass)
    SQL
    assert_equal [%w[f f f]], left
    assert_equal [["2"]], @pg.exec("select count(*) from leave_widgets").values
  end

  def test_without_confirm_nothing_changes_unless_the_terminal_types_the_name
    error = assert_raises(Trellis::LeaveTask::NotConfirmed) do
      Trellis::LeaveTask.run(:uninstall, input: StringIO.new, output: StringIO.new)
    end
    assert_match "set CONFIRM=yes", error.message

    out = StringIO.new
    assert_raises(Trellis::LeaveTask::NotConfirmed) do
      Trellis::LeaveTask.run(:uninstall, confirm: "1", input: Terminal.new("yes\n"), output: out)
    end
    assert_includes out.string, "Type `uninstall` to go on: "
    assert_equal [["t"]], @pg.exec("select to_regclass('public.leave_prices') is not null").values

    Trellis::LeaveTask.run(:rollback, input: Terminal.new("rollback\n"), output: StringIO.new)
    assert_equal [["0"]], @pg.exec("select count(*) from leave_prices").values
  end

  def test_rollback_refuses_a_release_it_cannot_roll_back_to
    instance = Trellis::Instance.connect(url: @dsn)
    begin
      error = assert_raises(Trellis::Error) { instance.rollback_plan(to: "0.1.0") }
      assert_equal "T0257", error.error_id
      assert_raises(Trellis::ValidationError) { instance.rollback(to: 3) }
      plan = instance.uninstall_plan
      assert_predicate plan, :frozen?
      assert_equal ["public.leave_prices"], plan[:targets]
    ensure
      instance.shutdown
    end
  end
end
