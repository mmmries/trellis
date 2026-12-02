defmodule Trellis.LeaveTest do
  # `mix trellis.rollback` and `mix trellis.uninstall` (`Trellis.rollback/2`,
  # `Trellis.uninstall/1`), against a cluster of its own per test.
  use ExUnit.Case, async: false

  import Trellis.Eventually

  alias Trellis.{Status, TestCluster, TestRepo}

  setup do
    cluster = TestCluster.private!()
    {:ok, _} = Application.ensure_all_started(:ecto_sql)
    {:ok, _} = Application.ensure_all_started(:postgrex)

    previous = Application.get_env(:trellis_pg, TestRepo)

    Application.put_env(:trellis_pg, TestRepo,
      socket_dir: cluster["host"],
      port: cluster["port"],
      username: cluster["user"],
      database: cluster["dbname"],
      pool_size: 2,
      log: false,
      trellis: [url: cluster["dsn"]]
    )

    shell = Mix.shell()
    Mix.shell(Mix.Shell.Process)

    on_exit(fn ->
      Mix.shell(shell)

      if previous,
        do: Application.put_env(:trellis_pg, TestRepo, previous),
        else: Application.delete_env(:trellis_pg, TestRepo)
    end)

    pg = TestCluster.postgrex!(cluster)
    Postgrex.query!(pg, "create table leave_widgets (id integer primary key, price integer)", [])
    Postgrex.query!(pg, "insert into leave_widgets values (1, 10), (2, 20)", [])

    {:ok, trellis} = Trellis.connect(url: cluster["dsn"])
    Trellis.migrate!(trellis)
    Trellis.define!(trellis, "TRANSFORM leave_prices FROM leave_widgets SELECT price AS price")
    Trellis.shutdown(trellis)

    %{cluster: cluster, pg: pg}
  end

  test "mix trellis.rollback empties the target and queues the definition; migrate restores it",
       %{cluster: cluster, pg: pg} do
    assert :ok = Mix.Tasks.Trellis.Rollback.run(~w(-r Trellis.TestRepo --yes --to 0.2.0))

    assert_received {:mix_shell, :info, [plan]}
    assert plan =~ "Empties the targets"
    assert plan =~ "public.leave_prices"
    assert_received {:mix_shell, :info, [done]}
    assert done =~ "rolled back: 1 definitions queued"

    assert rows(pg, "select count(*) from leave_prices") == [[0]]

    assert rows(
             pg,
             "select table_name from information_schema.tables where table_schema = 'trellis'"
           ) ==
             [["restore_queue"]]

    assert :ok = Mix.Tasks.Trellis.Migrate.run(~w(-r Trellis.TestRepo))

    {:ok, worker} = Trellis.connect(url: cluster["dsn"], staging: true, drain_threads: 1)
    on_exit(fn -> Trellis.shutdown(worker) end)

    eventually("leave_prices rebuilt", fn ->
      case {Trellis.status!(worker, "leave_prices"),
            rows(pg, "select price from leave_prices order by 1")} do
        {%Status{status: :live}, [[10], [20]]} -> {:done, :ok}
        seen -> {:waiting, seen}
      end
    end)
  end

  test "mix trellis.uninstall leaves nothing of Trellis", %{pg: pg} do
    assert :ok = Mix.Tasks.Trellis.Uninstall.run(~w(-r Trellis.TestRepo --yes))

    assert_received {:mix_shell, :info, [plan]}
    assert plan =~ "Drops the targets"
    assert_received {:mix_shell, :info, [done]}
    assert done =~ "uninstalled"

    assert rows(
             pg,
             "select to_regnamespace('trellis') is not null, " <>
               "to_regclass('public.leave_prices') is not null, " <>
               "exists (select 1 from pg_trigger where tgrelid = 'leave_widgets'::regclass)",
             []
           ) == [[false, false, false]]

    assert rows(pg, "select count(*) from leave_widgets") == [[2]]
  end

  test "without --yes and with no terminal, it prints the plan, asks nothing and changes nothing",
       %{pg: pg} do
    Application.put_env(:trellis_pg, :leave_terminal, false)
    on_exit(fn -> Application.delete_env(:trellis_pg, :leave_terminal) end)

    assert_raise Mix.Error, ~r/nothing changed.*pass --yes/, fn ->
      Mix.Tasks.Trellis.Uninstall.run(~w(-r Trellis.TestRepo))
    end

    assert_received {:mix_shell, :info, [plan]}
    assert plan =~ "Drops the targets"
    refute_received {:mix_shell, :prompt, _}
    assert rows(pg, "select to_regclass('public.leave_prices') is not null") == [[true]]
  end

  test "without --yes, anything but the command's name changes nothing", %{pg: pg} do
    Application.put_env(:trellis_pg, :leave_terminal, true)
    on_exit(fn -> Application.delete_env(:trellis_pg, :leave_terminal) end)
    send(self(), {:mix_shell_input, :prompt, "yes"})

    assert_raise Mix.Error, ~r/nothing changed.*not confirmed/, fn ->
      Mix.Tasks.Trellis.Uninstall.run(~w(-r Trellis.TestRepo))
    end

    assert_received {:mix_shell, :prompt, ["Type `uninstall` to go on:"]}
    assert rows(pg, "select to_regclass('public.leave_prices') is not null") == [[true]]

    send(self(), {:mix_shell_input, :prompt, "rollback"})
    assert :ok = Mix.Tasks.Trellis.Rollback.run(~w(-r Trellis.TestRepo))
    assert rows(pg, "select count(*) from leave_prices") == [[0]]
  end

  test "rollback refuses a release it can't roll back to, naming its code" do
    {:ok, trellis} = Trellis.connect(Application.fetch_env!(:trellis_pg, TestRepo)[:trellis])
    on_exit(fn -> Trellis.shutdown(trellis) end)

    assert {:error, %Trellis.Error{error_id: "T0257"}} =
             Trellis.rollback_plan(trellis, to: "0.1.0")

    assert {:error, %Trellis.Error{code: :validation}} = Trellis.rollback(trellis, to: 3)
  end

  defp rows(pg, sql, params \\ []), do: Postgrex.query!(pg, sql, params).rows
end
