defmodule Trellis.MigrateTest do
  # `Trellis.Migration.migrate!/1`, `migrate_repos!/1` and `mix
  # trellis.migrate`: Trellis's own tables created or upgraded with no Ecto
  # migration pending, against a cluster of its own per test.
  use ExUnit.Case, async: false

  alias Trellis.{TestCluster, TestMigrationRepo, TestRepo}

  setup do
    cluster = TestCluster.private!()
    {:ok, _} = Application.ensure_all_started(:ecto_sql)
    {:ok, _} = Application.ensure_all_started(:postgrex)

    configs = %{
      TestRepo => repo_config(cluster, trellis: [url: cluster["dsn"]]),
      # No `:trellis` key: skipped.
      TestMigrationRepo => repo_config(cluster, [])
    }

    previous = for {repo, _} <- configs, do: {repo, Application.get_env(:trellis_pg, repo)}

    for {repo, config} <- configs, do: Application.put_env(:trellis_pg, repo, config)

    on_exit(fn ->
      for {repo, config} <- previous do
        if config,
          do: Application.put_env(:trellis_pg, repo, config),
          else: Application.delete_env(:trellis_pg, repo)
      end

      Application.delete_env(:trellis_pg, :enabled)
    end)

    %{cluster: cluster, pg: TestCluster.postgrex!(cluster)}
  end

  test "migrate!/1 creates Trellis's schema with no Ecto migration pending; again is a no-op",
       %{pg: pg} do
    refute schema?(pg)

    assert :ok = Trellis.Migration.migrate!(TestRepo)
    assert schema?(pg)
    version = catalog_state(pg)

    assert :ok = Trellis.Migration.migrate!(TestRepo)
    assert catalog_state(pg) == version
  end

  test "migrate!/1 raises naming a repo with no :trellis config" do
    error =
      assert_raise Ecto.MigrationError, fn -> Trellis.Migration.migrate!(TestMigrationRepo) end

    assert error.message =~ "Trellis.TestMigrationRepo"
  end

  test "migrate_repos!/1 migrates the repos with a :trellis key and skips the rest", %{pg: pg} do
    assert :ok = Trellis.Migration.migrate_repos!([TestMigrationRepo])
    refute schema?(pg)

    assert :ok = Trellis.Migration.migrate_repos!([TestMigrationRepo, TestRepo])
    assert schema?(pg)
  end

  test "both run where Trellis is off", %{pg: pg} do
    Application.put_env(:trellis_pg, :enabled, false)
    refute Trellis.enabled?()

    assert :ok = Trellis.Migration.migrate!(TestRepo)
    assert schema?(pg)
  end

  test "mix trellis.migrate runs migrate for the repo named, and for a repo with no key does nothing",
       %{pg: pg} do
    assert :ok = Mix.Tasks.Trellis.Migrate.run(~w(-r Trellis.TestMigrationRepo))
    refute schema?(pg)

    assert :ok = Mix.Tasks.Trellis.Migrate.run(~w(-r Trellis.TestRepo))
    assert schema?(pg)
  end

  test "four concurrent runs create the schema once", %{pg: pg} do
    results =
      1..4
      # All four at once, whatever the machine's core count.
      |> Task.async_stream(fn _ -> Trellis.Migration.migrate!(TestRepo) end,
        max_concurrency: 4,
        timeout: 120_000,
        ordered: false
      )
      |> Enum.map(fn {:ok, result} -> result end)

    assert results == [:ok, :ok, :ok, :ok]
    assert schema?(pg)

    # The same tables one run makes.
    tables = catalog_state(pg)
    assert tables != []
    assert :ok = Trellis.Migration.migrate!(TestRepo)
    assert catalog_state(pg) == tables
  end

  defp repo_config(cluster, extra) do
    [
      socket_dir: cluster["host"],
      port: cluster["port"],
      username: cluster["user"],
      database: cluster["dbname"],
      pool_size: 2,
      log: false
    ] ++ extra
  end

  defp schema?(pg) do
    %{rows: [[found]]} =
      Postgrex.query!(
        pg,
        "select exists (select 1 from pg_namespace where nspname = 'trellis')",
        []
      )

    found
  end

  defp catalog_state(pg) do
    Postgrex.query!(
      pg,
      "select table_name from information_schema.tables " <>
        "where table_schema = 'trellis' order by 1",
      []
    ).rows
  end
end
