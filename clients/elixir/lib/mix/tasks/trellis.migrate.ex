if Code.ensure_loaded?(Mix.Tasks.Ecto.Migrate) do
  defmodule Mix.Tasks.Trellis.Migrate do
    use Mix.Task

    @shortdoc "Runs Trellis's migrate for each repo with a :trellis config"

    @moduledoc """
    Runs `Trellis.migrate/1` for each repo that has a `:trellis` key,
    whether or not any Ecto migration is pending, so a release that only
    changes the `trellis_pg` version still claims the instance. A repo with
    no `:trellis` key is skipped. It runs when Trellis is off
    (`Trellis.enabled?/0`).

        mix trellis.migrate [-r Repo]

    Make `mix ecto.migrate` run it, by an alias in the app's `mix.exs`:

        "ecto.migrate": ["ecto.migrate", "trellis.migrate"]
    """

    @impl Mix.Task
    def run(args) do
      # Like `ecto.migrate`: the application isn't started.
      Mix.Task.run("app.config", args)
      {:ok, _} = Application.ensure_all_started(:ecto_sql)

      for repo <- Mix.Ecto.parse_repo(args),
          Mix.Ecto.ensure_repo(repo, args),
          is_list(repo.config()[:trellis]) do
        Trellis.Migration.migrate!(repo)
      end

      :ok
    end
  end
end
