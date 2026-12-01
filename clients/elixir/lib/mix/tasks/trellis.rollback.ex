if Code.ensure_loaded?(Mix.Tasks.Ecto.Migrate) do
  defmodule Mix.Tasks.Trellis.Rollback do
    use Mix.Task

    @shortdoc "Leaves this trellis_pg release for an earlier one (destructive)"

    @moduledoc """
    Runs `Trellis.rollback/2` for each repo with a `:trellis` key: hands the
    database to an earlier release, below the catalog floor included
    (`docs/upgrading.md`, "Below the catalog floor").

        mix trellis.rollback [--to RELEASE] [--yes] [-r Repo]

    Run it with the release being left, every Trellis process stopped. It
    drops Trellis's schema, the capture triggers and the ledgers and empties
    every target, leaving a restore queue of the definitions and a version
    hold. Then deploy the earlier release and run its migrate: it restores
    the definitions and rebuilds every target. `--to` names that release, so
    the plan lists the definitions it won't run.

    It prints what it will drop and empty, then asks you to type `rollback`;
    `--yes` skips the question, and without a terminal nothing runs unless
    it's given.
    """

    @impl Mix.Task
    def run(args), do: Trellis.LeaveTask.run(:rollback, args)
  end
end
