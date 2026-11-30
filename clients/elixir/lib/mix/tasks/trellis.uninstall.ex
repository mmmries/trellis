if Code.ensure_loaded?(Mix.Tasks.Ecto.Migrate) do
  defmodule Mix.Tasks.Trellis.Uninstall do
    use Mix.Task

    @shortdoc "Removes everything Trellis has in the database (destructive)"

    @moduledoc """
    Runs `Trellis.uninstall/1` for each repo with a `:trellis` key: drops
    Trellis's schema, the capture triggers on the source tables, the ledgers
    and the targets. The source tables and their rows stay.

        mix trellis.uninstall [--yes] [-r Repo]

    Run it with the release that owns the instance, every Trellis process
    stopped. It prints what it will drop, then asks you to type `uninstall`;
    `--yes` skips the question, and without a terminal nothing runs unless
    it's given.
    """

    @impl Mix.Task
    def run(args), do: Trellis.LeaveTask.run(:uninstall, args)
  end
end
