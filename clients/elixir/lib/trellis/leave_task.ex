if Code.ensure_loaded?(Mix.Tasks.Ecto.Migrate) do
  defmodule Trellis.LeaveTask do
    @moduledoc false
    # What `mix trellis.rollback` and `mix trellis.uninstall` share: for each
    # repo with a `:trellis` key, connect with no background work, print the
    # plan, ask for confirmation unless `--yes`, run the command.

    @switches [yes: :boolean, to: :string, repo: :keep, no_compile: :boolean]
    @aliases [r: :repo, y: :yes]

    def run(command, args) when command in [:rollback, :uninstall] do
      Mix.Task.run("app.config", args)
      {:ok, _} = Application.ensure_all_started(:ecto_sql)
      {:ok, _} = Application.ensure_all_started(:trellis_pg)

      {opts, _, invalid} = OptionParser.parse(args, switches: @switches, aliases: @aliases)

      cond do
        invalid != [] ->
          Mix.raise("mix trellis.#{command} doesn't take #{inspect(invalid)}")

        command == :uninstall and Keyword.has_key?(opts, :to) ->
          Mix.raise("mix trellis.uninstall doesn't take --to")

        true ->
          :ok
      end

      for repo <- Mix.Ecto.parse_repo(args),
          Mix.Ecto.ensure_repo(repo, args),
          options = repo.config()[:trellis],
          is_list(options) do
        leave(command, repo, Keyword.merge(options, staging: false, drain_threads: 0), opts)
      end

      :ok
    end

    defp leave(command, repo, options, opts) do
      trellis =
        case Trellis.connect(options) do
          {:ok, trellis} ->
            trellis

          {:error, error} ->
            Mix.raise("Trellis could not connect for #{inspect(repo)}: #{error.message}")
        end

      try do
        plan = call(repo, plan(command, trellis, opts))
        Mix.shell().info("#{inspect(repo)}:\n#{plan.description}")
        confirm!(command, repo, opts)
        done = call(repo, run(command, trellis, opts))
        Mix.shell().info(done_message(command, repo, done))
      after
        Trellis.shutdown(trellis)
      end
    end

    defp plan(:rollback, trellis, opts),
      do: Trellis.rollback_plan(trellis, Keyword.take(opts, [:to]))

    defp plan(:uninstall, trellis, _opts), do: Trellis.uninstall_plan(trellis)

    defp run(:rollback, trellis, opts), do: Trellis.rollback(trellis, Keyword.take(opts, [:to]))
    defp run(:uninstall, trellis, _opts), do: Trellis.uninstall(trellis)

    defp call(_repo, {:ok, value}), do: value
    defp call(repo, {:error, error}), do: Mix.raise("#{inspect(repo)}: #{error.message}")

    # Typed, not a yes/no: both commands drop data. With no terminal the
    # question is never asked (as the Rails tasks do): nothing runs.
    @doc false
    def confirm!(command, repo, opts, terminal? \\ terminal?()) do
      cond do
        opts[:yes] ->
          :ok

        not terminal? ->
          Mix.raise(
            "nothing changed for #{inspect(repo)}: pass --yes to run " <>
              "mix trellis.#{command} without a terminal"
          )

        true ->
          answer = Mix.shell().prompt("Type `#{command}` to go on:")

          unless is_binary(answer) and String.trim(answer) == "#{command}" do
            Mix.raise("nothing changed for #{inspect(repo)}: not confirmed")
          end
      end
    end

    # Whether the prompt can be answered: stdin is a terminal (as the Rails
    # tasks check). OTP 26 reports only `:terminal` (stdout). Tests set
    # `:leave_terminal` to stand in for a terminal.
    defp terminal? do
      case Application.fetch_env(:trellis_pg, :leave_terminal) do
        {:ok, terminal?} -> terminal?
        :error -> stdin_terminal?(:io.getopts())
      end
    end

    @doc false
    def stdin_terminal?(opts) when is_list(opts),
      do: Keyword.get(opts, :stdin, Keyword.get(opts, :terminal)) == true

    def stdin_terminal?(_error), do: false

    defp done_message(:rollback, repo, plan) do
      "#{inspect(repo)}: rolled back: #{length(plan.definitions)} definitions queued. Now " <>
        "deploy the earlier release and run its migrate (`mix trellis.migrate`, or " <>
        "`Trellis.migrate/1` before 0.4.0); it restores them and rebuilds every target."
    end

    defp done_message(:uninstall, repo, _plan), do: "#{inspect(repo)}: uninstalled"
  end
end
