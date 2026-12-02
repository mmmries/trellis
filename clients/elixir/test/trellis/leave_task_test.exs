defmodule Trellis.LeaveTaskTest do
  use ExUnit.Case, async: false

  setup do
    Mix.shell(Mix.Shell.Process)
    on_exit(fn -> Mix.shell(Mix.Shell.IO) end)
  end

  test "with no terminal it refuses without printing the prompt" do
    error =
      assert_raise Mix.Error, fn -> Trellis.LeaveTask.confirm!(:uninstall, Repo, [], false) end

    assert error.message =~ "pass --yes to run mix trellis.uninstall without a terminal"
    refute_received {:mix_shell, :prompt, _}
  end

  test "--yes skips the question, terminal or not" do
    assert :ok = Trellis.LeaveTask.confirm!(:rollback, Repo, [yes: true], false)
    refute_received {:mix_shell, :prompt, _}
  end

  test "at a terminal the command's name confirms and anything else refuses" do
    send(self(), {:mix_shell_input, :prompt, "uninstall\n"})
    Trellis.LeaveTask.confirm!(:uninstall, Repo, [], true)
    assert_received {:mix_shell, :prompt, [prompt]}
    assert prompt =~ "Type `uninstall`"

    send(self(), {:mix_shell_input, :prompt, "no"})

    assert_raise Mix.Error, ~r/not confirmed/, fn ->
      Trellis.LeaveTask.confirm!(:uninstall, Repo, [], true)
    end
  end

  test "the terminal is stdin's, falling back to OTP 26's stdout-only :terminal" do
    assert Trellis.LeaveTask.stdin_terminal?(stdin: true, stdout: false, terminal: false)
    refute Trellis.LeaveTask.stdin_terminal?(stdin: false, stdout: true, terminal: true)
    assert Trellis.LeaveTask.stdin_terminal?(terminal: true)
    refute Trellis.LeaveTask.stdin_terminal?(terminal: false)
    refute Trellis.LeaveTask.stdin_terminal?(binary: true, encoding: :unicode)
    refute Trellis.LeaveTask.stdin_terminal?({:error, :enotsup})
  end
end
