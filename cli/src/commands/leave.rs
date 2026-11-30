//! `trellis rollback [--to <RELEASE>] [--yes]` and `trellis uninstall
//! [--yes]`: leave this release ([`Trellis::rollback`], [`Trellis::uninstall`]).
//! Both print what they will drop and empty, then ask for confirmation: typed
//! at a terminal, or `--yes` in non-interactive use. Without either they
//! change nothing.

use std::io::{BufRead, IsTerminal, Write};

use trellis::{Config, LeavePlan, Trellis, TrellisOptions};

/// Help text for `trellis rollback -h`/`--help`.
pub const ROLLBACK_USAGE: &str = "\
Usage: trellis rollback [--to <RELEASE>] [--yes] [--database-url <URL>]

Leaves this release for an earlier one, below the catalog floor included.
Run it with the release being left, which must own the instance. It drops
Trellis's schema, the capture triggers on the source tables and the ledgers,
and empties every target (its indexes, grants and triggers stay). It leaves a
restore queue of the definitions and a version hold, which stops background
processes of this release or later from taking the database again by
themselves; any explicit `migrate` clears it.

Then run the earlier release's `migrate`: it restores the definitions and
rebuilds every target from the source tables. Until then targets are empty,
then partial. Pauses, quarantined keys and self_check history are lost.

Stop this release's processes first, and keep them stopped: a process that
runs `migrate` as it starts takes the database back.

Options:
  --to <RELEASE>            The release being rolled back to: names the
                             definitions it won't run (their floor is above
                             it). Without it, every definition's floor is
                             listed.
  --yes                     Confirm without asking: needed when stdin isn't
                             a terminal.
  -d, --database-url <URL>  Postgres connection string. May be given before
                             or after the subcommand name. Falls back to
                             TRELLIS_DATABASE_URL, then PGHOST/PGPORT/PGUSER/
                             PGPASSWORD/PGDATABASE, if omitted.
  -h, --help                 Print this help and exit.
";

/// Help text for `trellis uninstall -h`/`--help`.
pub const UNINSTALL_USAGE: &str = "\
Usage: trellis uninstall [--yes] [--database-url <URL>]

Removes everything Trellis has in the database: its schema (the catalog, the
ring, the capture functions), the capture triggers on the source tables, the
ledgers and the targets. Run it with the release that owns the instance, with
every Trellis process stopped. The source tables and their rows stay.

Options:
  --yes                     Confirm without asking: needed when stdin isn't
                             a terminal.
  -d, --database-url <URL>  Postgres connection string. May be given before
                             or after the subcommand name. Falls back to
                             TRELLIS_DATABASE_URL, then PGHOST/PGPORT/PGUSER/
                             PGPASSWORD/PGDATABASE, if omitted.
  -h, --help                 Print this help and exit.
";

/// Which command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Command {
    Rollback,
    Uninstall,
}

impl Command {
    fn name(self) -> &'static str {
        match self {
            Command::Rollback => "rollback",
            Command::Uninstall => "uninstall",
        }
    }

    fn usage(self) -> &'static str {
        match self {
            Command::Rollback => ROLLBACK_USAGE,
            Command::Uninstall => UNINSTALL_USAGE,
        }
    }
}

/// Parsed arguments.
#[derive(Debug, PartialEq, Eq)]
pub struct Args {
    pub command: Command,
    pub to: Option<String>,
    pub yes: bool,
}

/// Parses `trellis rollback`'s or `trellis uninstall`'s arguments.
pub fn parse(command: Command, args: &[String]) -> Result<Args, String> {
    let usage = command.usage();
    let mut parsed = Args {
        command,
        to: None,
        yes: false,
    };
    let mut args = args.iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--yes" => parsed.yes = true,
            "--to" if command == Command::Rollback => match args.next() {
                Some(to) if parsed.to.is_none() => parsed.to = Some(to.clone()),
                Some(_) => return Err(format!("{usage}\nerror: --to given twice")),
                None => return Err(format!("{usage}\nerror: --to needs a release")),
            },
            other => {
                return Err(format!(
                    "{usage}\nerror: trellis {} doesn't take {other:?}",
                    command.name()
                ));
            }
        }
    }
    Ok(parsed)
}

/// Connects, prints the plan, asks for confirmation unless `--yes`, runs
/// the command and returns what to print last.
pub async fn run(args: Args, database_url: Option<String>) -> Result<String, String> {
    let config = Config::resolve(database_url).map_err(|err| err.to_string())?;
    let trellis = Trellis::connect(config, TrellisOptions::default())
        .await
        .map_err(|err| err.to_string())?;
    let outcome = confirm_and_run(&trellis, &args).await;
    let shutdown = trellis.shutdown().await.map_err(|err| err.to_string());
    let out = outcome?;
    shutdown?;
    Ok(out)
}

async fn confirm_and_run(trellis: &Trellis, args: &Args) -> Result<String, String> {
    let to = args.to.as_deref();
    let plan = match args.command {
        Command::Rollback => trellis.rollback_plan(to).await,
        Command::Uninstall => trellis.uninstall_plan().await,
    }
    .map_err(|err| err.to_string())?;
    println!("{}", describe_plan(args.command, &plan));
    if !args.yes {
        let name = args.command.name();
        if !std::io::stdin().is_terminal() {
            return Err(format!(
                "nothing changed: confirm with --yes to run {name} without a terminal"
            ));
        }
        print!("Type `{name}` to go on: ");
        let _ = std::io::stdout().flush();
        let mut line = String::new();
        std::io::stdin()
            .lock()
            .read_line(&mut line)
            .map_err(|err| format!("couldn't read the confirmation: {err}"))?;
        if line.trim() != name {
            return Err("nothing changed: not confirmed".to_string());
        }
    }
    let done = match args.command {
        Command::Rollback => trellis.rollback(to).await,
        Command::Uninstall => trellis.uninstall().await,
    }
    .map_err(|err| err.to_string())?;
    Ok(describe_done(args.command, &done))
}

/// What the command will do, for the operator to confirm.
pub fn describe_plan(command: Command, plan: &LeavePlan) -> String {
    let mut out = String::new();
    list(
        &mut out,
        "Drops the capture triggers on",
        &plan.captured_tables,
    );
    list(&mut out, "Drops the ledgers", &plan.ledgers);
    match command {
        Command::Rollback => {
            list(
                &mut out,
                "Empties the targets (indexes, grants and triggers stay)",
                &plan.targets,
            );
            out.push_str(&format!(
                "Drops everything in schema {} and leaves in it a restore queue of {} \
                 definitions and a version hold.\n",
                plan.schema,
                plan.definitions.len()
            ));
            let above = plan.above_to();
            if !above.is_empty() {
                match &plan.to {
                    Some(to) => out.push_str(&format!(
                        "Release {to} won't run these: it stores them paused, and their \
                         targets stay empty until a release that meets the floor resumes them:\n"
                    )),
                    None => out.push_str(
                        "Each definition's floor: a release below it stores the definition \
                         paused, and its target stays empty:\n",
                    ),
                }
                for definition in above {
                    out.push_str(&format!(
                        "  {} (floor {}){}\n",
                        definition.target,
                        definition.floor,
                        if definition.one_to_one {
                            ": 1-1, so after rolling forward it is dropped and defined again, \
                             not resumed"
                        } else {
                            ""
                        }
                    ));
                }
            }
        }
        Command::Uninstall => {
            list(&mut out, "Drops the targets", &plan.targets);
            out.push_str(&format!("Drops schema {}.\n", plan.schema));
        }
    }
    out.trim_end().to_string()
}

/// `items` under `heading`, one per line; nothing when there are none.
fn list(out: &mut String, heading: &str, items: &[String]) {
    if !items.is_empty() {
        out.push_str(&format!("{heading}:\n"));
        for item in items {
            out.push_str(&format!("  {item}\n"));
        }
    }
}

/// What to print once the command ran.
pub fn describe_done(command: Command, plan: &LeavePlan) -> String {
    match command {
        Command::Rollback => format!(
            "rolled back: {} definitions queued. Now run `migrate` with the earlier release \
             (a CLI before 0.4.0 has none: its `trellis run` does it); it restores them and \
             rebuilds every target.",
            plan.definitions.len()
        ),
        Command::Uninstall => "uninstalled".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn rollback_takes_to_and_yes() {
        assert_eq!(
            parse(Command::Rollback, &args(&["--to", "0.3.1", "--yes"])),
            Ok(Args {
                command: Command::Rollback,
                to: Some("0.3.1".to_string()),
                yes: true
            })
        );
        assert!(parse(Command::Rollback, &args(&["--to"])).is_err());
        assert!(parse(Command::Rollback, &args(&["--to", "a", "--to", "b"])).is_err());
        assert!(parse(Command::Rollback, &args(&["now"])).is_err());
    }

    #[test]
    fn uninstall_takes_only_yes() {
        assert_eq!(
            parse(Command::Uninstall, &[]),
            Ok(Args {
                command: Command::Uninstall,
                to: None,
                yes: false
            })
        );
        assert!(parse(Command::Uninstall, &args(&["--to", "0.3.1"])).is_err());
    }
}
