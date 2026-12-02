//! `trellis backfill <SOURCE_TABLE>...` — queues a rebuild of every
//! definition that reads each table ([`Trellis::request_backfill`]): the
//! repair [known correctness gaps](../../../docs/known-correctness-gaps.md)
//! prescribes when a source missed changes.
//!
//! Like `release`, it never migrates: it acts on definitions a running
//! instance holds. It returns once the rebuilds are queued; poll
//! `trellis status` until the readers are `live` again.

use trellis::{Config, Trellis, TrellisOptions};

/// Help text for `trellis backfill -h`/`--help`, and prefixed to any
/// argument-parsing error so a mistake also shows correct usage.
pub const USAGE: &str = "\
Usage: trellis backfill [--database-url <URL>] <SOURCE_TABLE>...

Re-reads each source table for every definition that reads it, without
pausing them. Each reader reports `backfilling` (see `trellis status`) and is
rebuilt in place, then returns to `live`. This call only queues the rebuilds
and returns; a running instance (`trellis run`) does the work.

<SOURCE_TABLE> is `schema.table`, or a bare name when exactly one captured
table carries it. A table no definition reads, or a bare name two tables
share, is an error and nothing is queued for it. Tables are queued in order;
the first error stops the rest.

Options:
  -d, --database-url <URL>  Postgres connection string. May be given before
                             or after the subcommand name. Falls back to
                             TRELLIS_DATABASE_URL, then PGHOST/PGPORT/PGUSER/
                             PGPASSWORD/PGDATABASE, if omitted.
  -h, --help                 Print this help and exit.
";

/// Parses the remaining args: one or more source tables.
pub fn parse(args: &[String]) -> Result<Vec<String>, String> {
    if args.is_empty() {
        return Err(format!(
            "{USAGE}\nerror: expected at least one <SOURCE_TABLE>"
        ));
    }
    if let Some(flag) = args.iter().find(|a| a.starts_with('-')) {
        return Err(format!("{USAGE}\nerror: unknown option {flag:?}"));
    }
    Ok(args.to_vec())
}

/// Connects, queues each table's rebuild, disconnects; returns one line per
/// table.
pub async fn run(tables: Vec<String>, database_url: Option<String>) -> Result<String, String> {
    let config = Config::resolve(database_url).map_err(|err| err.to_string())?;
    let trellis = Trellis::connect(config, TrellisOptions::default())
        .await
        .map_err(|err| err.to_string())?;

    let mut out = String::new();
    let mut queued: Vec<&str> = Vec::new();
    let mut outcome = Ok(());
    for table in &tables {
        match trellis.request_backfill(table).await {
            Ok(()) => {
                out.push_str(&format!("queued a rebuild of the readers of {table}\n"));
                queued.push(table);
            }
            Err(err) => {
                outcome = Err(failure(&queued, table, &err.to_string()));
                break;
            }
        }
    }
    let shutdown_outcome = trellis.shutdown().await.map_err(|err| err.to_string());
    outcome?;
    shutdown_outcome?;
    Ok(out)
}

/// The error for `table`, naming the tables queued before it, if any.
fn failure(queued: &[&str], table: &str, err: &str) -> String {
    if queued.is_empty() {
        format!("{table}: {err}")
    } else {
        format!("{table}: {err}\n(already queued: {})", queued.join(", "))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn strings(args: &[&str]) -> Vec<String> {
        args.iter().map(|arg| arg.to_string()).collect()
    }

    #[test]
    fn tables_parse_in_order() {
        assert_eq!(
            parse(&strings(&["public.orders", "items"])).unwrap(),
            strings(&["public.orders", "items"])
        );
    }

    #[test]
    fn no_table_or_an_unknown_flag_is_a_usage_error() {
        for args in [&[][..], &["--now"][..], &["orders", "-x"][..]] {
            let err = parse(&strings(args)).unwrap_err();
            assert!(err.contains("Usage: trellis backfill"), "{err}");
        }
    }

    #[test]
    fn a_failure_names_the_tables_queued_before_it() {
        assert_eq!(failure(&[], "b", "boom"), "b: boom");
        assert_eq!(
            failure(&["a", "c"], "b", "boom"),
            "b: boom\n(already queued: a, c)"
        );
    }
}
