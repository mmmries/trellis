//! `trellis detect-disruptions` — pauses, now, the readers of every captured
//! table whose Trellis capture was changed outside Trellis
//! ([`Trellis::detect_capture_disruptions`]), and lists those tables.
//!
//! The staging worker's reconcile pass does the same on its own cadence;
//! this is for a script that has just done something that disrupts capture
//! (a bulk load that ends with `ENABLE TRIGGER ALL`) and needs the readers
//! paused before it goes on. It repairs nothing and resumes nothing. Like
//! `release`, it never migrates.

use trellis::{Config, Trellis, TrellisOptions};

/// Help text for `trellis detect-disruptions -h`/`--help`.
pub const USAGE: &str = "\
Usage: trellis detect-disruptions [--database-url <URL>]

Pauses the readers of every captured table whose Trellis capture was changed
outside Trellis (a trigger disabled, replaced or dropped) or whose table is
gone, and prints one line per such table, or says there are none. Installs,
repairs and rebuilds nothing; `trellis apply 'RESUME TRANSFORM <target>'`
each paused definition once the cause is fixed. Safe beside a running
instance.

Options:
  -d, --database-url <URL>  Postgres connection string. May be given before
                             or after the subcommand name. Falls back to
                             TRELLIS_DATABASE_URL, then PGHOST/PGPORT/PGUSER/
                             PGPASSWORD/PGDATABASE, if omitted.
  -h, --help                 Print this help and exit.
";

/// Connects, runs the check, disconnects; returns the report.
pub async fn run(database_url: Option<String>) -> Result<String, String> {
    let config = Config::resolve(database_url).map_err(|err| err.to_string())?;
    let trellis = Trellis::connect(config, TrellisOptions::default())
        .await
        .map_err(|err| err.to_string())?;

    let outcome = trellis
        .detect_capture_disruptions()
        .await
        .map_err(|err| err.to_string());
    let shutdown_outcome = trellis.shutdown().await.map_err(|err| err.to_string());
    let tables = outcome?;
    shutdown_outcome?;
    Ok(render(&tables))
}

fn render(tables: &[String]) -> String {
    if tables.is_empty() {
        return "no capture disruption found\n".to_string();
    }
    tables
        .iter()
        .map(|table| format!("paused the readers of {table}: its capture was disrupted\n"))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::render;

    #[test]
    fn none_found_says_so_and_each_table_gets_a_line() {
        assert_eq!(render(&[]), "no capture disruption found\n");
        let two = render(&["public.a".to_string(), "public.b".to_string()]);
        assert_eq!(two.lines().count(), 2);
        assert!(two.contains("public.b"));
    }
}
