//! Fails a case whose Postgres server log or engine log holds an error that
//! isn't on the allowlist: `docs/generative-test-suite.md#the-log-check`.
//!
//! The oracle judges where a target ends, so an error the engine retried past
//! passes it. This reads what the case logged on the way there.
//!
//! - [`case`] wraps one case's body: start here.
//! - [`allowed`] is the only place that says which errors are expected. Each
//!   tier passes the lists it needs beyond [`allowed::COMMON`].
//! - [`server`] parses the server log, [`engine`] collects the engine's
//!   `tracing` events.
//!
//! **Whose lines.** Every case has a database of its own, and both logs name
//! it on each line, so a case reads only its own lines on a server other cases
//! have used. Lines of the server's background processes name no database;
//! those are the case's by position, since a cluster runs one case at a time.

pub mod allowed;
pub mod engine;
pub mod server;

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::{Mutex, MutexGuard, PoisonError};

use testkit::{CreatedDatabase, TestCluster};

use allowed::Allowed;
use engine::EngineEvent;
use server::ServerError;

/// `report` prints what would fail a case, one [`REPORT_LINE`] per error, and
/// lets the case pass: to survey a tier before writing its list. Anything else,
/// or unset, is the check.
pub const LOG_CHECK_ENV: &str = "GENERATIVE_LOG_CHECK";
/// Prefixes each error a `report` run prints to stderr.
pub const REPORT_LINE: &str = "LOG_CHECK ";

/// How many errors a failure quotes; the rest are counted.
const QUOTED: usize = 8;

/// The errors of one case that no allowed entry covers.
#[derive(Debug, Default, Clone)]
pub struct LogFailure {
    pub server: Vec<ServerError>,
    pub engine: Vec<EngineEvent>,
}

impl LogFailure {
    pub fn is_empty(&self) -> bool {
        self.server.is_empty() && self.engine.is_empty()
    }

    fn lines(&self) -> impl Iterator<Item = String> {
        let server = self
            .server
            .iter()
            .map(|e| format!("server log ({} session): {e}", e.session.kind()));
        let engine = self.engine.iter().map(|e| format!("engine log: {e}"));
        server.chain(engine)
    }
}

impl fmt::Display for LogFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(
            f,
            "the case logged errors `generative::log_check::allowed` doesn't list:"
        )?;
        for line in self.lines().take(QUOTED) {
            writeln!(f, "{line}")?;
        }
        let more = (self.server.len() + self.engine.len()).saturating_sub(QUOTED);
        if more > 0 {
            writeln!(f, "and {more} more")?;
        }
        Ok(())
    }
}

impl From<LogFailure> for String {
    fn from(failure: LogFailure) -> Self {
        failure.to_string()
    }
}

#[cfg(feature = "proptest")]
impl From<LogFailure> for proptest::test_runner::TestCaseError {
    fn from(failure: LogFailure) -> Self {
        Self::fail(failure.to_string())
    }
}

/// Runs one case's `body` on `cluster`, then fails it if its database's logs
/// hold an error neither [`allowed::COMMON`] nor `tier` covers. The body
/// creates the case's database, or databases, and drops its backend before
/// them, as a local declared after them is.
///
/// A body that fails keeps its own error; what the logs held goes to stderr,
/// since it is often why.
///
/// A process with a planted bug armed ([`trellis::dev::plant`]) isn't checked:
/// a sweep measures what its tier's oracles catch, and a log line would stand
/// in for them.
///
/// # Panics
///
/// When another case is open on `cluster`: neither could tell its own lines
/// of a background process.
pub fn case<T, E: From<LogFailure>>(
    cluster: &TestCluster,
    tier: &[&[Allowed]],
    body: impl Future<Output = Result<T, E>>,
) -> impl Future<Output = Result<T, E>> {
    // On the heap: a whole run's future is large, and a wrapper that holds it
    // by value overflows a test thread's stack in a debug build.
    checked(cluster, tier, Box::pin(body))
}

async fn checked<T, E: From<LogFailure>>(
    cluster: &TestCluster,
    tier: &[&[Allowed]],
    body: Pin<Box<impl Future<Output = Result<T, E>>>>,
) -> Result<T, E> {
    if trellis::dev::plant::armed().is_some() {
        return body.await;
    }
    engine::install();
    let open = OpenCase::start(cluster);
    let result = body.await;
    let failure = open.judge(tier);
    if failure.is_empty() {
        return result;
    }
    if std::env::var(LOG_CHECK_ENV).is_ok_and(|v| v == "report") {
        for line in failure.lines() {
            eprintln!("{REPORT_LINE}{line}");
        }
        return result;
    }
    if result.is_err() {
        eprintln!("generative: before its own failure, {failure}");
        return result;
    }
    Err(E::from(failure))
}

/// The clusters with a case open.
static OPEN: Mutex<Option<HashSet<PathBuf>>> = Mutex::new(None);

/// Server log text from a cluster that is gone by the end of its case, by the
/// database it is about ([`keep_server_log`]).
static KEPT: Mutex<Option<HashMap<String, Vec<String>>>> = Mutex::new(None);

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Gives the open case the log of a second server it ran `database` on, when
/// that server is torn down before the case ends.
pub fn keep_server_log(database: &str, text: String) {
    lock(&KEPT)
        .get_or_insert_default()
        .entry(database.to_string())
        .or_default()
        .push(text);
}

struct OpenCase<'a> {
    cluster: &'a TestCluster,
    log_start: u64,
    earlier_databases: usize,
}

impl<'a> OpenCase<'a> {
    fn start(cluster: &'a TestCluster) -> Self {
        assert!(
            lock(&OPEN)
                .get_or_insert_default()
                .insert(cluster.root().to_path_buf()),
            "another case is open on the cluster at {}",
            cluster.root().display()
        );
        engine::take(&engine::this_thread());
        Self {
            cluster,
            log_start: cluster.log_len(),
            earlier_databases: cluster.databases().len(),
        }
    }

    fn judge(&self, tier: &[&[Allowed]]) -> LogFailure {
        let databases = self.cluster.databases().split_off(self.earlier_databases);
        let log = server::read_from(&self.cluster.log_path(), self.log_start);
        let mut errors: Vec<ServerError> = server::parse(&log)
            .into_iter()
            .filter(|e| ours(e, self.log_start, &databases))
            .collect();
        let mut events = engine::take(&engine::this_thread());
        for db in &databases {
            let kept = lock(&KEPT).as_mut().and_then(|kept| kept.remove(&db.name));
            for text in kept.unwrap_or_default() {
                errors.extend(
                    server::parse(&text)
                        .into_iter()
                        .filter(|e| e.session.database.is_empty() || e.session.database == db.name),
                );
            }
            events.extend(
                engine::take(&db.name)
                    .into_iter()
                    .filter(|e| db.dropped.is_none_or(|dropped| e.time < dropped.time)),
            );
        }
        let allows = |covers: &dyn Fn(&Allowed) -> bool| {
            std::iter::once(&allowed::COMMON)
                .chain(tier)
                .any(|list| list.iter().any(covers))
        };
        errors.retain(|e| !allows(&|entry| entry.covers_server(e)));
        events.retain(|e| !allows(&|entry| entry.covers_engine(e)));
        LogFailure {
            server: errors,
            engine: events,
        }
    }
}

impl Drop for OpenCase<'_> {
    fn drop(&mut self) {
        if let Some(open) = lock(&OPEN).as_mut() {
            open.remove(self.cluster.root());
        }
    }
}

/// Whether `error`, read from `log_start` on, is of a case that created
/// `databases`: logged on one of them before its teardown, or by a background
/// process.
fn ours(error: &ServerError, log_start: u64, databases: &[CreatedDatabase]) -> bool {
    if error.session.database.is_empty() {
        return true;
    }
    databases
        .iter()
        .find(|db| db.name == error.session.database)
        .is_some_and(|db| {
            db.dropped
                .is_none_or(|dropped| log_start + error.offset < dropped.log_len)
        })
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use testkit::DroppedAt;

    use super::*;

    fn logged_at(offset: u64, database: &str) -> ServerError {
        let line = format!(
            "2027-01-01 11:00:00.000 PST [1] backend=client backend db={database} user=u \
             app=trellis state=22012 ERROR:  division by zero"
        );
        ServerError {
            offset,
            ..server::parse(&line).remove(0)
        }
    }

    /// A case that started at byte 100 of the log and dropped the first of
    /// its two databases at byte 150.
    #[test]
    fn a_case_answers_for_its_own_lines() {
        let dropped = DroppedAt {
            log_len: 150,
            time: Instant::now(),
        };
        let databases =
            [("case-1", Some(dropped)), ("case-10", None)].map(|(name, dropped)| CreatedDatabase {
                name: name.to_string(),
                dropped,
            });
        for (offset, database, expected) in [
            (10, "case-1", true),
            (50, "case-1", false),
            (90, "case-10", true),
            (10, "case-2", false),
            (10, "", true),
        ] {
            assert_eq!(
                ours(&logged_at(offset, database), 100, &databases),
                expected,
                "{database:?} at {offset}"
            );
        }
    }

    #[test]
    fn a_failure_quotes_the_first_lines_and_counts_the_rest() {
        let failure = LogFailure {
            server: (0..QUOTED as u64 + 2).map(|i| logged_at(i, "d")).collect(),
            engine: Vec::new(),
        };
        let text = failure.to_string();
        assert_eq!(text.matches("division by zero").count(), QUOTED);
        assert!(text.ends_with("and 2 more\n"), "{text}");
    }
}
