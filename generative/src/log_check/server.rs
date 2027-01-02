//! The Postgres server log, as `testkit` sets it up
//! ([`testkit::LOG_LINE_PREFIX`], `log_connections`), parsed into its errors.

use std::collections::HashMap;
use std::fmt;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

use trellis::dev::staging::CHUNK_APPLICATION_NAME;

use crate::backend::{APP_SESSION, ENGINE_SESSION};

/// Who logged a line.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Session {
    pub pid: u32,
    /// `pg_stat_activity.backend_type`.
    pub backend: String,
    /// Empty for a background process.
    pub database: String,
    pub user: String,
    pub app: String,
}

/// What runs on a session, by its `application_name`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionKind {
    /// Trellis's own code: the engine client, a facade.
    Engine,
    /// Trellis's own code too: a chunk of a build.
    Build,
    /// The application's writes, and the source DDL it runs. In a case with
    /// one role for everything, also the reads the harness makes on the
    /// session of those writes.
    App,
    /// The harness: its reads, the oracle, an operator's SQL.
    Harness,
    /// A server process with no client: autovacuum, the postmaster.
    Background,
}

impl fmt::Display for SessionKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            SessionKind::Engine => "engine",
            SessionKind::Build => "build chunk",
            SessionKind::App => "application",
            SessionKind::Harness => "harness",
            SessionKind::Background => "background",
        })
    }
}

impl Session {
    pub fn kind(&self) -> SessionKind {
        if self.database.is_empty() {
            SessionKind::Background
        } else if self.app == CHUNK_APPLICATION_NAME {
            SessionKind::Build
        } else if self.app.starts_with(ENGINE_SESSION) {
            SessionKind::Engine
        } else if self.app == APP_SESSION {
            SessionKind::App
        } else {
            SessionKind::Harness
        }
    }
}

/// One `ERROR`, `FATAL` or `PANIC` report, or the postmaster's line on a
/// server process that crashed.
#[derive(Debug, Clone)]
pub struct ServerError {
    pub session: Session,
    pub sqlstate: String,
    pub message: String,
    pub context: String,
    pub statement: String,
    /// Every session of a deadlock, this one included; `None` for one whose
    /// connection this log doesn't show. Empty for any other error.
    pub deadlocked: Vec<Option<Session>>,
    /// The report as logged, its prefix only on the first line.
    pub text: String,
    /// Where in the text given to [`parse`] the report starts.
    pub offset: u64,
}

/// How much of one line of a report a failure quotes: the engine's statements
/// run to kilobytes.
const LINE_CHARS: usize = 2000;

impl fmt::Display for ServerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, line) in self.text.lines().enumerate() {
            let newline = if i == 0 { "" } else { "\n" };
            match line.char_indices().nth(LINE_CHARS) {
                Some((end, _)) => write!(f, "{newline}{} ...", &line[..end])?,
                None => write!(f, "{newline}{line}")?,
            }
        }
        Ok(())
    }
}

/// The log at `path` from byte `start`.
///
/// # Panics
///
/// When it can't be read: an empty log would pass the case.
pub fn read_from(path: &Path, start: u64) -> String {
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .and_then(|mut file| {
            file.seek(SeekFrom::Start(start))?;
            file.read_to_end(&mut bytes)
        })
        .unwrap_or_else(|err| panic!("the server log {}: {err}", path.display()));
    // A strict length-preserving read: offsets are compared with the file's.
    String::from_utf8(bytes)
        .unwrap_or_else(|e| e.into_bytes().iter().map(|b| ascii_or_mark(*b)).collect())
}

fn ascii_or_mark(byte: u8) -> char {
    if byte.is_ascii() { byte as char } else { '?' }
}

/// A line's session, SQLSTATE and the text after the prefix.
fn split_prefix(line: &str) -> Option<(Session, String, &str)> {
    let (head, rest) = line.split_once("] backend=")?;
    let pid = head.rsplit_once('[')?.1.parse().ok()?;
    let (backend, rest) = rest.split_once(" db=")?;
    let (database, rest) = rest.split_once(" user=")?;
    // Before a session has said who it is.
    let database = if database == "[unknown]" {
        ""
    } else {
        database
    };
    let (user, rest) = rest.split_once(" app=")?;
    let (app, rest) = rest.split_once(" state=")?;
    let (sqlstate, rest) = rest.split_once(' ')?;
    let session = Session {
        pid,
        backend: backend.to_string(),
        database: database.to_string(),
        user: user.to_string(),
        app: app.to_string(),
    };
    Some((session, sqlstate.to_string(), rest))
}

/// A report's fields after its message, each on a line of its own that
/// repeats the prefix.
const FIELDS: [&str; 7] = [
    "DETAIL",
    "HINT",
    "QUERY",
    "CONTEXT",
    "STATEMENT",
    "LOCATION",
    "BACKTRACE",
];

/// The severities of an error.
const SEVERITIES: [&str; 3] = ["ERROR", "FATAL", "PANIC"];

/// `deadlock_detected`.
pub const DEADLOCK: &str = "40P01";

/// `%b` of a parallel worker, and the `CONTEXT` of the error its leader raises
/// for it.
const PARALLEL_WORKER: &str = "parallel worker";

/// Every error in `log`, in order. One without [`testkit::LOG_LINE_PREFIX`]
/// (a run that sets another) is an error of no session, which no case can
/// disown.
///
/// A parallel worker's are left out. The session it works for raises each one
/// again, or has ended the query with an error of its own, and then the worker
/// only says that it was cut short.
pub fn parse(log: &str) -> Vec<ServerError> {
    let mut errors: Vec<ServerError> = Vec::new();
    // Who connected on each pid, and where the log says so: pids come round.
    let mut sessions: HashMap<u32, Vec<(u64, Session)>> = HashMap::new();
    // The field the next continuation line adds to, while the lines being
    // read belong to the last of `errors`.
    let mut field: Option<&str> = None;
    let mut offset = 0;
    for line in log.split_inclusive('\n') {
        let start = offset;
        offset += line.len() as u64;
        let body = line.trim_end_matches('\n');
        let prefixed = split_prefix(body);
        let (label, value) = prefixed
            .as_ref()
            .map_or(body, |(_, _, rest)| rest)
            .split_once(":  ")
            .unwrap_or_default();
        if let Some(name) = FIELDS.iter().find(|name| **name == label) {
            if let (Some(_), Some(error)) = (field, errors.last_mut()) {
                error.text.push_str(&format!("{label}:  {value}\n"));
                error.add(name, value);
                field = Some(name);
            }
            continue;
        }
        let severity = SEVERITIES.iter().find(|s| label.ends_with(**s));
        let session = match prefixed {
            Some((session, sqlstate, _)) => Some((session, sqlstate)),
            None if severity.is_some() && !body.starts_with('\t') => Some(Default::default()),
            None => None,
        };
        let Some((session, sqlstate)) = session else {
            // A continuation starts with a tab. Anything else isn't a
            // report's: `postgres` writes here before its logging is up, too.
            if let (Some(field), Some(more), Some(error)) =
                (field, body.strip_prefix('\t'), errors.last_mut())
            {
                error.text.push_str(line);
                error.add(field, "\n");
                error.add(field, more);
            }
            continue;
        };
        if let Some(authorized) = value.strip_prefix("connection authorized: ") {
            let app = authorized
                .split_once(" application_name=")
                .map_or("", |(_, app)| {
                    app.split(" SSL enabled").next().unwrap_or(app)
                });
            let session = Session {
                app: app.to_string(),
                ..session.clone()
            };
            sessions
                .entry(session.pid)
                .or_default()
                .push((start, session));
        }
        let error = severity.is_some_and(|s| !is_workers(&session, s, value)) || is_crash(value);
        field = error.then_some("");
        if error {
            errors.push(ServerError {
                session,
                sqlstate,
                message: value.to_string(),
                context: String::new(),
                statement: String::new(),
                deadlocked: Vec::new(),
                text: line.to_string(),
                offset: start,
            });
        }
    }
    for error in &mut errors {
        if let Some(own) = error.context.strip_suffix(PARALLEL_WORKER) {
            error.context = own.trim_end().to_string();
        }
    }
    for error in errors.iter_mut().filter(|e| e.sqlstate == DEADLOCK) {
        error.deadlocked = deadlocked_pids(&error.text)
            .into_iter()
            .map(|pid| {
                let connected = sessions.get(&pid)?;
                let (_, session) = connected.iter().rfind(|(at, _)| *at < error.offset)?;
                Some(session.clone())
            })
            .collect();
    }
    errors
}

impl ServerError {
    fn add(&mut self, field: &str, text: &str) {
        match field {
            "" => self.message.push_str(text),
            "CONTEXT" => self.context.push_str(text),
            "STATEMENT" => self.statement.push_str(text),
            _ => {}
        }
    }
}

/// Whether an error is a parallel worker's. One ended while it takes over its
/// leader's settings logs with the default `log_line_prefix`.
fn is_workers(session: &Session, severity: &str, message: &str) -> bool {
    severity != "PANIC"
        && (session.backend == PARALLEL_WORKER
            || session.backend.is_empty()
                && message.starts_with("terminating background worker \"parallel worker\" "))
}

/// The postmaster's line on a server process a signal killed. It is a `LOG`,
/// and nothing else says which process crashed.
fn is_crash(message: &str) -> bool {
    message.contains(" (PID ") && message.contains(") was terminated by signal ")
}

/// The pids a deadlock report's `DETAIL` says wait for one another.
fn deadlocked_pids(text: &str) -> Vec<u32> {
    let mut pids: Vec<u32> = text
        .split("Process ")
        .skip(1)
        .filter_map(|after| {
            let (pid, rest) = after.split_once(' ')?;
            rest.starts_with("waits for ").then(|| pid.parse().ok())?
        })
        .collect();
    pids.sort_unstable();
    pids.dedup();
    pids
}

#[cfg(test)]
mod tests {
    use super::*;

    fn line(pid: u32, app: &str, state: &str, rest: &str) -> String {
        format!(
            "2027-01-01 11:00:00.000 PST [{pid}] backend=client backend db=d-1 user=u app={app} \
             state={state} {rest}\n"
        )
    }

    fn connected(pid: u32, app: &str) -> String {
        line(
            pid,
            "[unknown]",
            "00000",
            &format!("LOG:  connection authorized: user=u database=d-1 application_name={app}"),
        )
    }

    /// As PostgreSQL 17 logs them.
    #[test]
    fn a_parallel_workers_error_is_its_leaders() {
        let worker = "2027-01-02 01:01:21.187 PST [7] backend=parallel worker db= user= app=";
        let leader = "2027-01-02 01:01:21.221 PST [8] backend=client backend db=d-1 user=u \
                      app=trellis state=22012";
        let log = format!(
            "2027-01-02 09:01:21.186 GMT [6] FATAL:  terminating background worker \"parallel \
             worker\" due to administrator command\n\
             {worker} state=57P01 FATAL:  terminating background worker \"parallel worker\" due \
             to administrator command\n\
             {worker} state=55000 ERROR:  could not map dynamic shared memory segment\n\
             {worker} state=22012 ERROR:  division by zero\n\
             {worker} state=22012 STATEMENT:  select 1/0\n\
             {leader} ERROR:  division by zero\n\
             {leader} CONTEXT:  parallel worker\n\
             {leader} STATEMENT:  select 1/0\n\
             {worker} state=XX000 PANIC:  a worker that takes the server down\n"
        );
        let errors = parse(&log);
        let [zero, panic] = &errors[..] else {
            panic!("{errors:?}");
        };
        assert_eq!(zero.session.kind(), SessionKind::Engine);
        assert_eq!(
            (zero.context.as_str(), zero.statement.as_str()),
            ("", "select 1/0")
        );
        assert_eq!(panic.session.kind(), SessionKind::Background);
    }

    /// Two reports whose lines Postgres wrote whole, one after the other,
    /// with other sessions' lines between them.
    #[test]
    fn a_report_keeps_its_own_fields() {
        let log = [
            line(1, "trellis", "22012", "ERROR:  division by zero"),
            line(1, "trellis", "22012", "CONTEXT:  SQL function \"f\""),
            "\tPL/pgSQL function g() line 1\n".to_string(),
            line(1, "trellis", "22012", "STATEMENT:  select f(1),"),
            "\t  2: 3\n".to_string(),
            line(2, "app", "00000", "LOG:  statement: select 1"),
            line(2, "app", "00000", "DETAIL:  not an error's"),
            "a line of no report\n".to_string(),
            line(3, "app", "23505", "ERROR:  duplicate key"),
            line(3, "app", "23505", "DETAIL:  Key (id)=(1) already exists."),
        ]
        .concat();
        let errors = parse(&log);
        let [zero, duplicate] = &errors[..] else {
            panic!("{errors:?}");
        };
        assert_eq!(zero.session.kind(), SessionKind::Engine);
        assert_eq!((zero.sqlstate.as_str(), zero.offset), ("22012", 0));
        assert_eq!(zero.message, "division by zero");
        assert_eq!(
            zero.context,
            "SQL function \"f\"\nPL/pgSQL function g() line 1"
        );
        assert_eq!(zero.statement, "select f(1),\n  2: 3");
        assert_eq!(duplicate.session.kind(), SessionKind::App);
        assert_eq!(duplicate.statement, "");
        assert!(log[duplicate.offset as usize..].contains("duplicate key"));
        // What a failure prints reads back as the same error.
        let again = parse(&zero.to_string());
        assert_eq!(again.len(), 1);
        assert_eq!(again[0].context, zero.context);
        assert_eq!(again[0].statement, zero.statement);
    }

    fn deadlock(victim: u32, other: u32) -> String {
        [
            line(victim, "app", "40P01", "ERROR:  deadlock detected"),
            line(
                victim,
                "app",
                "40P01",
                &format!(
                    "DETAIL:  Process {victim} waits for ShareLock on transaction 7; blocked by \
                     process {other}."
                ),
            ),
            format!(
                "\tProcess {other} waits for ShareLock on transaction 8; blocked by process \
                 {victim}.\n"
            ),
            format!("\tProcess {victim}: update t set a = 1\n"),
        ]
        .concat()
    }

    /// A pid comes round: the deadlock is of whoever had it last before the
    /// report.
    #[test]
    fn a_deadlock_names_the_sessions_of_its_pids() {
        let log = [
            connected(1, "app"),
            connected(2, "app"),
            connected(2, "trellis build chunk"),
            deadlock(1, 2),
            connected(2, "app"),
            deadlock(1, 2),
            deadlock(1, 3),
        ]
        .concat();
        let kinds: Vec<Vec<Option<SessionKind>>> = parse(&log)
            .iter()
            .map(|e| {
                e.deadlocked
                    .iter()
                    .map(|s| s.as_ref().map(Session::kind))
                    .collect()
            })
            .collect();
        let app = Some(SessionKind::App);
        assert_eq!(
            kinds,
            [
                vec![app, Some(SessionKind::Build)],
                vec![app, app],
                vec![app, None]
            ]
        );
    }

    /// Under another `log_line_prefix` nothing says whose an error is, or
    /// which: no case disowns it, and no entry covers it.
    #[test]
    fn an_error_without_the_prefix_is_an_error_of_no_session() {
        let log = "2027-01-01 11:00:00.000 PST [1] ERROR:  division by zero\n\
                   2027-01-01 11:00:00.000 PST [1] STATEMENT:  select 1,\n\
                   \t'ERROR:  quoted'\n\
                   2027-01-01 11:00:00.000 PST [1] LOG:  checkpoint starting: time\n";
        let errors = parse(log);
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert_eq!(errors[0].session.kind(), SessionKind::Background);
        assert_eq!(errors[0].sqlstate, "");
    }

    /// The postmaster says which process crashed in a `LOG` line.
    #[test]
    fn a_crashed_process_is_an_error() {
        let log = "2027-01-01 11:00:00.000 PST [9] backend=postmaster db= user= app= state=00000 \
                   LOG:  client backend (PID 12) was terminated by signal 11: Segmentation fault\n\
                   2027-01-01 11:00:00.000 PST [9] backend=postmaster db= user= app= state=00000 \
                   DETAIL:  Failed process was running: select 1\n";
        let errors = parse(log);
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].session.kind(), SessionKind::Background);
        assert!(errors[0].text.contains("select 1"));
    }

    #[test]
    fn a_failure_quotes_a_long_statement_in_part() {
        let long = "x".repeat(LINE_CHARS * 3);
        let log = line(1, "app", "22012", "ERROR:  division by zero")
            + &line(1, "app", "22012", &format!("STATEMENT:  {long}"));
        let error = &parse(&log)[0];
        assert_eq!(error.statement, long);
        let quoted = error.to_string();
        assert!(quoted.ends_with("xx ...") && quoted.len() < LINE_CHARS * 2);
    }
}
