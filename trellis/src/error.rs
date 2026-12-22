//! Trellis's error type for the connectivity and migration layer.
//!
//! A plain enum implementing [`std::error::Error`] (no `thiserror`/`anyhow`,
//! per the crate's dependency policy). [`Error::code`] reports a stable
//! [`crate::ErrorCode`] category alongside the `Display` message (ADR-0008).

use std::fmt;

use crate::error_code::{self, ErrorCode, ErrorId};

/// Errors that can occur while resolving configuration, connecting to
/// Postgres, or running migrations.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The engine's own configuration (DSN, schema name, ...) was invalid.
    Config(String),
    /// Building the connection pool failed (e.g. an unparsable DSN).
    BuildPool(deadpool_postgres::BuildError),
    /// Acquiring a connection from the pool failed.
    Pool(deadpool_postgres::PoolError),
    /// A direct Postgres protocol/connection error.
    Connect(tokio_postgres::Error),
    /// Applying migrations failed.
    Migrate(refinery::Error),
    /// The configured schema already belongs to a different Trellis
    /// instance (a mismatched identity marker), or is a pre-existing,
    /// non-Trellis schema with no marker at all. See `crate::identity`.
    IncompatibleInstance(String),
    /// This binary's version is below the catalog floor, the oldest Trellis
    /// version that can read the catalog (ADR-0024), so it refuses to attach.
    /// The remedy is a version at or above `floor`.
    BelowCatalogFloor {
        /// The floor the catalog records.
        floor: String,
        /// This binary's version.
        this_version: String,
    },
    /// The catalog's migration history doesn't fit this binary's migrations:
    /// a shared version with another name or checksum, or a gap below this
    /// binary's newest migration.
    MigrationHistory(String),
    /// `migrate` couldn't restore a definition a schema dump queued
    /// (`trellis::dump`): the text resolves to other tables than the dump
    /// recorded, or its define refused. The definitions before it in the
    /// queue are restored, and it and the rest stay queued for the next
    /// `migrate`.
    RestoreDefinition {
        /// The transform's qualified target, as the dump recorded it.
        target: String,
        /// The refusal's category.
        code: ErrorCode,
        /// Why it was refused, and the remedy.
        message: String,
    },
    /// A schema dump's `pg_dump` output still names this instance's capture
    /// functions after the filter (`trellis::dump::filter_pg_dump`), so it
    /// would fail to load: a form of the output the filter doesn't know.
    SchemaDump(String),
    /// An explicit `migrate` taking the instance over from a release before
    /// the claim ran out of its budget waiting for that release to yield
    /// (ADR-0023, rule 11). It raised the catalog floor, so that release's
    /// processes stand by, and changed nothing else. Running `migrate` again
    /// finishes it.
    TakeoverTimeout {
        /// The budget the wait had.
        budget: std::time::Duration,
        /// What it still waited on.
        waiting_on: String,
    },
    /// `rollback --to` named a release it can't roll back to: not a
    /// release version, not older than this binary, or older than 0.2.0,
    /// the first release that restores a queue. Nothing changed.
    RollbackTarget(String),
    /// The configured instance schema name holds a `.`. Trellis addresses a
    /// table as the unquoted `<schema>.<table>` string, so the name is
    /// refused before any connection, also for an instance that already
    /// exists under it. Carries the configured name.
    DottedInstanceSchema(String),
}

impl Error {
    /// This error's stable, coarse [`ErrorCode`] category. The message itself
    /// is available via `Display`/`to_string()`.
    pub fn code(&self) -> ErrorCode {
        match self {
            // Invalid configuration (DSN, schema name, ...) is a rejected
            // input, the same category a definition's own validation
            // failure reports.
            Error::Config(_) => ErrorCode::Validation,
            Error::BuildPool(_) | Error::Pool(_) => ErrorCode::Connectivity,
            Error::Connect(err) => error_code::classify_pg_error(err),
            // A migration failure is an trellis/deployment problem, not a
            // reachability one.
            Error::Migrate(_) => ErrorCode::Internal,
            // A mismatched/incompatible/foreign schema marker is this
            // instance colliding with existing state.
            Error::IncompatibleInstance(_) => ErrorCode::Conflict,
            Error::BelowCatalogFloor { .. } => ErrorCode::VersionFloor,
            // Like a refinery refusal: a deployment problem.
            Error::MigrationHistory(_) => ErrorCode::Internal,
            Error::RestoreDefinition { code, .. } => *code,
            Error::SchemaDump(_) => ErrorCode::Internal,
            Error::TakeoverTimeout { .. } => ErrorCode::Timeout,
            Error::RollbackTarget(_) => ErrorCode::Validation,
            Error::DottedInstanceSchema(_) => ErrorCode::Validation,
        }
    }

    /// This error's stable per-error code, the one its message starts with
    /// ([`ErrorId`]). A variant that wraps another error reports that
    /// error's code.
    pub fn error_id(&self) -> ErrorId {
        match self {
            Error::Config(..) => ErrorId(222),
            Error::BuildPool(..) => ErrorId(223),
            Error::Pool(..) => ErrorId(224),
            Error::Connect(..) => ErrorId(225),
            Error::Migrate(..) => ErrorId(226),
            Error::IncompatibleInstance(..) => ErrorId(227),
            Error::BelowCatalogFloor { .. } => ErrorId(229),
            Error::MigrationHistory(..) => ErrorId(230),
            Error::RestoreDefinition { .. } => ErrorId(231),
            Error::SchemaDump(..) => ErrorId(232),
            Error::TakeoverTimeout { .. } => ErrorId(256),
            Error::RollbackTarget(..) => ErrorId(257),
            Error::DottedInstanceSchema(..) => ErrorId(260),
        }
    }
}

crate::error_code::coded_display!(Error);

impl crate::error_code::Message for Error {
    fn fmt_message(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Config(msg) => write!(f, "invalid trellis configuration: {msg}"),
            Error::BuildPool(err) => write!(f, "failed to build connection pool: {err}"),
            Error::Pool(err) => {
                write!(f, "failed to acquire a connection: ")?;
                write_pool_error(f, err)
            }
            Error::Connect(err) => {
                write!(f, "postgres connection error: ")?;
                write_pg_error(f, err)
            }
            Error::Migrate(err) => {
                write!(f, "failed to apply migrations: {err}")?;
                if permission_denied(self) {
                    write!(
                        f,
                        ": this role cannot create or alter Trellis's tables; a role that can \
                         must run the migrations first (`trellis apply`, or `trellis run` as \
                         that role)"
                    )?;
                }
                Ok(())
            }
            Error::IncompatibleInstance(msg) => write!(f, "refusing to attach: {msg}"),
            Error::BelowCatalogFloor {
                floor,
                this_version,
            } => write!(
                f,
                "refused: the catalog floor is {floor}, the oldest Trellis version that can \
                 read this catalog, and this binary is version {this_version}, so it changes \
                 nothing; run Trellis {floor} or later"
            ),
            Error::MigrationHistory(msg) => write!(f, "refusing to attach: {msg}"),
            Error::RestoreDefinition {
                target, message, ..
            } => write!(
                f,
                "can't restore transform {target} from the schema dump: {message}"
            ),
            Error::SchemaDump(msg) => write!(f, "can't write the schema dump: {msg}"),
            Error::TakeoverTimeout { budget, waiting_on } => write!(
                f,
                "migrate is taking this instance over from a Trellis release before {first} and \
                 didn't finish within its {}s budget ({waiting_on}); it raised the catalog floor \
                 to {first}, so that release's processes stand by and nothing drains until this \
                 version claims the instance: run migrate again, which doesn't wait again for \
                 what has already stood by",
                budget.as_secs(),
                first = crate::takeover::FIRST_CLAIM_RELEASE,
            ),
            Error::RollbackTarget(msg) => write!(f, "refusing to roll back: {msg}"),
            Error::DottedInstanceSchema(schema) => write!(
                f,
                "invalid trellis configuration: instance schema name {schema:?} holds a '.', \
                 which is not supported, since Trellis addresses a table as \
                 '<schema>.<table>'; an instance already under this name can't be upgraded: \
                 run `trellis uninstall` with the release that owns it (this drops its \
                 targets), then migrate under a name without a '.' and define the \
                 transforms again"
            ),
        }
    }
}

/// Whether `err`'s chain carries Postgres's permission refusal (SQLSTATE
/// 42501): the role can't do what `migrate` does.
pub(crate) fn permission_denied(err: &Error) -> bool {
    let mut source: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(current) = source {
        if let Some(db) = current.downcast_ref::<tokio_postgres::Error>()
            && db.code() == Some(&tokio_postgres::error::SqlState::INSUFFICIENT_PRIVILEGE)
        {
            return true;
        }
        source = current.source();
    }
    false
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Config(_) => None,
            Error::BuildPool(err) => Some(err),
            Error::Pool(err) => Some(err),
            Error::Connect(err) => Some(err),
            Error::Migrate(err) => Some(err),
            Error::IncompatibleInstance(_) => None,
            Error::BelowCatalogFloor { .. }
            | Error::MigrationHistory(_)
            | Error::RestoreDefinition { .. }
            | Error::SchemaDump(_)
            | Error::TakeoverTimeout { .. }
            | Error::RollbackTarget(_)
            | Error::DottedInstanceSchema(_) => None,
        }
    }
}

impl From<deadpool_postgres::BuildError> for Error {
    fn from(err: deadpool_postgres::BuildError) -> Self {
        Error::BuildPool(err)
    }
}

impl From<deadpool_postgres::PoolError> for Error {
    fn from(err: deadpool_postgres::PoolError) -> Self {
        Error::Pool(err)
    }
}

impl From<tokio_postgres::Error> for Error {
    fn from(err: tokio_postgres::Error) -> Self {
        Error::Connect(err)
    }
}

impl From<refinery::Error> for Error {
    fn from(err: refinery::Error) -> Self {
        Error::Migrate(err)
    }
}

/// Writes `err`'s message, plus the underlying `DbError` detail if one is
/// attached.
///
/// `tokio_postgres::Error`'s own `Display` prints only its bare error-kind
/// text (e.g. `"db error"`); the actual Postgres message (severity, text,
/// and any `DETAIL`/`HINT`) lives on the `DbError` its `source()` carries.
/// Every `Display` impl in this crate that wraps a `tokio_postgres::Error`
/// needs this.
pub fn write_pg_error(f: &mut fmt::Formatter<'_>, err: &tokio_postgres::Error) -> fmt::Result {
    write!(f, "{err}")?;
    if let Some(db_err) = err.as_db_error() {
        write!(f, ": {db_err}")?;
        // A lock that wasn't granted (a wait that ran out `lock_timeout`, or
        // a `NOWAIT` refused) is an ordinary condition, not a fault, and the
        // server's own text, which already says which of the two it was,
        // doesn't say what to do about it.
        if *db_err.code() == tokio_postgres::error::SqlState::LOCK_NOT_AVAILABLE {
            write!(
                f,
                " (another transaction held a lock this statement needed; retry once that \
                 transaction ends)"
            )?;
        }
    }
    Ok(())
}

/// Writes a failed pool checkout's message, with the server's own text
/// when the server refused the connection or the new connection's session
/// setup.
///
/// `deadpool`'s `PoolError` displays the `tokio_postgres::Error` it carries
/// (`Backend`, or a `post_create` hook's `HookError::Backend`) with `{}`,
/// which reads only "db error" and loses the server's `FATAL` text (no such
/// database or role, a rejected password). The wrapper error types in this
/// crate print a pool checkout's [`Error`] through its `Display`, so this is
/// the one place that text is restored.
fn write_pool_error(f: &mut fmt::Formatter<'_>, err: &deadpool_postgres::PoolError) -> fmt::Result {
    match err {
        deadpool_postgres::PoolError::Backend(err) => {
            write!(f, "Error occurred while creating a new object: ")?;
            write_pg_error(f, err)
        }
        deadpool_postgres::PoolError::PostCreateHook(deadpool_postgres::HookError::Backend(
            err,
        )) => {
            write!(f, "setting up a new connection's session failed: ")?;
            write_pg_error(f, err)
        }
        other => write!(f, "{other}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_error_is_validation() {
        assert_eq!(
            Error::Config("bad dsn".to_string()).code(),
            ErrorCode::Validation
        );
    }

    #[test]
    fn incompatible_instance_is_conflict() {
        assert_eq!(
            Error::IncompatibleInstance("schema already claimed".to_string()).code(),
            ErrorCode::Conflict
        );
    }
}
