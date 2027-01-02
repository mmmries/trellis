//! A small, stable set of coarse error categories (ADR-0008) that every
//! error type in this crate reports via a `code()` method, independent of
//! whichever internal enum variant produced the failure. [`ErrorCode`] is the
//! shape a host language matches on once, while the Rust types underneath
//! keep growing variants that fold into one of these. [`ErrorId`] is the
//! stable per-error code.
//!
//! This module depends on nothing else in the crate (only `tokio_postgres`,
//! for [`classify_pg_error`]), so every error type, at any layer, can report
//! a code.

use std::fmt;

/// A coarse category for any error this crate can produce. Deliberately
/// small and expected to grow rarely: a new internal error variant folds
/// into one of these categories rather than adding one.
///
/// `#[non_exhaustive]`: this type is matched on from outside this crate as
/// the taxonomy evolves, so a match on it must tolerate an unrecognized
/// category.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ErrorCode {
    /// Input text failed to parse — a statement of Trellis's grammar,
    /// or previously-persisted text that's expected to re-parse.
    Parse,
    /// Structurally valid input was semantically rejected: type mismatches,
    /// unresolved references, cycles, or a construct this crate doesn't
    /// support.
    Validation,
    /// Reaching or using Postgres failed at the connection/transport/pool
    /// layer, including a pool checkout that waited out
    /// `call_pool_wait_timeout` for a free connection.
    Connectivity,
    /// The operation collides with existing state: a name already declared,
    /// a uniqueness violation, a singleton lock already held, an instance
    /// identity mismatch.
    Conflict,
    /// Something the caller (or a persisted record) named — a table, a
    /// slot, a row — does not exist.
    NotFound,
    /// A wait bounded by a timeout ran out before the condition it waits for
    /// held: the caller's own deadline expired, not a fault. Expected and
    /// retryable: retry with the same or a wider budget, or look at why the
    /// engine is behind. Reported by [`crate::Trellis::await_converged`]
    /// exhausting its `timeout`; by any lock wait that runs out the lock
    /// timeout (`55P03`), which changes nothing and succeeds on a retry once
    /// the other transaction commits ([`crate::Trellis::release_key`], a
    /// column pause or resume, a define, `ALTER` or `DROP TRANSFORM`); and by
    /// any public call running out of its deadline
    /// ([`crate::TrellisError::CallTimeout`]): the server stopped what the
    /// call started and rolled it back. Kept apart from `Internal` so a host
    /// can tell it from a bug. Not every timeout is this: a pool checkout
    /// timing out before the call's deadline is `Connectivity`, and a
    /// Postgres `statement_timeout` that fires before it is classified by
    /// its SQLSTATE like any other server error.
    Timeout,
    /// Another Trellis version owns the instance, so this binary changes
    /// nothing (ADR-0023, version handover): a state-changing call refuses
    /// with this. Expected during a deploy that crosses a version boundary;
    /// retry under the owner's version, or run `migrate` with this one to
    /// claim the instance. The message names this binary's version and the
    /// owner.
    VersionHandover,
    /// This binary's version is below a compatibility floor the database
    /// records (ADR-0024): `migrate`, and every state-changing call of any
    /// handle, refuses a catalog whose floor, the oldest Trellis version that
    /// can read it, is above this binary's version, and `DROP TRANSFORM`
    /// refuses a definition whose floor, the oldest Trellis release that can
    /// run it, is above this binary's release. Not
    /// retryable with this binary: run a version at or above the floor, which
    /// the message names with this binary's own version.
    VersionFloor,
    /// Anything else: engine-internal failures, "should not happen"
    /// invariants, IO failures, and Postgres errors with no more specific
    /// category. The catch-all so a new internal variant always has
    /// somewhere to land without forcing a new category onto this enum.
    Internal,
}

impl ErrorCode {
    /// Every variant, once — the list an embedding binding (ADR-0010) checks
    /// its own explicit code mapping against, since `#[non_exhaustive]` stops
    /// any crate but this one from matching the enum exhaustively.
    pub const ALL: [ErrorCode; 9] = [
        ErrorCode::Parse,
        ErrorCode::Validation,
        ErrorCode::Connectivity,
        ErrorCode::Conflict,
        ErrorCode::NotFound,
        ErrorCode::Timeout,
        ErrorCode::VersionHandover,
        ErrorCode::VersionFloor,
        ErrorCode::Internal,
    ];

    /// A stable, lowercase `snake_case` name for this category — the form a
    /// host language across a future FFI boundary would key off of.
    pub fn as_str(self) -> &'static str {
        match self {
            ErrorCode::Parse => "parse",
            ErrorCode::Validation => "validation",
            ErrorCode::Connectivity => "connectivity",
            ErrorCode::Conflict => "conflict",
            ErrorCode::NotFound => "not_found",
            ErrorCode::Timeout => "timeout",
            ErrorCode::VersionHandover => "version_handover",
            ErrorCode::VersionFloor => "version_floor",
            ErrorCode::Internal => "internal",
        }
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A stable per-error code: `T` and four digits (`T0042`), the thing a person
/// looks up, where [`ErrorCode`] is the category a host branches on.
///
/// Every error variant a caller can see has one, and its message starts with
/// it (`T0042: ...`). A variant that only wraps another error reports the
/// wrapped error's code. Codes are assigned sequentially, never reused or
/// renumbered: changing or removing one is a breaking change, renaming the
/// Rust variant is not.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ErrorId(pub(crate) u16);

impl ErrorId {
    /// The code's number: 42 for `T0042`.
    pub fn number(self) -> u16 {
        self.0
    }
}

impl fmt::Display for ErrorId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "T{:04}", self.0)
    }
}

/// A condition that several error enums report, so it has one code: each
/// variant that means it reports [`SharedCondition::error_id`]. One condition,
/// one code, whichever layer found it. A condition only status text reports,
/// with no error enum of its own, has its code here too.
#[derive(Debug, Clone, Copy)]
pub(crate) enum SharedCondition {
    /// A transform name that names no definition.
    TransformNotFound,
    /// A source table that isn't on the search path.
    SourceTableNotFound,
    /// A type a literal can't be spelled as.
    UnsupportedLiteralType,
    /// A definition, or its source's recorded partition tree, that only a
    /// newer release can read.
    CannotRun,
    /// A source table with no primary key, and no `KEY (...)` for it.
    NoPrimaryKey,
    /// A table name that isn't `schema.table`.
    InvalidTableName,
    /// A database error in capture or the rebuild of a table's readers.
    CaptureDb,
    /// A `NULL` observed in a key column Postgres reads as `NOT NULL`, which
    /// the table's recorded key renders raw.
    NullInNotNullKey,
    /// A key column the table's recorded key renders raw can hold `NULL`
    /// now.
    RawKeyNowNullable,
    /// The role can't re-create a table's capture functions that are out of
    /// date but capture what their readers need: the staging worker reports
    /// it in `maintenance_refusals`, `migrate` in its output, and nothing
    /// waits on it.
    CaptureRefreshRefused,
}

impl SharedCondition {
    /// The code, written as `match` arms, the form `error_code::assigned`'s
    /// test reads.
    pub(crate) fn error_id(self) -> ErrorId {
        match self {
            SharedCondition::SourceTableNotFound => ErrorId(126),
            SharedCondition::TransformNotFound => ErrorId(148),
            SharedCondition::UnsupportedLiteralType => ErrorId(28),
            SharedCondition::CannotRun => ErrorId(152),
            SharedCondition::NoPrimaryKey => ErrorId(113),
            SharedCondition::InvalidTableName => ErrorId(199),
            SharedCondition::CaptureDb => ErrorId(198),
            SharedCondition::NullInNotNullKey => ErrorId(253),
            SharedCondition::RawKeyNowNullable => ErrorId(254),
            SharedCondition::CaptureRefreshRefused => ErrorId(255),
        }
    }
}

/// A coded error's message without its [`ErrorId`] prefix. Its `Display`
/// writes the code and then this; a message that embeds another coded error
/// writes that error's [`Message::message`], so the text carries one code.
pub(crate) trait Message {
    /// Writes the message, without the code.
    fn fmt_message(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result;

    /// The message, without the code, as something to format.
    fn message(&self) -> MessageOf<'_, Self> {
        MessageOf(self)
    }
}

/// [`Message::message`]'s value.
pub(crate) struct MessageOf<'a, E: ?Sized>(&'a E);

impl<E: Message + ?Sized> fmt::Display for MessageOf<'_, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt_message(f)
    }
}

/// Implements `Display` for a coded error as `<ErrorId>: <message>`, from its
/// inherent `error_id()` and its [`Message`].
macro_rules! coded_display {
    ($ty:ty) => {
        impl ::std::fmt::Display for $ty {
            fn fmt(&self, f: &mut ::std::fmt::Formatter<'_>) -> ::std::fmt::Result {
                write!(f, "{}: ", self.error_id())?;
                $crate::error_code::Message::fmt_message(self, f)
            }
        }
    };
}
pub(crate) use coded_display;

/// Test-only: asserts that `$ty::ALL` holds exactly the variants named, and
/// that the names are every variant of `$ty`.
///
/// An exhaustive `match` over `ALL` alone is only a reminder: naming a new
/// variant in the `match` satisfies the compiler while `ALL` still lacks it.
/// Here one list of names feeds both the `match` (which stops compiling until
/// a new variant is named) and the membership check against `ALL` (which
/// then fails until `ALL` has it too).
#[cfg(test)]
macro_rules! assert_all_is_every_variant {
    ($ty:ident: $($variant:ident),+ $(,)?) => {{
        fn exhaustive(value: $ty) {
            match value {
                $($ty::$variant => {})+
            }
        }
        let named = [$($ty::$variant),+];
        for value in named {
            exhaustive(value);
            assert!(
                $ty::ALL.contains(&value),
                "{value:?} is missing from {}::ALL",
                stringify!($ty),
            );
        }
        assert_eq!(
            $ty::ALL.len(),
            named.len(),
            "{}::ALL lists a variant twice",
            stringify!($ty),
        );
    }};
}
#[cfg(test)]
pub(crate) use assert_all_is_every_variant;

/// Classifies a raw `tokio_postgres::Error` for every error variant that
/// wraps one directly. A connection/protocol-level failure
/// ([`tokio_postgres::Error::as_db_error`] is `None`: the call never reached
/// the server) is [`ErrorCode::Connectivity`]. A server-side `DbError` is
/// classified by its `SqlState`: `unique_violation`/`foreign_key_violation`
/// -> [`ErrorCode::Conflict`], `undefined_table` -> [`ErrorCode::NotFound`],
/// `lock_not_available` -> [`ErrorCode::Timeout`], and
/// [`ErrorCode::Internal`] otherwise: most other server-side failures at this
/// crate's call sites are engine bugs, not a condition a caller can act on.
///
/// The exception is the server reporting that the connection itself is gone
/// or unavailable: SQLSTATE class `08` (connection exception),
/// `57P01`/`57P02`/`57P03`/`57P05` (admin shutdown, which is what
/// `pg_terminate_backend` sends; crash shutdown; cannot connect now; the
/// server closing a session past `idle_session_timeout`) and `25P03`/`25P04`
/// (the server closing a session past `idle_in_transaction_session_timeout`
/// or `transaction_timeout`) are [`ErrorCode::Connectivity`]. Otherwise the
/// same fault reads differently depending on whether the server's `FATAL` or
/// the socket close reached the caller first.
pub fn classify_pg_error(err: &tokio_postgres::Error) -> ErrorCode {
    match err.as_db_error() {
        Some(db_err) => classify_sqlstate(db_err.code()),
        None => ErrorCode::Connectivity,
    }
}

/// [`classify_pg_error`]'s mapping for a server-side error's SQLSTATE.
fn classify_sqlstate(code: &tokio_postgres::error::SqlState) -> ErrorCode {
    use tokio_postgres::error::SqlState;

    if code.code().starts_with("08")
        || *code == SqlState::ADMIN_SHUTDOWN
        || *code == SqlState::CRASH_SHUTDOWN
        || *code == SqlState::CANNOT_CONNECT_NOW
        || *code == SqlState::IDLE_SESSION_TIMEOUT
        || *code == SqlState::IDLE_IN_TRANSACTION_SESSION_TIMEOUT
        // `transaction_timeout` (PG 17+); older tokio-postgres has no constant.
        || code.code() == "25P04"
    {
        ErrorCode::Connectivity
    } else if *code == SqlState::UNIQUE_VIOLATION || *code == SqlState::FOREIGN_KEY_VIOLATION {
        ErrorCode::Conflict
    } else if *code == SqlState::UNDEFINED_TABLE {
        ErrorCode::NotFound
    } else if *code == SqlState::LOCK_NOT_AVAILABLE {
        ErrorCode::Timeout
    } else {
        ErrorCode::Internal
    }
}

#[cfg(test)]
mod tests {
    use tokio_postgres::error::SqlState;

    use super::*;

    /// [`ErrorCode::ALL`] is exactly the enum's variants, so a new code can't
    /// skip the bindings' mapping test by being left out of `ALL`. Every
    /// listed code also has its own `as_str` form.
    #[test]
    fn every_variant_is_listed_in_all() {
        assert_all_is_every_variant!(
            ErrorCode: Parse,
            Validation,
            Connectivity,
            Conflict,
            NotFound,
            Timeout,
            VersionHandover,
            VersionFloor,
            Internal,
        );
        let names: std::collections::HashSet<&str> =
            ErrorCode::ALL.iter().map(|code| code.as_str()).collect();
        assert_eq!(names.len(), ErrorCode::ALL.len());
    }

    /// A message starts with its code; a wrapping variant reports the
    /// wrapped error's code, and its context, once.
    #[test]
    fn a_message_starts_with_its_code_once() {
        let leaf = crate::TrellisError::SourceTableNotFound("widgets".to_string());
        assert_eq!(leaf.error_id().to_string(), "T0126");
        assert_eq!(
            leaf.to_string(),
            "T0126: source table \"widgets\" not found on the search path"
        );

        let inner = crate::ParseError::UnterminatedString;
        let wrapped = crate::TrellisError::Catalog(crate::CatalogError::Parse(inner.clone()));
        assert_eq!(wrapped.error_id(), inner.error_id());
        assert_eq!(
            wrapped.to_string(),
            format!(
                "{}: failed to parse transform definition: {}",
                inner.error_id(),
                inner.message()
            )
        );
        assert!(inner.to_string().starts_with("T0002: "), "{inner}");
    }

    /// A variant that carries another error, or the same payload as a
    /// variant of another enum, reports that one code.
    #[test]
    fn one_condition_reports_one_code() {
        let reason = crate::CatalogError::SourceTableNotFound("widgets".to_string());
        let id = reason.error_id();
        let refused = crate::ApplyError::ResumeRefused {
            transform: "totals".to_string(),
            reason: Box::new(reason),
            status: crate::defs::model::TransformStatus::Paused,
        };
        assert_eq!(refused.error_id(), id);
        assert!(
            refused
                .to_string()
                .starts_with(&format!("{id}: 'totals' can't resume: ")),
            "{refused}"
        );

        let seen = crate::NotOwner {
            this_version: "0.4.0".to_string(),
            owner: Some("0.5.0".to_string()),
            by_rollback: false,
            processes: Vec::new(),
            claims_at: None,
            rollback_hold: None,
        };
        let refused = crate::TrellisError::NotOwner(seen);
        assert_eq!(refused.error_id().to_string(), "T0220");

        // Leaves of different enums that mean one condition share its code.
        use crate::{CatalogError, TrellisError, ValidationError};

        let name = || "totals".to_string();
        let not_found = [
            CatalogError::TransformNotFound { transform: name() }.error_id(),
            crate::ApplyError::TransformNotFound { transform: name() }.error_id(),
            TrellisError::TransformNotFound(name()).error_id(),
            crate::SelfCheckError::TargetNotFound(name()).error_id(),
        ];
        assert!(not_found.iter().all(|id| id.to_string() == "T0148"));

        let table = [
            CatalogError::SourceTableNotFound(name()).error_id(),
            TrellisError::SourceTableNotFound(name()).error_id(),
        ];
        assert!(table.iter().all(|id| id.to_string() == "T0126"));

        let literal = [
            crate::ParseError::UnsupportedLiteralType { name: name() }.error_id(),
            ValidationError::UnsupportedLiteralType {
                field: name(),
                value_type: crate::defs::ValueType::Numeric,
            }
            .error_id(),
        ];
        assert!(literal.iter().all(|id| id.to_string() == "T0028"));
    }

    /// The server reporting a dead or unavailable connection is
    /// connectivity, whichever connection it happened to.
    #[test]
    fn connection_loss_sqlstates_classify_as_connectivity() {
        for code in [
            SqlState::ADMIN_SHUTDOWN,
            SqlState::CRASH_SHUTDOWN,
            SqlState::CANNOT_CONNECT_NOW,
            SqlState::IDLE_SESSION_TIMEOUT,
            SqlState::IDLE_IN_TRANSACTION_SESSION_TIMEOUT,
            SqlState::from_code("25P04"),
            SqlState::CONNECTION_EXCEPTION,
            SqlState::CONNECTION_FAILURE,
            SqlState::CONNECTION_DOES_NOT_EXIST,
            SqlState::SQLCLIENT_UNABLE_TO_ESTABLISH_SQLCONNECTION,
            SqlState::PROTOCOL_VIOLATION,
        ] {
            assert_eq!(
                classify_sqlstate(&code),
                ErrorCode::Connectivity,
                "{}",
                code.code()
            );
        }
    }

    #[test]
    fn other_sqlstates_keep_their_classification() {
        assert_eq!(
            classify_sqlstate(&SqlState::UNIQUE_VIOLATION),
            ErrorCode::Conflict
        );
        assert_eq!(
            classify_sqlstate(&SqlState::FOREIGN_KEY_VIOLATION),
            ErrorCode::Conflict
        );
        assert_eq!(
            classify_sqlstate(&SqlState::UNDEFINED_TABLE),
            ErrorCode::NotFound
        );
        // A lock that wasn't granted before `lock_timeout` (or a `NOWAIT`
        // lock that was refused) is an ordinary wait another transaction
        // caused, retryable, like the named lock timeouts.
        assert_eq!(
            classify_sqlstate(&SqlState::LOCK_NOT_AVAILABLE),
            ErrorCode::Timeout
        );
        // Same `57` class as admin shutdown, but a cancelled statement, not a
        // lost connection.
        assert_eq!(
            classify_sqlstate(&SqlState::QUERY_CANCELED),
            ErrorCode::Internal
        );
        assert_eq!(
            classify_sqlstate(&SqlState::SYNTAX_ERROR),
            ErrorCode::Internal
        );
    }
}

#[cfg(test)]
mod assigned;
