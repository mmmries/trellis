//! Trigger capture (ADR-0002, "Capture by statement triggers").
//!
//! A captured table carries four `AFTER … FOR EACH STATEMENT` triggers:
//! insert, update and delete with transition tables, and truncate. Each one
//! appends the statement's changes to the active ring segment inside the
//! writer's own transaction. So a ring row's `row_txid` (the ring's `DEFAULT
//! pg_current_xact_id()`) is the source commit's `xid8`: invariant I0,
//! exact identity, which staging relies on from its first ledger write.
//!
//! What a ring row holds, per-key order and nested writes are
//! `docs/staging-and-claiming/01-capture-by-triggers.md#the-capture-function`;
//! every key, op and image a trigger writes must equal the golden fixture
//! `tests/capture/capture_parity.rs` checks.
//!
//! This module is built in parts:
//!
//! - [`columns`] decides which columns a table's triggers image, from the
//!   catalog.
//! - [`sql`] generates the functions and triggers for one table.
//! - [`install`] installs, widens, narrows and uninstalls them under
//!   `locks::DdlRetry`, and reads back what is installed from the catalog.
//! - [`gate`] is the WAL position an install or widen records, which holds
//!   back the builds that would meet a row the old functions staged.
//! - [`reconcile`] is the staging worker's pass that calls it for every
//!   table, and decides which waiting definitions' builds may start.
//! - [`triggers`] and [`baseline`] record what an install made and what the
//!   read columns looked like, and pause or rebuild the readers of a table
//!   whose capture or columns changed outside Trellis.
//! - [`partitions`] and [`complement`] detect a partitioned source's
//!   maintenance and queue its corrections (ADR-0017).
//! - [`restore`] answers a logical restore of the database.

pub(crate) mod baseline;
pub mod columns;
pub mod complement;
pub(crate) mod gate;
pub mod install;
pub mod partitions;
pub mod reconcile;
pub(crate) mod restore;
pub mod sql;
pub(crate) mod triggers;

use std::fmt;

use crate::error_code::{ErrorId, SharedCondition};

/// Why a table's capture couldn't be brought current.
#[derive(Debug)]
pub enum CaptureError {
    /// The table has no primary key. Trigger capture keys every ring row by
    /// the primary key, so a table without one can't be captured.
    NoPrimaryKey { table: String },
    /// The table doesn't exist.
    UnknownTable { table: String },
    /// A column some reader needs, or a key column the spec names, isn't a
    /// column of the table. A renamed or dropped column lands here while a
    /// definition that isn't paused still reads it, until the reconcile
    /// pass, or the drain on the capture function's marker, pauses that
    /// definition (`staging::schema_change`).
    MissingColumn { table: String, column: String },
    /// A table name that isn't a `schema.table` identity with exactly one
    /// separating `.` (see `intake::qualify`).
    InvalidTableName(String),
    /// Reading the catalog failed.
    Catalog(crate::defs::catalog::CatalogError),
    /// Rebuilding the readers an install commits with, or reading a capture
    /// gate, failed ([`install`], [`gate`]).
    Intake(crate::intake::IntakeError),
    /// A partitioned source's recorded tree (`partition_sources.nodes`) has
    /// a shape this release can't read: a newer release wrote it (ADR-0024
    /// rule 6). The capture pass pauses the source's readers for it and
    /// leaves the record as it is (`partitions::begin`); every other reader
    /// of the record refuses with this rather than read it as no record.
    UnreadableRecord { table: String, error: String },
    /// A catalog read, or the capture DDL, failed. A lock timeout on the
    /// table doesn't land here: once [`install`]'s retries stop at their
    /// deadline, the operation returns [`install::Progress::Waiting`].
    Db(tokio_postgres::Error),
}

impl CaptureError {
    /// This error's stable per-error code, the one its message starts with
    /// ([`ErrorId`]). A variant that wraps another error reports that
    /// error's code.
    pub(crate) fn error_id(&self) -> ErrorId {
        match self {
            CaptureError::NoPrimaryKey { .. } => SharedCondition::NoPrimaryKey.error_id(),
            CaptureError::UnknownTable { .. } => SharedCondition::SourceTableNotFound.error_id(),
            CaptureError::MissingColumn { .. } => ErrorId(261),
            CaptureError::InvalidTableName(_) => SharedCondition::InvalidTableName.error_id(),
            CaptureError::Catalog(e) => e.error_id(),
            CaptureError::Intake(e) => e.error_id(),
            CaptureError::UnreadableRecord { .. } => SharedCondition::CannotRun.error_id(),
            CaptureError::Db(_) => SharedCondition::CaptureDb.error_id(),
        }
    }
}

crate::error_code::coded_display!(CaptureError);

impl crate::error_code::Message for CaptureError {
    fn fmt_message(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CaptureError::NoPrimaryKey { table } => {
                write!(
                    f,
                    "table {table} has no primary key, so it can't be captured"
                )
            }
            CaptureError::UnknownTable { table } => write!(f, "table {table} does not exist"),
            CaptureError::MissingColumn { table, column } => write!(
                f,
                "capture of {table} needs column {column:?}, which the table doesn't have"
            ),
            CaptureError::InvalidTableName(name) => {
                write!(f, "{name:?} is not a schema.table identity")
            }
            CaptureError::UnreadableRecord { table, error } => write!(
                f,
                "the recorded partition tree of {table} (partition_sources.nodes) has a shape \
                 this release can't read, which a newer Trellis release wrote: {error}"
            ),
            CaptureError::Catalog(e) => {
                write!(f, "reading the catalog for capture: {}", e.message())
            }
            CaptureError::Intake(e) => {
                write!(
                    f,
                    "rebuilding or gating the readers of a capture: {}",
                    e.message()
                )
            }
            CaptureError::Db(e) => {
                write!(f, "capture DDL or catalog read failed: ")?;
                crate::error::write_pg_error(f, e)
            }
        }
    }
}

impl std::error::Error for CaptureError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            CaptureError::Catalog(e) => Some(e),
            CaptureError::Intake(e) => Some(e),
            CaptureError::Db(e) => Some(e),
            _ => None,
        }
    }
}

impl From<crate::defs::catalog::CatalogError> for CaptureError {
    fn from(e: crate::defs::catalog::CatalogError) -> Self {
        CaptureError::Catalog(e)
    }
}

impl From<crate::intake::IntakeError> for CaptureError {
    fn from(e: crate::intake::IntakeError) -> Self {
        CaptureError::Intake(e)
    }
}

impl From<tokio_postgres::Error> for CaptureError {
    fn from(e: tokio_postgres::Error) -> Self {
        CaptureError::Db(e)
    }
}
