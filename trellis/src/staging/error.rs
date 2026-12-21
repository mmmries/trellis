//! Errors the staging ring's append path and session guards can produce.
//!
//! A staging-local enum, plain `Display` + `std::error::Error`, no
//! `thiserror`/`anyhow`, matching [`crate::error::Error`]'s convention. It
//! composes with the crate's error via `From`.

use std::fmt;
use std::time::Duration;

use tokio_postgres::types::PgLsn;

use crate::error_code::{self, ErrorCode, ErrorId};

/// Failure modes specific to the staging ring: resolving the
/// active ring slot, appending, and the producer singleton.
#[derive(Debug)]
#[non_exhaustive]
pub enum StagingError {
    /// `segment_pointer` or its `ring_slot_mirror` sequence named a
    /// `ring_slot` outside `0..RING_SIZE` (`-1`: the mirror read NULL).
    /// Should never happen — only this module writes either — but resolving
    /// it into a table name is checked and typed rather than assumed.
    InvalidRingSlot(i16),
    /// A second producer session tried to start while another holds the
    /// singleton lock. Two concurrent producers would double-append every
    /// change. The background client treats it as "stand by" and never
    /// returns it from a connect; it surfaces only to callers that open a
    /// `ProducerSession` themselves.
    ProducerAlreadyRunning,
    /// Rotation is deferred: the next ring slot isn't retired yet, even after
    /// one retirement pass (`super::seal::rotate_if_due`). Nothing is
    /// refused; the maintenance loop reports it once it persists.
    RingFull { ring_slot: i16 },
    /// Another worker's `state = 'active'` update won the race; this
    /// worker's matched zero rows. Back off — the ring already advanced.
    Raced,
    /// A window read of batch `seg_seq` needs batch `missing`'s fence, and it
    /// isn't there: the batch itself is unfenced, its predecessor is, or the
    /// predecessor's registry row is gone while an older row is still live.
    /// Guessing admit-all or the empty snapshot would apply rows twice or
    /// never; failing loud stalls the batch instead. See
    /// docs/staging-and-claiming/03-sealing-and-the-fence.md#the-fence.
    MissingFence { seg_seq: i64, missing: i64 },
    /// `super::converge::await_converged` exhausted its timeout budget
    /// without `converged_through(token)` ever returning true. Named rather
    /// than a generic "values not stabilizing" message
    /// (docs/staging-and-claiming/07-convergence-and-await.md#what-the-await-waits-for):
    /// that framing implies a schema cycle, which is not what
    /// this is — it just means the token hasn't cleared yet, and the caller
    /// should widen its budget or investigate the drain, not the schema.
    ConvergenceTimeout { token: PgLsn, waited: Duration },
    /// A `super::session::ProducerSession`'s DSN didn't parse. Carries
    /// the [`crate::error::Error::Config`] from `crate::config::parse_dsn`,
    /// whose fixed message quotes none of the DSN.
    Config(crate::error::Error),
    /// A direct Postgres protocol/query error.
    Db(tokio_postgres::Error),
}

impl StagingError {
    /// This error's stable, coarse [`ErrorCode`] category (`docs/decisions/0008-public-api-design.md`,
    /// decision 3). [`StagingError::ProducerAlreadyRunning`] is the one
    /// variant that's a genuine collision with existing state (a singleton
    /// lock already held) -> [`ErrorCode::Conflict`], and
    /// [`StagingError::ConvergenceTimeout`] is the caller's own deadline
    /// expiring -> [`ErrorCode::Timeout`], an expected, retryable outcome a
    /// host must be able to tell apart from a bug. Everything
    /// else here is either an internal ring-mechanics condition (a race
    /// lost, a deferred rotation, a missing fence, an invalid slot
    /// index) that a caller can't act on any differently than
    /// "internal failure, maybe retry", or a Postgres error classified
    /// generically.
    pub fn code(&self) -> ErrorCode {
        match self {
            StagingError::ProducerAlreadyRunning => ErrorCode::Conflict,
            StagingError::InvalidRingSlot(_)
            | StagingError::RingFull { .. }
            | StagingError::Raced
            | StagingError::MissingFence { .. } => ErrorCode::Internal,
            StagingError::ConvergenceTimeout { .. } => ErrorCode::Timeout,
            StagingError::Config(err) => err.code(),
            StagingError::Db(err) => error_code::classify_pg_error(err),
        }
    }

    /// This error's stable per-error code, the one its message starts with
    /// ([`ErrorId`]). A variant that wraps another error reports that
    /// error's code.
    pub fn error_id(&self) -> ErrorId {
        match self {
            StagingError::InvalidRingSlot(..) => ErrorId(183),
            StagingError::ProducerAlreadyRunning => ErrorId(184),
            StagingError::RingFull { .. } => ErrorId(185),
            StagingError::Raced => ErrorId(187),
            StagingError::ConvergenceTimeout { .. } => ErrorId(189),
            StagingError::Config(err) => err.error_id(),
            StagingError::Db(..) => ErrorId(190),
            StagingError::MissingFence { .. } => ErrorId(258),
        }
    }
}

crate::error_code::coded_display!(StagingError);

impl crate::error_code::Message for StagingError {
    fn fmt_message(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StagingError::InvalidRingSlot(slot) => {
                write!(f, "ring slot {slot} is outside the valid range")
            }
            StagingError::ProducerAlreadyRunning => write!(
                f,
                "another producer session already holds the singleton advisory lock"
            ),
            StagingError::RingFull { ring_slot } => write!(
                f,
                "ring slot {ring_slot} is not yet retired; rotation into it waits, and the \
                 active slot grows meanwhile"
            ),
            StagingError::Raced => write!(
                f,
                "another worker sealed this active segment first; back off and retry"
            ),
            StagingError::MissingFence { seg_seq, missing } => write!(
                f,
                "segment {seg_seq}'s window needs segment {missing}'s fence, which is not \
                 there; refusing to read it rather than guess"
            ),
            StagingError::ConvergenceTimeout { token, waited } => write!(
                f,
                "convergence through {token} was not reached after waiting {waited:?}"
            ),
            StagingError::Config(err) => err.fmt_message(f),
            StagingError::Db(err) => {
                write!(f, "staging ring database error: ")?;
                crate::error::write_pg_error(f, err)
            }
        }
    }
}

impl std::error::Error for StagingError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            StagingError::Config(err) => Some(err),
            StagingError::Db(err) => Some(err),
            _ => None,
        }
    }
}

impl From<tokio_postgres::Error> for StagingError {
    fn from(err: tokio_postgres::Error) -> Self {
        StagingError::Db(err)
    }
}

/// For `crate::pool::connect_dedicated`'s error: a connection failure
/// stays [`StagingError::Db`], anything else (a DSN that doesn't parse) is
/// [`StagingError::Config`].
impl From<crate::error::Error> for StagingError {
    fn from(err: crate::error::Error) -> Self {
        match err {
            crate::error::Error::Connect(err) => StagingError::Db(err),
            other => StagingError::Config(other),
        }
    }
}
