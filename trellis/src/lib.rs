//! Trellis engine: a declarative API for creating incrementally maintained
//! data transformations in PostgreSQL.
//!
//! [`Trellis`] is the embedder's entry point — one facade covering the
//! whole lifecycle: apply migrations, register transform definitions, list
//! them, request backfills, and run the live pipeline. [`Client`] is the
//! runtime it starts, public for embedders that want to drive it directly.
//! [`BlockingTrellis`] wraps the same facade for callers that can't assume a
//! `tokio` runtime on their own thread (the FFI bindings). Those three are
//! the only front doors (tier 1 of ADR-0012).
//!
//! Every public name is re-exported at the crate root; the modules that
//! define them are private (`otel`, behind the `otlp` feature, is the one
//! public module). Tier 2 is the small set of composable primitives an
//! embedder may reach for directly:
//!
//! - [`Config`] resolves from CLI args + environment (`Config::resolve`) or
//!   from a DSN.
//! - [`migrate()`] applies Trellis's embedded SQL migrations, after checking
//!   that the configured schema is safe to attach to
//!   (`docs/instance-identity.md`).
//! - [`ErrorCode`] is a small, stable taxonomy every error type in this
//!   crate reports via a `code()` method (ADR-0008).
//! - [`statement_kind`] names which form a statement is ([`StatementKind`])
//!   without applying it, using `apply`'s own parser.
//! - [`target_select_sql`] renders a stored definition as the `SELECT` that
//!   computes its whole target, for a test that runs with Trellis off.
//! - [`Metrics`] is the in-process metrics registry and its Prometheus text
//!   exposition ([`Trellis::metrics`]); see `docs/observability.md`.
//! - Logs and traces flow through the plain `tracing` facade. `otel` (behind
//!   the optional `otlp` Cargo feature) is the OTLP export layer an embedder
//!   can add to their own subscriber.
//!
//! Trellis's connection pool is not among them: an embedder reads targets and
//! its own tables on its own connections, schema-qualifying target names
//! (`docs/embedding.md`).
//!
//! The engine (tier 3: `defs`, `capture`, `intake`, `staging` and everything
//! beneath them) is `pub(crate)`: machinery the facade composes, not API.
//!
//! Trellis maintains target tables incrementally from source tables. A
//! definition is a 1-1 transform (one target row per source row), an
//! aggregate (`GROUP BY` with invertible functions), or a `JOIN` transform;
//! `docs/transforms.md` is the grammar reference. Triggers on each source
//! table stage every change into a durable ring in its writer's transaction;
//! application workers claim sealed segments, fold them, and apply them to
//! the targets exactly once. A definition that can no longer be maintained
//! correctly is stopped with a reason rather than left to drift, and rows a
//! transform cannot produce are quarantined (`docs/operations.md`).
//! `docs/data-flow.md` describes the pipeline, and
//! `docs/known-correctness-gaps.md` lists the ways a target can go stale or
//! wrong without Trellis repairing it.

// Tier 1 (the facade) and tier 2 (composable primitives) — see ADR-0012.
#[cfg(not(feature = "internals"))]
mod app;
#[cfg(feature = "internals")]
pub mod app;
#[cfg(not(feature = "internals"))]
mod blocking;
#[cfg(feature = "internals")]
pub mod blocking;
pub(crate) mod catalog_floor;
#[cfg(not(feature = "internals"))]
mod client;
#[cfg(feature = "internals")]
pub mod client;
pub(crate) mod clock;
#[cfg(not(feature = "internals"))]
mod config;
#[cfg(feature = "internals")]
pub mod config;
pub(crate) mod deadline;
#[cfg(not(feature = "internals"))]
pub(crate) mod dump;
#[cfg(feature = "internals")]
pub mod dump;
#[cfg(not(feature = "internals"))]
mod error;
#[cfg(feature = "internals")]
pub mod error;
#[cfg(not(feature = "internals"))]
mod error_code;
#[cfg(feature = "internals")]
pub mod error_code;
#[cfg(not(feature = "internals"))]
mod float;
#[cfg(feature = "internals")]
pub mod float;
#[cfg(not(feature = "internals"))]
pub(crate) mod handover;
#[cfg(feature = "internals")]
pub mod handover;
#[cfg(not(feature = "internals"))]
mod identity;
#[cfg(feature = "internals")]
pub mod identity;
pub(crate) mod instance_log;
#[cfg(not(feature = "internals"))]
mod integer;
#[cfg(feature = "internals")]
pub mod integer;
pub(crate) mod leave;
#[cfg(not(feature = "internals"))]
mod metrics;
#[cfg(feature = "internals")]
pub mod metrics;
#[cfg(not(feature = "internals"))]
mod migrate;
#[cfg(feature = "internals")]
pub mod migrate;
#[cfg(feature = "otlp")]
pub mod otel;
#[cfg(not(feature = "internals"))]
mod pool;
#[cfg(feature = "internals")]
pub mod pool;
pub(crate) mod refused_steps;
pub(crate) mod release_version;
pub(crate) mod takeover;
pub(crate) mod tls;

// Tier 3 (the engine) — see ADR-0012. Crate-private: the curated crate-root
// re-exports below are the boundary.
//
// `internals` (off by default, never on a production dependency edge) opens
// them back up for this crate's *own* `tests/` targets, which are separate
// compilation units and so cannot see `pub(crate)` — see `Cargo.toml`. It is
// not API; see `dev` below for the sibling crates' curated surface.
//
// `capture` generates the statement triggers that append
// source changes to the ring inside the writer's transaction (ADR-0002).
#[cfg(not(feature = "internals"))]
pub(crate) mod capture;
#[cfg(feature = "internals")]
pub mod capture;
#[cfg(not(feature = "internals"))]
pub(crate) mod defs;
#[cfg(feature = "internals")]
pub mod defs;
#[cfg(not(feature = "internals"))]
pub(crate) mod intake;
#[cfg(feature = "internals")]
pub mod intake;
#[cfg(not(feature = "internals"))]
pub(crate) mod staging;
#[cfg(feature = "internals")]
pub mod staging;
// `fence` begins every transaction Trellis opens, and fences each write
// transaction on the instance's owner (ADR-0023).
#[cfg(not(feature = "internals"))]
pub(crate) mod fence;
#[cfg(feature = "internals")]
pub mod fence;
// `locks` holds the lock discipline every tier-3 module shares
// (ADR-0002 invariants I6 and I7): the session `lock_timeout` bound and the
// user-table DDL retry loop.
#[cfg(not(feature = "internals"))]
pub(crate) mod locks;
#[cfg(feature = "internals")]
pub mod locks;
// `temporal` sits with tier 3 rather than beside `float`/`integer` in tier 2
// because its public signatures name `defs::pg_type::PgType`, which is
// crate-private above.
#[cfg(not(feature = "internals"))]
pub(crate) mod temporal;
#[cfg(feature = "internals")]
pub mod temporal;
// `netaddr` sits here for the same reason `temporal` does.
#[cfg(not(feature = "internals"))]
pub(crate) mod netaddr;
#[cfg(feature = "internals")]
pub mod netaddr;
// `jsonb` sits here for the same reason `temporal` does.
#[cfg(not(feature = "internals"))]
pub(crate) mod jsonb;
#[cfg(feature = "internals")]
pub mod jsonb;

#[cfg(any(test, feature = "test-util"))]
pub mod dev;
// Planted ordering bugs, armed per process by an env var.
// Test-only, like `dev`; reached from other crates through `dev::plant`.
#[cfg(any(test, feature = "test-util"))]
pub(crate) mod plant;

// --- Tier 1: the facade ---------------------------------------------------
pub use app::{
    Applied, BackfillFailure, BuildWait, CaptureFailure, CaptureFailureKind, CaptureWait,
    DefinitionStatus, DefinitionSummary, PoisonEntry, PoisonSample, QuarantineEntry,
    QuarantineState, QuarantineTarget, Trellis, TrellisError, TrellisOptions,
};
pub use blocking::{BlockingTrellis, PendingCall, Shutdown};
pub use catalog_floor::BelowCatalogFloor;
pub use client::{Client, ClientError, ClientOptions};
pub use refused_steps::RefusedStep;

// --- Tier 2: composable primitives ----------------------------------------
pub use config::Config;
pub use dump::SchemaDump;
pub use error::Error;
pub use error_code::{ErrorCode, ErrorId};
pub use handover::{MigrationsPending, NotOwner, OtherProcess};
pub use leave::{LeavePlan, LeftDefinition};
pub use metrics::Metrics;
pub use migrate::{Migrated, migrate};
#[cfg(feature = "otlp")]
pub use otel::OtelError;
pub use staging::quarantine::HeldKeyRetry;
pub use staging::{
    CaptureFault, CorrectingNode, Divergence, DrainFailure, FanOutWarning, HeldKeys,
    HiddenTableSize, JoinBuildStep, JoinSide, JoinSidePart, JoinStatus, OneToOneBuildStep,
    PartialsWarning, PendingFanOut, RingStatus, RingWarning, SelfCheckJob, SelfCheckJobState,
    SelfCheckMode, SelfCheckOutcome, SelfCheckReport,
};

// --- Tier 2: the error types the public errors wrap -----------------------
// Re-exported here even though they originate in `pub(crate)` modules, so an
// embedder handed an `Error` can name and match its variants. Some variants
// carry engine types an embedder can't name; the error contract is `code()`
// and `Display` (ADR-0010 decision 4), not the payloads.
pub use defs::catalog::CatalogError;
pub use defs::ddl::DdlError;
pub use defs::error::ParseError;
pub use defs::source_index::{ExtremeIndexGap, IndexRole, SourceIndexGap};
pub use defs::validate::ValidationError;
pub use intake::error::IntakeError;
pub use staging::apply::ApplyError;
pub use staging::error::StagingError;
pub use staging::self_check::SelfCheckError;

// --- Tier 2: the types tier-1/tier-2 signatures traffic in ----------------
// Compiler-forced: a `pub fn` on the facade that returns or accepts one of
// these would otherwise expose an unnameable type.
pub use defs::TransformStatus;
// `watermark_token`/`await_converged`'s token, so an embedder names it
// without its own (version-locked) `tokio-postgres` dependency.
pub use tokio_postgres::types::PgLsn;

// --- Tier 2: statement classification -------------------------------------
// Pure on the text, so an embedder can refuse the wrong statement form before
// handing it to `apply`. It is `apply`'s own parser, not a copy
// of its dispatch rule.
pub use defs::{StatementKind, statement_kind};

// --- Tier 2: a definition's whole-target SELECT ---------------------------
// Pure on the text, like `statement_kind`: what a test with Trellis off fills
// a target with. It is the engine's own rendering of the definition, not a
// second implementation in a binding.
pub use defs::oracle::target_select_sql;
