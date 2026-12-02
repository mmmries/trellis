//! The staging ring and what drains it (stages 02 to 07 of
//! docs/staging-and-claiming/README.md): the append-only substrate every
//! producer writes into, and the sealing, claiming, apply, build and failure
//! machinery that reads it out. docs/architecture.md maps each module to its
//! concept and catalog tables; the groups below follow the stages.
//!
//! The ring (stages 02 and 03):
//! - [`append`] is the blind append path plus the `RingFull` predicate.
//! - [`session`] is the producer singleton the staging worker must hold.
//! - [`state`] is the segment lifecycle's one legal-transition graph.
//! - [`seal`] is the seal fence, the two-phase seal, the guards,
//!   seal-on-demand and age-gated crash recovery.
//!
//! Claiming (stage 04):
//! - [`mod@claim`] is bucket partitioning and the one-statement claim: the bucket
//!   count decided at seal, the drainer registry as the share denominator.
//! - [`liveness`] keeps a claim alive: the heartbeat daemon, release-on-error,
//!   reclaim-on-TTL and the consecutive-fence-miss backoff.
//! - [`fold`] is the claim-time fold: a sealed batch's fenced window collapsed
//!   to one record per key.
//! - `page` is where an oversized share's pages come from: the page-source
//!   interface and the `drain_cursor` read-back. `keyset` matches a batch of
//!   keys through the key's index for the statements that need it.
//!
//! Apply (stage 05):
//! - [`apply`] is the drain: claim, then fold, compute, and apply ∪
//!   mark-drained per page, with the version fence and downstream propagation.
//!   It settles a page's 1-1 targets on `one_to_one_ledger` (with `ledger`,
//!   the statements the writers share, and `one_to_one_render`, a definition's
//!   fields as SQL), its aggregates on `group_basis`, and its `JOIN` and 1-1
//!   `JOIN` targets on `join` and `join_one_to_one`.
//! - `target_mutations` is the one seam every write to a target goes through,
//!   which stages it for the target's readers.
//!
//! Builds:
//! - [`build`] is the scheduled build: the plan job, a 1-1 target's chunks,
//!   an aggregate's or a `JOIN`'s structure writes, and the build fence. A 1-1
//!   `JOIN`'s build, `b`-change fan-out and held rows are in
//!   `join_one_to_one`.
//! - [`partition_correction`] is the correction engine for aggregates and
//!   `JOIN` targets over a partitioned source.
//!
//! Cleanup, failures and convergence (stages 06 and 07):
//! - [`retire`] frees a `drained` segment's ring slot once nobody can still
//!   need it, and collects tombstones and zero groups.
//! - [`quarantine`] is isolate, evict, park, release: failure classification,
//!   per-key isolation and eviction, parked work as the source of truth for an
//!   excluded key's later healthy changes, operator-driven release, and the
//!   one sanctioned exception to immutability (a dropped source table's
//!   purge).
//! - `halt` is what a halting failure parks: every definition it reaches, so
//!   the rest of the drain's page commits. `holdup` records a page the drain
//!   keeps failing on while charging no key and pausing nothing.
//! - `schema_change` is the drain's barrier for a capture function's
//!   `schema_changed` marker, and the pauses of readers of a changed table;
//!   `drift_memo` is the pass's memo of which typed copies it found current,
//!   and `pause_message` the message of a paused definition.
//! - [`converge`] is the read-your-writes predicate (`await_converged`).
//! - [`worker_registry`] is the worker-level liveness registry: one row per
//!   live process, independent of whether it holds a claim, behind
//!   [`crate::app::Trellis::has_live_drain_workers`] and the version handover.
//!
//! `self_check` and status:
//! - [`self_check`] is the production recompute audit (ADR-0013): a read-only,
//!   keyset-bounded comparison of a target against an independently-rendered
//!   Postgres recompute, with `self_check_groups`, `self_check_joins` and
//!   `self_check_join_one_to_one` for each target shape, and `self_check_keyset`
//!   and `self_check_ring` for its paging and its unapplied ring rows.
//!   [`self_check_job`] is the background job around it that
//!   [`crate::app::Trellis::self_check`] starts. [`capture_audit`] is the
//!   check of every captured table's triggers, functions and privileges it
//!   runs first.
//! - `status_gauges`, `ring_gauges`, `join_status` and `join_one_to_one_status`
//!   are the gauges and status fields read on the staging worker's pass.
//! - [`error`] is this module's error type; `golden_sql`, `keyset_golden` and
//!   `interleave` are test support.
//!
//! What this module does *not* do: capture (stage 01, [`crate::capture`]); see
//! docs/staging-and-claiming/02-the-staging-ring.md,
//! docs/staging-and-claiming/03-sealing-and-the-fence.md,
//! docs/staging-and-claiming/04-claiming-and-the-fold.md, and
//! docs/staging-and-claiming/05-apply-and-exactly-once-deltas.md for exactly
//! where each stage's boundary sits.

pub mod append;
pub mod apply;
pub mod build;
pub mod capture_audit;
pub mod claim;
pub mod converge;
pub(crate) mod drift_memo;
pub mod error;
pub mod fold;
#[cfg(test)]
pub(crate) mod golden_sql;
pub(crate) mod group_basis;
pub(crate) mod halt;
pub(crate) mod holdup;
#[cfg(any(test, feature = "test-util"))]
pub mod interleave;
pub(crate) mod join;
pub(crate) mod join_one_to_one;
mod keyset;
#[cfg(test)]
mod keyset_golden;
#[cfg(any(test, feature = "internals"))]
pub use join_one_to_one::diverging_keys as one_to_one_join_diverging_keys;
#[cfg(any(test, feature = "internals"))]
pub use join_one_to_one::explain_target_write as one_to_one_join_explain_target_write;
#[cfg(any(test, feature = "internals"))]
pub use join_one_to_one::fan_out::FanOutStep as OneToOneJoinFanOutStep;
#[cfg(all(any(test, feature = "test-util"), any(test, feature = "internals")))]
pub use join_one_to_one::fan_out::run_pending as one_to_one_join_run_pending_fan_outs;
#[cfg(any(test, feature = "internals"))]
pub use join_one_to_one::fan_out::step as one_to_one_join_fan_out_step;
pub(crate) mod join_one_to_one_status;
pub(crate) mod join_status;
pub(crate) mod ledger;
pub mod liveness;
pub(crate) mod null_key;
pub(crate) mod one_to_one_ledger;
pub(crate) mod one_to_one_render;
pub(crate) mod page;
pub mod partition_correction;
pub(crate) mod pause_message;
pub mod quarantine;
pub mod retire;
pub(crate) mod ring_gauges;
pub(crate) mod schema_change;
pub mod seal;
pub mod self_check;
mod self_check_groups;
pub mod self_check_job;
mod self_check_join_one_to_one;
/// A 1-1 `JOIN` definition's hidden state under one snapshot, for the
/// generative suite's in-run invariant (#1709).
#[cfg(any(test, feature = "test-util"))]
pub use self_check_join_one_to_one::snapshot as one_to_one_join_snapshot;
mod self_check_joins;
mod self_check_keyset;
mod self_check_ring;
pub mod session;
pub mod state;
pub(crate) mod status_gauges;
pub(crate) mod target_mutations;
pub mod worker_registry;

/// The source columns one reader reads of a ring image, each with its
/// current type (`format_type`), sorted by name: the reader's columns and the
/// source key. Every read of an image as a source row goes through
/// [`Self::sql`], `jsonb_to_record` over these columns alone. A ring image
/// holds only the columns some reader of its table reads, at the type each
/// had when captured, so no read parses the whole row: a column no reader
/// reads is never filled (a `NOT NULL` domain would refuse its `NULL`,
/// #2333), and one retyped since is parsed only by its own readers, which
/// pause on the retype (#2313). A key the image lacks reads as `NULL`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ImageColumns(Vec<(String, String)>);

impl ImageColumns {
    /// The current types of `names` in `source_row` (quoted, qualified).
    /// A name the source no longer has is left out, as a populated row type
    /// would lack it.
    pub(crate) async fn read<'a>(
        client: &impl tokio_postgres::GenericClient,
        source_row: &str,
        names: impl IntoIterator<Item = &'a str>,
    ) -> Result<Self, tokio_postgres::Error> {
        let names: Vec<&str> = names.into_iter().collect();
        let rows = client
            .query(
                "select a.attname::text, pg_catalog.format_type(a.atttypid, a.atttypmod) \
                 from pg_catalog.pg_attribute a \
                 where a.attrelid = $1::text::regclass and a.attnum > 0 \
                   and not a.attisdropped and a.attname = any($2::text[]) \
                 order by a.attname::text",
                &[&source_row, &names],
            )
            .await?;
        Ok(Self(rows.iter().map(|r| (r.get(0), r.get(1))).collect()))
    }

    /// `names` as `integer` columns, for SQL built with no database.
    #[cfg(test)]
    pub(crate) fn integers<'a>(names: impl IntoIterator<Item = &'a str>) -> Self {
        let names: std::collections::BTreeSet<&str> = names.into_iter().collect();
        Self(
            names
                .into_iter()
                .map(|n| (n.to_string(), "integer".to_string()))
                .collect(),
        )
    }

    /// `jsonb_to_record(<image>) as <alias>(<column> <type>, ...)`: the jsonb
    /// `image` read as a row `alias` of these columns.
    pub(crate) fn sql(&self, image: &str, alias: &str) -> String {
        let list: Vec<String> = self
            .0
            .iter()
            .map(|(name, ty)| format!("{} {ty}", crate::pool::quote_ident(name)))
            .collect();
        format!("jsonb_to_record({image}) as {alias}({})", list.join(", "))
    }

    /// The columns read through `alias`, as a select list: what a union of
    /// source rows with images selects on both sides.
    pub(crate) fn select(&self, alias: &str) -> String {
        self.0
            .iter()
            .map(|(name, _)| format!("{alias}.{}", crate::pool::quote_ident(name)))
            .collect::<Vec<_>>()
            .join(", ")
    }
}

// This module is tier 3 (`pub(crate)`, ADR-0012), so these flattened
// re-exports are a convenience for the engine itself and for the two gated
// doors onto it — see `crate::dev` and `Cargo.toml`'s `internals` feature.
// Names the engine does not use are split out below and compiled only behind
// those gates, which is what keeps a plain `cargo build` free of
// `unused_imports` rather than an `allow`.
#[cfg(any(test, feature = "internals"))]
pub use append::{CdcOp, StagedChange, append};
#[cfg(any(test, feature = "internals"))]
pub use apply::drain_many;
pub use apply::{
    ApplyError, DEFAULT_DRAIN_BATCH_CAP, drain_many_with_cap, next_claimable_segments,
};
pub use claim::{
    DEFAULT_DRAINER_WINDOW, claim, count_live_drainers, reclaim_stale_drainers, register_drainers,
};
#[cfg(any(test, feature = "internals"))]
pub use drift_memo::backing_checks as key_backing_checks;
#[cfg(any(test, feature = "internals"))]
pub use drift_memo::checks as drift_checks;
#[cfg(any(test, feature = "internals"))]
pub use drift_memo::key_checks as unique_key_checks;
#[cfg(any(test, feature = "internals"))]
pub use drift_memo::{probe_index_checks, set_extreme_index_grace};
pub use error::StagingError;
pub use liveness::{
    DEFAULT_RECLAIM_TTL, HeartbeatDaemon, HeartbeatDaemonConfig, reclaim_stale, release_segments,
};
#[cfg(any(test, feature = "internals"))]
pub use one_to_one_ledger::explain_page as explain_one_to_one_ledger_page;
#[cfg(any(test, feature = "internals"))]
pub use pause_message::refreshes as pause_message_refreshes;
pub use retire::{collect_tombstones, retire_drained_segments};
pub use seal::{SealConfig, recover_stuck_seals, seal_if_active_nonempty};
// `self_check`'s non-error types are reached through `lib.rs`'s own
// crate-root re-export (`Divergence`/`SelfCheckMode`/etc. traffic in
// `Trellis::self_check`'s public signature, tier 2 per ADR-0012), which
// hops through this flat name — so, unlike most of this tier, this one has
// an always-on external consumer even though the engine itself only ever
// reaches these through the qualified `self_check::` path (see `app.rs`).
// `SelfCheckError` (the `TrellisError::SelfCheck` payload) is deliberately
// left out here: `lib.rs` reaches it via the qualified
// `staging::self_check::SelfCheckError`, matching `ApplyError`/
// `StagingError`'s own error-type precedent, so this flat re-export would
// be unused.
pub use capture_audit::CaptureFault;
pub use holdup::DrainFailure;
pub use join_one_to_one_status::{FanOutWarning, OneToOneBuildStep};
pub use join_status::{
    HiddenTableSize, JoinBuildStep, JoinSide, JoinSidePart, JoinStatus, PartialsWarning,
};
pub use partition_correction::CorrectingNode;
pub use quarantine::HeldKeys;
pub use self_check::{Divergence, SelfCheckMode, SelfCheckOutcome};
pub use self_check_job::{SelfCheckJob, SelfCheckJobState, SelfCheckReport};
pub use session::ProducerSession;
pub(crate) use worker_registry::RECORD_OWNER_SEEN_SQL;
pub use worker_registry::{
    Registration, clear_staging, deregister_worker, reclaim_stale_workers, register_worker,
};

// Reached from `crate::dev` (ADR-0012's sanctioned exception) by
// `generative`'s backend drivers.
#[cfg(any(test, feature = "test-util"))]
pub use converge::{await_converged, has_pending, watermark_token};
#[cfg(any(test, feature = "test-util"))]
pub use seal::{seal_phase1, seal_phase2};

// Reached only by this crate's own `tests/` targets, through the `internals`
// feature (ADR-0012; see `Cargo.toml`). Not part of `dev`.
#[cfg(any(test, feature = "internals"))]
pub use append::{
    RING_SIZE, SCHEMA_CHANGED_SENTINEL_KEY, TRUNCATE_SENTINEL_KEY, active_ring_slot,
    ring_slot_is_free,
};
#[cfg(any(test, feature = "internals"))]
pub use apply::next_claimable_segment;
#[cfg(any(test, feature = "internals"))]
pub use apply::{
    ApplyOutcome, ApplyPlan, DrainHooks, MAX_HOP_GEN, ManyApplyOutcome, drain_many_with_hooks,
    drain_once,
};
#[cfg(any(test, feature = "internals"))]
pub use claim::{MIN_ROWS_TO_SPLIT, SEG_BUCKETS};
#[cfg(any(test, feature = "internals"))]
pub use converge::{converged_through, pending_count};
#[cfg(any(test, feature = "internals"))]
pub use fold::{BucketFilter, FoldedChange, LastChange, PageKey, fold, merge_folded_changes};
#[cfg(any(test, feature = "internals"))]
pub use halt::halt_closure;
#[cfg(any(test, feature = "internals"))]
pub use liveness::{FENCE_MISS_INITIAL_DELAY, FENCE_MISS_MAX_DELAY, FenceMissBackoff};
#[cfg(any(test, feature = "internals"))]
pub use quarantine::{
    ChargedKey, DEFAULT_DEATH_THRESHOLD, FailureClass, HaltingStopStats, IsolationOutcome,
    classify, halting_stop_stats, isolate_and_evict, purge_dropped_table, record_halting_stop,
    release_key,
};
#[cfg(any(test, feature = "internals"))]
pub use seal::{
    SEAL_GATE_WAIT, SealOutcome, fenced_rows, seal_phase1_retrying, seal_phase1_waiting,
    seal_phase1_within, xid_holders,
};
#[cfg(any(test, feature = "internals"))]
pub use session::producer_singleton_lock_key;
#[cfg(any(test, feature = "internals"))]
pub use state::SegmentState;
#[cfg(any(test, feature = "internals"))]
pub use target_mutations::TargetMutations;
#[cfg(any(test, feature = "internals"))]
pub use worker_registry::has_live_workers;
