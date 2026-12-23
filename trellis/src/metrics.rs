//! An internal facade over the `metrics`/`metrics-exporter-prometheus`
//! in-process registry (ADR-0009).
//!
//! Call sites elsewhere in this crate record through the plain functions
//! below rather than the `metrics` crate's own macros, so the recording
//! backend stays contained to this module. [`Metrics::render_prometheus`]
//! exposes the registry as Prometheus text. Cross-process aggregation is
//! left to Prometheus
//! (`docs/observability.md#retention-left-to-prometheus-not-trellis`).
//!
//! ## One label on every series
//!
//! Several [`crate::app::Trellis`] handles can share a process, so every
//! series carries `trellis_instance="<database>/<schema>"`, the same value
//! every log event of that instance carries (`crate::instance_log::name_of`).
//! The recording functions below take no instance argument: they read the
//! instance the calling code runs under (`crate::instance_log::current`), the
//! scope each handle already sets for its log events. Code outside any handle
//! (a test calling an engine function directly) records under `unknown`. The
//! label is `trellis_instance`, not `instance`, because Prometheus attaches
//! its own `instance` label (the scrape target) and renames a clash to
//! `exported_instance`.
//!
//! ## A stopped instance's series
//!
//! The registry is process-wide, so a stopped handle's series stay in it. Its
//! counters and histograms stay flat, and their rate is 0. Its gauges would
//! keep their last value, so the recorder drops a gauge that has not been set
//! for [`GAUGE_IDLE_TIMEOUT`], and a running instance sets every gauge it owns
//! on each tick of [`refresh_instance_gauges`]. `trellis_instance_up` says
//! which instances run: see [`RunningInstance`].
//!
//! ## Recorder installation
//!
//! The `metrics` macros record against the process's *global*
//! [`metrics::Recorder`]: one registry per process, not one per
//! [`crate::app::Trellis`]. [`ensure_installed`] lazily builds a
//! [`metrics_exporter_prometheus::PrometheusRecorder`] (recorder + text
//! encoder only: the exporter's Hyper-listener feature is not enabled, so
//! this never binds a socket) and installs it the first time any recording
//! function runs. Installation is idempotent and best-effort: if a global
//! recorder is already installed, the install loses. Nothing else in this
//! process installs one.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::Duration;

use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};

use crate::instance_log;

/// The label every series carries: the instance's `<database>/<schema>`.
pub const INSTANCE_LABEL: &str = "trellis_instance";

/// 1 while a handle of the instance runs in this process, 0 once the last one
/// has stopped. Rendered by [`Metrics::render_prometheus`] from
/// [`RUNNING`], not recorded through the recorder, so the idle timeout never
/// drops it.
const INSTANCE_UP_METRIC: &str = "trellis_instance_up";

/// How long a gauge can go without being set before the recorder drops it.
/// A running instance sets every gauge it owns every
/// maintenance interval (300 ms by default), so only a stopped instance's
/// gauges age out. Counters and histograms never expire.
pub const GAUGE_IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// ADR-0009 decision 6: exponential bucket boundaries spanning ~10ms-60s,
/// the single global default of every latency histogram this crate records.
pub const LATENCY_BUCKETS: &[f64] = &[
    0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 25.0, 60.0,
];

/// Per-transform hop latency: time from a change becoming available at a
/// transform's input to its output being applied
/// (`docs/observability.md#what-latency-means`). Labeled `transform`: the
/// transform's target table name.
const TRANSFORM_LATENCY_METRIC: &str = "trellis_transform_latency_seconds";

/// Staged ring rows each transform folded and applied: one
/// change per row a capture trigger staged, or per row an
/// upstream hop's target write staged for this one. Counted in rows, not
/// folded changes, so the number doesn't depend on how the rows happened to
/// be batched and can be compared with the source's own write rate. Not the
/// latency histograms' denominator: those observe once per folded change,
/// so their own `_count` series is that.
const CHANGES_APPLIED_METRIC: &str = "trellis_changes_applied_total";

/// End-to-end latency: time from the *source* commit to the *terminal*
/// transform's apply (ADR-0009 decision 2). Labeled `transform`, and only
/// recorded for a transform whose target has no downstream reader (a DAG
/// sink): keyed by terminal transform, summed across every source feeding
/// it, not by source->sink pair.
const END_TO_END_LATENCY_METRIC: &str = "trellis_end_to_end_latency_seconds";

/// ADR-0009 decision 5's cheap, system-level gauge: a count of `segments`
/// rows by [`crate::staging::SegmentState`], labeled `state`.
const STAGING_SEGMENTS_METRIC: &str = "trellis_staging_segments";

/// The staging ring's rows, all four slots, drained segments not yet
/// retired included ([`RingGauges::rows`]).
const RING_ROWS_METRIC: &str = "trellis_ring_rows";

/// The staging ring's size on disk, heap and index, all four slots
/// ([`RingGauges::bytes`]).
const RING_BYTES_METRIC: &str = "trellis_ring_bytes";

/// How long the oldest undrained batch has waited
/// ([`RingGauges::oldest_undrained_age`]).
const RING_OLDEST_UNDRAINED_AGE_METRIC: &str = "trellis_ring_oldest_undrained_age_seconds";

/// How long the oldest `retiring` ring slot has waited to be truncated
/// ([`RingGauges::reclaim_age`]).
const RING_RECLAIM_AGE_METRIC: &str = "trellis_ring_reclaim_age_seconds";

/// The pending 1-1 JOIN fan-out markers ([`RingGauges::fan_out_pending`]).
const JOIN_FAN_OUT_PENDING_METRIC: &str = "trellis_join_fan_out_pending";

/// The age of the earliest source change the pending 1-1 JOIN fan-out
/// markers hold back ([`RingGauges::fan_out_oldest_age`]).
const JOIN_FAN_OUT_OLDEST_AGE_METRIC: &str = "trellis_join_fan_out_oldest_age_seconds";

/// The ring bytes still to drain, labeled `source_table`
/// ([`RingGauges::undrained_bytes`]).
const RING_UNDRAINED_BYTES_METRIC: &str = "trellis_ring_undrained_bytes";

/// Whether each ring slot lacks a valid `row_txid` index, labeled `slot`: 1
/// while it lacks one, 0 once it has it ([`set_ring_slots_unindexed`]).
const RING_SLOT_UNINDEXED_METRIC: &str = "trellis_ring_slot_unindexed";

/// The definitions by the status word `Trellis::status` reports, labeled
/// `status` ([`StatusGauges::definitions`]).
const DEFINITIONS_METRIC: &str = "trellis_definitions";

/// The paused definitions by why, labeled `cause`
/// ([`StatusGauges::paused_by`]).
const PAUSED_DEFINITIONS_METRIC: &str = "trellis_paused_definitions";

/// Definitions that report a paused upstream column
/// ([`StatusGauges::reading_paused_columns`]).
const READING_PAUSED_COLUMNS_METRIC: &str = "trellis_definitions_reading_paused_columns";

/// Source keys held in quarantine, all definitions together.
const HELD_KEYS_METRIC: &str = "trellis_held_keys";

/// Columns of a 1-1 target whose own fuse tripped.
const QUARANTINED_COLUMNS_METRIC: &str = "trellis_quarantined_columns";

/// Open drain holdups: pages the drain keeps failing on with nothing charged
/// or paused.
const DRAIN_FAILURES_METRIC: &str = "trellis_drain_failures";

/// What holds a table's capture back, labeled `kind` (`wait`, `failure`).
const CAPTURE_HOLDUPS_METRIC: &str = "trellis_capture_holdups";

/// 1 while this process holds the staging-worker lock, 0 while it stands by.
const STAGING_LEADER_METRIC: &str = "trellis_staging_leader";

/// Live drain workers in the worker registry.
const DRAIN_WORKERS_METRIC: &str = "trellis_drain_workers";

/// Worker time a Re-derive build spends in each of its statement
/// classes, labeled `class` ([`BuildStatement`]). The `_sum` per class is
/// worker-seconds; the profile divides it by the rows built.
const BUILD_STATEMENT_METRIC: &str = "trellis_build_statement_seconds";
const JOIN_LOCK_WAIT_METRIC: &str = "trellis_join_lock_wait_seconds";

/// One Re-derive build chunk's transaction, from its begin to its
/// commit (the span its entry locks and snapshot are held).
const BUILD_CHUNK_METRIC: &str = "trellis_build_chunk_seconds";

/// The longest [`BUILD_CHUNK_METRIC`] this instance has recorded.
const BUILD_CHUNK_MAX_METRIC: &str = "trellis_build_chunk_seconds_max";

/// One drained page's apply transaction, from its begin to its commit:
/// the span the page holds its entry and target-row locks.
const PAGE_TRANSACTION_METRIC: &str = "trellis_page_transaction_seconds";

/// Source keys a Re-derive build's chunks re-derived.
const BUILD_ROWS_METRIC: &str = "trellis_build_rows_total";

/// Re-derive build chunks that gave up on their entry lock's short
/// timeout and were released for a retry.
const BUILD_CHUNK_LOCK_TIMEOUTS_METRIC: &str = "trellis_build_chunk_lock_timeouts_total";

/// Rotations deferred because the next ring slot was not yet retired,
/// after the retirement the rotation answers that with
/// (`staging::rotate_if_due`).
const ROTATION_DEFERRED_METRIC: &str = "trellis_rotation_deferred_total";

/// Deprecated alias of [`ROTATION_DEFERRED_METRIC`], incremented with it so
/// dashboards and alerts keep working. Removed in 1.0.
const SEAL_REFUSED_METRIC: &str = "trellis_seal_refused_total";

/// Held keys the staging worker released on its own, and the retries
/// that came out of quarantine (applied cleanly, so the key left it).
const HELD_KEY_RETRIES_METRIC: &str = "trellis_held_key_retries_total";
const HELD_KEY_RETRIES_SUCCEEDED_METRIC: &str = "trellis_held_key_retries_succeeded_total";

/// Waits for the column-pause lock (`locks::lock_column_pauses`) that
/// ran out the transaction's `lock_timeout`, labeled `op` (`pause`, `resume`,
/// `fuse`, `cascade`, `define`, `drop`, `alter`, `capture`). Nonzero means a
/// holder stayed in the lock longer than the timeout, or the path got hot.
const COLUMN_PAUSE_LOCK_TIMEOUTS_METRIC: &str = "trellis_column_pause_lock_timeouts_total";

/// Rebuilds the capture pass started on its own, without pausing
/// anyone, because a table's readers missed changes no capture trigger saw
/// while their definitions stayed valid. Labeled `source_table` and `cause`
/// ([`CaptureRebuildCause`]).
const CAPTURE_AUTO_REBUILDS_METRIC: &str = "trellis_capture_auto_rebuilds_total";

/// Why the capture pass rebuilt a table's readers on its own,
/// [`CAPTURE_AUTO_REBUILDS_METRIC`]'s `cause` label. Only changes
/// to what a read column holds are rebuilt without a pause: capture
/// triggers or functions changed outside Trellis, or a table that is gone,
/// pause the readers instead (`capture::triggers`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum CaptureRebuildCause {
    /// A read column's values were rewritten in place by an `ALTER COLUMN
    /// ... TYPE` to the same type with a `USING`.
    ValueRewrite,
    /// A read column was dropped and re-added, or changed type or modifier
    /// in a way that isn't a pure widening, and every definition reading it
    /// is still valid.
    ColumnChanged,
    /// A read stored generated column's values were rewritten under a new
    /// expression by `ALTER COLUMN ... SET EXPRESSION`.
    GeneratedExpression,
}

impl CaptureRebuildCause {
    /// The `cause` label.
    pub fn label(self) -> &'static str {
        match self {
            CaptureRebuildCause::ValueRewrite => "value_rewrite",
            CaptureRebuildCause::ColumnChanged => "column_changed",
            CaptureRebuildCause::GeneratedExpression => "generated_expression",
        }
    }
}

/// [`BUILD_CHUNK_METRIC`]'s buckets: finer than [`LATENCY_BUCKETS`], since a
/// chunk's percentiles are a profile column. About 25% apart from
/// 1 ms to 2 minutes.
const BUILD_CHUNK_BUCKETS: &[f64] = &[
    0.001, 0.00125, 0.0016, 0.002, 0.0025, 0.0032, 0.004, 0.005, 0.0063, 0.008, 0.01, 0.0125,
    0.016, 0.02, 0.025, 0.032, 0.04, 0.05, 0.063, 0.08, 0.1, 0.125, 0.16, 0.2, 0.25, 0.32, 0.4,
    0.5, 0.63, 0.8, 1.0, 1.25, 1.6, 2.0, 2.5, 3.2, 4.0, 5.0, 6.3, 8.0, 10.0, 12.5, 16.0, 20.0,
    25.0, 32.0, 40.0, 50.0, 63.0, 80.0, 100.0, 125.0,
];

/// A Re-derive build's statement classes, [`BUILD_STATEMENT_METRIC`]'s
/// `class` label.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BuildStatement {
    /// A chunk's catalog reads before its transaction's work: its
    /// definition and target plan, a pooled connection, the begin and its
    /// claim fence.
    ChunkSetup,
    /// A chunk's read of the keys in its range.
    ChunkKeys,
    /// A chunk's entry lock: the sorted `for update` of the keys that had
    /// an entry before its insert.
    ChunkLock,
    /// A chunk's read-and-write statements: the insert of the entries of
    /// keys with none, and the rewrite of the others'.
    ChunkWrite,
    /// A chunk's commit, and marking it done.
    ChunkCommit,
    /// The plan job's boundary walk and chunk inserts.
    Plan,
}

impl BuildStatement {
    /// Every class, in label order.
    #[cfg(any(test, feature = "test-util"))]
    pub const ALL: [BuildStatement; 6] = [
        BuildStatement::ChunkSetup,
        BuildStatement::ChunkKeys,
        BuildStatement::ChunkLock,
        BuildStatement::ChunkWrite,
        BuildStatement::ChunkCommit,
        BuildStatement::Plan,
    ];

    /// The `class` label.
    pub fn label(self) -> &'static str {
        match self {
            BuildStatement::ChunkSetup => "chunk_setup",
            BuildStatement::ChunkKeys => "chunk_keys",
            BuildStatement::ChunkLock => "chunk_lock",
            BuildStatement::ChunkWrite => "chunk_write",
            BuildStatement::ChunkCommit => "chunk_commit",
            BuildStatement::Plan => "plan",
        }
    }
}

/// Records `elapsed` worker time in Re-derive build statement class
/// `class`.
pub fn record_build_statement(class: BuildStatement, elapsed: Duration) {
    ensure_installed();
    metrics::histogram!(BUILD_STATEMENT_METRIC, INSTANCE_LABEL => instance(), "class" => class.label())
        .record(elapsed.as_secs_f64());
}

/// Records how long a `JOIN` transform's page spent in the one sorted
/// `select … for update` of the `J` rows of the join keys it names:
/// the wait for those rows' locks plus the statement's own read. A wait is
/// another page, or a writer, holding a key.
pub fn record_join_lock_wait(transform: &str, elapsed: Duration) {
    ensure_installed();
    metrics::histogram!(JOIN_LOCK_WAIT_METRIC, INSTANCE_LABEL => instance(), "transform" => transform.to_string())
        .record(elapsed.as_secs_f64());
}

/// Records one committed Re-derive build chunk: its transaction's
/// duration and the keys it re-derived.
pub fn record_build_chunk(elapsed: Duration, keys: u64) {
    ensure_installed();
    let instance = instance();
    metrics::histogram!(BUILD_CHUNK_METRIC, INSTANCE_LABEL => instance.clone())
        .record(elapsed.as_secs_f64());
    let nanos = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
    let state = gauge_state(&instance_log::current());
    let max = state
        .chunk_max_nanos
        .fetch_max(nanos, Ordering::Relaxed)
        .max(nanos);
    metrics::gauge!(BUILD_CHUNK_MAX_METRIC, INSTANCE_LABEL => instance.clone())
        .set(max as f64 / 1e9);
    metrics::counter!(BUILD_ROWS_METRIC, INSTANCE_LABEL => instance).increment(keys);
}

/// Records one committed page's apply transaction duration
/// ([`PAGE_TRANSACTION_METRIC`]).
pub fn record_page_transaction(elapsed: Duration) {
    ensure_installed();
    metrics::histogram!(PAGE_TRANSACTION_METRIC, INSTANCE_LABEL => instance())
        .record(elapsed.as_secs_f64());
}

/// Counts a Re-derive build chunk that gave up on its entry lock.
pub fn increment_build_chunk_lock_timeouts() {
    ensure_installed();
    metrics::counter!(BUILD_CHUNK_LOCK_TIMEOUTS_METRIC, INSTANCE_LABEL => instance()).increment(1);
}

/// Counts a wait for the column-pause lock that timed out. `op` is
/// `locks::ColumnPauseOp::label`.
pub fn increment_column_pause_lock_timeouts(op: &'static str) {
    ensure_installed();
    metrics::counter!(COLUMN_PAUSE_LOCK_TIMEOUTS_METRIC, INSTANCE_LABEL => instance(), "op" => op)
        .increment(1);
}

/// Counts one rebuild of `source_table`'s readers that the capture pass
/// started on its own for `cause`.
pub fn increment_capture_auto_rebuilds(source_table: &str, cause: CaptureRebuildCause) {
    ensure_installed();
    metrics::counter!(CAPTURE_AUTO_REBUILDS_METRIC, INSTANCE_LABEL => instance(), "source_table" => source_table.to_string(), "cause" => cause.label())
        .increment(1);
}

/// Counts a deferred rotation.
pub fn increment_rotation_deferred() {
    ensure_installed();
    metrics::counter!(ROTATION_DEFERRED_METRIC, INSTANCE_LABEL => instance()).increment(1);
    metrics::counter!(SEAL_REFUSED_METRIC, INSTANCE_LABEL => instance()).increment(1);
}

/// Counts held keys the automatic retry tried: released, or held again by
/// an aggregate's release whose recompute still fails.
pub fn increment_held_key_retries(count: u64) {
    ensure_installed();
    metrics::counter!(HELD_KEY_RETRIES_METRIC, INSTANCE_LABEL => instance()).increment(count);
}

/// Counts automatic retries whose key stayed out of quarantine.
pub fn increment_held_key_retries_succeeded(count: u64) {
    ensure_installed();
    metrics::counter!(HELD_KEY_RETRIES_SUCCEEDED_METRIC, INSTANCE_LABEL => instance())
        .increment(count);
}

/// The process-wide recorder handle, built and installed on first use. See
/// the module doc comment's "Recorder installation" section.
fn handle() -> &'static PrometheusHandle {
    static HANDLE: OnceLock<PrometheusHandle> = OnceLock::new();
    HANDLE.get_or_init(|| {
        let recorder = described_recorder(Some(GAUGE_IDLE_TIMEOUT));
        let handle = recorder.handle();
        // Best-effort install — see the module doc comment. `build_recorder`
        // (rather than `install`/`install_recorder`) is used deliberately:
        // those two are only compiled under the exporter's `http-listener`
        // feature, which this crate does not enable (no bound socket).
        let _ = metrics::set_global_recorder(recorder);
        handle
    })
}

/// A recorder with this crate's buckets and every metric's description, that
/// drops a gauge nothing has set for `gauge_idle_timeout` (none: never).
///
/// The descriptions go to this recorder directly, not through the macros'
/// current-recorder lookup: a thread with a local recorder set (a test's
/// `set_default_local_recorder`) that happens to be first to call
/// [`handle`] would otherwise take every `# HELP` line with it.
fn described_recorder(
    gauge_idle_timeout: Option<Duration>,
) -> metrics_exporter_prometheus::PrometheusRecorder {
    let recorder = PrometheusBuilder::new()
        .idle_timeout(metrics_util::MetricKindMask::GAUGE, gauge_idle_timeout)
        .set_buckets(LATENCY_BUCKETS)
        .expect("LATENCY_BUCKETS is non-empty and every boundary is finite")
        .set_buckets_for_metric(
            metrics_exporter_prometheus::Matcher::Full(BUILD_CHUNK_METRIC.to_string()),
            BUILD_CHUNK_BUCKETS,
        )
        .expect("BUILD_CHUNK_BUCKETS is non-empty and every boundary is finite")
        .set_buckets_for_metric(
            metrics_exporter_prometheus::Matcher::Full(PAGE_TRANSACTION_METRIC.to_string()),
            BUILD_CHUNK_BUCKETS,
        )
        .expect("BUILD_CHUNK_BUCKETS is non-empty and every boundary is finite")
        .build_recorder();
    metrics::with_local_recorder(&recorder, describe_metrics);
    recorder
}

/// Registers a `# HELP` description for every metric this module records,
/// once, on the recorder [`described_recorder`] builds. Without one the
/// exporter renders a `# TYPE` line per series but no `# HELP`.
fn describe_metrics() {
    metrics::describe_histogram!(
        JOIN_LOCK_WAIT_METRIC,
        metrics::Unit::Seconds,
        "Time a JOIN transform's page spent locking its J rows (the lock wait plus the read), labeled by transform."
    );
    metrics::describe_histogram!(
        BUILD_STATEMENT_METRIC,
        metrics::Unit::Seconds,
        "Worker time a Re-derive build spent per statement class, labeled by class."
    );
    metrics::describe_histogram!(
        BUILD_CHUNK_METRIC,
        metrics::Unit::Seconds,
        "Duration of each committed Re-derive build chunk's transaction."
    );
    metrics::describe_histogram!(
        PAGE_TRANSACTION_METRIC,
        metrics::Unit::Seconds,
        "Duration of each committed drain page's apply transaction, the span it holds its locks."
    );
    metrics::describe_gauge!(
        BUILD_CHUNK_MAX_METRIC,
        metrics::Unit::Seconds,
        "The longest Re-derive build chunk transaction this instance has committed."
    );
    metrics::describe_counter!(
        BUILD_ROWS_METRIC,
        "Count of source keys Re-derive build chunks re-derived."
    );
    metrics::describe_counter!(
        BUILD_CHUNK_LOCK_TIMEOUTS_METRIC,
        "Count of Re-derive build chunks that gave up on their entry lock's timeout and were \
         released for a retry."
    );
    metrics::describe_counter!(
        COLUMN_PAUSE_LOCK_TIMEOUTS_METRIC,
        "Count of waits for the column-pause lock that ran out the transaction's lock_timeout, \
         by the operation that waited."
    );
    metrics::describe_counter!(
        CAPTURE_AUTO_REBUILDS_METRIC,
        "Count of rebuilds of a source table's readers the capture pass started on its own, \
         without pausing them, because they missed changes no capture trigger saw, labeled by \
         source_table and cause (value_rewrite/column_changed/generated_expression)."
    );
    metrics::describe_counter!(
        ROTATION_DEFERRED_METRIC,
        "Count of ring rotations deferred because the next staging ring slot was not yet retired."
    );
    metrics::describe_counter!(
        SEAL_REFUSED_METRIC,
        "Deprecated: use trellis_rotation_deferred_total, which counts the same events. \
         Removed in 1.0."
    );
    metrics::describe_counter!(
        HELD_KEY_RETRIES_METRIC,
        "Count of held keys the staging worker released on its own for a retry."
    );
    metrics::describe_counter!(
        HELD_KEY_RETRIES_SUCCEEDED_METRIC,
        "Count of automatic retries whose key applied cleanly and left quarantine."
    );
    metrics::describe_histogram!(
        TRANSFORM_LATENCY_METRIC,
        metrics::Unit::Seconds,
        "Time from a change becoming available at a transform's input to its output being \
         applied, labeled by transform."
    );
    metrics::describe_counter!(
        CHANGES_APPLIED_METRIC,
        "Count of staged changes (one per source row change or upstream-hop recompute row) a \
         transform folded and applied, labeled by transform."
    );
    metrics::describe_histogram!(
        END_TO_END_LATENCY_METRIC,
        metrics::Unit::Seconds,
        "Time from the source commit to a terminal (sink) transform's apply, labeled by that \
         terminal transform and summed across every source feeding it."
    );
    metrics::describe_gauge!(
        STAGING_SEGMENTS_METRIC,
        "Count of staging ring segments, labeled by state (active/sealed/draining/drained)."
    );
    metrics::describe_gauge!(
        RING_ROWS_METRIC,
        "Rows in the staging ring: every slot, drained segments not yet retired included. \
         Estimated from a sample of each slot's pages once a slot outgrows the sample."
    );
    metrics::describe_gauge!(
        RING_BYTES_METRIC,
        metrics::Unit::Bytes,
        "Size on disk of the staging ring's four slots, heap and index \
         (pg_total_relation_size)."
    );
    metrics::describe_gauge!(
        RING_OLDEST_UNDRAINED_AGE_METRIC,
        metrics::Unit::Seconds,
        "How long the staging ring's oldest batch not fully drained has waited since its seal; \
         for the active batch, since it became active once it holds a row, and 0 while it \
         holds none."
    );
    metrics::describe_gauge!(
        RING_RECLAIM_AGE_METRIC,
        metrics::Unit::Seconds,
        "How long the staging ring's oldest retiring slot has waited to be truncated since \
         its rotation; 0 while no slot is retiring."
    );
    metrics::describe_gauge!(
        JOIN_FAN_OUT_PENDING_METRIC,
        "Pending 1-1 JOIN fan-out markers: joined-table changes the drain has yet to fan out \
         to the target rows reading them. Not counted by the ring gauges."
    );
    metrics::describe_gauge!(
        JOIN_FAN_OUT_OLDEST_AGE_METRIC,
        metrics::Unit::Seconds,
        "The age of the earliest source change the pending 1-1 JOIN fan-out markers hold \
         back; 0 while none is pending or none knows its source change's time."
    );
    metrics::describe_gauge!(
        RING_SLOT_UNINDEXED_METRIC,
        "1 for a staging ring slot without a valid row_txid index, read by sequential scan \
         until the staging worker builds it; 0 once it has one. Labeled by slot."
    );
    metrics::describe_gauge!(
        DEFINITIONS_METRIC,
        "Count of definitions by the status word Trellis::status reports (waiting_to_backfill, \
         backfilling, catching_up, live, quarantined, paused), read by the staging worker."
    );
    metrics::describe_gauge!(
        PAUSED_DEFINITIONS_METRIC,
        "Count of paused definitions by cause: operator (a PAUSE, with no record of why), \
         capture, disruption or halt (the kind of the definition's capture_failure), \
         backfill_failure (its build kept failing) or unknown."
    );
    metrics::describe_gauge!(
        READING_PAUSED_COLUMNS_METRIC,
        "Count of definitions whose status names a paused upstream column \
         (paused_upstream_columns). They keep applying over its frozen values until the column \
         is resumed."
    );
    metrics::describe_gauge!(
        HELD_KEYS_METRIC,
        "Count of source keys held in quarantine, all definitions together."
    );
    metrics::describe_gauge!(
        QUARANTINED_COLUMNS_METRIC,
        "Count of columns of 1-1 targets whose own fuse tripped, all definitions together. A \
         column an operator paused, or one a pause cascaded to, is not counted."
    );
    metrics::describe_gauge!(
        DRAIN_FAILURES_METRIC,
        "Count of open drain failures: segments whose page the drain keeps failing on, with \
         nothing charged or paused."
    );
    metrics::describe_gauge!(
        CAPTURE_HOLDUPS_METRIC,
        "Count of tables whose capture install is held up, by kind: wait (a lock held by another \
         session) or failure (the install or widen fails for another reason)."
    );
    metrics::describe_gauge!(
        STAGING_LEADER_METRIC,
        "1 while this process holds the staging-worker lock, 0 while its staging worker stands \
         by. Unset in a process with no staging worker."
    );
    metrics::describe_gauge!(
        DRAIN_WORKERS_METRIC,
        "Count of live drain workers in the worker registry, as the staging worker last read \
         it. Set only by the process that leads staging."
    );
    metrics::describe_gauge!(
        RING_UNDRAINED_BYTES_METRIC,
        metrics::Unit::Bytes,
        "Ring bytes of the rows still to drain, by source_table: each slot's size split by the \
         sizes of the not yet drained rows a sample of its pages holds for each table."
    );
}

/// Ensures the registry is installed. Every recording function below calls
/// this too, so callers never need to call it explicitly — it's exposed
/// purely so something that wants the registry ready before its first
/// observation (an embedder, a test) can force that at a known point.
pub fn ensure_installed() {
    let _ = handle();
}

/// Records one observation of [`TRANSFORM_LATENCY_METRIC`] for `transform`:
/// once per applied change that carries an origin timestamp (a bare
/// recompute trigger has none, so only [`increment_changes_applied`] counts
/// it), after the batch that produced it has committed.
pub fn record_transform_latency(transform: &str, latency: Duration) {
    ensure_installed();
    metrics::histogram!(TRANSFORM_LATENCY_METRIC, INSTANCE_LABEL => instance(), "transform" => transform.to_string())
        .record(latency.as_secs_f64());
}

/// Records one observation of [`END_TO_END_LATENCY_METRIC`] for `transform`:
/// the same `now - src_changed` duration as [`record_transform_latency`],
/// at the same post-commit point, only for a change whose *consuming*
/// transform is terminal (no downstream reader, see
/// [`crate::defs::catalog::transforms_for_source`]).
pub fn record_end_to_end_latency(transform: &str, latency: Duration) {
    ensure_installed();
    metrics::histogram!(END_TO_END_LATENCY_METRIC, INSTANCE_LABEL => instance(), "transform" => transform.to_string())
        .record(latency.as_secs_f64());
}

/// Increments [`CHANGES_APPLIED_METRIC`] by `rows` for `transform`: the
/// staged ring rows one applied folded change folded
/// (`FoldedChange::row_count`).
pub fn increment_changes_applied(transform: &str, rows: u64) {
    ensure_installed();
    metrics::counter!(CHANGES_APPLIED_METRIC, INSTANCE_LABEL => instance(), "transform" => transform.to_string())
        .increment(rows);
}

/// Sets [`STAGING_SEGMENTS_METRIC`] for `state` to `count`, refreshed on
/// [`crate::client`]'s housekeeping pass rather than incremented on the hot
/// append/fold path (ADR-0009 decision 5). The count is also kept for
/// [`refresh_instance_gauges`], which keeps the series alive while the
/// instance runs but its housekeeping is not reaching this call (a
/// reconcile pass that takes longer than [`GAUGE_IDLE_TIMEOUT`], say).
pub fn set_staging_segments(state: &str, count: u64) {
    ensure_installed();
    gauge_state(&instance_log::current())
        .segments
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(state.to_string(), count);
    metrics::gauge!(STAGING_SEGMENTS_METRIC, INSTANCE_LABEL => instance(), "state" => state.to_string())
        .set(count as f64);
}

/// The staging ring's gauges, as one read of the ring left them
/// (`staging::ring_gauges::read`).
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct RingGauges {
    /// Rows in all four slots.
    pub(crate) rows: u64,
    /// Bytes on disk of all four slots, heap and index.
    pub(crate) bytes: u64,
    /// How long the oldest batch that has not fully drained has waited, as
    /// of the read (`staging::ring_gauges`). `ZERO` when none waits.
    pub(crate) oldest_undrained_age: Duration,
    /// How long the oldest `retiring` ring slot has waited since its
    /// rotation, as of the read. `ZERO` when no slot is retiring.
    pub(crate) reclaim_age: Duration,
    /// Pending 1-1 JOIN fan-out markers (`join1_fan_out`), all transforms.
    pub(crate) fan_out_pending: u64,
    /// The age of the earliest source change they hold back. `ZERO` when none
    /// is pending or none knows its source change's time.
    pub(crate) fan_out_oldest_age: Duration,
    /// Bytes of the ring rows not yet drained, split by source table.
    pub(crate) undrained_bytes: BTreeMap<String, u64>,
}

/// Sets the ring gauges from `reading` — refreshed on the staging worker's
/// housekeeping pass, next to [`set_staging_segments`], and kept for
/// [`refresh_instance_gauges`] likewise. A source table the last reading
/// named and this one doesn't is set to 0 once, then left to expire.
pub(crate) fn set_ring_gauges(reading: RingGauges) {
    ensure_installed();
    let state = gauge_state(&instance_log::current());
    let mut kept = state.ring.lock().unwrap_or_else(PoisonError::into_inner);
    let mut shown = reading.clone();
    if let Some(last) = kept.as_ref() {
        for table in last.undrained_bytes.keys() {
            shown.undrained_bytes.entry(table.clone()).or_insert(0);
        }
    }
    publish_ring_gauges(&instance(), &shown);
    *kept = Some(reading);
}

/// Sets [`RING_SLOT_UNINDEXED_METRIC`] for every slot: `slots` holds each
/// slot and whether it lacks a valid `row_txid` index
/// (`staging::ring_index::slot_states`).
pub(crate) fn set_ring_slots_unindexed(slots: Vec<(i16, bool)>) {
    ensure_installed();
    let state = gauge_state(&instance_log::current());
    publish_ring_slots_unindexed(&instance(), &slots);
    *state
        .ring_unindexed
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(slots);
}

fn publish_ring_slots_unindexed(label: &str, slots: &[(i16, bool)]) {
    for (slot, unindexed) in slots {
        metrics::gauge!(RING_SLOT_UNINDEXED_METRIC, INSTANCE_LABEL => label.to_string(), "slot" => slot.to_string())
            .set(if *unindexed { 1.0 } else { 0.0 });
    }
}

fn publish_ring_gauges(label: &str, ring: &RingGauges) {
    metrics::gauge!(RING_ROWS_METRIC, INSTANCE_LABEL => label.to_string()).set(ring.rows as f64);
    metrics::gauge!(RING_BYTES_METRIC, INSTANCE_LABEL => label.to_string()).set(ring.bytes as f64);
    metrics::gauge!(RING_OLDEST_UNDRAINED_AGE_METRIC, INSTANCE_LABEL => label.to_string())
        .set(ring.oldest_undrained_age.as_secs_f64());
    metrics::gauge!(RING_RECLAIM_AGE_METRIC, INSTANCE_LABEL => label.to_string())
        .set(ring.reclaim_age.as_secs_f64());
    metrics::gauge!(JOIN_FAN_OUT_PENDING_METRIC, INSTANCE_LABEL => label.to_string())
        .set(ring.fan_out_pending as f64);
    metrics::gauge!(JOIN_FAN_OUT_OLDEST_AGE_METRIC, INSTANCE_LABEL => label.to_string())
        .set(ring.fan_out_oldest_age.as_secs_f64());
    for (table, bytes) in &ring.undrained_bytes {
        metrics::gauge!(RING_UNDRAINED_BYTES_METRIC, INSTANCE_LABEL => label.to_string(), "source_table" => table.clone())
            .set(*bytes as f64);
    }
}

/// The staging worker's reading of what the instance's definitions and
/// holdups are as of one housekeeping pass (`staging::status_gauges::read`).
/// Every status and every cause is always present, a count of 0 where none
/// applies, so a condition that cleared reads 0 rather than keeping its last
/// value.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct StatusGauges {
    /// Definitions by the status word `Trellis::status` reports.
    pub(crate) definitions: BTreeMap<&'static str, u64>,
    /// The paused ones, by cause.
    pub(crate) paused_by: BTreeMap<&'static str, u64>,
    /// Definitions whose `paused_upstream_columns` isn't empty.
    pub(crate) reading_paused_columns: u64,
    /// Source keys held in quarantine.
    pub(crate) held_keys: u64,
    /// Columns of 1-1 targets whose own fuse tripped.
    pub(crate) quarantined_columns: u64,
    /// Open drain holdups.
    pub(crate) drain_failures: u64,
    /// Tables whose capture install waits on a lock another session holds.
    pub(crate) capture_waits: u64,
    /// Tables whose capture install or widen fails for another reason.
    pub(crate) capture_failures: u64,
    /// Live drain workers in the worker registry.
    pub(crate) drain_workers: u64,
}

/// Sets the status gauges from `reading`, refreshed on the staging worker's
/// housekeeping pass next to [`set_ring_gauges`], and kept for
/// [`refresh_instance_gauges`] likewise.
pub(crate) fn set_status_gauges(reading: StatusGauges) {
    ensure_installed();
    let state = gauge_state(&instance_log::current());
    let mut kept = state.status.lock().unwrap_or_else(PoisonError::into_inner);
    publish_status_gauges(&instance(), &reading);
    *kept = Some(reading);
}

fn publish_status_gauges(label: &str, status: &StatusGauges) {
    for (word, count) in &status.definitions {
        metrics::gauge!(DEFINITIONS_METRIC, INSTANCE_LABEL => label.to_string(), "status" => *word)
            .set(*count as f64);
    }
    for (cause, count) in &status.paused_by {
        metrics::gauge!(PAUSED_DEFINITIONS_METRIC, INSTANCE_LABEL => label.to_string(), "cause" => *cause)
            .set(*count as f64);
    }
    metrics::gauge!(READING_PAUSED_COLUMNS_METRIC, INSTANCE_LABEL => label.to_string())
        .set(status.reading_paused_columns as f64);
    metrics::gauge!(HELD_KEYS_METRIC, INSTANCE_LABEL => label.to_string())
        .set(status.held_keys as f64);
    metrics::gauge!(QUARANTINED_COLUMNS_METRIC, INSTANCE_LABEL => label.to_string())
        .set(status.quarantined_columns as f64);
    metrics::gauge!(DRAIN_FAILURES_METRIC, INSTANCE_LABEL => label.to_string())
        .set(status.drain_failures as f64);
    metrics::gauge!(CAPTURE_HOLDUPS_METRIC, INSTANCE_LABEL => label.to_string(), "kind" => "wait")
        .set(status.capture_waits as f64);
    metrics::gauge!(CAPTURE_HOLDUPS_METRIC, INSTANCE_LABEL => label.to_string(), "kind" => "failure")
        .set(status.capture_failures as f64);
    metrics::gauge!(DRAIN_WORKERS_METRIC, INSTANCE_LABEL => label.to_string())
        .set(status.drain_workers as f64);
}

/// Reports whether this process leads the instance's staging worker: 1 while
/// it holds the staging-worker lock, 0 while it stands by for it. Called by
/// the staging worker's loop as it takes or loses the lock.
///
/// A process that stops leading also forgets what it read as leader (the
/// segment counts, the ring and the status gauges), so they stop being set
/// and expire, rather than keep reporting what the next leader reports
/// afresh.
pub(crate) fn set_staging_leader(leading: bool) {
    ensure_installed();
    let state = gauge_state(&instance_log::current());
    state
        .leader
        .store(if leading { LEADER } else { STANDBY }, Ordering::Relaxed);
    publish_staging_leader(&instance(), leading);
    if !leading {
        state
            .segments
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clear();
        *state.ring.lock().unwrap_or_else(PoisonError::into_inner) = None;
        *state.status.lock().unwrap_or_else(PoisonError::into_inner) = None;
    }
}

/// [`GaugeState::leader`]'s values.
const LEADER: u8 = 2;
const STANDBY: u8 = 1;

fn publish_staging_leader(label: &str, leading: bool) {
    metrics::gauge!(STAGING_LEADER_METRIC, INSTANCE_LABEL => label.to_string())
        .set(f64::from(u8::from(leading)));
}

/// What an instance's gauges are set from. The gauges drop out of the
/// recorder after [`GAUGE_IDLE_TIMEOUT`] unset, so a value that changes only
/// on an event (a build chunk's longest duration) has to be kept here and set
/// again on a timer.
#[derive(Default)]
struct GaugeState {
    /// Nanoseconds of the longest build chunk this instance committed. 0
    /// until there is one, and then no series is set.
    chunk_max_nanos: AtomicU64,
    /// The last segment count per state.
    segments: Mutex<BTreeMap<String, u64>>,
    /// The last ring reading, unset until the first.
    ring: Mutex<Option<RingGauges>>,
    /// The last reading of which ring slots lack their `row_txid` index, by
    /// slot, unset until the first.
    ring_unindexed: Mutex<Option<Vec<(i16, bool)>>>,
    /// The last status reading, unset until the first.
    status: Mutex<Option<StatusGauges>>,
    /// Whether the staging worker leads: 0 until it reports, then
    /// [`STANDBY`] or [`LEADER`].
    leader: AtomicU8,
    /// Woken by each [`refresh_instance_gauges`] of the instance, for the
    /// test that pins the client's refresh task ([`refreshed`]).
    #[cfg(test)]
    refreshed: tokio::sync::Notify,
}

/// Returns once `instance`'s gauges have been refreshed since the last call
/// returned (or ever, on the first call).
#[cfg(test)]
pub(crate) async fn refreshed(instance: &Arc<str>) {
    let state = gauge_state(instance);
    state.refreshed.notified().await;
}

/// `instance`'s [`GaugeState`]. Entries live as long as the process: one per
/// instance name it has seen.
fn gauge_state(instance: &Arc<str>) -> Arc<GaugeState> {
    static STATES: Mutex<BTreeMap<Arc<str>, Arc<GaugeState>>> = Mutex::new(BTreeMap::new());
    let mut states = STATES.lock().unwrap_or_else(PoisonError::into_inner);
    Arc::clone(states.entry(Arc::clone(instance)).or_default())
}

/// Sets again every gauge the current instance owns, from the values
/// recorded so far, so that [`GAUGE_IDLE_TIMEOUT`] drops only a stopped
/// instance's gauges. Each running [`crate::client::Client`] calls it every
/// maintenance interval, from a task of its own: the maintenance loop does
/// not reach its gauge call on a tick where one of its steps failed, and the
/// build chunk gauge is set by whichever drain worker commits a chunk, which
/// may be a client with no maintenance loop at all.
pub fn refresh_instance_gauges() {
    ensure_installed();
    let name = instance_log::current();
    let state = gauge_state(&name);
    let label = name.to_string();
    let nanos = state.chunk_max_nanos.load(Ordering::Relaxed);
    if nanos > 0 {
        metrics::gauge!(BUILD_CHUNK_MAX_METRIC, INSTANCE_LABEL => label.clone())
            .set(nanos as f64 / 1e9);
    }
    let segments = state
        .segments
        .lock()
        .unwrap_or_else(PoisonError::into_inner);
    for (segment_state, count) in segments.iter() {
        metrics::gauge!(STAGING_SEGMENTS_METRIC, INSTANCE_LABEL => label.clone(), "state" => segment_state.clone())
            .set(*count as f64);
    }
    drop(segments);
    if let Some(ring) = state
        .ring
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref()
    {
        publish_ring_gauges(&label, ring);
    }
    if let Some(slots) = state
        .ring_unindexed
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref()
    {
        publish_ring_slots_unindexed(&label, slots);
    }
    if let Some(status) = state
        .status
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .as_ref()
    {
        publish_status_gauges(&label, status);
    }
    match state.leader.load(Ordering::Relaxed) {
        0 => {}
        leader => publish_staging_leader(&label, leader == LEADER),
    }
    #[cfg(test)]
    state.refreshed.notify_one();
}

/// The instance the calling code runs under, as the label value.
fn instance() -> String {
    instance_log::current().to_string()
}

/// How many handles of each instance run in this process. An instance stays
/// listed after its last handle stops, at 0: that is the series
/// `trellis_instance_up` keeps reporting.
#[derive(Default)]
struct Running(Mutex<BTreeMap<Arc<str>, usize>>);

/// The process-wide [`Running`].
static RUNNING: Running = Running(Mutex::new(BTreeMap::new()));

impl Running {
    fn start(&self, name: &Arc<str>) {
        *self
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(Arc::clone(name))
            .or_default() += 1;
    }

    fn stop(&self, name: &Arc<str>) {
        if let Some(count) = self
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_mut(name)
        {
            *count = count.saturating_sub(1);
        }
    }

    /// Appends [`INSTANCE_UP_METRIC`], one series per instance seen.
    fn render(&self, out: &mut String) {
        let running = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if running.is_empty() {
            return;
        }
        let _ = writeln!(
            out,
            "# HELP {INSTANCE_UP_METRIC} 1 while a handle of the instance runs in this process, 0 \
             once the last one has stopped."
        );
        let _ = writeln!(out, "# TYPE {INSTANCE_UP_METRIC} gauge");
        for (name, count) in running.iter() {
            let _ = writeln!(
                out,
                "{INSTANCE_UP_METRIC}{{{INSTANCE_LABEL}=\"{}\"}} {}",
                escape_label_value(name),
                u8::from(*count > 0)
            );
        }
    }
}

/// `value` as a quoted Prometheus label value's contents.
fn escape_label_value(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

/// Marks an instance as running in this process for as long as it lives:
/// `trellis_instance_up` is 1 while at least one has not been
/// dropped, and 0 after the last one is, for as long as the process lives.
/// [`crate::app::Trellis`] and [`crate::client::Client`] each hold one.
///
/// The series is rendered from [`RUNNING`], a registry that outlives every
/// handle, rather than recorded as a gauge: the recorder would drop a gauge
/// nothing sets for [`GAUGE_IDLE_TIMEOUT`], and a stopped instance's 0 must
/// stay.
pub(crate) struct RunningInstance {
    name: Arc<str>,
}

impl RunningInstance {
    pub(crate) fn new(name: &Arc<str>) -> Self {
        RUNNING.start(name);
        Self {
            name: Arc::clone(name),
        }
    }
}

impl Drop for RunningInstance {
    fn drop(&mut self) {
        RUNNING.stop(&self.name);
    }
}

/// A handle onto this process's in-process metrics registry — the public,
/// embedder-facing entry point for Prometheus exposition.
///
/// Obtained via [`crate::app::Trellis::metrics`] (or
/// [`crate::blocking::BlockingTrellis::metrics`]). Carries no fields:
/// recording happens against one process-wide registry, so every handle in
/// the process renders the same body, each series carrying its instance's
/// `trellis_instance` label. [`Metrics::new`] reads the registry without a
/// [`crate::app::Trellis`] connection.
#[derive(Debug, Clone, Copy)]
pub struct Metrics {
    _private: (),
}

impl Metrics {
    /// Ensures the registry is installed (see `ensure_installed`) and
    /// returns a handle onto it. Cheap and side-effect-free beyond that
    /// first-call installation — safe to call as often as wanted.
    pub fn new() -> Self {
        ensure_installed();
        Self { _private: () }
    }

    /// Renders the registry's current contents in Prometheus text exposition
    /// format (`# HELP`/`# TYPE` lines followed by each series' samples).
    ///
    /// Just a `String` — no HTTP framework, no bound socket (ADR-0009
    /// decision 1; `docs/observability.md`'s "Exposition: a mountable
    /// handler, not a bound port"). The operator serves the result from
    /// their own HTTP stack's `/metrics` route, e.g. with the `text/plain;
    /// version=0.0.4` content type Prometheus's exposition format expects:
    ///
    /// ```no_run
    /// # async fn example(trellis: &trellis::Trellis) {
    /// let body = trellis.metrics().render_prometheus();
    /// // ...serve `body` from an axum/actix/hyper (or hand-rolled, as
    /// // `cli/src/commands/run.rs`'s `--prometheus-bind` does) `/metrics` route...
    /// # }
    /// ```
    pub fn render_prometheus(&self) -> String {
        let mut rendered = handle().render();
        RUNNING.render(&mut rendered);
        rendered
    }
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use regex::Regex;

    use super::*;

    #[test]
    fn transform_latency_and_changes_applied_are_recorded_and_render() {
        record_transform_latency("metrics_facade_test_target", Duration::from_millis(120));
        increment_changes_applied("metrics_facade_test_target", 1);

        let rendered = Metrics::new().render_prometheus();
        assert!(
            rendered.contains("trellis_transform_latency_seconds"),
            "rendered output missing the latency histogram: {rendered}"
        );
        assert!(
            rendered.contains("trellis_changes_applied_total"),
            "rendered output missing the throughput counter: {rendered}"
        );
        assert!(
            rendered.contains("metrics_facade_test_target"),
            "rendered output missing the transform label: {rendered}"
        );
    }

    #[test]
    fn end_to_end_latency_is_recorded_and_renders_with_the_shared_bucket_set() {
        record_end_to_end_latency("metrics_facade_test_terminal", Duration::from_millis(250));

        let rendered = Metrics::new().render_prometheus();
        assert!(
            rendered.contains("trellis_end_to_end_latency_seconds"),
            "rendered output missing the end-to-end latency histogram: {rendered}"
        );
        assert!(
            rendered.contains("metrics_facade_test_terminal"),
            "rendered output missing the transform label: {rendered}"
        );
        // ADR-0009 decision 6: this histogram reuses LATENCY_BUCKETS, the
        // same global default the per-transform histogram uses — spot-check
        // one boundary shared by both rather than asserting the whole set,
        // since `render_prometheus` renders every histogram's buckets
        // interleaved.
        assert!(
            rendered.contains("le=\"0.25\""),
            "rendered output missing a LATENCY_BUCKETS boundary: {rendered}"
        );
    }

    /// A build chunk's histogram renders with its own ~25% buckets,
    /// not [`LATENCY_BUCKETS`], since the profile reads its percentiles off
    /// them.
    #[test]
    fn build_chunk_seconds_render_with_their_own_buckets() {
        record_build_chunk(Duration::from_millis(150), 10);

        let rendered = Metrics::new().render_prometheus();
        for le in ["0.125", "0.16", "0.2"] {
            assert!(
                rendered.contains(&format!(
                    "{BUILD_CHUNK_METRIC}_bucket{{trellis_instance=\"unknown\",le=\"{le}\"}}"
                )),
                "missing the chunk histogram's {le} bound: {rendered}"
            );
        }
        assert!(
            rendered.contains(&format!("{BUILD_CHUNK_MAX_METRIC}{{")),
            "missing the chunk max gauge: {rendered}"
        );
    }

    #[test]
    fn staging_segments_gauge_is_recorded_and_renders() {
        set_staging_segments("metrics_facade_test_state", 3);

        let rendered = Metrics::new().render_prometheus();
        assert!(
            rendered.contains("trellis_staging_segments"),
            "rendered output missing the segment-state gauge: {rendered}"
        );
        assert!(
            rendered.contains("metrics_facade_test_state"),
            "rendered output missing the state label: {rendered}"
        );
    }

    /// A thread with a local recorder set (a test's own registry) can be the
    /// first to build the global one. Its descriptions must still land on
    /// the global recorder, or every `# HELP` line is missing from the
    /// process's scrape.
    #[test]
    fn a_local_recorder_does_not_take_the_descriptions() {
        let local = PrometheusBuilder::new().build_recorder();
        let _guard = metrics::set_default_local_recorder(&local);

        let recorder = described_recorder(None);
        metrics::with_local_recorder(&recorder, || {
            metrics::counter!(CHANGES_APPLIED_METRIC, "transform" => "t").increment(1);
        });

        let rendered = recorder.handle().render();
        assert!(
            rendered.contains(&format!("# HELP {CHANGES_APPLIED_METRIC} ")),
            "the description went elsewhere: {rendered}"
        );
    }

    /// Runs `f` with a registry of the test's own as the recorder, built as
    /// the global one is (this crate's buckets and descriptions, and
    /// `gauge_idle_timeout` on gauges). `f` gets the registry's rendering.
    fn local(gauge_idle_timeout: Option<Duration>, f: impl FnOnce(&dyn Fn() -> String)) {
        let recorder = described_recorder(gauge_idle_timeout);
        let render = || recorder.handle().render();
        metrics::with_local_recorder(&recorder, || f(&render));
    }

    fn name(s: &str) -> Arc<str> {
        Arc::from(s)
    }

    /// The value of the series `metric` whose label block contains every one
    /// of `labels`, if exactly one does.
    fn sample(rendered: &str, metric: &str, labels: &[&str]) -> Option<f64> {
        let mut found = rendered.lines().filter(|line| {
            line.strip_prefix(metric)
                .is_some_and(|rest| rest.starts_with('{'))
                && labels.iter().all(|label| line.contains(label))
        });
        let line = found.next()?;
        assert!(
            found.next().is_none(),
            "more than one series matches {labels:?}: {rendered}"
        );
        line.rsplit(' ').next()?.parse().ok()
    }

    fn label(instance: &str) -> String {
        format!("{INSTANCE_LABEL}=\"{instance}\"")
    }

    /// Records one of every metric this module has, under the current
    /// instance.
    fn record_everything() {
        record_build_statement(BuildStatement::Plan, Duration::from_millis(1));
        record_join_lock_wait("t", Duration::from_millis(1));
        record_build_chunk(Duration::from_millis(1), 1);
        increment_build_chunk_lock_timeouts();
        increment_column_pause_lock_timeouts("pause");
        increment_rotation_deferred();
        increment_capture_auto_rebuilds("public.t", CaptureRebuildCause::ValueRewrite);
        increment_held_key_retries(1);
        increment_held_key_retries_succeeded(1);
        record_transform_latency("t", Duration::from_millis(1));
        record_end_to_end_latency("t", Duration::from_millis(1));
        increment_changes_applied("t", 1);
        set_staging_segments("active", 1);
        set_ring_gauges(ring_reading(&[("public.t", 1)]));
        set_status_gauges(status_reading());
        set_staging_leader(true);
    }

    /// A reading with a distinct count in every series.
    fn status_reading() -> StatusGauges {
        StatusGauges {
            definitions: BTreeMap::from([("live", 4), ("paused", 3), ("quarantined", 1)]),
            paused_by: BTreeMap::from([("operator", 1), ("disruption", 2)]),
            reading_paused_columns: 10,
            held_keys: 5,
            quarantined_columns: 6,
            drain_failures: 7,
            capture_waits: 8,
            capture_failures: 9,
            drain_workers: 2,
        }
    }

    fn ring_reading(tables: &[(&str, u64)]) -> RingGauges {
        RingGauges {
            rows: 7,
            bytes: 4096,
            oldest_undrained_age: Duration::from_secs(90),
            fan_out_pending: 4,
            fan_out_oldest_age: Duration::from_secs(700),
            reclaim_age: Duration::from_secs(30),
            undrained_bytes: tables
                .iter()
                .map(|(table, bytes)| (table.to_string(), *bytes))
                .collect(),
        }
    }

    /// The ring gauges carry the reading; a source table the next reading
    /// drops is set to 0 once; and the housekeeping-less refresh sets the
    /// last reading again.
    #[test]
    fn the_ring_gauges_follow_the_last_reading() {
        local(None, |render| {
            let instance = "ring_gauges/trellis";
            let inst = name(instance);
            let table = |rendered: &str, table: &str| {
                sample(
                    rendered,
                    RING_UNDRAINED_BYTES_METRIC,
                    &[&label(instance), &format!("source_table=\"{table}\"")],
                )
            };
            instance_log::run_scoped(&inst, || {
                set_ring_gauges(ring_reading(&[("public.a", 300), ("public.b", 100)]))
            });
            let rendered = render();
            let gauge = |metric: &str| sample(&rendered, metric, &[&label(instance)]);
            assert_eq!(gauge(RING_ROWS_METRIC), Some(7.0), "{rendered}");
            assert_eq!(gauge(RING_BYTES_METRIC), Some(4096.0), "{rendered}");
            assert_eq!(
                gauge(RING_OLDEST_UNDRAINED_AGE_METRIC),
                Some(90.0),
                "{rendered}"
            );
            assert_eq!(gauge(RING_RECLAIM_AGE_METRIC), Some(30.0), "{rendered}");
            assert_eq!(gauge(JOIN_FAN_OUT_PENDING_METRIC), Some(4.0), "{rendered}");
            assert_eq!(
                gauge(JOIN_FAN_OUT_OLDEST_AGE_METRIC),
                Some(700.0),
                "{rendered}"
            );
            assert_eq!(table(&rendered, "public.a"), Some(300.0), "{rendered}");
            assert_eq!(table(&rendered, "public.b"), Some(100.0), "{rendered}");

            instance_log::run_scoped(&inst, || set_ring_gauges(ring_reading(&[("public.a", 50)])));
            let rendered = render();
            assert_eq!(table(&rendered, "public.a"), Some(50.0), "{rendered}");
            assert_eq!(
                table(&rendered, "public.b"),
                Some(0.0),
                "a table that drained is set to 0, not left at its last size: {rendered}"
            );

            // The refresh republishes the last reading, without the zeroed
            // table (it is left to expire).
            instance_log::run_scoped(&inst, || {
                set_ring_gauges(ring_reading(&[("public.a", 60)]));
                refresh_instance_gauges();
            });
            let rendered = render();
            assert_eq!(table(&rendered, "public.a"), Some(60.0), "{rendered}");
            assert_eq!(
                sample(&rendered, RING_ROWS_METRIC, &[&label(instance)]),
                Some(7.0)
            );
        });
    }

    /// The status gauges carry the reading, each status and cause under its
    /// label; the next reading replaces every one, a condition that cleared
    /// reading 0; and the refresh sets the last reading again.
    #[test]
    fn the_status_gauges_follow_the_last_reading() {
        local(None, |render| {
            let instance = "status_gauges/trellis";
            let inst = name(instance);
            let get = |rendered: &str, metric: &str, extra: &[&str]| {
                let mut labels = vec![label(instance)];
                labels.extend(extra.iter().map(|l| l.to_string()));
                let labels: Vec<&str> = labels.iter().map(String::as_str).collect();
                sample(rendered, metric, &labels)
            };
            instance_log::run_scoped(&inst, || set_status_gauges(status_reading()));
            let rendered = render();
            for (status, count) in [("live", 4.0), ("paused", 3.0), ("quarantined", 1.0)] {
                assert_eq!(
                    get(
                        &rendered,
                        DEFINITIONS_METRIC,
                        &[&format!("status=\"{status}\"")]
                    ),
                    Some(count),
                    "{rendered}"
                );
            }
            for (cause, count) in [("operator", 1.0), ("disruption", 2.0)] {
                assert_eq!(
                    get(
                        &rendered,
                        PAUSED_DEFINITIONS_METRIC,
                        &[&format!("cause=\"{cause}\"")]
                    ),
                    Some(count),
                    "{rendered}"
                );
            }
            for (metric, count) in [
                (READING_PAUSED_COLUMNS_METRIC, 10.0),
                (HELD_KEYS_METRIC, 5.0),
                (QUARANTINED_COLUMNS_METRIC, 6.0),
                (DRAIN_FAILURES_METRIC, 7.0),
                (DRAIN_WORKERS_METRIC, 2.0),
            ] {
                assert_eq!(
                    get(&rendered, metric, &[]),
                    Some(count),
                    "{metric}: {rendered}"
                );
            }
            assert_eq!(
                get(&rendered, CAPTURE_HOLDUPS_METRIC, &["kind=\"wait\""]),
                Some(8.0)
            );
            assert_eq!(
                get(&rendered, CAPTURE_HOLDUPS_METRIC, &["kind=\"failure\""]),
                Some(9.0)
            );

            // The next reading: everything cleared but the paused count the
            // operator holds.
            let cleared = StatusGauges {
                definitions: BTreeMap::from([("live", 0), ("paused", 1), ("quarantined", 0)]),
                paused_by: BTreeMap::from([("operator", 1), ("disruption", 0)]),
                ..StatusGauges::default()
            };
            instance_log::run_scoped(&inst, || {
                set_status_gauges(cleared);
                refresh_instance_gauges();
            });
            let rendered = render();
            let zero_but = [
                (DEFINITIONS_METRIC, "status=\"live\"", 0.0),
                (DEFINITIONS_METRIC, "status=\"paused\"", 1.0),
                (PAUSED_DEFINITIONS_METRIC, "cause=\"disruption\"", 0.0),
                (PAUSED_DEFINITIONS_METRIC, "cause=\"operator\"", 1.0),
                (CAPTURE_HOLDUPS_METRIC, "kind=\"wait\"", 0.0),
            ];
            for (metric, extra, count) in zero_but {
                assert_eq!(get(&rendered, metric, &[extra]), Some(count), "{rendered}");
            }
            for metric in [
                READING_PAUSED_COLUMNS_METRIC,
                HELD_KEYS_METRIC,
                QUARANTINED_COLUMNS_METRIC,
                DRAIN_FAILURES_METRIC,
                DRAIN_WORKERS_METRIC,
            ] {
                assert_eq!(
                    get(&rendered, metric, &[]),
                    Some(0.0),
                    "{metric}: {rendered}"
                );
            }
        });
    }

    /// A staging worker reports 1 as it takes the lock and 0 as it loses it;
    /// a worker that has lost it forgets what it read as leader, so those
    /// gauges drop out (the next leader reports them afresh) while the 0
    /// stays, and a worker that leads keeps its gauges.
    #[test]
    fn a_process_that_stops_leading_reports_0_and_stops_setting_what_it_read() {
        let timeout = Duration::from_millis(1);
        local(Some(timeout), |render| {
            let (leader, lost) = (name("leads/trellis"), name("lost/trellis"));
            for instance in [&leader, &lost] {
                instance_log::run_scoped(instance, || {
                    set_staging_leader(true);
                    set_staging_segments("active", 1);
                    set_ring_gauges(ring_reading(&[]));
                    set_status_gauges(status_reading());
                });
            }
            let first = render();
            for instance in ["leads/trellis", "lost/trellis"] {
                assert_eq!(
                    sample(&first, STAGING_LEADER_METRIC, &[&label(instance)]),
                    Some(1.0),
                    "{first}"
                );
            }

            instance_log::run_scoped(&lost, || set_staging_leader(false));
            std::thread::sleep(timeout * 5);
            for instance in [&leader, &lost] {
                instance_log::run_scoped(instance, refresh_instance_gauges);
            }
            let second = render();

            let read = |instance: &str, metric: &str| sample(&second, metric, &[&label(instance)]);
            for (metric, value) in [
                (RING_ROWS_METRIC, 7.0),
                (DRAIN_WORKERS_METRIC, 2.0),
                (HELD_KEYS_METRIC, 5.0),
            ] {
                assert_eq!(
                    read("leads/trellis", metric),
                    Some(value),
                    "{metric}: {second}"
                );
                assert_eq!(read("lost/trellis", metric), None, "{metric}: {second}");
            }
            assert_eq!(
                sample(&second, STAGING_SEGMENTS_METRIC, &[&label("lost/trellis")]),
                None,
                "{second}"
            );
            assert_eq!(read("leads/trellis", STAGING_LEADER_METRIC), Some(1.0));
            assert_eq!(
                read("lost/trellis", STAGING_LEADER_METRIC),
                Some(0.0),
                "{second}"
            );
        });
    }

    /// Two instances in one process write the same transform
    /// name and stay two series, each with its own count.
    #[test]
    fn two_instances_writing_the_same_transform_stay_two_series() {
        local(None, |render| {
            let (a, b) = (name("db_a/trellis"), name("db_b/trellis"));
            instance_log::run_scoped(&a, || {
                increment_changes_applied("same", 1);
                record_transform_latency("same", Duration::from_millis(10));
            });
            instance_log::run_scoped(&b, || {
                increment_changes_applied("same", 2);
                increment_changes_applied("same", 4);
            });

            let rendered = render();
            let applied = |instance: &str| {
                sample(
                    &rendered,
                    CHANGES_APPLIED_METRIC,
                    &[&label(instance), "transform=\"same\""],
                )
            };
            assert_eq!(applied("db_a/trellis"), Some(1.0), "{rendered}");
            assert_eq!(applied("db_b/trellis"), Some(6.0), "{rendered}");
            assert_eq!(
                sample(
                    &rendered,
                    &format!("{TRANSFORM_LATENCY_METRIC}_count"),
                    &[&label("db_a/trellis")]
                ),
                Some(1.0),
                "{rendered}"
            );
            assert_eq!(
                sample(
                    &rendered,
                    &format!("{TRANSFORM_LATENCY_METRIC}_count"),
                    &[&label("db_b/trellis")]
                ),
                None,
                "{rendered}"
            );
        });
    }

    /// Each instance's gauges keep their own value, and the
    /// build chunk maximum is per instance.
    #[test]
    fn each_instances_gauges_keep_their_own_value() {
        local(None, |render| {
            let (a, b) = (name("gauge_a/trellis"), name("gauge_b/trellis"));
            instance_log::run_scoped(&a, || {
                set_staging_segments("active", 3);
                record_build_chunk(Duration::from_secs(5), 1);
                record_build_chunk(Duration::from_secs(2), 1);
            });
            instance_log::run_scoped(&b, || {
                set_staging_segments("active", 9);
                record_build_chunk(Duration::from_secs(1), 1);
            });

            let rendered = render();
            let segments = |instance: &str| {
                sample(
                    &rendered,
                    STAGING_SEGMENTS_METRIC,
                    &[&label(instance), "state=\"active\""],
                )
            };
            assert_eq!(segments("gauge_a/trellis"), Some(3.0), "{rendered}");
            assert_eq!(segments("gauge_b/trellis"), Some(9.0), "{rendered}");
            let max =
                |instance: &str| sample(&rendered, BUILD_CHUNK_MAX_METRIC, &[&label(instance)]);
            assert_eq!(max("gauge_a/trellis"), Some(5.0), "{rendered}");
            assert_eq!(max("gauge_b/trellis"), Some(1.0), "{rendered}");
        });
    }

    /// The deprecated `trellis_seal_refused_total` moves with its successor.
    #[test]
    fn deprecated_seal_refused_counts_with_rotation_deferred() {
        local(None, |render| {
            instance_log::run_scoped(&name("rot/trellis"), || {
                increment_rotation_deferred();
                increment_rotation_deferred();
            });
            let rendered = render();
            let value = |metric| sample(&rendered, metric, &["instance=\"rot/trellis\""]);
            assert_eq!(value(ROTATION_DEFERRED_METRIC), Some(2.0), "{rendered}");
            assert_eq!(value(SEAL_REFUSED_METRIC), Some(2.0), "{rendered}");
        });
    }

    /// Every series carries the label, including one recorded
    /// outside any instance.
    #[test]
    fn every_series_carries_the_instance_label() {
        local(None, |render| {
            instance_log::run_scoped(&name("every/trellis"), record_everything);
            record_everything();

            let rendered = render();
            let series: Vec<&str> = rendered
                .lines()
                .filter(|line| !line.is_empty() && !line.starts_with('#'))
                .collect();
            assert!(series.len() > 12, "{rendered}");
            for line in &series {
                assert!(
                    line.contains(&label("every/trellis")) || line.contains(&label("unknown")),
                    "a series without the instance label: {line}"
                );
            }
            for metric in [
                BUILD_STATEMENT_METRIC,
                JOIN_LOCK_WAIT_METRIC,
                BUILD_CHUNK_METRIC,
                BUILD_CHUNK_MAX_METRIC,
                BUILD_ROWS_METRIC,
                BUILD_CHUNK_LOCK_TIMEOUTS_METRIC,
                COLUMN_PAUSE_LOCK_TIMEOUTS_METRIC,
                ROTATION_DEFERRED_METRIC,
                SEAL_REFUSED_METRIC,
                CAPTURE_AUTO_REBUILDS_METRIC,
                HELD_KEY_RETRIES_METRIC,
                HELD_KEY_RETRIES_SUCCEEDED_METRIC,
                TRANSFORM_LATENCY_METRIC,
                END_TO_END_LATENCY_METRIC,
                CHANGES_APPLIED_METRIC,
                STAGING_SEGMENTS_METRIC,
                RING_ROWS_METRIC,
                RING_BYTES_METRIC,
                RING_OLDEST_UNDRAINED_AGE_METRIC,
                RING_RECLAIM_AGE_METRIC,
                RING_UNDRAINED_BYTES_METRIC,
                DEFINITIONS_METRIC,
                PAUSED_DEFINITIONS_METRIC,
                READING_PAUSED_COLUMNS_METRIC,
                HELD_KEYS_METRIC,
                QUARANTINED_COLUMNS_METRIC,
                DRAIN_FAILURES_METRIC,
                CAPTURE_HOLDUPS_METRIC,
                STAGING_LEADER_METRIC,
                DRAIN_WORKERS_METRIC,
            ] {
                assert!(
                    series
                        .iter()
                        .any(|line| line.starts_with(metric)
                            && line.contains(&label("every/trellis"))),
                    "{metric} was not recorded under the instance: {rendered}"
                );
            }
        });
    }

    /// A new recording site must go through the label: no `metrics` macro in
    /// this file's non-test code leaves it out.
    #[test]
    fn every_recording_macro_names_the_instance_label() {
        let source = include_str!("metrics.rs");
        let code = source.split("#[cfg(test)]\nmod tests").next().unwrap();
        let mut sites = 0;
        for macro_name in ["counter!(", "gauge!(", "histogram!("] {
            // Imported (`use metrics::counter;`) or by path, but not the
            // `describe_*!` registrations, which name no series.
            for (at, _) in code
                .match_indices(macro_name)
                .filter(|(at, _)| !code[..*at].ends_with("describe_"))
            {
                let call = &code[at..];
                let call = &call[..call.find(')').unwrap()];
                sites += 1;
                assert!(
                    call.contains("INSTANCE_LABEL"),
                    "no instance label: {call})"
                );
            }
        }
        assert!(sites >= 18, "found {sites} recording sites");
    }

    fn rust_files(dir: &std::path::Path, into: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                rust_files(&path, into);
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                into.push(path);
            }
        }
    }

    /// Every series is recorded in this file, where the test above checks
    /// its label: no other file of the crate calls a `metrics` macro.
    #[test]
    fn no_other_file_records_a_metric() {
        let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut files = Vec::new();
        rust_files(&src, &mut files);
        let offenders: Vec<String> = files
            .iter()
            .filter(|file| **file != src.join("metrics.rs"))
            .filter(|file| {
                let text = std::fs::read_to_string(file).unwrap();
                ["counter!(", "gauge!(", "histogram!("]
                    .iter()
                    .any(|name| text.contains(name))
            })
            .map(|file| file.display().to_string())
            .collect();
        assert!(
            offenders.is_empty(),
            "record through crate::metrics, so the series carries trellis_instance: {offenders:?}"
        );
    }

    /// A gauge nothing sets for the idle timeout drops out, one
    /// the running instance sets again stays, and counters never drop.
    #[test]
    fn a_stopped_instances_gauges_expire_and_a_running_ones_stay() {
        // Every render is one look at each gauge; a gauge unchanged since
        // the last look and older than the timeout is dropped on this one.
        let timeout = Duration::from_millis(1);
        local(Some(timeout), |render| {
            let (running, stopped) = (
                name("expiry_running/trellis"),
                name("expiry_stopped/trellis"),
            );
            for instance in [&running, &stopped] {
                instance_log::run_scoped(instance, || {
                    set_staging_segments("active", 1);
                    record_build_chunk(Duration::from_millis(7), 1);
                });
            }
            let first = render();
            for instance in ["expiry_running/trellis", "expiry_stopped/trellis"] {
                assert!(
                    sample(&first, STAGING_SEGMENTS_METRIC, &[&label(instance)]).is_some(),
                    "{first}"
                );
            }

            std::thread::sleep(timeout * 5);
            // The running instance's tick.
            instance_log::run_scoped(&running, refresh_instance_gauges);
            let second = render();

            let gauges = |instance: &str| {
                (
                    sample(&second, STAGING_SEGMENTS_METRIC, &[&label(instance)]),
                    sample(&second, BUILD_CHUNK_MAX_METRIC, &[&label(instance)]),
                )
            };
            assert_eq!(
                gauges("expiry_running/trellis"),
                (Some(1.0), Some(0.007)),
                "{second}"
            );
            assert_eq!(gauges("expiry_stopped/trellis"), (None, None), "{second}");
            assert_eq!(
                sample(
                    &second,
                    &format!("{BUILD_CHUNK_METRIC}_count"),
                    &[&label("expiry_stopped/trellis")]
                ),
                Some(1.0),
                "a histogram must outlive its instance: {second}"
            );
            assert_eq!(
                sample(
                    &second,
                    BUILD_ROWS_METRIC,
                    &[&label("expiry_stopped/trellis")]
                ),
                Some(1.0),
                "a counter must outlive its instance: {second}"
            );
        });
    }

    /// The control for the expiry test above: the same two looks at a
    /// recorder built without an idle timeout keep the gauge, so it is the
    /// timeout that drops one.
    #[test]
    fn without_an_idle_timeout_a_gauge_is_kept() {
        local(None, |render| {
            instance_log::run_scoped(&name("no_expiry/trellis"), || {
                set_staging_segments("active", 2)
            });
            let _ = render();
            std::thread::sleep(Duration::from_millis(5));
            let gauge = sample(
                &render(),
                STAGING_SEGMENTS_METRIC,
                &[&label("no_expiry/trellis")],
            );
            assert_eq!(gauge, Some(2.0));
        });
    }

    /// `trellis_instance_up` is 1 while a handle runs and stays
    /// listed at 0 after the last one stops.
    #[test]
    fn instance_up_is_one_while_running_and_zero_after() {
        let running = Running::default();
        let render = |running: &Running| {
            let mut out = String::new();
            running.render(&mut out);
            out
        };
        assert_eq!(render(&running), "", "no instance seen, no series");

        let (a, b) = (name("up_a/trellis"), name("up_b/trellis"));
        running.start(&a);
        running.start(&a);
        running.start(&b);
        let rendered = render(&running);
        assert!(
            rendered.contains(&format!("# TYPE {INSTANCE_UP_METRIC} gauge")),
            "{rendered}"
        );
        assert_eq!(
            sample(&rendered, INSTANCE_UP_METRIC, &[&label("up_a/trellis")]),
            Some(1.0)
        );
        assert_eq!(
            sample(&rendered, INSTANCE_UP_METRIC, &[&label("up_b/trellis")]),
            Some(1.0)
        );

        running.stop(&b);
        running.stop(&a);
        let rendered = render(&running);
        assert_eq!(
            sample(&rendered, INSTANCE_UP_METRIC, &[&label("up_a/trellis")]),
            Some(1.0),
            "a second handle of the instance still runs"
        );
        assert_eq!(
            sample(&rendered, INSTANCE_UP_METRIC, &[&label("up_b/trellis")]),
            Some(0.0)
        );

        running.stop(&a);
        running.stop(&a);
        let rendered = render(&running);
        assert_eq!(
            sample(&rendered, INSTANCE_UP_METRIC, &[&label("up_a/trellis")]),
            Some(0.0),
            "{rendered}"
        );
    }

    /// The process-wide registry follows the handle's life, and its series
    /// reach the scrape body.
    #[test]
    fn a_running_instance_guard_drives_the_rendered_series() {
        let instance = name("guard_test/trellis");
        let guard = RunningInstance::new(&instance);
        let up = |rendered: &str| {
            sample(
                rendered,
                INSTANCE_UP_METRIC,
                &[&label("guard_test/trellis")],
            )
        };
        assert_eq!(up(&Metrics::new().render_prometheus()), Some(1.0));
        drop(guard);
        assert_eq!(up(&Metrics::new().render_prometheus()), Some(0.0));
    }

    #[test]
    fn a_label_value_is_escaped() {
        assert_eq!(escape_label_value("a\"b\\c\nd"), "a\\\"b\\\\c\\nd");
    }

    /// The rendered body's shape. A byte-exact snapshot doesn't fit: the
    /// registry is one process-wide global shared by every test in this
    /// binary, so the set and order of series depend on which tests ran
    /// first. Instead this asserts valid Prometheus text exposition format:
    /// every metric this crate records gets a `# HELP`/`# TYPE` pair, and
    /// every non-comment sample line parses as `name{labels} value`.
    #[test]
    fn render_prometheus_produces_a_valid_exposition_format_body() {
        record_transform_latency("metrics_shape_test_target", Duration::from_millis(42));
        increment_changes_applied("metrics_shape_test_target", 1);
        record_end_to_end_latency("metrics_shape_test_target", Duration::from_millis(84));
        set_staging_segments("metrics_shape_test_state", 7);

        let rendered = Metrics::new().render_prometheus();

        for metric in [
            TRANSFORM_LATENCY_METRIC,
            CHANGES_APPLIED_METRIC,
            END_TO_END_LATENCY_METRIC,
            STAGING_SEGMENTS_METRIC,
        ] {
            assert!(
                rendered.contains(&format!("# HELP {metric} ")),
                "rendered output missing a HELP line for {metric}: {rendered}"
            );
            assert!(
                rendered.contains(&format!("# TYPE {metric} ")),
                "rendered output missing a TYPE line for {metric}: {rendered}"
            );
        }

        // Shape-check every non-comment, non-blank line against the
        // exposition format's sample-line grammar (metric name, optional
        // `{label="value", ...}` block, whitespace, a value) — loose enough
        // to tolerate metrics-exporter-prometheus's own label/bucket
        // ordering, strict enough to catch a gross regression (labels or
        // values landing somewhere they shouldn't).
        let sample_line =
            Regex::new(r#"^[a-zA-Z_:][a-zA-Z0-9_:]*(\{[^}]*\})?\s+\S+$"#).expect("valid regex");
        for line in rendered.lines() {
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            assert!(
                sample_line.is_match(line),
                "line does not look like a valid Prometheus sample: {line:?}"
            );
        }

        assert!(
            rendered.contains("metrics_shape_test_target"),
            "rendered output missing the transform label: {rendered}"
        );
        assert!(
            rendered.contains("metrics_shape_test_state"),
            "rendered output missing the state label: {rendered}"
        );
    }
}
