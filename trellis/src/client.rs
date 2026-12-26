//! The Client runtime: the one thing an embedder starts to get a live
//! Trellis pipeline — capture-trigger installation, ring maintenance
//! (seal/recover/reclaim), and N application workers draining sealed
//! batches into target tables.
//!
//! [`Client::start`] spawns one dedicated `std::thread` owning its own
//! `tokio` runtime; everything else runs as tasks inside that runtime. The
//! calling thread needs no runtime of its own, and every task here shares
//! one runtime (the shutdown signal, the pool).
//!
//! Two independent knobs, per the constructor contract:
//!
//! - `staging_worker: bool` — whether this client also owns capture
//!   installation and ring maintenance. Any number of clients may set it:
//!   one takes the instance's producer lock and leads, the rest stand by,
//!   polling for the lock every few seconds, and take over when the leader
//!   goes away. A fleet needs at least one; the clients that only drain
//!   (any number, across any number of processes) set only
//!   `application_threads`.
//! - `application_threads: usize` — how many app-worker tasks this client
//!   runs, each independently claiming and draining sealed batches. Zero is
//!   legal: a staging-only client stages and seals but drains nothing.
//!
//! **Which tables to capture** (ADR-0002): the
//! staging worker derives them from the catalog alone
//! ([`defs::tables_to_capture`]), at startup and on every reconcile pass
//! ([`capture::reconcile`]). There is no caller-supplied list: a table's
//! capture triggers are installed once a registered definition reads it and
//! uninstalled once none does, and the staging worker is the only process
//! that changes them, including after a `DROP`. A staging worker may start
//! with an empty catalog; it captures nothing until something is registered.
//! Changes are staged by the triggers in the writers' own transactions;
//! nothing reads the WAL.
//!
//! **Wake channel**: [`ClientOptions::wake_channel`], by default
//! [`default_wake_channel`] of the catalog schema, is the one Postgres
//! `LISTEN/NOTIFY` channel a completed seal and apply's downstream
//! propagation notify, and the one every idle app-worker task `LISTEN`s on.
//! Each instance in a database has its own default channel, so it never
//! wakes another instance's workers.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::{Duration, Instant};

use tokio::sync::watch;

use crate::capture::{self, CaptureError};
use crate::config::Config;
use crate::defs::chunk_queue;
use crate::defs::{self, CatalogError};
use crate::error_code::{self, ErrorCode, ErrorId, Message as _};
use crate::handover::{self, Verdict};
use crate::intake::IntakeError;
use crate::pool::{Pool, quote_ident};
use crate::staging::quarantine::HeldKeyRetry;
use crate::staging::{
    self, ApplyError, HeartbeatDaemon, HeartbeatDaemonConfig, ProducerSession, StagingError,
};

// ---------------------------------------------------------------------
// Options
// ---------------------------------------------------------------------

/// Configuration for [`Client::start`].
///
/// Every field beyond `staging_worker`/`application_threads` has a sensible
/// default (see [`Default`]) — most embedders should only need to set the
/// two the constructor contract calls out.
#[derive(Debug, Clone)]
pub struct ClientOptions {
    /// Whether this client owns capture installation and ring maintenance
    /// (seal/recover/reclaim). Any number of clients may set this: one
    /// takes the producer lock and leads, the rest stand by and take over
    /// when it goes away. A fleet needs at least one.
    pub staging_worker: bool,
    /// How many independent application-worker tasks this client runs.
    /// Zero is legal — a staging-only client.
    pub application_threads: usize,
    /// The `LISTEN/NOTIFY` channel shared by seals,
    /// apply's downstream propagation, and every idle app-worker task's
    /// `LISTEN`. `None` (the default) uses `default_wake_channel` of the
    /// client's catalog schema, so each instance in a database wakes only
    /// its own workers; `Some` overrides it. Read the channel a client uses
    /// with [`Self::wake_channel_for`].
    pub wake_channel: Option<String>,
    /// How long a claim may sit unrefreshed before it's taken back: ring
    /// segment claims by `staging::reclaim_stale` (the maintenance loop,
    /// only when `staging_worker` is set), and backfill-chunk claims by
    /// `chunk_queue::reclaim_stale_chunks` (one sweep per client with
    /// `application_threads > 0`, regardless of `staging_worker`, run every
    /// third of this TTL, or of `staging::DEFAULT_RECLAIM_TTL` if that is
    /// shorter, for as long as one of its app-worker tasks runs).
    ///
    /// The same task refreshes the client's worker-registry row, which
    /// [`crate::app::Trellis::has_live_drain_workers`] reads against
    /// `staging::DEFAULT_RECLAIM_TTL` whatever this is set to.
    ///
    /// Must be at least twice `HeartbeatDaemonConfig::interval` (see
    /// [`Self::heartbeat`]), or [`Client::start`] rejects the options with
    /// [`ClientError::HeartbeatNotUnderReclaimTtl`]: a live worker only
    /// refreshes its claims once per heartbeat interval, so a TTL at or
    /// under that interval reclaims claims out from under workers that are
    /// still running them.
    pub reclaim_ttl: Duration,
    /// How often the maintenance loop ticks. Every tick seals; the rest of
    /// its work runs every [`Self::housekeeping_interval`].
    pub maintenance_interval: Duration,
    /// How often the maintenance loop runs its housekeeping: stuck-seal
    /// recovery, the stale-claim, stale-worker and stale-drainer reclaims,
    /// segment retirement, tombstone collection and the segment-state gauge.
    /// Sealing stays on every `maintenance_interval` tick, because a write
    /// waits on it; none of these does. What the interval adds, at most: a
    /// stuck seal is recovered `housekeeping_interval` later than its age
    /// gate, a dead worker's claim
    /// is reclaimed that much later than `reclaim_ttl`, and a tombstone, a
    /// drained segment's ring slot and the gauge lag by that much. A full ring
    /// does not wait for it: a refused seal retires drained segments itself,
    /// and the housekeeping still runs on schedule while the ring stays full.
    /// Nor does a tombstone backlog: while a collection pass may have stopped
    /// at its per-ledger cap, the next tick collects again. The effective
    /// interval is at most a sixth of `reclaim_ttl`, so a short TTL keeps its
    /// proportions. The first tick runs the housekeeping at once, and a pass
    /// that fails is retried on the next tick.
    pub housekeeping_interval: Duration,
    /// How often the maintenance loop re-derives the desired source-table
    /// set from the catalog and re-runs the capture reconcile
    /// (`capture::reconcile`) and the start of the builds it readies
    /// against it — so a transform registered while the client runs gets
    /// captured and backfilled without a restart, and a table whose last
    /// reader was dropped loses its capture triggers. Coarser
    /// than `maintenance_interval` by default: unlike seal/reclaim, this does
    /// a catalog query and (when a table is newly read) a `CREATE TRIGGER`,
    /// neither of which needs sub-second freshness.
    pub reconcile_interval: Duration,
    /// The window `staging::count_live_drainers` uses to size a claim's
    /// share of a batch's buckets: a drain thread counts while its `drainers`
    /// row was refreshed within it. A client refreshes the rows of its running
    /// drain threads once per third of this window (and once at start), in
    /// one statement from one task, so a thread busy in a long drain still
    /// counts and a thread that has exited stops counting within the window.
    /// A refresh has to commit inside the window, after the pass's pool
    /// checkout and round trip, so keep it at a few seconds or more; a row
    /// that misses the window only makes peers' shares larger until the next
    /// refresh. Give every process of a fleet the same value: a peer
    /// refreshing on a third of a longer window drops out of a shorter one.
    pub drainer_window: Duration,
    /// The out-of-band heartbeat daemon's tick interval and idle-exit
    /// timeout, one per app-worker task. The same interval also paces each
    /// in-flight backfill chunk's claim refresh. Its `interval` must be at
    /// most half of `reclaim_ttl` (see that field).
    pub heartbeat: HeartbeatDaemonConfig,
    /// How long an app-worker task's idle `LISTEN` wait sits before polling
    /// `next_claimable_segment` again anyway (a floor under `NOTIFY`
    /// delivery, and the only wake source while the listener connection is
    /// down: the worker reopens it in the background with backoff).
    pub poll_interval: Duration,
    /// The longest an idle app-worker task sits between looks at the queue.
    /// A worker that finds nothing claimable, and nothing building,
    /// doubles its wait from [`Self::poll_interval`] up to this, because every
    /// change that makes work claimable wakes it: a seal and an
    /// apply `NOTIFY` the wake channel, and the database announces build work
    /// (a chunk created, released, reclaimed or retried, a definition
    /// entering `backfilling`) on its own channel with triggers. The one edge
    /// nothing announces is a chunk's `next_attempt_at` coming due, which the
    /// worker schedules itself. So this bounds only a missed notification,
    /// and it applies only while the worker's `LISTEN` is up; with the
    /// listener down the worker polls every `poll_interval`. Set equal to
    /// `poll_interval` to turn the backoff off.
    ///
    /// The `self_check` job worker backs off the same way: a queued
    /// job announces itself on the work channel, and a job a dead worker left
    /// `running` is found within this past its reclaim TTL.
    pub idle_wake_cap: Duration,
    /// The most folded records one drain batch holds at once
    /// (ADR-0002): a segment share larger than this drains in pages of at most
    /// this many, each its own compute-and-apply transaction, so a worker's
    /// memory is bounded by this cap rather than by how large a segment grew
    /// (a backlog built while drains were behind).
    /// Several small sealed segments coalesce into one drain only while their
    /// ring rows sum to at most this. Defaults to
    /// `staging::DEFAULT_DRAIN_BATCH_CAP` (100,000); peak drain memory is
    /// about `application_threads` × this × bytes per change. Zero is treated
    /// as one.
    ///
    /// A share over the cap is folded once into a session `TEMP` table on a
    /// Postgres connection the drain opens outside the pool and closes when
    /// it finishes, so while paging a client holds up to
    /// `application_threads` connections beyond its pools. Leave that
    /// headroom under the server's `max_connections`: without it, an
    /// oversized share fails to connect, is released, and retries each poll.
    pub drain_batch_cap: usize,
    /// Source rows per Re-derive build chunk, read by the drain
    /// worker that runs a build's plan job. Defaults to
    /// `staging::build::DEFAULT_CHUNK_ROWS`. Zero is treated as one.
    pub build_chunk_rows: i64,
    /// Caps the worker threads of the `tokio` runtime this client's
    /// background thread builds. `None` (the default) leaves `tokio`'s own
    /// default of one worker thread per core; `Some(0)` is an error
    /// ([`ClientError::Spawn`]), since a runtime with no workers couldn't run
    /// anything. The cap is per client: two clients in one process each build
    /// a runtime of this size, and no budget is shared between them.
    pub worker_threads: Option<usize>,
    /// Retries held quarantine keys automatically: the staging worker
    /// releases each once its backoff is up, on the housekeeping cadence
    /// ([`Self::housekeeping_interval`]). `None` (the default) retries
    /// nothing. See [`TrellisOptions::held_key_retry`](crate::TrellisOptions::held_key_retry).
    pub held_key_retry: Option<HeldKeyRetry>,
    /// How long the instance's owner version has to be silent (no live
    /// registry row, no claim) before a standing-by process of another
    /// version claims the instance (ADR-0023, rule 6). Longer than the gap
    /// between a deploy's `migrate` and its first background process.
    /// Default 10 minutes.
    pub claim_grace_period: Duration,
}

/// The default [`ClientOptions::claim_grace_period`]: 10 minutes.
pub(crate) const DEFAULT_CLAIM_GRACE_PERIOD: Duration = Duration::from_secs(600);

impl Default for ClientOptions {
    fn default() -> Self {
        Self {
            staging_worker: false,
            application_threads: 0,
            wake_channel: None,
            reclaim_ttl: staging::DEFAULT_RECLAIM_TTL,
            maintenance_interval: Duration::from_millis(300),
            housekeeping_interval: Duration::from_secs(5),
            reconcile_interval: Duration::from_secs(5),
            drainer_window: staging::DEFAULT_DRAINER_WINDOW,
            heartbeat: HeartbeatDaemonConfig::default(),
            poll_interval: Duration::from_millis(200),
            idle_wake_cap: Duration::from_secs(5),
            drain_batch_cap: staging::DEFAULT_DRAIN_BATCH_CAP,
            build_chunk_rows: staging::build::DEFAULT_CHUNK_ROWS,
            worker_threads: None,
            held_key_retry: None,
            claim_grace_period: DEFAULT_CLAIM_GRACE_PERIOD,
        }
    }
}

impl ClientOptions {
    /// The wake channel a client of catalog schema `schema` uses: the
    /// explicit [`Self::wake_channel`], else `default_wake_channel`.
    pub fn wake_channel_for(&self, schema: &str) -> String {
        self.wake_channel
            .clone()
            .unwrap_or_else(|| default_wake_channel(schema))
    }
}

/// The longest a `LISTEN/NOTIFY` channel name may be: Postgres's 63-byte
/// identifier limit, which `pg_notify` rejects an overlong name against.
const MAX_CHANNEL_BYTES: usize = 63;

/// The default wake channel for catalog schema `schema`: `<schema>_wake`, so
/// the default instance's channel is `trellis_wake`. A schema too long for
/// that to fit keeps a prefix of its name plus a hash of the whole name, the
/// way [`capture::sql::trigger_name`] does. Distinct schemas get distinct
/// channels, so a seal, drain or backfill in one instance never wakes
/// another instance's idle workers in the same database.
pub fn default_wake_channel(schema: &str) -> String {
    let suffix = "_wake";
    if schema.len() + suffix.len() <= MAX_CHANNEL_BYTES {
        return format!("{schema}{suffix}");
    }
    let hash = format!("{:016x}", capture::sql::fnv1a64(schema.as_bytes()));
    let prefix =
        capture::sql::truncate_to(schema, MAX_CHANNEL_BYTES - suffix.len() - 1 - hash.len());
    format!("{prefix}_{hash}{suffix}")
}

/// Builds a multi-thread `tokio` runtime, capping its worker-thread count at
/// `worker_threads` when given and leaving `tokio`'s own default (one worker
/// thread per core) otherwise. Shared by the client's background runtime
/// ([`ClientOptions::worker_threads`]) and the blocking wrapper's
/// ([`crate::TrellisOptions::worker_threads`]), so one option bounds both.
///
/// `Some(0)` is rejected here rather than passed through: `tokio`'s
/// `Builder::worker_threads` *panics* on zero, on the background thread,
/// and an FFI caller handing us an integer straight from Elixir or Ruby
/// can easily pass zero. It becomes an ordinary error instead.
///
/// Its worker and blocking-pool threads carry the engine clock of the thread
/// that builds it (`crate::clock`).
pub(crate) fn build_runtime(
    worker_threads: Option<usize>,
) -> std::io::Result<tokio::runtime::Runtime> {
    let clock = crate::clock::Inherit::capture();
    runtime_builder(worker_threads)?
        .on_thread_start(move || clock.enter())
        .build()
}

/// [`build_runtime`]'s builder, before it builds, for a caller that adds
/// hooks of its own ([`client_runtime`]).
fn runtime_builder(worker_threads: Option<usize>) -> std::io::Result<tokio::runtime::Builder> {
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    if let Some(worker_threads) = worker_threads {
        if worker_threads == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "worker_threads must be at least 1 when set; \
                 leave it as None for tokio's own per-core default",
            ));
        }
        builder.worker_threads(worker_threads);
    }
    builder.enable_all();
    Ok(builder)
}

/// The runtime [`Client::start_with_config`]'s background thread runs on,
/// sized by [`ClientOptions::worker_threads`]. Split out so the wiring is
/// unit-testable without a database.
///
/// The client keeps its own runtime rather than borrowing the caller's: it
/// is built on a plain OS thread and blocks until setup finishes, so it has
/// to work with no ambient runtime, and its tasks stay off the caller's
/// workers (a blocking wrapper's runtime services every call to the handle).
///
/// Each of its worker and blocking-pool threads logs under `instance` for its
/// whole life (`crate::instance_log`), so every task spawned onto it does.
fn client_runtime(
    options: &ClientOptions,
    instance: std::sync::Arc<str>,
) -> std::io::Result<tokio::runtime::Runtime> {
    // And its engine clock (`crate::clock`): the one the driving thread
    // carries.
    let clock = crate::clock::Inherit::capture();
    runtime_builder(options.worker_threads)?
        .on_thread_start(move || {
            crate::instance_log::enter_thread(&instance);
            clock.enter();
        })
        .build()
}

/// The option checks [`Client::start_with_config`] runs before spawning
/// anything, split out so they're unit-testable without a database.
fn validate_options(options: &ClientOptions) -> Result<(), ClientError> {
    if options.heartbeat.interval.saturating_mul(2) > options.reclaim_ttl {
        return Err(ClientError::HeartbeatNotUnderReclaimTtl {
            heartbeat_interval: options.heartbeat.interval,
            reclaim_ttl: options.reclaim_ttl,
        });
    }
    Ok(())
}

// ---------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------

/// Failure modes for [`Client::start`] and [`Client::shutdown`]. Composes
/// the crate's other error types via `From`. [`ClientError::code`] reports a
/// stable, coarse [`ErrorCode`] category for this error alongside its
/// `Display` message (ADR-0008).
#[derive(Debug)]
#[non_exhaustive]
pub enum ClientError {
    /// `heartbeat.interval` is more than half of `reclaim_ttl`. Claims
    /// would go stale between two refreshes of a live worker and be
    /// reclaimed and re-run by a peer while the worker is still running
    /// them. A chunk that takes longer than the TTL would then never finish,
    /// because each run's completion is discarded once the claim has moved.
    HeartbeatNotUnderReclaimTtl {
        /// The configured `heartbeat.interval`.
        heartbeat_interval: Duration,
        /// The configured `reclaim_ttl`.
        reclaim_ttl: Duration,
    },
    /// The background thread failed to spawn.
    Spawn(std::io::Error),
    /// The background thread exited (panicked, or its `run` future dropped
    /// its ready-sender) before ever signalling ready.
    ThreadExitedBeforeReady,
    /// [`Client::shutdown`]'s `spawn_blocking` join of the background
    /// thread panicked.
    ThreadPanicked,
    /// A connection/config-layer failure (see [`crate::error::Error`]).
    Config(crate::error::Error),
    /// A direct Postgres protocol/query error, for statements this module
    /// runs itself.
    Db(tokio_postgres::Error),
    /// Reading the catalog for the tables to capture at startup failed.
    Catalog(CatalogError),
    /// A failure from the staging ring (session guards, seal, liveness).
    Staging(StagingError),
    /// A failure from rebuilding the readers of a table.
    Intake(IntakeError),
    /// A failure from apply (drain_once).
    Apply(ApplyError),
}

impl ClientError {
    /// This error's stable, coarse [`ErrorCode`] category (ADR-0008).
    /// Delegates to the wrapped error's own `code()` wherever one nests here.
    pub fn code(&self) -> ErrorCode {
        match self {
            ClientError::HeartbeatNotUnderReclaimTtl { .. } => ErrorCode::Validation,
            ClientError::Spawn(_)
            | ClientError::ThreadExitedBeforeReady
            | ClientError::ThreadPanicked => ErrorCode::Internal,
            ClientError::Config(err) => err.code(),
            ClientError::Db(err) => error_code::classify_pg_error(err),
            ClientError::Catalog(err) => err.code(),
            ClientError::Staging(err) => err.code(),
            ClientError::Intake(err) => err.code(),
            ClientError::Apply(err) => err.code(),
        }
    }

    /// This error's stable per-error code, the one its message starts with
    /// ([`ErrorId`]). A variant that wraps another error reports that
    /// error's code.
    pub fn error_id(&self) -> ErrorId {
        match self {
            ClientError::HeartbeatNotUnderReclaimTtl { .. } => ErrorId(202),
            ClientError::Spawn(..) => ErrorId(203),
            ClientError::ThreadExitedBeforeReady => ErrorId(204),
            ClientError::ThreadPanicked => ErrorId(205),
            ClientError::Config(err) => err.error_id(),
            ClientError::Db(..) => ErrorId(206),
            ClientError::Catalog(err) => err.error_id(),
            ClientError::Staging(err) => err.error_id(),
            ClientError::Intake(err) => err.error_id(),
            ClientError::Apply(err) => err.error_id(),
        }
    }
}

crate::error_code::coded_display!(ClientError);

impl crate::error_code::Message for ClientError {
    fn fmt_message(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ClientError::HeartbeatNotUnderReclaimTtl {
                heartbeat_interval,
                reclaim_ttl,
            } => write!(
                f,
                "ClientOptions::heartbeat.interval ({heartbeat_interval:?}) must be at most half of \
                 ClientOptions::reclaim_ttl ({reclaim_ttl:?}); otherwise live workers' claims go \
                 stale between heartbeats and are reclaimed while still in flight"
            ),
            ClientError::Spawn(err) => {
                write!(f, "failed to spawn the client's runtime thread: {err}")
            }
            ClientError::ThreadExitedBeforeReady => write!(
                f,
                "the client's runtime thread exited before signalling that setup completed"
            ),
            ClientError::ThreadPanicked => {
                write!(
                    f,
                    "the client's runtime thread panicked while shutting down"
                )
            }
            ClientError::Config(err) => err.fmt_message(f),
            ClientError::Db(err) => {
                write!(f, "client setup database error: ")?;
                crate::error::write_pg_error(f, err)
            }
            ClientError::Catalog(err) => err.fmt_message(f),
            ClientError::Staging(err) => err.fmt_message(f),
            ClientError::Intake(err) => err.fmt_message(f),
            ClientError::Apply(err) => err.fmt_message(f),
        }
    }
}

impl std::error::Error for ClientError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ClientError::Spawn(err) => Some(err),
            ClientError::Config(err) => Some(err),
            ClientError::Db(err) => Some(err),
            ClientError::Catalog(err) => Some(err),
            ClientError::Staging(err) => Some(err),
            ClientError::Intake(err) => Some(err),
            ClientError::Apply(err) => Some(err),
            ClientError::HeartbeatNotUnderReclaimTtl { .. }
            | ClientError::ThreadExitedBeforeReady
            | ClientError::ThreadPanicked => None,
        }
    }
}

impl From<crate::error::Error> for ClientError {
    fn from(err: crate::error::Error) -> Self {
        ClientError::Config(err)
    }
}

impl From<CatalogError> for ClientError {
    fn from(err: CatalogError) -> Self {
        ClientError::Catalog(err)
    }
}

impl From<tokio_postgres::Error> for ClientError {
    fn from(err: tokio_postgres::Error) -> Self {
        ClientError::Db(err)
    }
}

impl From<StagingError> for ClientError {
    fn from(err: StagingError) -> Self {
        ClientError::Staging(err)
    }
}

impl From<IntakeError> for ClientError {
    fn from(err: IntakeError) -> Self {
        ClientError::Intake(err)
    }
}

impl From<ApplyError> for ClientError {
    fn from(err: ApplyError) -> Self {
        ClientError::Apply(err)
    }
}

// ---------------------------------------------------------------------
// Client
// ---------------------------------------------------------------------

/// A running Trellis client: a dedicated background thread (owning its own
/// `tokio` runtime) plus a shutdown signal to stop it.
///
/// Dropping a `Client` without calling [`Client::shutdown`] signals shutdown
/// (best-effort) but does not wait for the thread to exit — call `shutdown`
/// to observe a clean stop.
pub struct Client {
    shutdown_tx: watch::Sender<bool>,
    thread: Option<std::thread::JoinHandle<()>>,
    /// Why this client's background process last failed to run this
    /// binary's pending migrations (ADR-0023, rule 3).
    cannot_migrate: CannotMigrate,
    /// The maintenance steps this client's role is refused.
    refused_steps: crate::refused_steps::RefusedSteps,
    /// Keeps `trellis_instance_up` at 1 for this client's instance until the
    /// client is dropped or shut down.
    _running: crate::metrics::RunningInstance,
}

impl Client {
    /// Starts a client against `dsn`. Blocks (synchronously) until the
    /// background thread has finished setup (the staging-worker singleton and
    /// the first capture pass, if `staging_worker`) and every worker task is
    /// spawned, or
    /// until setup fails.
    ///
    /// The instance schema is resolved from the process environment
    /// (`TRELLIS_SCHEMA`, defaulting to `crate::config::DEFAULT_SCHEMA`) via
    /// [`Config::from_dsn`]. A caller that already holds a [`Config`] — or
    /// that needs two clients in one process to run in two different schemas
    /// — must use [`Client::start_with_config`] instead; see its doc comment.
    pub fn start(dsn: impl Into<String>, options: ClientOptions) -> Result<Client, ClientError> {
        Self::start_with_config(Config::from_dsn(dsn.into())?, options)
    }

    /// [`Client::start`]'s instance-aware form: starts a client against an
    /// already-resolved [`Config`], so the client runs in *that* config's
    /// schema (`docs/instance-identity.md`) rather than whatever a
    /// process-global `TRELLIS_SCHEMA` says. The schema is a property of the
    /// client, not the process, so two instances can run in one process.
    ///
    /// Blocks (synchronously) until the background thread has finished setup
    /// and every worker task is spawned, or until setup fails — same
    /// contract as [`Client::start`].
    pub fn start_with_config(
        config: Config,
        options: ClientOptions,
    ) -> Result<Client, ClientError> {
        let dsn = config.dsn().to_string();
        validate_options(&options)?;

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (ready_tx, ready_rx) = std::sync::mpsc::channel::<Result<(), ClientError>>();

        // Every thread of the client's runtime, and the one that drives it,
        // logs under this instance (`crate::instance_log`), so each task
        // spawned onto the runtime does too.
        let instance = crate::instance_log::name_of(&config);
        let instance_name = Arc::clone(&instance);
        let cannot_migrate = CannotMigrate::default();
        let process_cannot_migrate = cannot_migrate.clone();
        let refused_steps = crate::refused_steps::RefusedSteps::default();
        let process_refused_steps = refused_steps.clone();
        let clock = crate::clock::Inherit::capture();
        let thread = std::thread::Builder::new()
            .name("trellis-client".to_string())
            .spawn(move || {
                crate::instance_log::enter_thread(&instance);
                clock.enter();
                let runtime = match client_runtime(&options, instance) {
                    Ok(rt) => rt,
                    Err(err) => {
                        let _ = ready_tx.send(Err(ClientError::Spawn(err)));
                        return;
                    }
                };
                let schema = config.schema().to_string();
                let version = config.binary_version().to_string();
                // Boxed: the client's whole future, on the heap rather than
                // this thread's stack.
                runtime.block_on(crate::fence::in_background(
                    &schema,
                    &version,
                    Box::pin(crate::pool::count_background_connections(run(
                        dsn,
                        config,
                        options,
                        process_cannot_migrate,
                        process_refused_steps,
                        shutdown_rx,
                        ready_tx,
                    ))),
                ));
            })
            .map_err(ClientError::Spawn)?;

        match ready_rx.recv() {
            Ok(Ok(())) => Ok(Client {
                shutdown_tx,
                thread: Some(thread),
                cannot_migrate,
                refused_steps,
                _running: crate::metrics::RunningInstance::new(&instance_name),
            }),
            Ok(Err(err)) => {
                // Setup failed; the thread is already exiting (or exited)
                // on its own. Best-effort join so we don't leak it, but
                // don't let a join failure mask the real setup error.
                let _ = thread.join();
                Err(err)
            }
            Err(_) => {
                let _ = thread.join();
                Err(ClientError::ThreadExitedBeforeReady)
            }
        }
    }

    /// Why this client's background process couldn't run this binary's
    /// pending migrations at its last try, with the remedy; `None` once it
    /// ran them, or while it hasn't tried.
    pub(crate) fn cannot_migrate(&self) -> Option<String> {
        self.cannot_migrate
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// The ring and maintenance steps this client's staging worker is
    /// refused now, each until a pass of it succeeds.
    pub(crate) fn refused_steps(&self) -> Vec<crate::RefusedStep> {
        self.refused_steps.snapshot()
    }

    /// Signals shutdown and waits for the background thread to exit
    /// cleanly: the maintenance loop and every app-worker task are joined
    /// after cooperatively exiting at their next loop boundary.
    pub async fn shutdown(mut self) -> Result<(), ClientError> {
        let _ = self.shutdown_tx.send(true);
        if let Some(thread) = self.thread.take() {
            tokio::task::spawn_blocking(move || thread.join())
                .await
                .map_err(|_| ClientError::ThreadPanicked)?
                .map_err(|_| ClientError::ThreadPanicked)?;
        }
        Ok(())
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        // Best-effort: wake any still-running tasks so the process doesn't
        // hang on exit even if the caller never awaited `shutdown`. Doesn't
        // join — a `Drop` impl can't be async.
        let _ = self.shutdown_tx.send(true);
    }
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod client_runtime_tests {
    use super::{ClientOptions, client_runtime};
    use crate::instance_log::Current;

    /// The maintenance loop, the drain workers, the heartbeat
    /// and the wake listener are tasks on the client's runtime, and they log
    /// under its instance from whichever worker or blocking thread runs them.
    #[test]
    fn every_thread_of_the_client_runtime_logs_under_its_instance() {
        // Built as `Client::start_with_config` builds it, down to a capped
        // worker count, so the hook is on every thread of that runtime.
        let options = ClientOptions {
            worker_threads: Some(2),
            ..ClientOptions::default()
        };
        let runtime =
            client_runtime(&options, std::sync::Arc::from("app/tenant_a")).expect("runtime");
        let (worker, blocking) = runtime.block_on(async {
            // A multi-thread runtime runs a spawned task on a worker, never
            // on the thread in `block_on` (this test's own, which is unnamed).
            let worker = tokio::spawn(async { Current.to_string() }).await;
            let blocking = tokio::task::spawn_blocking(|| Current.to_string()).await;
            (worker.expect("worker"), blocking.expect("blocking"))
        });
        assert_eq!(worker, "app/tenant_a");
        assert_eq!(blocking, "app/tenant_a");
    }

    /// Every worker and blocking thread of the client's runtime reads the
    /// engine clock of the thread that built it (`crate::clock`), so a test
    /// stepping that clock moves every task of the client.
    #[test]
    fn every_thread_of_the_client_runtime_reads_the_starting_threads_clock() {
        let lead = || crate::clock::now().saturating_duration_since(std::time::Instant::now());
        let clock = crate::clock::EngineClock::new();
        let entered = clock.enter();
        let options = ClientOptions {
            worker_threads: Some(2),
            ..ClientOptions::default()
        };
        let runtime = client_runtime(&options, std::sync::Arc::from("app/t")).expect("runtime");
        drop(entered);
        clock.step(86_400);
        let (worker, blocking) = runtime.block_on(async move {
            let worker = tokio::spawn(async move { lead() }).await;
            let blocking = tokio::task::spawn_blocking(lead).await;
            (worker.expect("worker"), blocking.expect("blocking"))
        });
        let day = std::time::Duration::from_secs(86_399);
        assert!(worker >= day, "{worker:?}");
        assert!(blocking >= day, "{blocking:?}");
        assert!(lead() < day, "the test thread left the clock");
    }

    /// A running client sets its instance's gauges again on a
    /// timer, so the recorder's idle timeout drops only a stopped instance's.
    /// A client with no staging worker and no drain workers never touches the
    /// database, so this needs none. The timeout only bounds a failure.
    #[test]
    fn a_running_client_refreshes_its_instances_gauges_every_interval() {
        use std::time::Duration;

        use super::{Client, ClientOptions};

        let config = crate::config::Config::with_schema(
            "postgres://app@127.0.0.1:1/gauge_refresh",
            "gauge_refresh",
        )
        .expect("config");
        let instance = crate::instance_log::name_of(&config);
        let client = Client::start_with_config(
            config,
            ClientOptions {
                maintenance_interval: Duration::from_millis(10),
                ..ClientOptions::default()
            },
        )
        .expect("start a client with no workers");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .expect("runtime");
        runtime.block_on(async {
            // Two refreshes: the task runs, and runs again.
            for _ in 0..2 {
                tokio::time::timeout(
                    Duration::from_secs(60),
                    crate::metrics::refreshed(&instance),
                )
                .await
                .expect("the running client refreshed its gauges");
            }
            client.shutdown().await.expect("shutdown");
        });
    }
}

// ---------------------------------------------------------------------
// The background thread's runtime: setup + task spawning + shutdown wait
// ---------------------------------------------------------------------

/// Runs entirely inside the dedicated thread's runtime. Performs setup
/// (staging worker only), spawns every task, signals readiness, then waits
/// for shutdown before stopping them.
async fn run(
    dsn: String,
    // Resolved by the caller (`Client::start_with_config`), never re-resolved
    // from the process environment here.
    config: Config,
    options: ClientOptions,
    cannot_migrate: CannotMigrate,
    refused_steps: crate::refused_steps::RefusedSteps,
    mut shutdown_rx: watch::Receiver<bool>,
    ready_tx: std::sync::mpsc::Sender<Result<(), ClientError>>,
) {
    // Sized by this client's roles (see `crate::pool::background_pool_size`).
    let pool_size =
        crate::pool::background_pool_size(options.staging_worker, options.application_threads)
            .unwrap_or(1);
    let pool = match Pool::background(&config, pool_size) {
        Ok(pool) => pool,
        Err(err) => {
            let _ = ready_tx.send(Err(err.into()));
            return;
        }
    };

    // Unique across processes and restarts: see `new_worker_id`.
    let client_id = new_worker_id();
    let live_workers = LiveWorkers::default();
    // A client with neither role is no background process: it touches no
    // database, and registers nowhere.
    let background = options.staging_worker || options.application_threads > 0;
    let process = BackgroundProcess {
        pool: pool.clone(),
        schema: config.schema().to_string(),
        worker_id: client_id.clone(),
        version: config.binary_version().to_string(),
        staging: options.staging_worker,
        staging_pid: Arc::new(AtomicI32::new(0)),
        migrate: Some(config.clone()),
        grace: options.claim_grace_period,
        cannot_migrate: cannot_migrate.clone(),
        refused_steps: refused_steps.clone(),
    };

    // ADR-0023 (version handover), and ADR-0010 decision 3: every background
    // process registers in the worker registry with its version and roles
    // before it does anything else, a staging-only one included, so a health
    // check racing `Client::start` sees it as soon as it is real, and so the
    // first pass decides whether it stages, drains and builds at all, claims
    // the instance, or stands by while another version owns it. One row per
    // `Client` (keyed by `client_id`, not per app-worker task's own
    // `claimed_by`): `Trellis::has_live_drain_workers` asks whether a live
    // process exists to drain work, not how many worker tasks it runs. The
    // handover task below keeps the row fresh from here on.
    let mut handover_log = HandoverLog::default();
    let active = if background {
        let first = handover_pass(&process, options.application_threads > 0).await;
        // A staging worker's start fails when the database can't be reached
        // (`setup_staging` below would hit the same fault); a drain-only
        // process starts regardless and retries at its next pass.
        let first = match first {
            Err(err) if options.staging_worker => {
                let _ = ready_tx.send(Err(err.into()));
                return;
            }
            other => other,
        };
        handover_log.record(first, false)
    } else {
        false
    };
    let (active_tx, active_rx) = watch::channel(active);

    let mut staging_session = None;
    let mut staging_standby = false;
    // One resolved name for every notify and every idle worker's `LISTEN`.
    let wake_channel = options.wake_channel_for(config.schema());

    if options.staging_worker && active {
        match setup_staging(&dsn, &config, &process).await {
            Ok(session) => {
                staging_standby = session.is_none();
                staging_session = session;
            }
            Err(err) => {
                let _ = ready_tx.send(Err(err));
                return;
            }
        }
    }

    let mut maintenance_task = None;
    if options.staging_worker {
        let maintenance_config = MaintenanceConfig {
            dsn: dsn.clone(),
            schema: config.schema().to_string(),
            pool: pool.clone(),
            process: process.clone(),
            active: active_rx.clone(),
            session: staging_session,
            standby: staging_standby,
            wake_channel: wake_channel.clone(),
            interval: options.maintenance_interval,
            housekeeping_interval: options.housekeeping_interval,
            reclaim_ttl: options.reclaim_ttl,
            drainer_window: options.drainer_window,
            reconcile_interval: options.reconcile_interval,
            held_key_retry: options.held_key_retry,
            drain_batch_cap: options.drain_batch_cap,
        };
        maintenance_task = Some(tokio::spawn(crate::fence::background_task(
            maintenance_loop(maintenance_config, shutdown_rx.clone()),
        )));
    }

    // On the same connection as the registry, every drain thread becomes a
    // counted drainer before the first one claims, so its first claim does
    // not size its share as the only worker. The registration task below
    // keeps the rows fresh from here on. A process standing by registers
    // none: it claims nothing, and peers would size their shares around it.
    let drainer_ids: Vec<String> = (0..options.application_threads)
        .map(|i| format!("{client_id}-app-{i}"))
        .collect();
    if !drainer_ids.is_empty()
        && active
        && let Ok(mut conn) = pool.get().await
    {
        let _ = crate::fence::in_transaction(&mut conn, async |txn| {
            staging::register_drainers(txn, &drainer_ids).await
        })
        .await;
    }

    // One keep-alive connection for every drain thread's claims (lazy
    // connect, idle exit): `HeartbeatDaemon` refreshes any number of claims
    // in one statement.
    let heartbeat = Arc::new(HeartbeatDaemon::spawn(
        dsn.clone(),
        config.schema().to_string(),
        options.heartbeat.clone(),
    ));
    // One `LISTEN` connection for every drain thread and `self_check`.
    let wake_hub = (options.application_threads > 0).then(|| {
        WakeHub::spawn(
            dsn.clone(),
            config.schema().to_string(),
            wake_channel.clone(),
            options.application_threads,
        )
    });
    let (drain_wakes, self_check_wake) = match wake_hub {
        Some(hub) => (hub.drains, Some(hub.self_check)),
        None => (Vec::new(), None),
    };
    let mut drain_wakes = drain_wakes.into_iter();
    let mut app_worker_tasks = Vec::with_capacity(options.application_threads + 1);
    let loops = drainer_ids.len();
    for (loop_index, claimed_by) in drainer_ids.into_iter().enumerate() {
        let alive = live_workers.enter(claimed_by.clone());
        let worker_config = AppWorkerConfig {
            pool: pool.clone(),
            claimed_by,
            wake_channel: wake_channel.clone(),
            wake: drain_wakes
                .next()
                .expect("one wake subscriber per drain thread"),
            drainer_window: options.drainer_window,
            heartbeat: heartbeat.clone(),
            chunk_heartbeat_interval: options.heartbeat.interval,
            poll_interval: options.poll_interval,
            idle_wake_cap: options.idle_wake_cap,
            reclaim_ttl: options.reclaim_ttl,
            alive,
            active: active_rx.clone(),
            drain_batch_cap: options.drain_batch_cap,
            build_chunk_rows: options.build_chunk_rows.max(1),
            loop_index,
            loops,
        };
        app_worker_tasks.push(tokio::spawn(crate::fence::background_task(
            app_worker_loop(worker_config, shutdown_rx.clone()),
        )));
    }

    // The process's one backfill-chunk reclaim sweep: see
    // `worker_upkeep_loop`. A staging-only client has no workers to be alive
    // for, so it runs none.
    let upkeep_task = (options.application_threads > 0).then(|| {
        let pool = pool.clone();
        let reclaim_ttl = options.reclaim_ttl;
        let active = active_rx.clone();
        tokio::spawn(crate::fence::background_task(worker_upkeep_loop(
            upkeep_interval(reclaim_ttl),
            live_workers.clone(),
            shutdown_rx.clone(),
            async move || {
                if *active.borrow() {
                    worker_upkeep_pass(&pool, reclaim_ttl).await;
                }
            },
        )))
    });

    // The registry heartbeat and the handover re-check (ADR-0023), one pass
    // per standby poll for every background process.
    let handover_task = background.then(|| {
        let process = process.clone();
        let workers = live_workers.clone();
        tokio::spawn(crate::fence::background_task(handover_loop(
            process,
            handover_interval(options.reclaim_ttl),
            workers,
            handover_log,
            active_tx,
            shutdown_rx.clone(),
        )))
    });

    // `self_check` jobs run beside the drain workers, never in their
    // loop (see `self_check_loop`), wherever drain workers run.
    if let Some(self_check_wake) = self_check_wake {
        app_worker_tasks.push(tokio::spawn(crate::fence::background_task(
            self_check_loop(
                pool.clone(),
                self_check_wake,
                active_rx.clone(),
                format!("{client_id}-self-check"),
                options.reclaim_ttl,
                IdleBackoff::new(options.poll_interval, options.idle_wake_cap),
                shutdown_rx.clone(),
            ),
        )));
    }

    // The drain threads' drainer rows, on a cadence derived from the window
    // they are counted within (`drainer_registration_interval`).
    let registration_task = (options.application_threads > 0).then(|| {
        let pool = pool.clone();
        let workers = live_workers.clone();
        let active = active_rx.clone();
        tokio::spawn(crate::fence::background_task(worker_upkeep_loop(
            drainer_registration_interval(options.drainer_window),
            live_workers.clone(),
            shutdown_rx.clone(),
            async move || {
                if *active.borrow() {
                    drainer_registration_pass(&pool, &workers).await;
                }
            },
        )))
    });

    // Keeps this instance's gauges set for as long as the client runs, so the
    // recorder's idle timeout drops only a stopped instance's
    // (`crate::metrics::refresh_instance_gauges`).
    let gauge_task = tokio::spawn(gauge_refresh_loop(
        options.maintenance_interval,
        shutdown_rx.clone(),
    ));

    if ready_tx.send(Ok(())).is_err() {
        // The calling thread gave up waiting. That cannot happen from this
        // crate's own API, but a defensive shutdown costs nothing.
    }

    // Cooperative tasks (maintenance, app workers) watch the shutdown
    // signal themselves and exit at their next loop boundary; wait for the
    // signal here too, then join everything.
    let _ = shutdown_rx.changed().await;

    let _ = gauge_task.await;
    if let Some(task) = maintenance_task {
        let _ = task.await;
    }
    for task in app_worker_tasks {
        let _ = task.await;
    }
    if let Some(task) = upkeep_task {
        let _ = task.await;
    }
    if let Some(task) = registration_task {
        let _ = task.await;
    }
    if let Some(task) = handover_task {
        let _ = task.await;
    }

    // Clean-shutdown removal, once every task this process registered under
    // `client_id` has stopped. An unclean shutdown (a crash, `kill -9`, a
    // dropped `Client`) leaves the row behind, which the reclaim TTL handles
    // (`staging::worker_registry`). The owner's last heartbeat goes on the
    // marker first, so the owner's silence (ADR-0023, rule 6) runs from this
    // shutdown.
    if background && let Ok(conn) = pool.get().await {
        let _ = crate::fence::execute(
            &conn,
            staging::RECORD_OWNER_SEEN_SQL,
            &[&config.binary_version()],
        )
        .await;
        let _ = staging::deregister_worker(&**conn, &client_id).await;
    }
}

/// Sets the instance's gauges again every `interval` until shutdown.
/// Spawned onto the client's runtime, whose threads carry the
/// instance name the gauges are labeled with.
async fn gauge_refresh_loop(interval: Duration, mut shutdown_rx: watch::Receiver<bool>) {
    loop {
        crate::metrics::refresh_instance_gauges();
        tokio::select! {
            _ = shutdown_rx.changed() => return,
            _ = tokio::time::sleep(interval) => {}
        }
    }
}

/// This `Client`'s worker id: its worker-registry key, and the prefix of
/// every app-worker task's `claimed_by` (`{id}-app-{i}`). Shaped
/// `trellis-[{host}-]{pid}-{random}`, with 64 random bits as 16 hex digits.
///
/// It must be unique across every process sharing the database, and across
/// restarts of one process. A claim is "mine" by `claimed_by`
/// alone: `held_share` hands a drain every `seg_claims` row carrying its
/// `claimed_by`, and each page's claim check and completion `delete` match on
/// it, as do the chunk queue's `ClaimFence` and `finish_chunk`. Two workers
/// sharing an id both drain the same buckets and both pass every check, so a
/// stale page (a truncate's clear, say) can commit over a newer one. A
/// thread id is not enough: it only numbers threads within one process.
///
/// The host and pid only make the id readable in logs and in the claim
/// tables; the random part alone carries the uniqueness.
fn new_worker_id() -> String {
    let mut bytes = [0u8; 8];
    let random = match getrandom::fill(&mut bytes) {
        Ok(()) => u64::from_le_bytes(bytes),
        // No OS randomness (practically unheard of): std's `RandomState`
        // seeds its own keys per process, so a hash of the clock under it
        // still differs between processes.
        Err(_) => {
            use std::hash::{BuildHasher, Hash, Hasher};
            let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
            std::time::SystemTime::now().hash(&mut hasher);
            std::process::id().hash(&mut hasher);
            hasher.finish()
        }
    };
    worker_id(host_name().as_deref(), std::process::id(), random)
}

/// The machine's host name (a pod name, under Kubernetes), if it's cheap to
/// find: Linux's `/proc`, else `$HOSTNAME`.
fn host_name() -> Option<String> {
    std::fs::read_to_string("/proc/sys/kernel/hostname")
        .ok()
        .or_else(|| std::env::var("HOSTNAME").ok())
}

/// [`new_worker_id`]'s format. The host is cut to at most 24 of the
/// characters a host name may use, and dropped if none are left.
fn worker_id(host: Option<&str>, pid: u32, random: u64) -> String {
    let host: String = host
        .unwrap_or_default()
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '.')
        .take(24)
        .collect();
    if host.is_empty() {
        format!("trellis-{pid}-{random:016x}")
    } else {
        format!("trellis-{host}-{pid}-{random:016x}")
    }
}

#[cfg(test)]
mod worker_id_tests {
    use super::*;

    /// Two processes starting a `Client` from the same-numbered thread must
    /// not get the same id. Two ids minted on one thread stand in for them:
    /// they must differ, and so must every `claimed_by` derived from them.
    #[test]
    fn ids_minted_on_the_same_thread_differ() {
        let a = new_worker_id();
        let b = new_worker_id();
        assert_ne!(a, b);
        assert_ne!(format!("{a}-app-0"), format!("{b}-app-0"));
    }

    /// The same host and pid (a restarted process that got its old pid back,
    /// or pid 1 in two containers) still differ by the random part.
    #[test]
    fn the_same_host_and_pid_differ_by_the_random_part() {
        assert_ne!(
            worker_id(Some("web-1"), 1, 1),
            worker_id(Some("web-1"), 1, 2)
        );
    }

    #[test]
    fn the_id_is_scannable_and_bounded() {
        assert_eq!(
            worker_id(Some("web-7f9c\n"), 42, 0xab),
            "trellis-web-7f9c-42-00000000000000ab"
        );
        assert_eq!(worker_id(None, 42, 0xab), "trellis-42-00000000000000ab");
        assert_eq!(
            worker_id(Some(" \n"), 42, 0xab),
            "trellis-42-00000000000000ab"
        );
        let long = "a".repeat(200);
        let id = worker_id(Some(&long), u32::MAX, u64::MAX);
        assert_eq!(
            id,
            format!("trellis-{}-4294967295-ffffffffffffffff", "a".repeat(24))
        );
    }
}

// ---------------------------------------------------------------------
// Staging setup: the staging-worker singleton and the first capture pass
// ---------------------------------------------------------------------

/// Tries to take the staging-worker singleton and, if it gets it, runs one
/// capture reconcile pass ([`capture::reconcile::reconcile_with_floors`]) and starts the
/// build of every definition the pass finds ready.
///
/// Returns the [`ProducerSession`] that holds the singleton, or `None` when
/// another staging worker of this instance holds it: this client then starts
/// as a standby, and [`maintenance_loop`] takes over when the lock frees. The
/// maintenance loop runs every step on the session, and re-takes the
/// singleton when it reconnects, so the lock is held for as long as the
/// staging worker leads and `liveness::has_live_staging_worker` reads it from
/// `pg_locks`.
///
/// A table whose capture can't be installed yet (a lock held on it, a
/// missing primary key) doesn't fail the start: the pass logs it, and every
/// maintenance pass tries again.
///
/// A pass that fails as a whole releases the singleton before this returns,
/// as the maintenance loop does when it stops. Dropping the session
/// would free it only once the server noticed the closed connection, so a
/// client restarted at once could find the lock still held and stand by.
async fn setup_staging(
    dsn: &str,
    config: &Config,
    process: &BackgroundProcess,
) -> Result<Option<ProducerSession>, ClientError> {
    let mut session = match process.take_singleton(dsn).await {
        Ok(session) => session,
        Err(StagingError::ProducerAlreadyRunning) => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    match first_capture_pass(&mut session, config, &process.pool).await {
        Ok(()) => Ok(Some(session)),
        Err(err) => {
            release_singleton(Some(session), process).await;
            Err(err)
        }
    }
}

/// [`setup_staging`]'s capture pass, on the session holding the singleton.
async fn first_capture_pass(
    session: &mut ProducerSession,
    config: &Config,
    pool: &Pool,
) -> Result<(), ClientError> {
    let tables = defs::tables_to_capture(pool).await?;
    let unusable = staging::halt::halt_unusable_schemas(pool).await?;
    let deadline = crate::clock::now() + RECONCILE_DDL_BUDGET;
    let outcome = capture::reconcile::reconcile_with_floors(
        session.client_mut(),
        config.schema(),
        pool.floors(),
        &tables,
        &unusable,
        deadline,
    )
    .await
    .map_err(capture_pass_error)?;
    release_retyped_keys(pool).await;
    release_upstream_rebuilt_keys(pool).await;
    complete_pause_cascades(pool).await;
    staging::build::start_ready_builds(session.client_mut(), pool, &outcome.ready).await?;
    Ok(())
}

/// Releases the keys a capture pass asked for when it followed a renamed
/// type ([`staging::quarantine::release_retyped_keys`]). A failure is logged, and
/// the next pass tries again: the requests stay until their keys are
/// released.
async fn release_retyped_keys(pool: &Pool) {
    if let Err(err) = staging::quarantine::release_retyped_keys(pool).await {
        crate::instance_log::warn!(
            error = %err,
            "couldn't release the keys held before a type rename was followed; retrying next pass"
        );
    }
}

/// Retries the keys the completion of an upstream build asked for
/// ([`staging::quarantine::release_upstream_rebuilt_keys`]). A failure is
/// logged, and the next pass tries again: the requests stay until their keys
/// are released.
async fn release_upstream_rebuilt_keys(pool: &Pool) {
    if let Err(err) = staging::quarantine::release_upstream_rebuilt_keys(pool).await {
        crate::instance_log::warn!(
            error = %err,
            "couldn't retry the keys held while an upstream was rebuilt; retrying next pass"
        );
    }
}

/// Finishes any column pause's cascade that didn't complete
/// ([`staging::quarantine::complete_pause_cascades`]). A walk that fails is
/// logged there, and the next pass tries again: a pause stays marked until
/// its cascade reaches every dependent. Only a failure to read the marks
/// reaches here.
async fn complete_pause_cascades(pool: &Pool) {
    if let Err(err) = staging::quarantine::complete_pause_cascades(pool).await {
        crate::instance_log::warn!(
            error = %err,
            "couldn't read the column pauses owing a cascade; retrying next pass"
        );
    }
}

/// The [`ClientError`] for a capture pass that couldn't run at all. Only
/// reading the catalog fails a pass; a table's own failure is in its outcome.
pub(crate) fn capture_pass_error(err: CaptureError) -> ClientError {
    match err {
        CaptureError::Catalog(err) => ClientError::Catalog(err),
        CaptureError::Db(err) => ClientError::Db(err),
        CaptureError::Intake(err) => ClientError::Intake(err),
        // Not raised by a pass as a whole.
        other => ClientError::Config(crate::error::Error::Config(other.to_string())),
    }
}

// ---------------------------------------------------------------------
// Ring maintenance loop: seal / recover / reclaim
// ---------------------------------------------------------------------

/// Everything [`maintenance_loop`] needs — bundled into a struct purely to
/// keep the function signature within clippy's argument-count lint, same as
/// [`AppWorkerConfig`].
struct MaintenanceConfig {
    dsn: String,
    schema: String,
    pool: Pool,
    /// This process's registry identity, which takes and releases the
    /// singleton.
    process: BackgroundProcess,
    /// Whether this process may stage (ADR-0023): while it stands by for
    /// another version, the loop holds no singleton and does nothing.
    active: watch::Receiver<bool>,
    /// The staging-worker singleton [`setup_staging`] took, the loop's own
    /// connection; `None` when another worker holds it and this one stands by.
    session: Option<ProducerSession>,
    /// The singleton was held elsewhere when the client started (so the
    /// loop polls at the standby cadence from the start), as opposed to a
    /// leader that lost its session.
    standby: bool,
    wake_channel: String,
    interval: Duration,
    /// [`ClientOptions::housekeeping_interval`], before the clamp under
    /// `reclaim_ttl` ([`housekeeping_interval`]).
    housekeeping_interval: Duration,
    reclaim_ttl: Duration,
    /// The window a drainer counts as live within
    /// ([`ClientOptions::drainer_window`]): the drainer sweep keeps a row at
    /// least this long.
    drainer_window: Duration,
    reconcile_interval: Duration,
    /// [`ClientOptions::held_key_retry`].
    held_key_retry: Option<HeldKeyRetry>,
    /// [`ClientOptions::drain_batch_cap`], the backlog bound the retry pass
    /// yields to.
    drain_batch_cap: usize,
}

/// Runs seal-on-demand, stuck-seal recovery, stale-claim reclaim,
/// drained-segment retirement, and — on its own, coarser cadence —
/// capture/backfill re-reconciliation on a fixed tick until shutdown. Rides
/// only with the staging worker: these are ring-wide operations that must
/// not be duplicated across every client in a fleet.
///
/// Holds one dedicated connection across ticks (reconnecting lazily on error)
/// rather than opening a fresh one every tick. That connection is a
/// [`ProducerSession`]: it holds the staging-worker singleton, and a reconnect
/// takes it again.
///
/// A worker without the singleton stands by: it tries to take it on a
/// short-lived connection every [`STANDBY_POLL`] (connect, `pg_try_advisory_lock`,
/// disconnect if refused), so a standby keeps no connection open, and becomes
/// the leader the first time it gets it, running a capture pass at once. A
/// leader that loses its session retries sooner first ([`LockSchedule`]).
async fn maintenance_loop(config: MaintenanceConfig, mut shutdown_rx: watch::Receiver<bool>) {
    let MaintenanceConfig {
        dsn,
        schema,
        pool,
        process,
        mut active,
        session,
        standby,
        wake_channel,
        interval,
        housekeeping_interval: housekeeping_interval_option,
        reclaim_ttl,
        drainer_window,
        reconcile_interval,
        held_key_retry,
        drain_batch_cap,
    } = config;

    // The capture pass rate-limits its logs in memory under the instance's
    // database and schema; the loop forgets them when it stops. Read from the
    // first session this loop leads on (a standby has none yet).
    async fn database_of(session: &ProducerSession) -> Option<String> {
        session
            .client()
            .query_one("select pg_catalog.current_database()::text", &[])
            .await
            .ok()
            .map(|row| row.get(0))
    }
    let mut database: Option<String> = match &session {
        Some(session) => database_of(session).await,
        None => None,
    };
    let stop = async |database: Option<String>, session: Option<ProducerSession>| {
        crate::metrics::set_staging_leader(false);
        if let Some(database) = &database {
            capture::reconcile::forget_instance(database, &schema);
        }
        release_singleton(session, &process).await;
    };
    let mut session: Option<ProducerSession> = session;
    // When the next attempt at the singleton is due, while there is no session.
    let mut lock_schedule = if standby {
        LockSchedule::standby(crate::clock::now())
    } else {
        LockSchedule::lost(crate::clock::now())
    };
    let mut failures = StepFailures::default();
    let mut leader = Leader::new(LeaderConfig {
        pool: pool.clone(),
        schema: schema.clone(),
        wake_channel,
        housekeeping_interval: housekeeping_interval(housekeeping_interval_option, reclaim_ttl),
        reclaim_ttl,
        drainer_window,
        reconcile_interval,
        held_key_retry,
        drain_batch_cap,
        refused: process.refused_steps.clone(),
        refused_backoff: crate::refused_steps::REFUSED_STEP_BACKOFF,
    });
    // What `trellis_staging_leader` was last set to, so it is set on a change
    // and not on every tick.
    let mut reported_leader: Option<bool> = None;
    let report_leader = |reported: &mut Option<bool>, leading: bool| {
        if *reported != Some(leading) {
            *reported = Some(leading);
            crate::metrics::set_staging_leader(leading);
        }
    };

    loop {
        if *shutdown_rx.borrow() {
            stop(database, session).await;
            return;
        }

        // ADR-0023: while another version owns the instance, stage nothing. A
        // leader hands the singleton back first, so the owner's standby can
        // take it.
        if !*active.borrow_and_update() {
            if session.is_some() {
                crate::instance_log::info!(
                    "standing by: another Trellis version owns the instance; released the \
                     staging-worker lock"
                );
                release_singleton(session.take(), &process).await;
            }
            report_leader(&mut reported_leader, false);
            // A standby runs no step, so it reports no refusal of one.
            process.refused_steps.clear_all();
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    stop(database, session).await;
                    return;
                }
                changed = active.changed() => {
                    if changed.is_err() {
                        stop(database, session).await;
                        return;
                    }
                }
            }
            // Taking over: try the singleton at once.
            lock_schedule = LockSchedule::immediately(crate::clock::now());
            continue;
        }

        if session.is_none() && lock_schedule.due(crate::clock::now()) {
            match process.take_singleton(&dsn).await {
                Ok(taken) => {
                    let _ = failures.check("connect", Ok::<_, StagingError>(()));
                    crate::instance_log::info!("took the staging-worker lock; leading");
                    if database.is_none() {
                        database = database_of(&taken).await;
                    }
                    // A leader that takes over starts the capture pass's
                    // memory of the instance afresh, as a new process would:
                    // a `MIN`/`MAX` probe index's missing-since clock from an
                    // earlier lead was never reset by the checks another
                    // leader ran meanwhile (`staging::drift_memo`).
                    if let Some(database) = &database {
                        capture::reconcile::forget_instance(database, &schema);
                    }
                    session = Some(taken);
                    // A new leader's first pass is a capture pass, at once.
                    leader.reconcile_now();
                }
                // Another worker leads: not a failure of this one.
                Err(StagingError::ProducerAlreadyRunning) => {
                    lock_schedule.refused(crate::clock::now());
                    // Another worker runs the steps now: what this one was
                    // refused says nothing about them.
                    process.refused_steps.clear_all();
                }
                Err(err) => {
                    let _ = failures.check("connect", Err::<(), _>(err));
                    lock_schedule.refused(crate::clock::now());
                }
            }
        }

        report_leader(&mut reported_leader, session.is_some());

        if let Some(held) = session.as_mut() {
            let failed = leader.tick(held.client_mut()).await;
            if failed {
                // Drop and reconnect next tick rather than spin on a wedged
                // connection; every one of these operations is naturally
                // idempotent/retriable, so skipping a tick costs nothing but
                // latency. The singleton is released first where the
                // connection still works, so the reconnect can take it again
                // at once.
                release_singleton(session.take(), &process).await;
                lock_schedule = LockSchedule::lost(crate::clock::now());
            }
        }

        // Without the singleton, sleep until the next attempt at it rather
        // than tick.
        let wait = if session.is_none() {
            lock_schedule.until_due(crate::clock::now())
        } else {
            interval
        };
        tokio::select! {
            _ = shutdown_rx.changed() => {
                stop(database, session).await;
                return;
            }
            _ = tokio::time::sleep(wait) => {}
        }
    }
}

/// What a [`Leader`] needs from the maintenance loop's configuration.
struct LeaderConfig {
    pool: Pool,
    schema: String,
    wake_channel: String,
    /// [`housekeeping_interval`]'s clamped interval.
    housekeeping_interval: Duration,
    reclaim_ttl: Duration,
    drainer_window: Duration,
    reconcile_interval: Duration,
    held_key_retry: Option<crate::staging::quarantine::HeldKeyRetry>,
    drain_batch_cap: usize,
    /// Where refused steps are reported for `status()`.
    refused: crate::refused_steps::RefusedSteps,
    /// How long a refused step waits before it runs again.
    refused_backoff: Duration,
}

/// What the staging-worker leader does each tick on its session: seal, then
/// the housekeeping steps on their cadence, then the capture pass on its.
///
/// A step the role is refused (`42501`) doesn't end the tick: the rest runs,
/// and the refused step backs off and is reported ([`crate::refused_steps`]).
/// Any other failure ends the tick and the caller drops the session, so a
/// wedged connection isn't spun on.
struct Leader {
    config: LeaderConfig,
    failures: StepFailures,
    ring_full: RingFullLog,
    housekeeping: HousekeepingSchedule,
    /// Whether the last tombstone collection may have stopped at its
    /// per-ledger cap ([`staging::retire::may_leave_backlog`]).
    tombstone_backlog: bool,
    /// Due immediately on the very first tick rather than a full
    /// `reconcile_interval` after startup, so the loop's cadence doesn't
    /// depend on when it first observes the clock.
    next_reconcile: Instant,
    backoff: crate::refused_steps::StepBackoff,
    limiter: crate::refused_steps::LogLimiter,
    /// The `row_txid` index's behind-every-writer pass, when one runs.
    ring_index: staging::ring_index::BuildTask,
}

impl Leader {
    fn new(config: LeaderConfig) -> Self {
        Self {
            housekeeping: HousekeepingSchedule::new(config.housekeeping_interval),
            config,
            failures: StepFailures::default(),
            ring_full: RingFullLog::default(),
            tombstone_backlog: false,
            next_reconcile: crate::clock::now(),
            backoff: Default::default(),
            limiter: Default::default(),
            ring_index: Default::default(),
        }
    }

    /// A new leader's first pass is a capture pass, at once.
    fn reconcile_now(&mut self) {
        self.next_reconcile = crate::clock::now();
    }

    /// Records `result` as `step`'s outcome and hands back its value. A
    /// refusal is reported and backs the step off; any other failure sets
    /// `failed`, which ends the tick.
    async fn settle<T, E: std::error::Error + 'static>(
        &mut self,
        c: &tokio_postgres::Client,
        step: &'static str,
        result: Result<T, E>,
        failed: &mut bool,
    ) -> Option<T> {
        match result {
            Ok(value) => {
                self.failures.succeeded(step);
                if self.config.refused.clear(step) {
                    self.backoff.recovered(step);
                    self.limiter.forget(step);
                    crate::instance_log::info!(step, "maintenance step recovered");
                }
                Some(value)
            }
            Err(err) if staging::quarantine::is_insufficient_privilege(&err) => {
                let message =
                    staging::quarantine::pg_message(&err).unwrap_or_else(|| err.to_string());
                drop(err);
                self.refuse(c, step, message).await;
                None
            }
            Err(err) => {
                let _ = self.failures.check(step, Err::<(), _>(err));
                *failed = true;
                None
            }
        }
    }

    async fn refuse(&mut self, c: &tokio_postgres::Client, step: &'static str, message: String) {
        use crate::refused_steps::{REFUSAL_LOG_INTERVAL, diagnose};
        let refused = diagnose(c, &self.config.schema, step, &message).await;
        let now = crate::clock::now();
        self.backoff.refused(step, now, self.config.refused_backoff);
        let table = refused.object.clone().unwrap_or_default();
        if self.limiter.allow(step, &table, now, REFUSAL_LOG_INTERVAL) {
            crate::instance_log::warn!(
                step,
                role = refused.role.as_deref().unwrap_or("unknown"),
                table = %table,
                missing = %refused.missing.join(", "),
                error = %message,
                "maintenance step refused to the worker's role; the rest of the pass runs, \
                 and it is tried again later (grant the privilege)"
            );
        }
        self.config.refused.set(refused);
    }

    /// Reports the capture function refreshes the latest capture pass was
    /// refused (T0255), one entry per table, replacing the last pass's: a
    /// table the pass refreshed, or no longer captures, clears its entry.
    async fn refused_refreshes(
        &mut self,
        c: &tokio_postgres::Client,
        refreshes: Vec<(String, String)>,
    ) {
        use crate::refused_steps::{REFRESH_CAPTURE_STEP, REFUSAL_LOG_INTERVAL, RefusedStep};
        let role = if refreshes.is_empty() {
            None
        } else {
            c.query_one("select current_user::text", &[])
                .await
                .ok()
                .map(|row| row.get::<_, String>(0))
        };
        let now = crate::clock::now();
        let mut refused = Vec::with_capacity(refreshes.len());
        for (table, error) in refreshes {
            if self
                .limiter
                .allow(REFRESH_CAPTURE_STEP, &table, now, REFUSAL_LOG_INTERVAL)
            {
                crate::instance_log::warn!(
                    step = REFRESH_CAPTURE_STEP,
                    role = role.as_deref().unwrap_or("unknown"),
                    table = %table,
                    error = %error,
                    "capture functions refresh refused to the worker's role; their readers \
                     run on them as they are"
                );
            }
            refused.push(RefusedStep {
                step: REFRESH_CAPTURE_STEP.to_string(),
                role: role.clone(),
                object: Some(table),
                missing: Vec::new(),
                error,
            });
        }
        let none = refused.is_empty();
        if self.config.refused.set_each(REFRESH_CAPTURE_STEP, refused) && none {
            self.limiter.forget(REFRESH_CAPTURE_STEP);
            crate::instance_log::info!(step = REFRESH_CAPTURE_STEP, "capture functions refreshed");
        }
    }

    /// One tick on the leader's session `c`; whether a step failed in a way
    /// that calls for dropping the session.
    async fn tick(&mut self, c: &mut tokio_postgres::Client) -> bool {
        // Runs `$call` (which borrows `c`) unless the step is backing off.
        macro_rules! step {
            ($name:literal, $failed:ident, $call:expr) => {{
                if self.backoff.due($name, crate::clock::now()) {
                    let result = $call;
                    self.settle(c, $name, result, &mut $failed).await
                } else {
                    None
                }
            }};
        }
        let mut failed = false;
        let wake_channel = self.config.wake_channel.clone();
        let sealed = if self.backoff.due("seal", crate::clock::now()) {
            Some(staging::seal_if_due(c, &wake_channel).await)
        } else {
            None
        };
        if let Some(sealed) = sealed {
            self.settle(c, "seal", sealed, &mut failed).await;
        }
        // Rotation is its own step, after the seal and never before it: a
        // deferred rotation (the next slot not yet retired) holds nothing
        // back. It is reported, not failed: the housekeeping pass is what
        // reclaims a dead claimant's hold on the oldest batch, the one thing
        // that can keep retirement from freeing a slot, so skipping it here
        // would keep the slot unretired for good. [`RingFullLog`] warns only
        // once rotation has stayed deferred.
        if !failed && self.backoff.due("rotate", crate::clock::now()) {
            match staging::rotate_if_due(c).await {
                Ok(staging::Rotation::Deferred { ring_slot }) => {
                    crate::metrics::increment_rotation_deferred();
                    self.ring_full
                        .refused(&StagingError::RingFull { ring_slot }, crate::clock::now());
                    self.failures.succeeded("rotate");
                }
                Ok(rotation) => {
                    if matches!(rotation, staging::Rotation::Rotated { .. }) {
                        self.ring_full.cleared(crate::clock::now());
                    }
                    self.settle(c, "rotate", Ok::<_, StagingError>(()), &mut failed)
                        .await;
                }
                Err(err) => {
                    self.settle(c, "rotate", Err::<(), _>(err), &mut failed)
                        .await;
                }
            }
        }
        // Everything but the seal runs on the housekeeping cadence, not
        // every tick. See [`HousekeepingSchedule`] for what each step's
        // added latency is.
        if !failed && self.housekeeping.due(crate::clock::now()) {
            let (reclaim_ttl, drainer_window) =
                (self.config.reclaim_ttl, self.config.drainer_window);
            if !failed {
                step!(
                    "reclaim_stale",
                    failed,
                    crate::fence::in_transaction(c, async |txn| {
                        staging::reclaim_stale(txn, reclaim_ttl).await
                    })
                    .await
                );
            }
            if !failed {
                // Backfill chunks' own reclaim-stale sweep (ADR-0002):
                // a drain worker that died mid-chunk leaves a
                // stale claim here, freed the same way a stale `seg_claims`
                // row is above.
                step!(
                    "reclaim_stale_chunks",
                    failed,
                    chunk_queue::reclaim_stale_chunks(c, reclaim_ttl).await
                );
            }
            if !failed {
                // Table hygiene for `worker_registry` after an unclean
                // shutdown elsewhere in the fleet: it only bounds the
                // table's size (`staging::has_live_workers` never depends
                // on it). Kept at least `DEFAULT_RECLAIM_TTL`, the TTL
                // `has_live_drain_workers` reads: a peer with the default
                // `reclaim_ttl` refreshes its row only every third of that
                // (`upkeep_interval`), so this client's shorter `reclaim_ttl`
                // would delete a live peer's row between two refreshes.
                step!(
                    "reclaim_stale_workers",
                    failed,
                    staging::reclaim_stale_workers(
                        c,
                        &self.config.schema,
                        reclaim_ttl.max(staging::DEFAULT_RECLAIM_TTL),
                    )
                    .await
                );
            }
            if !failed {
                // The same hygiene for `drainers`. Worker ids are
                // unique per process start, so a restarted or crashed
                // process's drainer rows would otherwise sit forever. Kept at
                // least a drainer window, so no row a claim still counts goes.
                step!(
                    "reclaim_stale_drainers",
                    failed,
                    crate::fence::in_transaction(c, async |txn| {
                        staging::reclaim_stale_drainers(txn, reclaim_ttl.max(drainer_window)).await
                    })
                    .await
                );
            }
            if !failed {
                step!(
                    "retire_drained_segments",
                    failed,
                    staging::retire_drained_segments(c).await
                );
            }
            if !failed {
                // The ring's `row_txid` index (`staging::ring_index`): the
                // gauge names the slots without a valid one, and a slot
                // behind every writer gets it from a task of its own, never
                // on this connection. A failed read skips both.
                let mut ignored = false;
                if let Some(states) = step!(
                    "ring_index",
                    ignored,
                    staging::ring_index::slot_states(&*c).await
                ) {
                    crate::metrics::set_ring_slots_unindexed(
                        states
                            .iter()
                            .map(|state| (state.slot, state.unindexed()))
                            .collect(),
                    );
                    self.ring_index.poll(&states, &self.config.pool).await;
                }
            }
            if !failed
                && let Some(n) = step!(
                    "collect_tombstones",
                    failed,
                    staging::collect_tombstones(c).await
                )
            {
                self.tombstone_backlog = staging::retire::may_leave_backlog(n);
            }
            if !failed {
                // ADR-0009 decision 5's staging_segments{state} gauge and
                // the ring's gauges (rows, bytes, oldest undrained age,
                // undrained bytes per source table): one statement on this
                // connection, which maintenance_loop already ticks on
                // regardless, so the gauges add no transaction to the
                // pass. A failed read just skips a gauge refresh rather
                // than derailing the tick's other work.
                let mut ignored = false;
                if let Some(reading) =
                    step!("ring_gauges", ignored, staging::ring_gauges::read(c).await)
                {
                    for (state, count) in reading.segments {
                        crate::metrics::set_staging_segments(state.as_sql(), count as u64);
                    }
                    crate::metrics::set_ring_gauges(reading.ring);
                }
                // The status and liveness gauges, read in the same pass,
                // in one read-only snapshot so a definition resumed or
                // dropped between its reads isn't counted paused for an
                // `unknown` cause.
                let floors = self.config.pool.floors().clone();
                let reading = async {
                    let txn = crate::fence::build(c)
                        .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
                        .read_only(true)
                        .start()
                        .await?;
                    let reading =
                        staging::status_gauges::read(&*txn, &floors, staging::DEFAULT_RECLAIM_TTL)
                            .await?;
                    txn.commit().await?;
                    Ok::<_, crate::defs::catalog::CatalogError>(reading)
                }
                .await;
                if let Some(reading) = self.settle(c, "status_gauges", reading, &mut ignored).await
                {
                    crate::metrics::set_status_gauges(reading);
                }
            }
            if !failed
                && !c.is_closed()
                && let Some(policy) = &self.config.held_key_retry
            {
                // Its own pool connections, and a failure is logged
                // and tried again at the next housekeeping, not a reason
                // to reconnect this session. Skipped once the session has
                // closed: the lock is gone, and the next leader's pass
                // does this step (it is safe to overlap with ours, but
                // there's no point starting it).
                if let Err(err) = staging::quarantine::retry_held_keys(
                    &self.config.pool,
                    policy,
                    self.config.drain_batch_cap,
                    None,
                )
                .await
                {
                    crate::instance_log::warn!(
                        error = %err,
                        "couldn't retry the held keys that are due; trying again next pass"
                    );
                }
            }
            // A failed pass is retried on the next tick, not a cadence later.
            self.housekeeping.finished(crate::clock::now(), !failed);
        } else if !failed && self.tombstone_backlog {
            // A pass capped per ledger keeps collecting every tick until
            // it runs dry, so a delete-heavy workload's tombstones aren't
            // capped at one pass per housekeeping interval.
            if let Some(n) = step!(
                "collect_tombstones",
                failed,
                staging::collect_tombstones(c).await
            ) {
                self.tombstone_backlog = staging::retire::may_leave_backlog(n);
            }
        }
        if !failed
            && crate::clock::now() >= self.next_reconcile
            && self
                .backoff
                .due("reconcile_source_tables", crate::clock::now())
        {
            let reconciled =
                reconcile_source_tables(c, &self.config.pool, &self.config.schema).await;
            if let Some(refreshes) = self
                .settle(c, "reconcile_source_tables", reconciled, &mut failed)
                .await
            {
                self.refused_refreshes(c, refreshes).await;
            }
            self.next_reconcile = crate::clock::now() + self.config.reconcile_interval;
            #[cfg(any(test, feature = "test-util"))]
            if let Ok(row) = c
                .query_one("select pg_catalog.current_database()::text", &[])
                .await
            {
                leader_passes::finished(&row.get::<_, String>(0), &self.config.schema);
            }
        }
        failed
    }
}

/// [`Leader`]'s tick on a session of the caller's own, for tests that step
/// the staging worker by hand.
#[cfg(feature = "internals")]
pub struct LeaderTick(Leader);

#[cfg(feature = "internals")]
impl LeaderTick {
    /// A leader with every interval at zero, so each tick runs every step,
    /// reporting its refused steps in `refused`.
    pub fn new(pool: Pool, schema: &str) -> Self {
        Self(Leader::new(LeaderConfig {
            pool,
            schema: schema.to_string(),
            wake_channel: "leader_tick".to_string(),
            housekeeping_interval: Duration::ZERO,
            reclaim_ttl: staging::DEFAULT_RECLAIM_TTL,
            drainer_window: staging::DEFAULT_RECLAIM_TTL,
            reconcile_interval: Duration::ZERO,
            held_key_retry: None,
            drain_batch_cap: 1,
            refused: Default::default(),
            refused_backoff: Duration::ZERO,
        }))
    }

    /// One tick on `client`; whether a step failed in a way that would have
    /// dropped the session.
    pub async fn tick(&mut self, client: &mut tokio_postgres::Client) -> bool {
        self.0.tick(client).await
    }

    /// The steps the role is refused now.
    pub fn refused(&self) -> Vec<crate::RefusedStep> {
        self.0.config.refused.snapshot()
    }

    /// Waits for the `row_txid` index pass the last tick started, if it
    /// started one, and returns the slots it built.
    pub async fn ring_index_pass(&mut self) -> Option<Result<Vec<i16>, StagingError>> {
        self.0.ring_index.join().await
    }
}

/// How often a standby tries to take the staging-worker singleton.
const STANDBY_POLL: Duration = Duration::from_secs(5);

/// The environment variable that replaces the standby poll, and the wait
/// after a refused `migrate`, with this many milliseconds, so an end-to-end
/// test of a process that stands by needn't wait out 5 or 60 seconds. Read
/// only in builds with the `test-util` feature.
#[cfg(any(test, feature = "test-util"))]
const TEST_STANDBY_POLL_ENV: &str = "TRELLIS_TEST_STANDBY_POLL_MS";

/// The standby poll: [`STANDBY_POLL`], or the test override.
fn standby_poll() -> Duration {
    #[cfg(any(test, feature = "test-util"))]
    if let Some(ms) = std::env::var(TEST_STANDBY_POLL_ENV)
        .ok()
        .and_then(|ms| ms.parse().ok())
    {
        return Duration::from_millis(ms);
    }
    STANDBY_POLL
}

/// How soon a leader that lost its session retries the singleton, then again,
/// before it falls back to [`STANDBY_POLL`]. Its lock frees as soon as the
/// server sees the session go, so the retry usually wins it straight back.
const LOST_LEADER_RETRIES: [Duration; 3] = [
    Duration::from_millis(500),
    Duration::from_secs(1),
    Duration::from_secs(2),
];

/// When [`maintenance_loop`] next tries to take the singleton while it has no
/// session.
#[derive(Debug)]
struct LockSchedule {
    /// How many attempts have been refused since the schedule began.
    refused: usize,
    next: Instant,
}

impl LockSchedule {
    /// A standby: its first attempt (at client start) was refused, so the next
    /// is a poll away.
    fn standby(now: Instant) -> Self {
        Self {
            refused: LOST_LEADER_RETRIES.len(),
            next: now + standby_poll(),
        }
    }

    /// A process that starts working after standing by (ADR-0023): its first
    /// attempt is due now, and a refused one waits a whole poll.
    fn immediately(now: Instant) -> Self {
        Self {
            refused: LOST_LEADER_RETRIES.len(),
            next: now,
        }
    }

    /// A leader that just lost its session.
    fn lost(now: Instant) -> Self {
        Self {
            refused: 0,
            next: now + LOST_LEADER_RETRIES[0],
        }
    }

    fn due(&self, now: Instant) -> bool {
        now >= self.next
    }

    fn until_due(&self, now: Instant) -> Duration {
        self.next.saturating_duration_since(now)
    }

    /// An attempt was refused (or failed): the next waits one step longer.
    fn refused(&mut self, now: Instant) {
        self.refused += 1;
        let delay = LOST_LEADER_RETRIES
            .get(self.refused)
            .copied()
            .unwrap_or_else(standby_poll);
        self.next = now + delay;
    }
}

/// How many reconcile passes the maintenance loops' leaders have finished,
/// per instance, for a harness that steps the passes itself and must not
/// start before the leader's first one (due at once on its first tick) is
/// over: a pass of its own overlapping that one reads the table before a
/// change and installs after it.
#[cfg(any(test, feature = "test-util"))]
mod leader_passes {
    use std::collections::HashMap;
    use std::sync::{Mutex, PoisonError};

    static FINISHED: Mutex<Option<HashMap<String, u64>>> = Mutex::new(None);

    pub(super) fn finished(database: &str, schema: &str) {
        *FINISHED
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_or_insert_default()
            .entry(crate::capture::reconcile::instance_key(database, schema))
            .or_default() += 1;
    }

    pub(super) fn count(database: &str, schema: &str) -> u64 {
        FINISHED
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .and_then(|m| m.get(&crate::capture::reconcile::instance_key(database, schema)))
            .copied()
            .unwrap_or(0)
    }
}

/// The reconcile passes the maintenance loop's leader of the instance in
/// `database` and `schema` has finished in this process.
#[cfg(any(test, feature = "test-util"))]
pub fn leader_reconcile_passes(database: &str, schema: &str) -> u64 {
    leader_passes::count(database, schema)
}

/// One staging-worker reconcile pass, exactly as the maintenance loop runs it
/// ([`reconcile_source_tables`]), for tests that step the staging worker by
/// hand. The error is the pass's, as text.
#[cfg(any(test, feature = "test-util"))]
pub async fn reconcile_pass(
    client: &mut tokio_postgres::Client,
    pool: &Pool,
    schema: &str,
) -> Result<(), String> {
    reconcile_source_tables(client, pool, schema)
        .await
        .map(drop)
        .map_err(|err| err.to_string())
}

/// Releases the staging-worker singleton on the server, if `session` holds
/// it and its connection still works, so the next session to ask for it (a
/// reconnect, a restarted client) gets it at once instead of waiting for the
/// server to notice the dropped connection.
///
/// Then clears the session from the process's registry row (`staging_pid`),
/// so its row no longer claims a lock it doesn't hold.
async fn release_singleton(session: Option<ProducerSession>, process: &BackgroundProcess) {
    let Some(held) = session else {
        return;
    };
    let pid = held.staging_pid();
    if !held.client().is_closed() {
        let _ = held.release().await;
    }
    if let Some(pid) = pid {
        process.forget_staging_pid(pid).await;
    }
}

/// How long one [`reconcile_source_tables`] pass spends retrying capture
/// installs, widens and uninstalls on tables whose lock is held (ADR-0002
/// I6). Each attempt waits at most
/// `locks::USER_TABLE_DDL_LOCK_TIMEOUT` (50 ms) for the table, so no
/// application writer queues behind one for longer. The first attempt on
/// each table always runs, so one blocked table can't starve another. The
/// maintenance loop is the only sealer, so this is also about the longest a
/// pass holds up sealing on locks.
const RECONCILE_DDL_BUDGET: Duration = Duration::from_secs(1);

/// The housekeeping interval [`maintenance_loop`] runs at: the configured
/// one, but at most a sixth of `reclaim_ttl`, so a stale claim is reclaimed
/// within `reclaim_ttl` plus a sixth of it however short a test sets the TTL.
/// A zero interval runs the housekeeping on every tick.
fn housekeeping_interval(configured: Duration, reclaim_ttl: Duration) -> Duration {
    configured.min(reclaim_ttl / 6)
}

/// When [`maintenance_loop`] next runs its housekeeping: the four reclaims, retirement, tombstone collection and the
/// segment gauge. Pure over an injected `now`, so the schedule is tested
/// without a database or a clock.
///
/// Due on the first tick. A pass that completes ([`Self::finished`]) pushes
/// the next one a whole interval out; a pass that failed leaves it due, so
/// the next tick retries. Worst case, a step runs `interval` plus one tick
/// after its condition arose.
struct HousekeepingSchedule {
    interval: Duration,
    next: Option<Instant>,
}

impl HousekeepingSchedule {
    fn new(interval: Duration) -> Self {
        Self {
            interval,
            next: None,
        }
    }

    fn due(&self, now: Instant) -> bool {
        self.next.is_none_or(|next| now >= next)
    }

    fn finished(&mut self, now: Instant, completed: bool) {
        if completed {
            self.next = Some(now + self.interval);
        }
    }
}

/// How often [`StepFailures`] repeats the `warn` for a step that keeps
/// failing tick after tick. The ticks in between log at `debug`.
const STEP_FAILURE_WARN_INTERVAL: Duration = Duration::from_secs(60);

/// Reports [`maintenance_loop`]'s step failures. Every step is retried, so a
/// failure is worth a `warn` but not a flood of them: the loop ticks every
/// `maintenance_interval` (300ms by default), and a database outage fails
/// the connect on every one. So each step warns on its first failure and
/// then at most once per [`STEP_FAILURE_WARN_INTERVAL`] while it keeps
/// failing, logging the attempts in between at `debug`, and the step's next
/// success logs one `info` that it has recovered.
///
/// Tracked per step, and only by the step's own outcome: a tick on which a
/// step didn't run (skipped after an earlier step failed, or not due yet,
/// like the reconcile every `reconcile_interval`) says nothing about it. A
/// tick-wide "no step failed" would call a reconcile that fails every pass
/// recovered on each tick in between, and so re-warn every pass.
#[derive(Default)]
struct StepFailures {
    /// Each step whose latest run failed.
    failing: std::collections::HashMap<&'static str, FailingStep>,
}

struct FailingStep {
    /// Consecutive failed runs.
    failures: u64,
    last_warned: Instant,
}

impl StepFailures {
    /// Records `step`'s outcome and hands `result` back.
    fn check<T, E: fmt::Display>(
        &mut self,
        step: &'static str,
        result: Result<T, E>,
    ) -> Result<T, E> {
        match &result {
            Ok(_) => self.succeeded(step),
            Err(error) => self.failed(step, error, crate::clock::now()),
        }
        result
    }

    fn failed(&mut self, step: &'static str, error: &dyn fmt::Display, now: Instant) {
        let entry = self.failing.entry(step).or_insert(FailingStep {
            failures: 0,
            last_warned: now,
        });
        entry.failures += 1;
        if entry.failures == 1
            || now.duration_since(entry.last_warned) >= STEP_FAILURE_WARN_INTERVAL
        {
            entry.last_warned = now;
            crate::instance_log::warn!(
                step,
                error = %error,
                failures = entry.failures,
                "maintenance step failed; retrying"
            );
        } else {
            crate::instance_log::debug!(step, error = %error, failures = entry.failures, "maintenance step failed again");
        }
    }

    fn succeeded(&mut self, step: &'static str) {
        if let Some(failing) = self.failing.remove(step) {
            crate::instance_log::info!(
                step,
                failures = failing.failures,
                "maintenance step recovered"
            );
        }
    }
}

/// How long rotation must stay deferred before [`RingFullLog`] warns. A
/// rotation deferred for a tick or two is a slot finishing its retire; one
/// deferred this long is a stall (drains dead or wedged, an old ring writer,
/// or a dump pinning the slot).
const RING_FULL_WARN_AFTER: Duration = STEP_FAILURE_WARN_INTERVAL;

/// Reports the leader's deferred rotations (`T0185 RingFull`). Each logs at
/// `debug`: a rotation deferred for a moment is normal. One that stays
/// deferred for [`RING_FULL_WARN_AFTER`] warns, then at most once per
/// [`STEP_FAILURE_WARN_INTERVAL`] while it stays so, and logs one `info` once
/// a rotation goes through again. Pure over an injected `now`.
#[derive(Default)]
struct RingFullLog {
    /// When the current run of deferrals began, if rotation is deferred.
    since: Option<Instant>,
    /// When the current run last warned, if it has.
    last_warned: Option<Instant>,
}

impl RingFullLog {
    fn refused(&mut self, error: &dyn fmt::Display, now: Instant) {
        let since = *self.since.get_or_insert(now);
        let full_for = now.duration_since(since);
        let due = full_for >= RING_FULL_WARN_AFTER
            && self
                .last_warned
                .is_none_or(|warned| now.duration_since(warned) >= STEP_FAILURE_WARN_INTERVAL);
        if due {
            self.last_warned = Some(now);
            crate::instance_log::warn!(
                error = %error,
                full_for_secs = full_for.as_secs(),
                "rotation deferred: the next ring slot has stayed unretired; the active slot grows"
            );
        } else {
            crate::instance_log::debug!(error = %error, "rotation deferred: the next ring slot is not retired");
        }
    }

    /// A rotation that went through.
    fn cleared(&mut self, now: Instant) {
        if let Some(since) = self.since.take()
            && self.last_warned.take().is_some()
        {
            crate::instance_log::info!(
                full_for_secs = now.duration_since(since).as_secs(),
                "the next ring slot retired; rotating again"
            );
        }
    }
}

/// How often [`DrainFailures`] repeats the `warn` for a drain error that
/// keeps recurring. The occurrences in between log at `debug`.
const DRAIN_FAILURE_WARN_INTERVAL: Duration = Duration::from_secs(60);

/// Reports [`app_worker_loop`]'s failed drain calls. A drain error is worth
/// a `warn`, but a wedged segment fails the same way on every tick (the
/// 200ms poll floor by default), and a drain that can't get a connection
/// fails on every tick too. So each distinct error, by its text, warns the
/// first time and then at most once per [`DRAIN_FAILURE_WARN_INTERVAL`]
/// while it keeps recurring, saying how many repeats it collapsed. The
/// repeats in between log at `debug` with the same fields.
///
/// "By its text" means its first line (see [`drain_failure_key`]): a
/// Postgres error's `DETAIL`/`HINT` lines can differ on every occurrence
/// (a deadlock names the backend pids involved), and keying on them would
/// warn every time. The logged `error` field is always the full text.
///
/// An error that hasn't recurred for a whole interval is forgotten, which
/// keeps this bounded: its next occurrence warns as a new one would.
#[derive(Default)]
struct DrainFailures {
    /// Each error seen within the last interval, by [`drain_failure_key`].
    recent: std::collections::HashMap<String, RecentDrainFailure>,
}

/// The part of a drain error's text that [`DrainFailures`] collapses
/// repeats by: its first line. Every error that nests a Postgres error
/// (`crate::error::write_pg_error`) ends its first line with the server's
/// `severity: message`, and tokio-postgres puts `DETAIL` and `HINT` on the
/// lines after it.
fn drain_failure_key(text: &str) -> &str {
    text.split('\n').next().unwrap_or(text)
}

struct RecentDrainFailure {
    /// Occurrences since the last `warn`, each logged at `debug`.
    collapsed: u64,
    last_warned: Instant,
    last_seen: Instant,
}

impl DrainFailures {
    /// Logs a drain of `seg_seqs` by `claimant` that failed with `error`,
    /// after which the worker released the `released` `(seg_seq, bucket)`
    /// claims, or failed to release them with the `Err` text.
    fn failed(
        &mut self,
        error: &ApplyError,
        seg_seqs: &[i64],
        released: &Result<Vec<(i64, i16)>, String>,
        claimant: &str,
        now: Instant,
    ) {
        self.recent
            .retain(|_, seen| now.duration_since(seen.last_seen) < DRAIN_FAILURE_WARN_INTERVAL);
        let class = staging::quarantine::classify(error);
        let buckets = match released {
            Ok(released) => released_buckets(released),
            // The claims stay until the reclaim sweep takes them. `none`
            // would claim the drain held nothing.
            Err(err) => format!("unknown; release failed: {err}"),
        };
        let text = error.to_string();
        let (recent, first) = match self.recent.entry(drain_failure_key(&text).to_string()) {
            std::collections::hash_map::Entry::Occupied(seen) => (seen.into_mut(), false),
            std::collections::hash_map::Entry::Vacant(new) => (
                new.insert(RecentDrainFailure {
                    collapsed: 0,
                    last_warned: now,
                    last_seen: now,
                }),
                true,
            ),
        };
        recent.last_seen = now;
        if first || now.duration_since(recent.last_warned) >= DRAIN_FAILURE_WARN_INTERVAL {
            crate::instance_log::warn!(
                error = %text,
                class = ?class,
                segments = ?seg_seqs,
                buckets = %buckets,
                claimant,
                collapsed = recent.collapsed,
                "drain failed; released its claims to retry"
            );
            recent.collapsed = 0;
            recent.last_warned = now;
        } else {
            recent.collapsed += 1;
            crate::instance_log::debug!(
                error = %text,
                class = ?class,
                segments = ?seg_seqs,
                buckets = %buckets,
                claimant,
                collapsed = recent.collapsed,
                "drain failed again"
            );
        }
    }
}

/// `(seg_seq, bucket)` claims, sorted by segment, as `5:[0,1] 6:[3]`, or
/// `none` when the drain held no claim by the time it was released.
fn released_buckets(released: &[(i64, i16)]) -> String {
    if released.is_empty() {
        return "none".to_string();
    }
    let mut out = String::new();
    for (i, &(seg_seq, bucket)) in released.iter().enumerate() {
        if i == 0 || released[i - 1].0 != seg_seq {
            if i > 0 {
                out.push_str("] ");
            }
            out.push_str(&format!("{seg_seq}:["));
        } else {
            out.push(',');
        }
        out.push_str(&bucket.to_string());
    }
    out.push(']');
    out
}

/// Failure modes [`reconcile_source_tables`] composes, so its `?` call
/// sites don't hand-unwrap unrelated error enums. [`maintenance_loop`] only
/// needs to know it failed and to log it.
#[derive(Debug)]
enum ReconcileError {
    Catalog(CatalogError),
    Intake(IntakeError),
    Capture(CaptureError),
    /// Starting a Re-derive build failed.
    Build(ApplyError),
}

impl fmt::Display for ReconcileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ReconcileError::Catalog(err) => write!(f, "{err}"),
            ReconcileError::Intake(err) => write!(f, "{err}"),
            ReconcileError::Capture(err) => write!(f, "{err}"),
            ReconcileError::Build(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for ReconcileError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            ReconcileError::Catalog(err) => Some(err),
            ReconcileError::Intake(err) => Some(err),
            ReconcileError::Capture(err) => Some(err),
            ReconcileError::Build(err) => Some(err),
        }
    }
}

impl From<ApplyError> for ReconcileError {
    fn from(err: ApplyError) -> Self {
        ReconcileError::Build(err)
    }
}

impl From<CaptureError> for ReconcileError {
    fn from(err: CaptureError) -> Self {
        ReconcileError::Capture(err)
    }
}

impl From<CatalogError> for ReconcileError {
    fn from(err: CatalogError) -> Self {
        ReconcileError::Catalog(err)
    }
}

impl From<IntakeError> for ReconcileError {
    fn from(err: IntakeError) -> Self {
        ReconcileError::Intake(err)
    }
}

/// Re-derives the desired source-table set from the catalog
/// ([`defs::tables_to_capture`]), brings every table's capture triggers to
/// it ([`capture::reconcile::reconcile_with_floors`]), and starts the
/// build of every newly registered definition whose capture is now current
/// ([`staging::build::start_ready_builds`]). Re-run periodically, so a
/// transform registered while this client runs is picked up without a
/// restart.
///
/// ADR-0002: the catalog is the only input. A table's capture is
/// uninstalled on the first pass after its last reader is dropped, and this
/// is the only place that happens: a `DROP` removes catalog rows and nothing
/// more.
///
/// The capture pass runs before the build starts, on the same connection, so
/// a definition is never started before the install or widen its columns
/// need (docs/staging-and-claiming/01-capture-by-triggers.md#which-definitions-may-start-a-build).
/// Only the definitions the pass found ready are started.
///
/// The pass gives locked tables [`RECONCILE_DDL_BUDGET`] in all, then leaves
/// them for the next pass, which comes one `reconcile_interval` later.
///
/// Returns each table whose capture function refresh the role was refused,
/// with its message ([`capture::reconcile::PassOutcome::refused_refreshes`]).
async fn reconcile_source_tables(
    client: &mut tokio_postgres::Client,
    pool: &Pool,
    schema: &str,
) -> Result<Vec<(String, String)>, ReconcileError> {
    let desired = defs::tables_to_capture(pool).await?;
    // The readers of a table in a schema the role can't use pause, and the
    // pass leaves them out: any lookup of the table by name raises.
    let unusable = staging::halt::halt_unusable_schemas(pool).await?;
    let deadline = crate::clock::now() + RECONCILE_DDL_BUDGET;
    let outcome = capture::reconcile::reconcile_with_floors(
        client,
        schema,
        pool.floors(),
        &desired,
        &unusable,
        deadline,
    )
    .await?;
    // The steps below run on the pool, not the session. Once the session has
    // closed the lock is gone and the next leader's pass does them: each is
    // safe to overlap with another leader's, so this only skips work that is
    // no longer ours.
    if client.is_closed() {
        return Ok(outcome.refused_refreshes);
    }
    release_retyped_keys(pool).await;
    release_upstream_rebuilt_keys(pool).await;
    complete_pause_cascades(pool).await;
    // ADR-0017, "Each changed node is corrected in the pass that sees it,
    // with no full rescan": the corrections the pass above queued get their
    // rows in the same pass, so a definition reads `backfilling` from the pass that
    // detects the partition operation. A failure here is logged and the
    // step runs again next pass: the queue is durable, and the rest of the
    // pass doesn't depend on it.
    if let Err(err) = staging::partition_correction::schedule(pool).await {
        crate::instance_log::warn!(
            error = %err,
            "couldn't schedule the queued partition corrections; trying again next pass"
        );
    }
    // A ready definition's Re-derive build starts here.
    if client.is_closed() {
        return Ok(outcome.refused_refreshes);
    }
    staging::build::start_ready_builds(client, pool, &outcome.ready).await?;
    Ok(outcome.refused_refreshes)
}

/// Opens a standalone `tokio_postgres` connection with `search_path`
/// pinned, for the tests that need a concrete `tokio_postgres::Client`.
#[cfg(test)]
async fn connect_plain(
    dsn: &str,
    schema: &str,
) -> Result<tokio_postgres::Client, crate::error::Error> {
    let (client, connection) = crate::pool::connect_dedicated(dsn).await?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
        .batch_execute(&crate::pool::dedicated_session_setup(schema))
        .await?;
    Ok(client)
}

// ---------------------------------------------------------------------
// Application worker loop: claim / fold / apply
// ---------------------------------------------------------------------

/// Everything one [`app_worker_loop`] task needs, bundled to keep the
/// function signature within clippy's argument-count lint.
struct AppWorkerConfig {
    pool: Pool,
    claimed_by: String,
    wake_channel: String,
    /// This thread's end of the client's one `LISTEN`.
    wake: WakeListener,
    drainer_window: Duration,
    /// The client's one claim keep-alive, shared by every drain thread.
    heartbeat: Arc<HeartbeatDaemon>,
    /// Interval a build chunk's claim heartbeats at (the daemon's own).
    chunk_heartbeat_interval: Duration,
    poll_interval: Duration,
    /// [`ClientOptions::idle_wake_cap`].
    idle_wake_cap: Duration,
    /// How long a backfill-chunk claim may sit unrefreshed before it's swept
    /// as stale — the same value [`MaintenanceConfig::reclaim_ttl`] uses for
    /// the ring's own claims, so the sweep runs at the fleet's one configured
    /// TTL whether or not this client also runs the staging worker.
    reclaim_ttl: Duration,
    /// Held for as long as this worker loop runs and dropped when it ends,
    /// however it ends (a panic included): the gate on
    /// [`worker_upkeep_loop`], so a process whose workers are all gone stops
    /// refreshing its registry row, and this worker's `drainers` row stops
    /// being refreshed once it is gone.
    alive: WorkerAlive,
    /// Whether this process may drain and build (ADR-0023): false while it
    /// stands by for another version.
    active: watch::Receiver<bool>,
    /// [`ClientOptions::drain_batch_cap`]: bounds both how many segments one
    /// drain coalesces and how many folded records one page holds.
    drain_batch_cap: usize,
    /// [`ClientOptions::build_chunk_rows`], at least one.
    build_chunk_rows: i64,
    /// This loop's index among the process's `loops` drain loops, which
    /// staggers their build turns ([`BuildTurns::new`]).
    loop_index: usize,
    loops: usize,
}

/// Whether a drain worker must hold back: a logical restore was detected by
/// the stored table oids and no staging pass has responded yet. `Err` is a
/// check that failed, which holds too.
async fn restore_pending(pool: &Pool) -> Result<bool, String> {
    let client = pool.get().await.map_err(|err| err.to_string())?;
    crate::capture::restore::stale(&**client)
        .await
        .map_err(|err| err.to_string())
}

/// [`restore_pending`], exposed for tests of the gate: a failed check reads
/// as closed.
#[cfg(feature = "internals")]
pub async fn restore_gate_closed(pool: &Pool) -> bool {
    restore_pending(pool).await.unwrap_or(true)
}

/// A drain worker's one check before its first claim: waits, a poll
/// interval at a time, while a logical restore is pending. It never responds
/// to the restore itself; that is the staging pass's job. A check that fails
/// holds too and is retried the same way; each kind of hold is logged once.
/// Returns `false` when shutdown arrived first.
///
/// A process that stands by for another version (ADR-0023) or below the
/// catalog floor (ADR-0024) doesn't check at all, whatever the catalog holds:
/// it waits on `active` first, before every check. After a `rollback` the
/// catalog the check reads is gone, and a missing catalog is not a finished
/// restore.
async fn wait_out_restore<F>(
    active: &mut watch::Receiver<bool>,
    poll_interval: Duration,
    shutdown_rx: &mut watch::Receiver<bool>,
    mut check: impl FnMut() -> F,
) -> bool
where
    F: Future<Output = Result<bool, String>>,
{
    let (mut warned_restore, mut warned_failure) = (false, false);
    loop {
        if !wait_while_standing_by(active, shutdown_rx).await {
            return false;
        }
        match check().await {
            Ok(false) => return true,
            Ok(true) if !warned_restore => {
                warned_restore = true;
                crate::instance_log::warn!(
                    "a logical restore was detected; this drain worker claims nothing until the \
                     staging worker's next pass responds to it"
                );
            }
            Err(error) if !warned_failure => {
                warned_failure = true;
                crate::instance_log::warn!(
                    error = %error,
                    "this drain worker could not check for a logical restore, and claims \
                     nothing until the check succeeds"
                );
            }
            Ok(true) | Err(_) => {}
        }
        tokio::select! {
            _ = shutdown_rx.changed() => return false,
            _ = tokio::time::sleep(poll_interval) => {}
        }
        if *shutdown_rx.borrow() {
            return false;
        }
    }
}

/// One application-worker task (its `drainers` row is written by [`run`] and
/// the drainer registration task, not by the loop itself): runs an
/// out-of-band heartbeat daemon for its ring-segment claims, then loops
/// claiming and draining sealed batches *and* claiming and executing pending
/// build jobs and chunks (ADR-0002) until shutdown. Both kinds of claimable
/// work share this one worker pool (ADR-0008 decision 1).
///
/// On a non-retryable error from [`staging::drain_once`] (anything
/// `drain_once` itself gave up retrying — a fence miss and a serialization
/// failure are already retried internally up to its own attempt cap), this
/// releases the claim immediately (see [`staging::release_segments`]) rather
/// than leaving it to the reclaim TTL, logs the error (see [`DrainFailures`]),
/// then deregisters the heartbeat and continues: one bad batch never crashes
/// the worker.
async fn app_worker_loop(config: AppWorkerConfig, mut shutdown_rx: watch::Receiver<bool>) {
    let AppWorkerConfig {
        pool,
        claimed_by,
        wake_channel,
        wake,
        drainer_window,
        heartbeat,
        chunk_heartbeat_interval,
        poll_interval,
        idle_wake_cap,
        reclaim_ttl,
        alive: _alive,
        mut active,
        drain_batch_cap,
        build_chunk_rows,
        loop_index,
        loops,
    } = config;

    // A build chunk's claim heartbeats at the same margin under
    // `reclaim_ttl` as a segment drain.
    let build_options = staging::build::WorkerOptions {
        chunk_rows: build_chunk_rows,
        drain_batch_cap,
        heartbeat_interval: chunk_heartbeat_interval,
        reclaim_ttl,
    };
    let mut wake = wake;

    let mut drain_failures = DrainFailures::default();
    let mut build_failures = StepFailures::default();
    let mut backoff = IdleBackoff::new(poll_interval, idle_wake_cap);
    let mut turns = BuildTurns::new(crate::clock::now(), loop_index, loops);

    if !wait_out_restore(&mut active, poll_interval, &mut shutdown_rx, || {
        restore_pending(&pool)
    })
    .await
    {
        return;
    }

    loop {
        if !wait_while_standing_by(&mut active, &mut shutdown_rx).await {
            break;
        }

        // This worker's `drainers` row, which `count_live_drainers` reads
        // below, is kept fresh by [`drainer_registration_pass`] on a cadence
        // of its own, not on every wake: a wake that finds nothing to do
        // would otherwise cost an upsert, and a worker inside a long drain
        // or build chunk would not come back around to refresh it.
        //
        // Asks for several segments at once rather
        // than just the lowest one, so a burst of quickly sealing segments
        // (many ready before this worker gets back around to claiming)
        // drains in one coalesced `drain_many` call instead of one full
        // compute-and-apply pass per segment. As many as fit
        // `drain_batch_cap` by row count; a segment over the cap comes back
        // alone and pages.
        let seg_seqs = match pool.get().await {
            Ok(client) => staging::next_claimable_segments(&**client, drain_batch_cap).await,
            Err(err) => Err(err.into()),
        };

        let seg_seqs = match seg_seqs {
            Ok(seqs) if !seqs.is_empty() => seqs,
            listed => {
                // No claimable segment this tick (or the lookup itself
                // failed): build work comes next. Only actually
                // wait if it made no progress — otherwise loop straight
                // back around without an idle wait. One round of each kind,
                // so the ring is looked at again between rounds.
                let started = crate::clock::now();
                let step = build_step(
                    &pool,
                    &claimed_by,
                    &build_options,
                    &mut build_failures,
                    started,
                )
                .await;
                turns.ran(started, crate::clock::now());
                // Only here is the worker idle: no segment to look at (a
                // lookup that failed found nothing out, so it isn't "none")
                // and, when the probe is answered, no build work either.
                // Anything else is a peer's work in flight, which finishes
                // with its own `NOTIFY`, and is waited on at the poll floor,
                // or a failed lookup, which backs off.
                let Some(wait) = backoff.after_build_step(&step, listed.is_ok(), wake.is_up())
                else {
                    continue;
                };
                match wait_for_wake(&mut wake, &mut shutdown_rx, wait).await {
                    WakeEnd::Shutdown => break,
                    WakeEnd::Notified | WakeEnd::ListenerChanged => backoff.reset(),
                    WakeEnd::Elapsed => {}
                }
                continue;
            }
        };

        for &seg_seq in &seg_seqs {
            heartbeat.register(seg_seq, claimed_by.clone()).await;
        }

        let live_workers = match pool.get().await {
            Ok(client) => staging::count_live_drainers(&**client, drainer_window)
                .await
                .unwrap_or(1),
            Err(_) => 1,
        };

        let outcome = staging::drain_many_with_cap(
            &pool,
            &seg_seqs,
            &claimed_by,
            live_workers,
            &wake_channel,
            drain_batch_cap,
        )
        .await;
        if let Err(error) = &outcome {
            // Release immediately rather than waiting on the reclaim TTL:
            // `drain_many` has already exhausted its own internal retries
            // by the time it returns an error, so nothing about waiting
            // longer helps, and every tick this worker holds a claim
            // un-refreshed is a tick some other worker can't pick it up.
            // The release reports the buckets it freed, so the log line
            // can name them.
            let released = match pool.get().await {
                Ok(mut client) => crate::fence::in_transaction(&mut client, async |txn| {
                    staging::release_segments(txn, &seg_seqs, &claimed_by).await
                })
                .await
                .map_err(|err| err.to_string()),
                Err(err) => Err(err.to_string()),
            };
            drain_failures.failed(
                error,
                &seg_seqs,
                &released,
                &claimed_by,
                crate::clock::now(),
            );
        }

        for &seg_seq in &seg_seqs {
            heartbeat.deregister(seg_seq, &claimed_by).await;
        }

        // Back off before re-looping unless we actually drained something.
        // `next_claimable_segments` picks the lowest claimable segments by
        // state alone, so any iteration that made no progress on
        // them would otherwise be re-selected and spun on hot across every
        // worker with no sleep. Two no-progress cases:
        //   - `Err(_)`: a batch that fails deterministically (a poison
        //     change).
        //   - `Ok(None)`: this call won no buckets — every bucket of every
        //     requested segment is already claimed by a peer (or already
        //     drained) — but they're still `draining`, so
        //     `next_claimable_segments` hands back the same seqs until the
        //     peer finishes.
        // Only `Ok(Some(_))` re-loops immediately, to grab the next batch
        // promptly. The poll floor (or a wake/shutdown) bounds the idle wait.
        let drained = matches!(outcome, Ok(Some(_)));
        // After this pass's drain has committed and its claims are released:
        // a pass that won nothing takes one round of build work; one that
        // drained takes a turn only when one is due, so a ring that never
        // empties still lets builds progress
        // (docs/staging-and-claiming/builds.md#build-turns).
        let started = crate::clock::now();
        let build_progress = if !drained || turns.due(started) {
            let deadline = if drained {
                turns.deadline(started)
            } else {
                started
            };
            let step = build_step(
                &pool,
                &claimed_by,
                &build_options,
                &mut build_failures,
                deadline,
            )
            .await;
            turns.ran(started, crate::clock::now());
            step == BuildStep::Progress
        } else {
            false
        };
        backoff.reset();
        let made_progress = drained || build_progress;
        if !made_progress
            && wait_for_wake(&mut wake, &mut shutdown_rx, poll_interval).await == WakeEnd::Shutdown
        {
            break;
        }
    }
}

/// What a drain worker's build work for one pass came to.
#[derive(Debug, PartialEq)]
enum BuildStep {
    /// A step did work: loop straight back.
    Progress,
    /// Nothing is claimable and nothing is building. `next_due` is how long
    /// until a chunk now backing off may be claimed (nothing announces that
    /// edge), when there is one.
    Idle { next_due: Option<Duration> },
    /// Work exists but this pass did none of it (a peer holds it, or an
    /// ordering gate is closed): look again at the poll floor.
    Waiting,
}

/// A drain worker's build work for one turn: rounds of
/// one chunk of a 1-1 `JOIN`'s pending fan-out ([`fan_out_step`]) and one
/// step of the Re-derive builds' work ([`rederive_build_step`]), while a
/// round did work and `deadline` hasn't passed. Always at least one round,
/// and both kinds in each, so neither waits for the other to run out.
async fn build_step(
    pool: &Pool,
    claimed_by: &str,
    build_options: &staging::build::WorkerOptions,
    failures: &mut StepFailures,
    deadline: Instant,
) -> BuildStep {
    // One probe when there is nothing to do: the steps below would look
    // on every idle wake. An error is not "nothing": run the steps, which
    // report their own.
    if let Ok(probe) = staging::build::work_probe(pool).await
        && !probe.may_exist
    {
        return BuildStep::Idle {
            next_due: probe.next_due,
        };
    }
    let mut progressed = false;
    loop {
        // A failing step reads as no progress (`StepFailures` warns), so it
        // ends the turn and the loop goes back to its segments.
        let fanned = fan_out_step(pool, failures).await;
        let built = rederive_build_step(pool, claimed_by, build_options, failures).await;
        progressed |= fanned || built;
        if !(fanned || built) || crate::clock::now() >= deadline {
            break;
        }
    }
    if progressed {
        BuildStep::Progress
    } else {
        BuildStep::Waiting
    }
}

/// How often a drain loop that keeps draining gives build work a turn.
const BUILD_TURN_PERIOD: Duration = Duration::from_secs(1);

/// How long a build turn keeps starting rounds. A step that runs past it
/// finishes: a chunk is one transaction.
const BUILD_TURN_BUDGET: Duration = Duration::from_millis(200);

/// When a drain loop owes build work a turn after a pass that drained
/// (docs/staging-and-claiming/builds.md#build-turns). Pure, so the schedule
/// is tested without a database or a clock.
struct BuildTurns {
    next_due: Instant,
}

impl BuildTurns {
    /// Loop `index` of `loops` takes its first turn `index / loops` of a
    /// period after `start`, so a process's loops don't all yield at once.
    fn new(start: Instant, index: usize, loops: usize) -> Self {
        let loops = u32::try_from(loops.max(1)).unwrap_or(u32::MAX);
        let index = u32::try_from(index).unwrap_or(0) % loops;
        Self {
            next_due: start + BUILD_TURN_PERIOD * index / loops,
        }
    }

    fn due(&self, now: Instant) -> bool {
        now >= self.next_due
    }

    /// The time a turn starting at `started` stops starting rounds.
    fn deadline(&self, started: Instant) -> Instant {
        started + BUILD_TURN_BUDGET
    }

    /// Records build work that ran from `started` to `ended`. The next turn
    /// is a period after this one started, and never sooner than the period
    /// less the budget after it ended: a step that overran the budget (a
    /// plan job) still leaves the loop that long for its segments.
    fn ran(&mut self, started: Instant, ended: Instant) {
        self.next_due =
            (started + BUILD_TURN_PERIOD).max(ended + (BUILD_TURN_PERIOD - BUILD_TURN_BUDGET));
    }
}

/// One chunk of a 1-1 `JOIN`'s pending fan-out
/// (`staging::join_one_to_one::fan_out`), when there is one to run. Returns
/// whether it ran one.
async fn fan_out_step(pool: &Pool, failures: &mut StepFailures) -> bool {
    failures
        .check(
            "join_fan_out",
            staging::join_one_to_one::fan_out::step(pool).await,
        )
        .is_ok_and(|step| step.progressed())
}

/// How an idle drain worker's wait grows: from the poll floor, doubling
/// for each wait that ended with nothing to do, up to the cap, and back to the
/// floor on a wake, on work, and whenever the wake listener is down (a
/// notification sent while it is down is lost, so only the floor is safe).
/// Pure, so the schedule is tested without a database or a clock.
struct IdleBackoff {
    floor: Duration,
    cap: Duration,
    /// Idle waits since the last reset.
    streak: u32,
    /// Passes in a row whose segment lookup failed (the database is
    /// unreachable): the wait doubles per failure so an outage isn't spun on
    /// at the poll floor.
    failing: u32,
}

impl IdleBackoff {
    fn new(floor: Duration, cap: Duration) -> Self {
        Self {
            floor,
            cap: cap.max(floor),
            streak: 0,
            failing: 0,
        }
    }

    fn reset(&mut self) {
        self.streak = 0;
        self.failing = 0;
    }

    /// The wait after a pass that found no segment to drain and took `step`
    /// of build work, or `None` to loop straight back. `listed` is whether
    /// the segment lookup answered: one that failed says nothing about the
    /// ring, so the pass isn't idle, and waits per [`Self::failed_wait`].
    fn after_build_step(
        &mut self,
        step: &BuildStep,
        listed: bool,
        listener_up: bool,
    ) -> Option<Duration> {
        match step {
            BuildStep::Progress => {
                self.reset();
                None
            }
            BuildStep::Idle { next_due } if listed => Some(self.idle_wait(listener_up, *next_due)),
            BuildStep::Idle { .. } | BuildStep::Waiting if listed => {
                self.reset();
                Some(self.floor)
            }
            BuildStep::Idle { .. } | BuildStep::Waiting => Some(self.failed_wait()),
        }
    }

    /// The wait after a pass whose lookup failed: from the floor, doubling
    /// per failure in a row, up to the cap. Idle waits start over.
    fn failed_wait(&mut self) -> Duration {
        self.streak = 0;
        let wait = self
            .floor
            .saturating_mul(1u32 << self.failing.min(30))
            .min(self.cap);
        self.failing = self.failing.saturating_add(1);
        wait
    }

    /// The wait after an idle pass. `next_due` shortens it to the moment a
    /// backing-off chunk becomes claimable (a millisecond past, so the probe
    /// sees it due).
    fn idle_wait(&mut self, listener_up: bool, next_due: Option<Duration>) -> Duration {
        self.failing = 0;
        let mut wait = if listener_up {
            let doubled = self.floor.saturating_mul(1u32 << self.streak.min(30));
            self.streak = self.streak.saturating_add(1);
            doubled.min(self.cap)
        } else {
            self.streak = 0;
            self.floor
        };
        if let Some(due) = next_due {
            wait = wait.min(due + Duration::from_millis(1));
        }
        wait
    }
}

/// The task that runs `self_check` jobs in a process that runs drain
/// workers: one page per pass ([`self_check_step`]), straight on to the next
/// while there is one, until shutdown.
///
/// With no job to run it waits like an idle drain worker: from
/// `poll_interval`, doubling up to `idle_wake_cap`, and starting over on
/// work and whenever the wake listener changes state. A queued job ends the
/// wait by itself: a `self_check` call inserts the row and the database
/// announces it on the work channel. Only a job a dead
/// worker left `running` is found by the clock, within the cap past its
/// reclaim TTL. Its listener hears the work channel alone: a seal or an
/// apply never makes a job claimable, and under steady writes they would
/// wake it several times a second to find nothing.
///
/// It is its own task, not a step of the drain workers' loop, because a page
/// waits for the target to converge before it compares, and convergence is
/// the drain workers' work: a drain worker that ran the page would wait on
/// itself, and with one drain worker in the fleet every page under write load
/// would end `NotCaughtUp` at its timeout. Beside them, it costs the pool one
/// connection at a time and takes nothing from the drains.
async fn self_check_loop(
    pool: Pool,
    mut wake: WakeListener,
    mut active: watch::Receiver<bool>,
    claimed_by: String,
    reclaim_ttl: Duration,
    mut backoff: IdleBackoff,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut failures = StepFailures::default();
    loop {
        if !wait_while_standing_by(&mut active, &mut shutdown_rx).await {
            break;
        }
        // Wakes already heard are answered by the claim below; one that
        // arrives after this drain is kept for the wait.
        wake.clear();
        let ran = self_check_step(
            &pool,
            &claimed_by,
            reclaim_ttl,
            &mut failures,
            &mut shutdown_rx,
        )
        .await;
        if *shutdown_rx.borrow() {
            break;
        }
        let wait = match ran {
            Some(true) => {
                backoff.reset();
                continue;
            }
            Some(false) => backoff.idle_wait(wake.is_up(), None),
            // A failed step (the database unreachable) backs off as a drain
            // worker's failed lookup does.
            None => backoff.failed_wait(),
        };
        match wait_for_wake(&mut wake, &mut shutdown_rx, wait).await {
            WakeEnd::Shutdown => break,
            // A wake that is not a job (build work shares the work channel)
            // finds nothing at the claim and the wait goes on growing.
            WakeEnd::Notified | WakeEnd::Elapsed => {}
            WakeEnd::ListenerChanged => backoff.reset(),
        }
    }
}

/// One page of a `self_check` job ([`staging::self_check_job::work_once`]),
/// if there is one to run. Returns whether it ran one, or `None` if the step
/// failed.
///
/// A page is bounded by its own budget (`staging::self_check_job::page_budget`),
/// but a shutdown does not wait for it: the page is dropped where it is, the
/// worker's jobs are marked cancelled, and the statement the page had on the
/// server is stopped by that budget. A failure of the step itself (the claim
/// or a save) is reported through `failures` and retried on the next pass.
async fn self_check_step(
    pool: &Pool,
    claimed_by: &str,
    reclaim_ttl: Duration,
    failures: &mut StepFailures,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> Option<bool> {
    let options = staging::self_check_job::WorkerOptions::new(reclaim_ttl);
    let page = staging::self_check_job::work_once(pool, claimed_by, &options);
    tokio::select! {
        biased;
        () = async { let _ = shutdown_rx.wait_for(|stopping| *stopping).await; } => {
            // Bounded: the pool may be what is unreachable.
            let cancelled = tokio::time::timeout(
                Duration::from_secs(5),
                staging::self_check_job::cancel_claimed(pool, claimed_by),
            )
            .await;
            if !matches!(cancelled, Ok(Ok(_))) {
                crate::instance_log::warn!(
                    worker = %claimed_by,
                    "could not mark this worker's self_check job cancelled on shutdown; \
                     another worker takes it over once it has gone stale"
                );
            }
            Some(false)
        }
        result = page => failures.check("self_check", result).ok(),
    }
}

/// One step of the running Re-derive builds' work
/// ([`staging::build::work_once`]), in this worker's build turn.
/// Returns whether it did work. A failure of the step itself (not of a chunk,
/// which `chunk_queue::fail_chunk` records and logs) is logged at
/// warn and retried on the next pass.
async fn rederive_build_step(
    pool: &Pool,
    claimed_by: &str,
    options: &staging::build::WorkerOptions,
    failures: &mut StepFailures,
) -> bool {
    failures
        .check(
            "rederive_build",
            staging::build::work_once(pool, claimed_by, options).await,
        )
        .is_ok_and(|step| step.progressed())
}

/// The drainer ids (`claimed_by`) of one `Client`'s app-worker loops that are
/// still running. The gate on [`worker_upkeep_loop`]: it keeps the registry row
/// fresh only while this is non-empty. The drainer registration pass reads it
/// too, so a drain thread that is gone stops being registered.
#[derive(Clone, Default)]
struct LiveWorkers(Arc<std::sync::Mutex<Vec<String>>>);

/// One running worker loop's entry in [`LiveWorkers`], removed on drop. A
/// worker task that panics unwinds through its locals, so its entry goes
/// with it.
struct WorkerAlive {
    live: LiveWorkers,
    id: String,
}

impl LiveWorkers {
    fn ids_guard(&self) -> std::sync::MutexGuard<'_, Vec<String>> {
        // The list is only ever pushed to and removed from, so a poisoned
        // lock still holds a valid list.
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Counts one more worker loop, registered as the drainer `id`. Taken
    /// before the loop is spawned, so the upkeep loop never sees a count of
    /// zero for a worker that has not been polled yet.
    fn enter(&self, id: String) -> WorkerAlive {
        self.ids_guard().push(id.clone());
        WorkerAlive {
            live: self.clone(),
            id,
        }
    }

    fn any(&self) -> bool {
        !self.ids_guard().is_empty()
    }

    /// The drainer ids of the worker loops running now.
    fn ids(&self) -> Vec<String> {
        self.ids_guard().clone()
    }
}

impl Drop for WorkerAlive {
    fn drop(&mut self) {
        let mut ids = self.live.ids_guard();
        if let Some(at) = ids.iter().position(|id| *id == self.id) {
            ids.swap_remove(at);
        }
    }
}

/// The smallest pass interval [`upkeep_interval`] returns, so a very small
/// `reclaim_ttl` (tests) cannot make the loop spin.
const MIN_UPKEEP_INTERVAL: Duration = Duration::from_millis(10);

/// How often [`worker_upkeep_loop`] runs: a third of the shorter of the TTL
/// [`crate::app::Trellis::has_live_drain_workers`] reads the registry row
/// against ([`staging::DEFAULT_RECLAIM_TTL`], which a client's own
/// `reclaim_ttl` does not change) and the client's `reclaim_ttl` (what a
/// stale chunk claim waits out). A stale claim is therefore swept within
/// `reclaim_ttl` plus a third of it, and [`handover_interval`] keeps a
/// registry row fresh across two missed passes the same way.
fn upkeep_interval(reclaim_ttl: Duration) -> Duration {
    (staging::DEFAULT_RECLAIM_TTL.min(reclaim_ttl) / 3).max(MIN_UPKEEP_INTERVAL)
}

/// A process's backfill-chunk reclaim sweep, run by one task on the client
/// runtime rather than by every drain worker, since a due-timer inside each
/// worker's loop would make eight workers run the same sweep every ~405 ms.
/// It is independent of `staging_worker`: a drain-only fleet has no
/// `maintenance_loop` anywhere to do it.
///
/// The loop stops when no worker loop is left (`live_workers`).
///
/// `pass` is [`worker_upkeep_pass`] in production; it is a parameter so a
/// test can step the loop without waiting on a clock. The drainer
/// registration ([`drainer_registration_pass`]) runs on this loop too, at its
/// own interval, so the same gate applies to it.
async fn worker_upkeep_loop(
    interval: Duration,
    live_workers: LiveWorkers,
    mut shutdown_rx: watch::Receiver<bool>,
    mut pass: impl AsyncFnMut(),
) {
    loop {
        if *shutdown_rx.borrow() || !live_workers.any() {
            return;
        }
        pass().await;
        tokio::select! {
            _ = shutdown_rx.changed() => return,
            _ = tokio::time::sleep(interval) => {}
        }
    }
}

/// One pass of [`worker_upkeep_loop`]: frees any backfill-chunk claim
/// unrefreshed for `reclaim_ttl` (what `maintenance_loop` also does, but only
/// alongside the staging worker: a stale claim is not a capture concern, and
/// a crashed drain worker's chunk would otherwise sit at `Backfilling`
/// forever in a drain-only fleet). Not run while the process stands by for
/// another version. Failures are not fatal: the next pass retries.
async fn worker_upkeep_pass(pool: &Pool, reclaim_ttl: Duration) {
    if let Ok(mut client) = pool.get().await {
        let _ = chunk_queue::reclaim_stale_chunks(&mut client, reclaim_ttl).await;
    }
}

/// How often [`handover_loop`] runs: every standby poll, and at least as
/// often as [`upkeep_interval`], so the registry row stays live across two
/// missed passes.
fn handover_interval(reclaim_ttl: Duration) -> Duration {
    standby_poll().min(upkeep_interval(reclaim_ttl))
}

/// A background process's identity in the worker registry: what its
/// handover passes register, and the session it holds the staging-worker
/// lock on (ADR-0023).
#[derive(Clone)]
struct BackgroundProcess {
    pool: Pool,
    schema: String,
    worker_id: String,
    /// The binary version it registers and compares
    /// ([`Config::binary_version`]).
    version: String,
    /// It runs the staging worker.
    staging: bool,
    /// The backend pid of its staging session, 0 while it holds none.
    staging_pid: Arc<AtomicI32>,
    /// The configuration it claims under (`crate::migrate::claim_as_worker`,
    /// ADR-0023). `None`: it never claims, and stands by for a `migrate`
    /// instead.
    migrate: Option<Config>,
    /// The claim grace period ([`ClientOptions::claim_grace_period`]).
    grace: Duration,
    /// Why its last claim refused: what
    /// [`crate::DefinitionStatus::migrations_pending`] reports as
    /// `cannot_run`.
    cannot_migrate: CannotMigrate,
    /// The maintenance steps its role is refused, while they stay refused
    /// ([`crate::RefusedStep`]).
    refused_steps: crate::refused_steps::RefusedSteps,
}

/// Why a background process's last claim refused, shared with the
/// [`Client`] that runs it, so the handle's `status()` can say. `None` once
/// it claimed, or while it hasn't tried.
pub(crate) type CannotMigrate = Arc<std::sync::Mutex<Option<String>>>;

impl BackgroundProcess {
    /// Takes the staging-worker singleton on a session its row names
    /// ([`ProducerSession::connect_registered`]).
    async fn take_singleton(&self, dsn: &str) -> Result<ProducerSession, StagingError> {
        let session =
            ProducerSession::connect_registered(dsn, &self.schema, &self.worker_id).await?;
        if let Some(pid) = session.staging_pid() {
            self.staging_pid.store(pid, Ordering::SeqCst);
        }
        Ok(session)
    }

    /// The session `pid` holds the lock no more: clears it from the row.
    async fn forget_staging_pid(&self, pid: i32) {
        let _ = self
            .staging_pid
            .compare_exchange(pid, 0, Ordering::SeqCst, Ordering::SeqCst);
        if let Ok(conn) = self.pool.get().await {
            let _ = staging::clear_staging(&**conn, &self.worker_id, pid).await;
        }
    }
}

#[cfg(test)]
impl BackgroundProcess {
    /// A staging process of this build's version in `schema`, holding no
    /// staging session, and registered ([`Self::register_for_test`]), so it
    /// can take the singleton.
    async fn for_test(pool: Pool, schema: &str) -> Self {
        let process = BackgroundProcess {
            pool,
            schema: schema.to_string(),
            worker_id: "test-process".to_string(),
            version: handover::BINARY_VERSION.to_string(),
            staging: true,
            staging_pid: Arc::new(AtomicI32::new(0)),
            migrate: None,
            grace: DEFAULT_CLAIM_GRACE_PERIOD,
            cannot_migrate: CannotMigrate::default(),
            refused_steps: Default::default(),
        };
        process.register_for_test().await;
        process
    }

    /// Registers the process's row, creating a bare registry first if
    /// `schema` has none (a schema with no Trellis catalog).
    async fn register_for_test(&self) {
        let conn = self.pool.get().await.expect("connection");
        conn.batch_execute(&format!(
            "create schema if not exists {schema}; \
             create table if not exists {schema}.worker_registry ( \
               worker_id text primary key, registered_at timestamptz not null default now(), \
               last_seen timestamptz not null default now(), version text, \
               staging boolean not null default false, drain boolean not null default false, \
               standby boolean not null default false, staging_pid integer)",
            schema = quote_ident(&self.schema)
        ))
        .await
        .expect("a registry");
        conn.execute(
            &format!(
                "insert into {}.worker_registry (worker_id, version, staging) values ($1, $2, true) \
                 on conflict do nothing",
                quote_ident(&self.schema)
            ),
            &[&self.worker_id, &self.version],
        )
        .await
        .expect("register");
    }
}

/// Takes the transaction-scoped handover lock of the instance whose schema is
/// `schema` (ADR-0023), shared: the lock a background process's pass, and a
/// call that pauses what this release can't run, hold while they check the
/// owner. Shared, as every fenced write takes it: only a claim takes it
/// exclusive (rule 8), and an exclusive request per pass would queue every
/// new fenced write behind one slow write.
pub(crate) async fn lock_handover_xact(
    txn: &impl tokio_postgres::GenericClient,
    schema: &str,
) -> Result<(), tokio_postgres::Error> {
    txn.execute(
        "select pg_advisory_xact_lock_shared($1)",
        &[&handover::handover_lock_key(schema)],
    )
    .await
    .map(|_| ())
}

/// What one [`handover_pass`] decided, and the claim it made.
#[derive(Debug)]
struct PassOutcome {
    /// [`Verdict::Work`] or [`Verdict::StandBy`]: a pass that decides to
    /// claim makes the claim and decides again.
    verdict: Verdict,
    /// The claim this pass made, with the pending migrations it ran, by
    /// name; `None` when it made none.
    claimed: Option<(handover::Claim, Vec<String>)>,
}

/// One handover pass (ADR-0023): [`decide_pass`], and when it decides to
/// claim, the claim (`crate::migrate::claim_as_worker`: the ordinary
/// `migrate`, its attach checks, the catalog floor and the takeover work,
/// after it decides again under the handover lock taken exclusive), then
/// [`decide_pass`] again, which works. A claim overtaken by an explicit
/// `migrate` or another process's claim changes nothing, and the second
/// decision says what holds now. A claim that fails stands the process by
/// with the reason; the next pass tries again.
async fn handover_pass(
    process: &BackgroundProcess,
    drain: bool,
) -> Result<PassOutcome, StagingError> {
    handover_pass_reading_gauges(process, drain, async || {}).await
}

/// [`handover_pass_with`], then, for a process that stands by for another
/// version and not under a `rollback` hold, [`read_ring_gauges`].
async fn handover_pass_reading_gauges(
    process: &BackgroundProcess,
    drain: bool,
    between: impl AsyncFnOnce(),
) -> Result<PassOutcome, StagingError> {
    let outcome = handover_pass_with(process, drain, between).await?;
    // Not under a version hold: the `rollback` that left it dropped the ring,
    // and the older release that rebuilds it reports its own gauges.
    if match &outcome.verdict {
        Verdict::StandBy(handover::StandBy::NotOwner(not_owner)) => {
            not_owner.rollback_hold.is_none()
        }
        Verdict::StandBy(handover::StandBy::CannotClaim(_)) => true,
        _ => false,
    } {
        read_ring_gauges(&process.pool).await;
    }
    Ok(outcome)
}

/// [`handover_pass`], running `between` after the first decision and before
/// the claim: where a test forces another claim in between.
async fn handover_pass_with(
    process: &BackgroundProcess,
    drain: bool,
    between: impl AsyncFnOnce(),
) -> Result<PassOutcome, StagingError> {
    let decided = decide_pass(process, drain).await?;
    let (Verdict::Claim(claim), Some(config)) = (&decided.verdict, &process.migrate) else {
        set_cannot_migrate(process, None);
        return Ok(PassOutcome {
            verdict: decided.standing_by_unless_work(),
            claimed: None,
        });
    };
    let claim = *claim;
    between().await;
    match crate::migrate::claim_as_worker(&process.pool, config, process.grace).await {
        Ok(ran) => {
            set_cannot_migrate(process, None);
            let decided = decide_pass(process, drain).await?;
            Ok(PassOutcome {
                verdict: decided.standing_by_unless_work(),
                claimed: ran.map(|ran| (claim, ran)),
            })
        }
        Err(err) => {
            let reason = format!("its claim's migrate refused: {}", err.message());
            set_cannot_migrate(process, Some(reason.clone()));
            let migrations = match process.pool.get().await {
                Ok(conn) => crate::migrate::pending_migrations(&**conn, &process.schema)
                    .await
                    .unwrap_or_default(),
                Err(_) => Vec::new(),
            };
            Ok(PassOutcome {
                verdict: Verdict::StandBy(handover::StandBy::CannotClaim(
                    handover::MigrationsPending {
                        this_version: process.version.clone(),
                        migrations,
                        cannot_run: Some(reason),
                    },
                )),
                claimed: None,
            })
        }
    }
}

/// Records why the process's last claim failed, for `status()`, or clears it.
fn set_cannot_migrate(process: &BackgroundProcess, reason: Option<String>) {
    *process
        .cannot_migrate
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner) = reason;
}

/// What [`decide_pass`] decided, and why this binary isn't the owner when it
/// isn't.
struct Decided {
    verdict: Verdict,
    not_owner: handover::NotOwner,
}

impl Decided {
    /// The verdict, a claim the pass doesn't make read as standing by.
    fn standing_by_unless_work(self) -> Verdict {
        match self.verdict {
            Verdict::Claim(_) => Verdict::StandBy(handover::StandBy::NotOwner(self.not_owner)),
            other => other,
        }
    }
}

/// One handover decision (ADR-0023): under the instance's handover lock,
/// taken shared, reads the owner and the registry, decides whether this
/// process works, claims or stands by ([`handover::decide`]), and registers
/// its row with that decision, its version and roles (`drain`: whether drain
/// threads run in it). While this binary's migrations are pending, it
/// registers nothing (the registry may not have the columns yet). Below the
/// catalog floor (ADR-0024) it stands by before it reads anything else, and
/// writes nothing: it can't read the catalog, the registry included.
///
/// Shared, as every fenced write takes the lock: only a claim takes it
/// exclusive (ADR-0023, rule 8). A process that works decides under the
/// lock that the owner is its version, so no claim commits before the pass
/// does, and what it pauses as owner is paused before another version owns
/// the instance.
async fn decide_pass(process: &BackgroundProcess, drain: bool) -> Result<Decided, StagingError> {
    let mut client = process.pool.get().await.map_err(checkout_error)?;
    let pg: &mut tokio_postgres::Client = &mut client;
    let txn = crate::fence::begin_exempt(pg, crate::fence::Exempt::HandoverPass).await?;
    lock_handover_xact(&*txn, &process.schema).await?;
    if let Some(refused) =
        crate::migrate::below_catalog_floor(&*txn, &process.schema, &process.version).await?
    {
        txn.commit().await?;
        return Ok(Decided {
            verdict: Verdict::StandBy(handover::StandBy::BelowCatalogFloor(refused.seen)),
            not_owner: handover::NotOwner {
                this_version: process.version.clone(),
                owner: None,
                by_rollback: false,
                processes: Vec::new(),
                claims_at: None,
                rollback_hold: None,
            },
        });
    }
    let observed = handover::observe(&*txn, &process.schema, true).await?;
    let verdict = handover::decide(&process.version, &observed, process.grace);
    // ADR-0024 rule 3: before it stages, drains or builds anything, the
    // owner's process pauses each definition this release can't run, which
    // nothing it runs then reads. Under the handover lock, so no claim
    // commits meanwhile; a pass that finds them paused changes nothing.
    let paused = if verdict == Verdict::Work {
        crate::defs::grammar::pause_unrunnable_in(
            &txn,
            process.pool.floors(),
            crate::defs::grammar::CURRENT_GRAMMAR_VERSION,
        )
        .await?
    } else {
        Vec::new()
    };
    if observed.registry_exists && !observed.migrations_pending {
        let pid = process.staging_pid.load(Ordering::SeqCst);
        staging::register_worker(
            &*txn,
            &staging::Registration {
                worker_id: &process.worker_id,
                version: &process.version,
                staging: process.staging,
                drain,
                standby: verdict != Verdict::Work,
                staging_pid: (pid != 0).then_some(pid),
            },
        )
        .await?;
    }
    txn.commit().await?;
    crate::defs::grammar::log_unrunnable_pauses(&paused);
    Ok(Decided {
        verdict,
        not_owner: observed.not_owner(&process.version, process.grace),
    })
}

/// A pool checkout's failure as the staging session's own connect reports it:
/// a connection the server refused (no such database or role, a password it
/// rejects) carries the server's error, its text and its SQLSTATE, where the
/// pool's wrapper reads only "db error". A staging worker's start fails with
/// this when its first [`handover_pass`] can't connect.
fn checkout_error(err: crate::error::Error) -> StagingError {
    match err {
        crate::error::Error::Pool(deadpool_postgres::PoolError::Backend(err)) => {
            StagingError::Db(err)
        }
        other => other.into(),
    }
}

/// One [`handover_pass`] of a background process registered as `worker_id`
/// (drain threads only, no staging worker), as its handover task runs it,
/// under `config`'s binary version, claiming under `config` when that pass
/// would, with `grace` the grace period: for tests that step version
/// handover by hand (ADR-0023). `between` runs after the pass decides and
/// before it claims, so a test can force a claim of its own in between.
#[cfg(feature = "internals")]
pub async fn handover_pass_as(
    pool: &Pool,
    config: &Config,
    worker_id: &str,
    grace: Duration,
    between: impl AsyncFnOnce(),
) -> Result<HandoverPass, String> {
    let process = BackgroundProcess {
        pool: pool.clone(),
        schema: config.schema().to_string(),
        worker_id: worker_id.to_string(),
        version: config.binary_version().to_string(),
        staging: false,
        staging_pid: Arc::new(AtomicI32::new(0)),
        migrate: Some(config.clone()),
        grace,
        cannot_migrate: CannotMigrate::default(),
        refused_steps: Default::default(),
    };
    handover_pass_reading_gauges(&process, true, between)
        .await
        .map(|outcome| {
            let log = HandoverLog {
                last: Some(Verdict::StandBy(handover::StandBy::CannotClaim(
                    handover::MigrationsPending {
                        this_version: String::new(),
                        migrations: Vec::new(),
                        cannot_run: None,
                    },
                ))),
                failing: false,
            }
            .message(&outcome);
            let standing_by = match &outcome.verdict {
                Verdict::StandBy(standby) => Some(format!("{standby:?}")),
                _ => None,
            };
            HandoverPass {
                works: outcome.verdict == Verdict::Work,
                claimed: outcome
                    .claimed
                    .as_ref()
                    .map(|(claim, _)| format!("{claim:?}")),
                migrated: outcome.claimed.map(|(_, ran)| ran).unwrap_or_default(),
                standing_by,
                log,
            }
        })
        .map_err(|err| err.to_string())
}

/// What one [`handover_pass_as`] did.
#[cfg(feature = "internals")]
#[derive(Debug)]
pub struct HandoverPass {
    /// The process works: it stages, drains and builds.
    pub works: bool,
    /// The claim it made (`Unclaimed`, `Pending`, `Newer`, `Silent`), or
    /// `None`.
    pub claimed: Option<String>,
    /// The pending migrations its claim ran, by name.
    pub migrated: Vec<String>,
    /// Why it stands by, when it does (the `StandBy` variant, debug-printed).
    pub standing_by: Option<String>,
    /// What its handover log says about the pass, for a process whose
    /// previous pass stood by: `None` when it says nothing.
    pub log: Option<String>,
}

/// What a background process last decided, so the log says when it starts
/// standing by, why, and when it claims (ADR-0023, rule 12), once each
/// rather than every pass.
#[derive(Default)]
struct HandoverLog {
    last: Option<Verdict>,
    failing: bool,
}

impl HandoverLog {
    /// Records one pass and returns whether the process is active. A pass
    /// that failed keeps `was_active`: the next pass tries again.
    fn record(&mut self, pass: Result<PassOutcome, StagingError>, was_active: bool) -> bool {
        let outcome = match pass {
            Ok(outcome) => outcome,
            Err(error) => {
                if !self.failing {
                    self.failing = true;
                    crate::instance_log::warn!(
                        error = %error,
                        "couldn't check the instance's owner or refresh this process's registry \
                         row; trying again next poll"
                    );
                }
                return was_active;
            }
        };
        self.failing = false;
        if let Some(message) = self.message(&outcome) {
            if outcome.verdict == Verdict::Work {
                crate::instance_log::info!("{message}");
            } else {
                crate::instance_log::warn!("{message}");
            }
        }
        let active = outcome.verdict == Verdict::Work;
        self.last = Some(outcome.verdict);
        active
    }

    /// What the log says about `outcome`, given the pass before it: when the
    /// process starts standing by, why, and when it works again, once each
    /// rather than every pass; and always which claim a pass made, by which
    /// rule, and the migrations it ran.
    fn message(&self, outcome: &PassOutcome) -> Option<String> {
        let verdict = &outcome.verdict;
        if let Some((claim, ran)) = &outcome.claimed {
            let why = match claim {
                handover::Claim::Unclaimed => "no version had claimed the instance",
                handover::Claim::Pending => "this version's migrations or restore were pending",
                handover::Claim::Newer => "this version is newer than the owner (rule 5)",
                handover::Claim::Silent => {
                    "the owner's version was silent for the grace period (rule 6)"
                }
            };
            let ran = if ran.is_empty() {
                "ran its takeover work".to_string()
            } else {
                format!("ran its pending migrations ({})", ran.join(", "))
            };
            return Some(format!("claimed the instance: {why}; {ran}"));
        }
        if self.last.as_ref().map(log_key) == Some(log_key(verdict)) {
            return None;
        }
        match verdict {
            Verdict::Work
                if matches!(
                    self.last,
                    Some(Verdict::StandBy(handover::StandBy::BelowCatalogFloor(_)))
                ) =>
            {
                Some("this version meets the catalog floor now; working".to_string())
            }
            Verdict::Work if self.last.is_some() => {
                Some("this version owns the instance; working".to_string())
            }
            Verdict::Work | Verdict::Claim(_) => None,
            Verdict::StandBy(handover::StandBy::NotOwner(seen)) => Some(format!(
                "standing by: staging, draining and builds wait, and every standby poll checks \
                 again: {seen}"
            )),
            Verdict::StandBy(handover::StandBy::CannotClaim(pending)) => Some(format!(
                "standing by: staging, draining and builds wait: {pending}"
            )),
            Verdict::StandBy(handover::StandBy::BelowCatalogFloor(seen)) => Some(format!(
                "standing by: staging, draining and builds wait, and every standby poll checks \
                 again: {seen}"
            )),
        }
    }
}

/// `verdict` as [`HandoverLog`] compares it with the last: a stand-by whose
/// claim time moved on (each pass reads the clock again) logs nothing new.
fn log_key(verdict: &Verdict) -> Verdict {
    let mut key = verdict.clone();
    if let Verdict::StandBy(handover::StandBy::NotOwner(seen)) = &mut key {
        seen.claims_at = seen.claims_at.map(|_| std::time::UNIX_EPOCH);
    }
    key
}

/// The registry heartbeat and handover re-check of a background process
/// (ADR-0023): a [`handover_pass`] every `interval` until shutdown,
/// publishing whether the process is active. Every staging, drain, build and
/// `self_check` step waits on it while the process stands by. Runs whatever
/// the drain threads do: a staging-only process registers too, and a process
/// whose drain threads have all ended registers with `drain` off, so it drops
/// out of `has_live_drain_workers`.
async fn handover_loop(
    process: BackgroundProcess,
    interval: Duration,
    live_workers: LiveWorkers,
    mut log: HandoverLog,
    active: watch::Sender<bool>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => return,
            _ = tokio::time::sleep(interval) => {}
        }
        if *shutdown_rx.borrow() {
            return;
        }
        let was_active = *active.borrow();
        // A pass that migrates can wait minutes for the attach lock, or run
        // a long migration: shutdown doesn't wait for it. A migration cut
        // off rolls back with its transaction.
        let pass = tokio::select! {
            _ = shutdown_rx.changed() => return,
            pass = handover_pass(&process, live_workers.any()) => pass,
        };
        let now_active = log.record(pass, was_active);
        if now_active != was_active {
            let _ = active.send(now_active);
        }
    }
}

/// The ring's gauges and segment counts, read by a process that stands by
/// for another version, on each of its handover passes (ADR-0023). The staging
/// leader's housekeeping pass sets them otherwise; between a claim and the
/// owner's first background process no leader runs, and a gauge nobody sets
/// is dropped (`metrics::GAUGE_IDLE_TIMEOUT`), so the ring's age would vanish
/// just when it grows. Reading them is a read, which a process standing by
/// may make. A read that fails sets nothing; the next pass reads again.
async fn read_ring_gauges(pool: &Pool) {
    let reading = match pool.get().await {
        Ok(client) => {
            let client: &tokio_postgres::Client = &client;
            staging::ring_gauges::read(client).await
        }
        Err(err) => Err(err.into()),
    };
    match reading {
        Ok(reading) => {
            for (state, count) in reading.segments {
                crate::metrics::set_staging_segments(state.as_sql(), count as u64);
            }
            crate::metrics::set_ring_gauges(reading.ring);
        }
        Err(error) => {
            crate::instance_log::debug!(error = %error, "couldn't read the ring's gauges while standing by");
        }
    }
}

/// Waits while this process stands by for another version (ADR-0023).
/// Returns `false` when shutdown came first.
async fn wait_while_standing_by(
    active: &mut watch::Receiver<bool>,
    shutdown_rx: &mut watch::Receiver<bool>,
) -> bool {
    loop {
        if *shutdown_rx.borrow() {
            return false;
        }
        if *active.borrow_and_update() {
            return true;
        }
        tokio::select! {
            _ = shutdown_rx.changed() => {}
            changed = active.changed() => {
                if changed.is_err() {
                    return false;
                }
            }
        }
    }
}

/// How often the drain threads' `drainers` rows are refreshed: a third of
/// the window ([`ClientOptions::drainer_window`]) a row counts as live within,
/// so a live row stays inside the window across two missed passes. A drainer
/// that exits drops out of the count within the window.
fn drainer_registration_interval(drainer_window: Duration) -> Duration {
    (drainer_window / 3).max(MIN_UPKEEP_INTERVAL)
}

/// One pass of the drainer registration: upserts a `drainers` row for every
/// drain thread whose worker loop is running. A thread that panicked or
/// exited is not in the list, so its row ages out; a thread busy in a long
/// drain or build chunk is, so its row stays fresh. Failures are not fatal:
/// the next pass retries.
async fn drainer_registration_pass(pool: &Pool, workers: &LiveWorkers) {
    let ids = workers.ids();
    if ids.is_empty() {
        return;
    }
    if let Ok(mut client) = pool.get().await {
        let _ = crate::fence::in_transaction(&mut client, async |txn| {
            staging::register_drainers(txn, &ids).await
        })
        .await;
    }
}

/// Waits for a wake notification, the poll-interval floor, or shutdown —
/// whichever comes first.
///
/// A dead `LISTEN` connection is *not* a wake: the hub reopens it in the
/// background, and until then the wait sits out the poll floor.
async fn wait_for_wake(
    wake: &mut WakeListener,
    shutdown_rx: &mut watch::Receiver<bool>,
    wait: Duration,
) -> WakeEnd {
    let WakeListener { wake, up, .. } = wake;
    let notified = wake.notified();
    let listener_changed = async {
        // A sender that is gone changes nothing: it must not read as a change.
        if up.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    };

    tokio::select! {
        _ = shutdown_rx.changed() => WakeEnd::Shutdown,
        _ = tokio::time::sleep(wait) => WakeEnd::Elapsed,
        _ = notified => WakeEnd::Notified,
        () = listener_changed => WakeEnd::ListenerChanged,
    }
}

/// How [`wait_for_wake`] ended.
#[derive(Debug, PartialEq)]
enum WakeEnd {
    Shutdown,
    /// The wait ran out.
    Elapsed,
    /// A notification arrived (or the listener's catch-up wake).
    Notified,
    /// The `LISTEN` went up or down, so the wait that was sized for the old
    /// state is wrong.
    ListenerChanged,
}

/// First delay before reopening a wake listener's `LISTEN` connection after
/// it closed or failed to open. Doubles on each consecutive failed open, up to
/// [`WAKE_REOPEN_BACKOFF_MAX`], and resets once an open succeeds.
const WAKE_REOPEN_BACKOFF_BASE: Duration = Duration::from_millis(250);
/// Ceiling on [`WAKE_REOPEN_BACKOFF_BASE`]'s doubling, so a database that is
/// down for a long time costs one connection attempt per this interval.
const WAKE_REOPEN_BACKOFF_MAX: Duration = Duration::from_secs(30);

/// The client's one self-healing `LISTEN` connection, fanned out to its
/// tasks.
///
/// A single background task owns the connection (the engine's wake channel and
/// the database's work channel). Each notification wakes every drain task
/// (each claim sizes its share by the live drainers, so every thread must look)
/// and, when it arrived on the work channel, the `self_check` task. A burst
/// coalesces into one pending wake per task: a task that is busy hears one wake
/// when it next waits, however many notifications came in.
///
/// When the connection closes, or can't be opened in the first place, the task
/// backs off and reopens it (see [`keep_listening`]); meanwhile the tasks poll
/// on their `poll_interval` floor alone. One up/down flag is shared by every
/// subscriber, and every successful open wakes all of them.
///
/// The supervisor is aborted, and its connection closed, when the last
/// [`WakeListener`] subscriber is dropped.
struct WakeHub {
    /// One per drain task, in the order asked for.
    drains: Vec<WakeListener>,
    /// For `self_check`, which hears the work channel alone.
    self_check: WakeListener,
}

/// One task's end of a [`WakeHub`].
struct WakeListener {
    wake: Arc<tokio::sync::Notify>,
    /// Whether a `LISTEN` is in place right now. An idle worker lengthens its
    /// wait only while it is: a notification sent while it is down is
    /// lost.
    up: watch::Receiver<bool>,
    _hub: Arc<HubTask>,
}

/// Aborts the hub's supervisor when its last subscriber goes.
struct HubTask(tokio::task::JoinHandle<()>);

impl Drop for HubTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The notification side of a [`WakeHub`]: the supervisor's sink.
#[derive(Clone)]
struct WakeFanout {
    /// Woken by every notification.
    drains: Arc<[Arc<tokio::sync::Notify>]>,
    /// Woken by work-channel notifications only.
    self_check: Arc<tokio::sync::Notify>,
}

/// Where a [`keep_listening`] session delivers its wakes.
trait WakeSink: Clone {
    /// A notification on `channel`, of the two a session listens on
    /// (`work_channel` being the work one).
    fn notification(&self, channel: &str, work_channel: &str);
    /// Every subscriber looks once (a fresh `LISTEN` lost what came before it).
    fn wake_all(&self);
    /// No subscriber is left to wake.
    fn is_closed(&self) -> bool;
}

impl WakeSink for WakeFanout {
    fn notification(&self, channel: &str, work_channel: &str) {
        for drain in self.drains.iter() {
            drain.notify_one();
        }
        if channel == work_channel {
            self.self_check.notify_one();
        }
    }

    fn wake_all(&self) {
        for drain in self.drains.iter() {
            drain.notify_one();
        }
        self.self_check.notify_one();
    }

    fn is_closed(&self) -> bool {
        // The supervisor is aborted with its last subscriber.
        false
    }
}

impl WakeHub {
    /// Listens on `channel` (seals, applies) and the database's work channel,
    /// for `drain_tasks` drain tasks and one `self_check` task.
    fn spawn(dsn: String, schema: String, channel: String, drain_tasks: usize) -> Self {
        let drain_notifies: Arc<[Arc<tokio::sync::Notify>]> = (0..drain_tasks)
            .map(|_| Arc::new(tokio::sync::Notify::new()))
            .collect();
        let self_check = Arc::new(tokio::sync::Notify::new());
        let sink = WakeFanout {
            drains: drain_notifies.clone(),
            self_check: self_check.clone(),
        };
        let (up_tx, up) = watch::channel(false);
        let task = Arc::new(HubTask(tokio::spawn(keep_listening(
            move |sink| open_wake_session(dsn.clone(), schema.clone(), channel.clone(), sink),
            sink,
            up_tx,
            WAKE_REOPEN_BACKOFF_BASE,
            WAKE_REOPEN_BACKOFF_MAX,
        ))));
        let listener = |wake: Arc<tokio::sync::Notify>| WakeListener {
            wake,
            up: up.clone(),
            _hub: task.clone(),
        };
        Self {
            drains: drain_notifies.iter().cloned().map(listener).collect(),
            self_check: listener(self_check),
        }
    }
}

/// A single drain subscriber of a fresh hub on `channel`, for tests.
#[cfg(test)]
fn test_listener(dsn: &str, channel: &str) -> WakeListener {
    WakeHub::spawn(
        dsn.to_string(),
        crate::config::DEFAULT_SCHEMA.to_string(),
        channel.to_string(),
        1,
    )
    .drains
    .remove(0)
}

impl WakeListener {
    /// Resolves once a wake is pending (and takes it).
    #[cfg(test)]
    async fn notified(&self) {
        self.wake.notified().await;
    }

    /// Takes a pending wake, if there is one.
    fn clear(&self) {
        use std::future::Future;
        let mut notified = std::pin::pin!(self.wake.notified());
        let _ = notified
            .as_mut()
            .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()));
    }

    fn is_up(&self) -> bool {
        *self.up.borrow()
    }
}

/// [`WakeHub`]'s supervisor. Opens a listening session with `open`,
/// runs it until its connection closes, and opens a new one, sleeping between
/// attempts so a session that keeps dying or a database that keeps refusing
/// connections can't spin: the sleep starts at `base` after a session ends,
/// and doubles (capped at `max`) for each consecutive open that fails.
///
/// Every successful open wakes every subscriber. Any `NOTIFY` sent while no
/// `LISTEN` was active is lost, including the ones before the very first open,
/// so each task has to take one look at the queue once the `LISTEN` is in
/// place. That wake is sent only after the `LISTEN` has committed, so a commit
/// that lands between the two is still caught by its own notification.
///
/// `up` is true from the moment an open succeeds until its session ends.
///
/// Returns once the sink has no subscriber left.
async fn keep_listening<Sink, Open, OpenFut, Session, E>(
    mut open: Open,
    sink: Sink,
    up: watch::Sender<bool>,
    base: Duration,
    max: Duration,
) where
    Sink: WakeSink,
    Open: FnMut(Sink) -> OpenFut,
    OpenFut: std::future::Future<Output = Result<Session, E>>,
    Session: std::future::Future<Output = ()>,
    E: fmt::Display,
{
    let mut delay = base;
    while !sink.is_closed() {
        match open(sink.clone()).await {
            Ok(session) => {
                delay = base;
                up.send_replace(true);
                sink.wake_all();
                session.await;
                up.send_replace(false);
                crate::instance_log::warn!(
                    retry_in = ?delay,
                    "wake listener's LISTEN connection closed; polling until it reopens"
                );
                tokio::time::sleep(delay).await;
            }
            Err(err) => {
                crate::instance_log::warn!(
                    error = %err,
                    retry_in = ?delay,
                    "wake listener could not open its LISTEN connection; polling until it does"
                );
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(max);
            }
        }
    }
}

/// Opens one `LISTEN` session on `channel` and the work channel for
/// [`keep_listening`]: connects, starts routing notifications to `sink` by the
/// channel they arrived on, and issues the `LISTEN`s. The returned future
/// resolves when the connection closes. It holds the `tokio_postgres::Client`
/// until then, because dropping the client would close the connection it is
/// waiting on.
async fn open_wake_session<Sink: WakeSink + Send + 'static>(
    dsn: String,
    schema: String,
    channel: String,
    sink: Sink,
) -> Result<impl std::future::Future<Output = ()>, crate::error::Error> {
    let (client, mut connection) = crate::pool::connect_dedicated(&dsn).await?;

    // The database announces build work on a channel of its own
    // (`work_wake_channel()`), beside the one the engine notifies. Its name is
    // set before the `LISTEN`, so before any notification the driver routes.
    let work_name = Arc::new(std::sync::OnceLock::<String>::new());
    let driver_name = work_name.clone();
    let driver = tokio::spawn(async move {
        loop {
            match std::future::poll_fn(|cx| connection.poll_message(cx)).await {
                Some(Ok(tokio_postgres::AsyncMessage::Notification(note))) => {
                    let work_channel = driver_name.get().map_or("", String::as_str);
                    sink.notification(note.channel(), work_channel);
                }
                Some(Ok(_)) => continue,
                _ => break,
            }
        }
    });

    let listening = async {
        client
            .batch_execute(&crate::pool::dedicated_session_setup(&schema))
            .await?;
        let work_channel: String = client
            .query_one("select work_wake_channel()", &[])
            .await?
            .get(0);
        let listen = format!(
            "listen {}; listen {}",
            quote_ident(&channel),
            quote_ident(&work_channel)
        );
        let _ = work_name.set(work_channel);
        client.batch_execute(&listen).await
    };
    if let Err(err) = listening.await {
        driver.abort();
        return Err(err.into());
    }

    Ok(async move {
        let _client = client;
        let _ = driver.await;
    })
}

#[cfg(test)]
mod lock_schedule_tests {
    use super::*;

    /// A leader that lost its session retries at 0.5 s, 1 s and 2 s, then
    /// polls every 5 s; a standby polls every 5 s from the start.
    #[test]
    fn a_lost_leader_retries_quickly_then_polls_like_a_standby() {
        let ms = Duration::from_millis;
        let start = Instant::now();

        let mut lost = LockSchedule::lost(start);
        let mut at = start;
        let mut gaps = Vec::new();
        for _ in 0..5 {
            let gap = lost.until_due(at);
            assert!(!lost.due(at) || gap.is_zero());
            at += gap;
            assert!(lost.due(at));
            lost.refused(at);
            gaps.push(gap);
        }
        assert_eq!(gaps, [ms(500), ms(1000), ms(2000), ms(5000), ms(5000)]);
        assert_eq!(lost.until_due(at), STANDBY_POLL);

        let standby = LockSchedule::standby(start);
        assert!(!standby.due(start));
        assert_eq!(standby.until_due(start), STANDBY_POLL);
        let mut standby = standby;
        standby.refused(start + STANDBY_POLL);
        assert_eq!(standby.until_due(start + STANDBY_POLL), STANDBY_POLL);
    }
}

#[cfg(test)]
mod wake_listener_tests {
    //! A dead `LISTEN` connection must neither read as a wake nor
    //! be reopened in a tight loop. Paused-clock tests, no Postgres.

    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    impl WakeSink for tokio::sync::mpsc::UnboundedSender<()> {
        fn notification(&self, _channel: &str, _work_channel: &str) {
            let _ = self.send(());
        }
        fn wake_all(&self) {
            let _ = self.send(());
        }
        fn is_closed(&self) -> bool {
            tokio::sync::mpsc::UnboundedSender::is_closed(self)
        }
    }

    /// A subscriber with no hub behind it, for the wait tests.
    fn bare_listener() -> (WakeListener, Arc<tokio::sync::Notify>, watch::Sender<bool>) {
        let wake = Arc::new(tokio::sync::Notify::new());
        let (up_tx, up) = watch::channel(false);
        let listener = WakeListener {
            wake: wake.clone(),
            up,
            _hub: Arc::new(HubTask(tokio::spawn(async {}))),
        };
        (listener, wake, up_tx)
    }

    /// With no notification, each wait sits out the full poll floor, however
    /// many times it is asked (a dead `LISTEN` must not spin the worker).
    #[tokio::test(start_paused = true)]
    async fn a_silent_listener_waits_out_the_poll_floor() {
        let (mut wake, _notify, _up_tx) = bare_listener();
        let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let poll_interval = Duration::from_millis(200);

        let started = tokio::time::Instant::now();
        for _ in 0..3 {
            assert_eq!(
                wait_for_wake(&mut wake, &mut shutdown_rx, poll_interval).await,
                WakeEnd::Elapsed
            );
        }
        assert_eq!(
            started.elapsed(),
            poll_interval * 3,
            "each wait on a silent listener must sit out the full poll floor"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_notification_still_ends_the_wait_early() {
        let (mut wake, notify, _up_tx) = bare_listener();
        let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);
        notify.notify_one();

        let started = tokio::time::Instant::now();
        assert_eq!(
            wait_for_wake(&mut wake, &mut shutdown_rx, Duration::from_secs(60)).await,
            WakeEnd::Notified
        );
        assert_eq!(started.elapsed(), Duration::ZERO);
    }

    /// A burst of notifications while a task is busy is one wake, not one per
    /// notification: the task looks once when it next waits.
    #[tokio::test(start_paused = true)]
    async fn a_burst_of_notifications_is_one_wake() {
        let (mut wake, notify, _up_tx) = bare_listener();
        let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);
        for _ in 0..5 {
            notify.notify_one();
        }
        assert_eq!(
            wait_for_wake(&mut wake, &mut shutdown_rx, Duration::from_secs(60)).await,
            WakeEnd::Notified
        );
        assert_eq!(
            wait_for_wake(&mut wake, &mut shutdown_rx, Duration::from_secs(60)).await,
            WakeEnd::Elapsed,
            "the burst left a second wake behind"
        );
        // `clear` takes a pending wake without waiting.
        notify.notify_one();
        wake.clear();
        assert_eq!(
            wait_for_wake(&mut wake, &mut shutdown_rx, Duration::from_millis(5)).await,
            WakeEnd::Elapsed
        );
    }

    /// The fan-out: an engine-channel notification wakes every drain task and
    /// not `self_check`; a work-channel one wakes all of them; a reopen wakes
    /// all of them.
    #[tokio::test(start_paused = true)]
    async fn notifications_fan_out_by_channel() {
        let notifies: Vec<_> = (0..3)
            .map(|_| Arc::new(tokio::sync::Notify::new()))
            .collect();
        let self_check = Arc::new(tokio::sync::Notify::new());
        let sink = WakeFanout {
            drains: notifies.iter().cloned().collect(),
            self_check: self_check.clone(),
        };
        let pending = async |n: &Arc<tokio::sync::Notify>| {
            tokio::time::timeout(Duration::from_millis(1), n.notified())
                .await
                .is_ok()
        };

        sink.notification("engine", "work");
        for n in &notifies {
            assert!(
                pending(n).await,
                "every drain task hears the engine channel"
            );
        }
        assert!(
            !pending(&self_check).await,
            "self_check does not hear the engine channel"
        );

        sink.notification("work", "work");
        for n in notifies.iter().chain([&self_check]) {
            assert!(pending(n).await, "every task hears the work channel");
        }

        sink.wake_all();
        for n in notifies.iter().chain([&self_check]) {
            assert!(pending(n).await, "every task is woken by a reopen");
        }
    }

    /// The idle wait doubles from the floor to the cap, restarts on a reset,
    /// stays at the floor while the listener is down, and is cut short to a
    /// backing-off chunk's due time.
    #[test]
    fn idle_backoff_doubles_to_the_cap_and_restarts() {
        let ms = Duration::from_millis;
        let mut backoff = IdleBackoff::new(ms(200), ms(1500));
        let waits: Vec<_> = (0..5).map(|_| backoff.idle_wait(true, None)).collect();
        assert_eq!(waits, [ms(200), ms(400), ms(800), ms(1500), ms(1500)]);
        backoff.reset();
        assert_eq!(backoff.idle_wait(true, None), ms(200));
        assert_eq!(backoff.idle_wait(true, None), ms(400));
        // Listener down: the floor, and the streak starts over.
        assert_eq!(backoff.idle_wait(false, None), ms(200));
        assert_eq!(backoff.idle_wait(true, None), ms(200));
        // A retry that comes due sooner than the wait wakes the worker for it.
        backoff.reset();
        for _ in 0..4 {
            backoff.idle_wait(true, None);
        }
        assert_eq!(backoff.idle_wait(true, Some(ms(300))), ms(301));
        assert_eq!(backoff.idle_wait(true, Some(ms(90_000))), ms(1500));
        // Only a pass that listed no segment and found no build work backs
        // off: work in flight, a failed segment lookup and progress don't.
        backoff.reset();
        let idle = BuildStep::Idle { next_due: None };
        assert_eq!(backoff.after_build_step(&idle, true, true), Some(ms(200)));
        assert_eq!(backoff.after_build_step(&idle, true, true), Some(ms(400)));
        assert_eq!(backoff.after_build_step(&idle, false, true), Some(ms(200)));
        assert_eq!(backoff.after_build_step(&idle, true, true), Some(ms(200)));
        backoff.idle_wait(true, None);
        assert_eq!(
            backoff.after_build_step(&BuildStep::Waiting, true, true),
            Some(ms(200))
        );
        assert_eq!(backoff.after_build_step(&idle, true, true), Some(ms(200)));
        backoff.idle_wait(true, None);
        assert_eq!(
            backoff.after_build_step(&BuildStep::Progress, true, true),
            None
        );
        assert_eq!(backoff.after_build_step(&idle, true, true), Some(ms(200)));
        // A cap under the floor is the floor: the backoff is off.
        let mut off = IdleBackoff::new(ms(200), ms(10));
        assert_eq!(off.idle_wait(true, None), ms(200));
        assert_eq!(off.idle_wait(true, None), ms(200));
    }

    /// A process's loops take their first turns spread across one period,
    /// in index order, the first at once.
    #[test]
    fn build_turns_stagger_the_first_turn_by_loop_index() {
        let start = Instant::now();
        let ms = Duration::from_millis;
        let first_due = |index| {
            let turns = BuildTurns::new(start, index, 4);
            (0..=1000u64)
                .map(ms)
                .find(|&at| turns.due(start + at))
                .expect("due within a period")
        };
        assert_eq!(
            (0..4).map(first_due).collect::<Vec<_>>(),
            [ms(0), ms(250), ms(500), ms(750)]
        );
        // An index past the count wraps; a count of zero is one loop.
        assert_eq!(first_due(5), ms(250));
        assert!(BuildTurns::new(start, 3, 0).due(start));
    }

    /// A loop that keeps draining owes a turn once per period from the
    /// start of the last one, and a turn stops starting rounds after the
    /// budget.
    #[test]
    fn build_turns_come_once_a_period() {
        let start = Instant::now();
        let ms = Duration::from_millis;
        let mut turns = BuildTurns::new(start, 0, 1);
        assert!(turns.due(start));
        assert_eq!(turns.deadline(start), start + BUILD_TURN_BUDGET);
        // A turn that used its whole budget.
        turns.ran(start, start + BUILD_TURN_BUDGET);
        assert!(!turns.due(start + ms(999)));
        assert!(turns.due(start + BUILD_TURN_PERIOD));
        // A turn that found nothing is a turn too: the next is a period on.
        let at = start + ms(1500);
        turns.ran(at, at + ms(1));
        assert!(!turns.due(at + ms(999)));
        assert!(turns.due(at + BUILD_TURN_PERIOD));
    }

    /// A step that overruns the budget (a long plan job) still leaves the
    /// loop the period less the budget for its segments, so the build share
    /// of a loop stays bounded however slow a step is.
    #[test]
    fn build_turns_after_a_slow_step_leave_the_drain_its_share() {
        let start = Instant::now();
        let mut turns = BuildTurns::new(start, 0, 1);
        let ended = start + Duration::from_secs(5);
        turns.ran(start, ended);
        let drain_share = BUILD_TURN_PERIOD - BUILD_TURN_BUDGET;
        assert!(!turns.due(ended + drain_share - Duration::from_millis(1)));
        assert!(turns.due(ended + drain_share));
    }

    /// The supervisor reopens a closed session after `base`, backs off
    /// exponentially across failed opens, resets after a successful one, and
    /// wakes the worker once per successful open.
    #[tokio::test(start_paused = true)]
    async fn keep_listening_reopens_with_backoff_and_wakes_on_each_open() {
        let base = Duration::from_millis(100);
        let max = Duration::from_millis(400);
        let opens = Arc::new(AtomicUsize::new(0));
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let (up_tx, up) = watch::channel(false);

        // Open #1 succeeds, but its connection dies at once. Opens #2-#4 fail.
        // Open #5 succeeds and stays up.
        let counter = Arc::clone(&opens);
        let open = move |_tx: tokio::sync::mpsc::UnboundedSender<()>| {
            let n = counter.fetch_add(1, Ordering::SeqCst) + 1;
            async move {
                match n {
                    1 => Ok(fake_session(false)),
                    2..=4 => Err(format!("refused #{n}")),
                    _ => Ok(fake_session(true)),
                }
            }
        };
        let supervisor = tokio::spawn(keep_listening(open, tx, up_tx, base, max));

        // Opens land at t = 0 (ok, closes), 100 (fail), 200 (fail),
        // 400 (fail), 800 (ok, stays up): sleeps of base after the closed
        // session, then 100, 200, 400 = capped doubling after each failure.
        let expected = [
            (50, 1, 1),
            (150, 2, 0),
            (350, 3, 0),
            (750, 4, 0),
            (850, 5, 1),
        ];
        let started = tokio::time::Instant::now();
        for (at_ms, want_opens, want_wakes) in expected {
            tokio::time::sleep_until(started + Duration::from_millis(at_ms)).await;
            assert_eq!(
                opens.load(Ordering::SeqCst),
                want_opens,
                "opens by {at_ms}ms"
            );
            let mut wakes = 0;
            while rx.try_recv().is_ok() {
                wakes += 1;
            }
            assert_eq!(
                wakes, want_wakes,
                "wakes delivered in the window ending {at_ms}ms"
            );
            // Up from a successful open until its session ends: the first
            // session is already over by 50ms, the fifth is up and stays.
            assert_eq!(*up.borrow(), at_ms == 850, "listener up at {at_ms}ms");
        }

        // The healthy session holds: no further opens, however long we wait.
        tokio::time::sleep(Duration::from_secs(3600)).await;
        assert_eq!(opens.load(Ordering::SeqCst), 5);

        // Dropping the receiver lets the supervisor stop at its next check.
        drop(rx);
        supervisor.abort();
    }

    /// A stand-in listening session: resolves at once (the connection
    /// closed) unless `stays_up`.
    fn fake_session(
        stays_up: bool,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
        if stays_up {
            Box::pin(std::future::pending())
        } else {
            Box::pin(std::future::ready(()))
        }
    }

    /// The issue's repro against a real backend: terminate the listener's
    /// `LISTEN` connection and it reopens, wakes the worker once, and keeps
    /// delivering notifications on the new connection. Each step waits on
    /// the wake channel itself; the timeout is only a hang guard.
    #[tokio::test]
    async fn a_terminated_listen_backend_is_reopened() {
        use crate::config::DEFAULT_SCHEMA;

        const CHANNEL: &str = "wake_313";
        let hang_guard = Duration::from_secs(30);
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let wake = test_listener(db.dsn(), CHANNEL);
        let next_wake = async || {
            tokio::time::timeout(hang_guard, wake.notified())
                .await
                .expect("a wake before the hang guard")
        };

        next_wake().await; // the first open's catch-up wake

        let admin = connect_plain(db.dsn(), DEFAULT_SCHEMA)
            .await
            .expect("connect");
        // The listener's is the only other session in this database. Not
        // matched by its query text: `pg_stat_activity.query` is cut at
        // `track_activity_query_size` (1024 bytes), and the setup batch ahead
        // of the `LISTEN` can push that off the end.
        let terminated: i64 = admin
            .query_one(
                "select count(*) from ( \
                   select pg_terminate_backend(pid) from pg_stat_activity \
                   where datname = current_database() \
                     and pid <> pg_backend_pid() \
                     and backend_type = 'client backend' \
                 ) t",
                &[],
            )
            .await
            .expect("terminate the listener's backend")
            .get(0);
        assert_eq!(terminated, 1, "exactly one LISTEN backend to terminate");

        next_wake().await; // the reopen's catch-up wake

        admin
            .batch_execute(&format!("notify {CHANNEL}"))
            .await
            .expect("notify");
        next_wake().await;
    }
}

#[cfg(test)]
pub(crate) mod log_capture {
    //! Captures `tracing` events on the test thread, for the tests that
    //! assert what a failure logs.

    use std::collections::HashMap;
    use std::sync::{Arc, LazyLock, Mutex};

    use tracing::field::{Field, Visit};
    use tracing_subscriber::layer::{Context, Layer, SubscriberExt};

    #[derive(Debug, Clone)]
    pub(crate) struct CapturedEvent {
        pub(crate) level: tracing::Level,
        pub(crate) fields: HashMap<String, String>,
    }

    #[derive(Clone, Default)]
    pub(crate) struct Captured(pub(crate) Arc<Mutex<Vec<CapturedEvent>>>);

    struct FieldVisitor(HashMap<String, String>);

    impl Visit for FieldVisitor {
        fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
            self.0
                .insert(field.name().to_string(), format!("{value:?}"));
        }
    }

    struct CaptureLayer(Captured);

    impl<S: tracing::Subscriber> Layer<S> for CaptureLayer {
        fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
            let mut visitor = FieldVisitor(HashMap::new());
            event.record(&mut visitor);
            self.0.0.lock().unwrap().push(CapturedEvent {
                level: *event.metadata().level(),
                fields: visitor.0,
            });
        }
    }

    /// Installs a capture as this thread's default subscriber.
    ///
    /// `tracing` caches each callsite's interest globally, and while only
    /// one scoped dispatcher is live it takes that interest from the default
    /// of whichever thread registers the callsite. A test that logs with no
    /// capture (as `consecutive_failures_tracks_the_streak_and_clears_while_healthy`
    /// does) could then cache a shared callsite as "never" while another
    /// test's capture was the only one live, silently dropping that test's
    /// events. A permanently live no-op dispatcher keeps two registered, so
    /// interest is always computed over every live dispatcher.
    pub(crate) fn install_capture() -> (tracing::subscriber::DefaultGuard, Captured) {
        static KEEP_INTEREST_GLOBAL: LazyLock<tracing::Dispatch> =
            LazyLock::new(|| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()));
        LazyLock::force(&KEEP_INTEREST_GLOBAL);
        let captured = Captured::default();
        let subscriber = tracing_subscriber::registry().with(CaptureLayer(captured.clone()));
        (tracing::subscriber::set_default(subscriber), captured)
    }

    /// A thread with no subscriber is first to hit a callsite while this
    /// test's capture is live.
    /// The capture must still see this thread's event through that callsite.
    #[test]
    fn a_callsite_first_hit_on_an_uncaptured_thread_still_reaches_the_capture() {
        fn log() {
            crate::instance_log::error!("callsite shared with an uncaptured thread");
        }

        let (_guard, captured) = install_capture();
        std::thread::spawn(log).join().expect("uncaptured thread");
        log();

        let events = captured.0.lock().unwrap().len();
        assert_eq!(events, 1, "the capture missed its own thread's event");
    }
}

#[cfg(test)]
mod maintenance_failure_tests {
    //! [`maintenance_loop`] logs every step's error.

    use super::log_capture::{CapturedEvent, install_capture};
    use super::*;

    /// Housekeeping runs on the first tick, then once per
    /// interval, and a failed pass is retried on the next tick.
    #[test]
    fn housekeeping_runs_first_then_once_per_interval_and_retries_a_failed_pass() {
        let start = Instant::now();
        let tick = Duration::from_millis(300);
        let mut schedule = HousekeepingSchedule::new(Duration::from_secs(5));
        assert!(schedule.due(start), "due on the first tick");
        schedule.finished(start, true);

        // Every tick up to the interval is a skip: that is the saving.
        let mut skipped = 0;
        let mut at = start + tick;
        while !schedule.due(at) {
            skipped += 1;
            at += tick;
        }
        assert_eq!(skipped, 16, "ticks 1..=16 (0.3 s .. 4.8 s) skip");
        assert!(at - start >= Duration::from_secs(5));
        // Worst case added latency: a condition that arose just after a pass
        // waits for the next one, at most `interval` plus one tick.
        assert!(at - start <= Duration::from_secs(5) + tick);

        // A failed pass leaves it due, tick after tick, until one completes.
        assert!(schedule.due(at));
        schedule.finished(at, false);
        assert!(schedule.due(at + tick));
        schedule.finished(at + tick, true);
        assert!(!schedule.due(at + tick * 2));
    }

    /// The interval is clamped under the claim TTL, so the added
    /// reclaim latency stays a fixed fraction of it (a sixth) whatever the
    /// TTL, and the default 5 s stands under the default 30 s TTL.
    #[test]
    fn the_housekeeping_interval_is_at_most_a_sixth_of_the_reclaim_ttl() {
        let ttl = crate::staging::DEFAULT_RECLAIM_TTL;
        assert_eq!(
            housekeeping_interval(ClientOptions::default().housekeeping_interval, ttl),
            Duration::from_secs(5)
        );
        assert_eq!(
            housekeeping_interval(Duration::from_secs(60), ttl),
            Duration::from_secs(5)
        );
        assert_eq!(
            housekeeping_interval(Duration::from_secs(5), Duration::from_secs(3)),
            Duration::from_millis(500)
        );
        // A stale claim is reclaimed no later than TTL + interval + a tick.
        for ttl in [Duration::from_secs(3), ttl, Duration::from_secs(600)] {
            let worst = ttl + housekeeping_interval(Duration::from_secs(3600), ttl);
            assert!(worst <= ttl + ttl / 6);
        }
    }

    /// For each housekeeping task, the added latency over what the
    /// task's own contract allows is at most one housekeeping interval plus
    /// one tick, and the interval is a sixth of the claim TTL at most. A task
    /// is due once per interval, so its worst wait is the schedule's.
    #[test]
    fn each_housekeeping_task_adds_at_most_one_interval_to_its_own_contract() {
        let tick = Duration::from_millis(300);
        let ttl = crate::staging::DEFAULT_RECLAIM_TTL;
        let interval = housekeeping_interval(ClientOptions::default().housekeeping_interval, ttl);
        let added = interval + tick;
        // (task, what its contract already waits before it may act, bound).
        // The claim reclaims wait out the claim TTL; retirement, tombstone
        // collection and the gauge have no contract wait, and a deferred
        // rotation retires by itself.
        let tasks = [
            ("reclaim_stale", ttl, ttl + ttl / 6 + tick),
            ("reclaim_stale_chunks", ttl, ttl + ttl / 6 + tick),
            ("retire_drained_segments", Duration::ZERO, added),
            ("collect_tombstones", Duration::ZERO, added),
            ("ring_gauges", Duration::ZERO, added),
            ("status_gauges", Duration::ZERO, added),
        ];
        for (task, contract, bound) in tasks {
            // Simulate a condition that arose the instant after a pass.
            let start = Instant::now();
            let mut schedule = HousekeepingSchedule::new(interval);
            schedule.finished(start, true);
            let mut at = start + contract;
            while !schedule.due(at) {
                at += tick;
            }
            assert!(
                at - start <= bound,
                "{task}: acted {:?} after the condition, bound {bound:?}",
                at - start
            );
        }
    }

    fn step_of(event: &CapturedEvent) -> Option<&str> {
        event.fields.get("step").map(|s| s.trim_matches('"'))
    }

    fn levels(events: &[CapturedEvent]) -> Vec<(tracing::Level, String)> {
        events
            .iter()
            .map(|e| (e.level, step_of(e).unwrap_or("-").to_string()))
            .collect()
    }

    /// A step's first failure warns with its error. While it keeps failing,
    /// only once per interval warns and the rest log at `debug`; another
    /// step's first failure still warns; the step's next success logs one
    /// recovery, after which a new failure warns straight away.
    #[test]
    fn step_failures_warn_once_per_interval_and_report_recovery() {
        let (_guard, captured) = install_capture();
        let mut failures = StepFailures::default();
        let start = Instant::now();

        failures.failed("seal", &"boom", start);
        failures.failed("seal", &"boom", start + Duration::from_secs(1));
        failures.failed("reclaim_stale", &"bang", start + Duration::from_secs(1));
        failures.failed("seal", &"boom", start + STEP_FAILURE_WARN_INTERVAL);
        failures.succeeded("seal");
        // A step that never failed has nothing to recover from.
        failures.succeeded("retire_drained_segments");
        failures.failed("seal", &"boom", start + STEP_FAILURE_WARN_INTERVAL);

        let events = captured.0.lock().unwrap().clone();
        assert_eq!(
            levels(&events),
            vec![
                (tracing::Level::WARN, "seal".to_string()),
                (tracing::Level::DEBUG, "seal".to_string()),
                (tracing::Level::WARN, "reclaim_stale".to_string()),
                (tracing::Level::WARN, "seal".to_string()),
                (tracing::Level::INFO, "seal".to_string()),
                (tracing::Level::WARN, "seal".to_string()),
            ],
            "{events:?}"
        );
        assert!(events[0].fields["error"].contains("boom"), "{events:?}");
        assert_eq!(events[3].fields["failures"], "3", "{events:?}");
        assert_eq!(events[4].fields["failures"], "3", "{events:?}");
        assert_eq!(events[5].fields["failures"], "1", "{events:?}");
    }

    /// A drain worker whose segment lookup keeps failing (the database is
    /// down) waits longer each pass, up to the cap, and starts over at the
    /// floor on the first answered lookup.
    #[test]
    fn idle_backoff_grows_while_the_lookup_keeps_failing() {
        let ms = Duration::from_millis;
        let mut backoff = IdleBackoff::new(ms(200), ms(1500));
        let waiting = BuildStep::Waiting;
        let waits: Vec<_> = (0..5)
            .map(|_| backoff.after_build_step(&waiting, false, false).unwrap())
            .collect();
        assert_eq!(waits, [ms(200), ms(400), ms(800), ms(1500), ms(1500)]);
        assert_eq!(
            backoff.after_build_step(&waiting, true, false),
            Some(ms(200))
        );
        assert_eq!(
            backoff.after_build_step(&waiting, false, false),
            Some(ms(200))
        );
        // The self_check task's path: an idle wait after failures starts the
        // failure doubling over too.
        assert_eq!(backoff.failed_wait(), ms(400));
        assert_eq!(backoff.idle_wait(false, None), ms(200));
        assert_eq!(backoff.failed_wait(), ms(200));
    }

    /// A pool whose every checkout fails at once: the database is down.
    fn unreachable_pool() -> Pool {
        let config = crate::config::Config::from_dsn(
            "postgres://trellis@127.0.0.1:1/trellis?connect_timeout=1".to_string(),
        )
        .expect("valid config");
        Pool::new(&config).expect("build a pool")
    }

    fn loud(events: &[CapturedEvent]) -> Vec<(tracing::Level, String)> {
        levels(events)
            .into_iter()
            .filter(|(level, _)| *level <= tracing::Level::INFO)
            .collect()
    }

    /// A drain worker's fan-out and re-derive build steps fail
    /// on every pass while the database is down, and warn once each, not
    /// once a pass.
    #[tokio::test]
    async fn repeated_build_step_failures_warn_once() {
        let pool = unreachable_pool();
        let options = staging::build::WorkerOptions {
            chunk_rows: 1000,
            drain_batch_cap: 1000,
            heartbeat_interval: Duration::from_secs(1),
            reclaim_ttl: Duration::from_secs(30),
        };
        let (_guard, captured) = install_capture();
        let mut failures = StepFailures::default();
        for _ in 0..3 {
            assert!(!fan_out_step(&pool, &mut failures).await);
            assert!(!rederive_build_step(&pool, "w", &options, &mut failures).await);
        }
        let events = captured.0.lock().unwrap().clone();
        assert_eq!(
            loud(&events),
            vec![
                (tracing::Level::WARN, "join_fan_out".to_string()),
                (tracing::Level::WARN, "rederive_build".to_string()),
            ],
            "{events:?}"
        );
    }

    /// The `self_check` task's step fails on every pass while
    /// the database is down, and warns once.
    #[tokio::test]
    async fn repeated_self_check_step_failures_warn_once() {
        let pool = unreachable_pool();
        let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let (_guard, captured) = install_capture();
        let mut failures = StepFailures::default();
        for _ in 0..3 {
            let ran = self_check_step(
                &pool,
                "w",
                Duration::from_secs(30),
                &mut failures,
                &mut shutdown_rx,
            )
            .await;
            assert_eq!(ran, None);
        }
        let events = captured.0.lock().unwrap().clone();
        assert_eq!(
            loud(&events),
            vec![(tracing::Level::WARN, "self_check".to_string())],
            "{events:?}"
        );
    }

    /// A full ring logs at `debug` until it has stayed full for
    /// [`RING_FULL_WARN_AFTER`], then warns once per interval, and its
    /// clearing logs one `info`. A ring that fills and clears before then
    /// says nothing above `debug`.
    #[test]
    fn a_ring_full_for_long_warns_and_reports_clearing() {
        let (_guard, captured) = install_capture();
        let mut log = RingFullLog::default();
        let start = Instant::now();
        let tick = Duration::from_millis(300);
        let full = "T0185 ring full";

        // A brief fill: refused, then sealed again.
        log.refused(&full, start);
        log.refused(&full, start + tick);
        log.cleared(start + tick * 2);
        // A long one, from `later`.
        let later = start + tick * 3;
        log.refused(&full, later);
        log.refused(&full, later + RING_FULL_WARN_AFTER - tick);
        log.refused(&full, later + RING_FULL_WARN_AFTER);
        log.refused(&full, later + RING_FULL_WARN_AFTER + tick);
        log.refused(&full, later + RING_FULL_WARN_AFTER * 2 - tick);
        log.refused(&full, later + RING_FULL_WARN_AFTER * 2);
        log.cleared(later + RING_FULL_WARN_AFTER * 2 + tick);
        // A new fill starts its clock over.
        let again = later + RING_FULL_WARN_AFTER * 3;
        log.refused(&full, again);
        log.cleared(again + tick);

        let events = captured.0.lock().unwrap().clone();
        assert_eq!(
            events.iter().map(|e| e.level).collect::<Vec<_>>(),
            vec![
                tracing::Level::DEBUG,
                tracing::Level::DEBUG,
                tracing::Level::DEBUG,
                tracing::Level::DEBUG,
                tracing::Level::WARN,
                tracing::Level::DEBUG,
                tracing::Level::DEBUG,
                tracing::Level::WARN,
                tracing::Level::INFO,
                tracing::Level::DEBUG,
            ],
            "{events:?}"
        );
        assert!(events[4].fields["error"].contains("T0185"), "{events:?}");
        assert_eq!(events[4].fields["full_for_secs"], "60", "{events:?}");
        assert_eq!(events[8].fields["full_for_secs"], "120", "{events:?}");
    }

    /// The reconcile runs only every `reconcile_interval`,
    /// so the ticks between two failing passes don't run it at all. Those
    /// ticks mustn't count as its recovery, or a reconcile that fails every
    /// pass would log a recovery and a fresh `warn` each pass (every 5s by
    /// default) instead of one `warn` a minute.
    #[test]
    fn a_step_that_did_not_run_has_not_recovered() {
        let (_guard, captured) = install_capture();
        let mut failures = StepFailures::default();
        let start = Instant::now();

        failures.failed("reconcile_source_tables", &"boom", start);
        // The ticks in between run every other step cleanly.
        for _ in 0..3 {
            let _ = failures.check("seal", Ok::<(), &str>(()));
        }
        failures.failed(
            "reconcile_source_tables",
            &"boom",
            start + Duration::from_secs(5),
        );

        let events = captured.0.lock().unwrap().clone();
        assert_eq!(
            levels(&events),
            vec![
                (tracing::Level::WARN, "reconcile_source_tables".to_string()),
                (tracing::Level::DEBUG, "reconcile_source_tables".to_string()),
            ],
            "{events:?}"
        );
    }

    /// The loop itself: pointed at a schema with no Trellis tables, the
    /// first step (seal) fails on its first tick, and that failure must be
    /// logged rather than silently dropped.
    #[tokio::test]
    async fn a_failing_step_is_logged_by_the_loop() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (_guard, captured) = install_capture();
        let pool = crate::pool::Pool::new(
            &crate::config::Config::from_dsn(db.dsn().to_string()).expect("valid config"),
        )
        .expect("build a same-crate pool");
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let config = MaintenanceConfig {
            dsn: db.dsn().to_string(),
            schema: "no_trellis_here".to_string(),
            process: BackgroundProcess::for_test(pool.clone(), "no_trellis_here").await,
            active: watch::channel(true).1,
            pool,
            standby: false,
            session: Some(
                ProducerSession::connect(db.dsn(), "no_trellis_here")
                    .await
                    .expect("take the staging-worker singleton"),
            ),
            wake_channel: "wake".to_string(),
            interval: Duration::from_millis(20),
            housekeeping_interval: Duration::from_secs(5),
            reclaim_ttl: Duration::from_secs(30),
            drainer_window: staging::DEFAULT_DRAINER_WINDOW,
            reconcile_interval: Duration::from_secs(3600),
            held_key_retry: None,
            drain_batch_cap: staging::DEFAULT_DRAIN_BATCH_CAP,
        };
        let seal_warning = || {
            captured.0.lock().unwrap().iter().any(|e| {
                e.level == tracing::Level::WARN
                    && step_of(e) == Some("seal")
                    && e.fields["error"].contains("does not exist")
            })
        };
        let watcher = async {
            // An event, not a convergence budget: the bound only turns a
            // hang into a failure.
            let deadline = Instant::now() + Duration::from_secs(30);
            while !seal_warning() {
                assert!(
                    Instant::now() < deadline,
                    "the seal failure was never logged"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            shutdown_tx.send(true).expect("signal shutdown");
        };
        tokio::join!(maintenance_loop(config, shutdown_rx), watcher);
    }

    /// A worker that takes the staging-worker lock starts the capture pass's
    /// memory of its instance afresh (#1708 rule 2): a `MIN`/`MAX` probe
    /// index's missing-since clock left from an earlier lead in this process
    /// would otherwise pause the definition on the first miss of the new
    /// lead, though another leader's checks may have found the index in
    /// between.
    #[tokio::test]
    async fn taking_the_lock_forgets_an_earlier_leads_probe_clock() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let schema = "no_trellis_here";
        let pool = crate::pool::Pool::new(
            &crate::config::Config::from_dsn(db.dsn().to_string()).expect("valid config"),
        )
        .expect("build a same-crate pool");
        let database: String = pool
            .get()
            .await
            .expect("a connection")
            .query_one("select pg_catalog.current_database()::text", &[])
            .await
            .expect("the database")
            .get(0);
        let instance = capture::reconcile::instance_key(&database, schema);
        let stale = staging::drift_memo::ProbeMemo {
            met_at: None,
            missing_since: [(vec!["g".to_string(), "v".to_string()], Instant::now())]
                .into_iter()
                .collect(),
        };
        staging::drift_memo::record_probe(&instance, "public.src", 1, stale);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let config = MaintenanceConfig {
            dsn: db.dsn().to_string(),
            schema: schema.to_string(),
            process: BackgroundProcess::for_test(pool.clone(), schema).await,
            active: watch::channel(true).1,
            pool,
            standby: false,
            session: None,
            wake_channel: "wake".to_string(),
            interval: Duration::from_millis(20),
            housekeeping_interval: Duration::from_secs(5),
            reclaim_ttl: Duration::from_secs(30),
            drainer_window: staging::DEFAULT_DRAINER_WINDOW,
            reconcile_interval: Duration::from_secs(3600),
            held_key_retry: None,
            drain_batch_cap: staging::DEFAULT_DRAIN_BATCH_CAP,
        };
        let watcher = async {
            // An event, not a convergence budget: the bound only turns a
            // hang into a failure.
            let deadline = Instant::now() + Duration::from_secs(30);
            while !staging::drift_memo::probe_memo(&instance, "public.src", 1)
                .missing_since
                .is_empty()
            {
                assert!(
                    Instant::now() < deadline,
                    "the new lead kept the earlier lead's clock"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            shutdown_tx.send(true).expect("signal shutdown");
        };
        tokio::join!(maintenance_loop(config, shutdown_rx), watcher);
    }

    /// A staging worker standing by for another version (ADR-0023) reports
    /// `trellis_staging_leader` 0 before it waits, though it led before.
    #[tokio::test]
    async fn a_worker_standing_by_reports_it_does_not_lead() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let schema = "no_trellis_here";
        let pool = crate::pool::Pool::new(
            &crate::config::Config::from_dsn(db.dsn().to_string()).expect("valid config"),
        )
        .expect("build a same-crate pool");
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (_active_tx, active_rx) = watch::channel(false);
        let config = MaintenanceConfig {
            dsn: db.dsn().to_string(),
            schema: schema.to_string(),
            process: BackgroundProcess::for_test(pool.clone(), schema).await,
            active: active_rx,
            pool,
            standby: true,
            session: None,
            wake_channel: "wake".to_string(),
            interval: Duration::from_millis(20),
            housekeeping_interval: Duration::from_secs(5),
            reclaim_ttl: Duration::from_secs(30),
            drainer_window: staging::DEFAULT_DRAINER_WINDOW,
            reconcile_interval: Duration::from_secs(3600),
            held_key_retry: None,
            drain_batch_cap: staging::DEFAULT_DRAIN_BATCH_CAP,
        };
        let instance: Arc<str> = Arc::from("standby_leader_gauge/trellis");
        let leader = || {
            let wanted = "trellis_instance=\"standby_leader_gauge/trellis\"";
            crate::metrics::Metrics::new()
                .render_prometheus()
                .lines()
                .find(|line| line.starts_with("trellis_staging_leader{") && line.contains(wanted))
                .and_then(|line| line.rsplit(' ').next()?.parse::<f64>().ok())
        };
        crate::instance_log::run_scoped(&instance, || crate::metrics::set_staging_leader(true));
        assert_eq!(leader(), Some(1.0));
        // One poll runs the loop to its wait for the version to change.
        let mut lp = std::pin::pin!(crate::instance_log::scoped(
            instance.clone(),
            maintenance_loop(config, shutdown_rx)
        ));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(lp.as_mut().poll(&mut cx).is_pending());
        assert_eq!(leader(), Some(0.0));
        shutdown_tx.send(true).expect("signal shutdown");
        lp.await;
    }

    /// A full ring whose oldest segment a dead drain worker still claims:
    /// retirement cannot free a slot until that claim is reclaimed, and only
    /// the housekeeping pass reclaims it. A deferred rotation (`RingFull`) is
    /// not a broken connection, so it must not skip that pass, or rotation
    /// stays deferred for good.
    #[tokio::test]
    async fn a_full_ring_still_reclaims_a_dead_claim() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let schema = crate::config::DEFAULT_SCHEMA;
        let (mut raw, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        raw.batch_execute(&format!("set search_path to {schema}, public"))
            .await
            .expect("set search_path");
        // Segments 1-3 sealed into slots 0-2; segment 4 is active in slot 3,
        // and non-empty, so every tick tries to seal it into slot 0.
        for _ in 0..3 {
            staging::seal(&mut raw, "wake").await.expect("seal");
        }
        raw.batch_execute(
            "insert into seg_3 (src_table, key, op, hop_gen) values ('orders', 'k', 'recompute', 0); \
             update segments set state = 'draining' where seg_seq = 1; \
             insert into seg_claims (seg_seq, bucket, claimed_by, claimed_at) \
             values (1, 0, 'dead-worker', now() - interval '1 hour')",
        )
        .await
        .expect("fill the ring behind a dead claim");

        let pool = crate::pool::Pool::new(
            &crate::config::Config::from_dsn(db.dsn().to_string()).expect("valid config"),
        )
        .expect("build a same-crate pool");
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let config = MaintenanceConfig {
            dsn: db.dsn().to_string(),
            schema: schema.to_string(),
            process: BackgroundProcess::for_test(pool.clone(), schema).await,
            active: watch::channel(true).1,
            pool,
            standby: false,
            session: Some(
                ProducerSession::connect(db.dsn(), schema)
                    .await
                    .expect("take the staging-worker singleton"),
            ),
            wake_channel: "wake".to_string(),
            interval: Duration::from_millis(20),
            housekeeping_interval: Duration::from_secs(5),
            reclaim_ttl: Duration::from_secs(30),
            drainer_window: staging::DEFAULT_DRAINER_WINDOW,
            reconcile_interval: Duration::from_secs(3600),
            held_key_retry: None,
            drain_batch_cap: staging::DEFAULT_DRAIN_BATCH_CAP,
        };
        let watcher = async {
            // An event, not a convergence budget: the bound only turns a
            // hang into a failure. The first tick's pass reclaims it.
            let deadline = Instant::now() + Duration::from_secs(20);
            loop {
                let claims: i64 = raw
                    .query_one("select count(*) from seg_claims", &[])
                    .await
                    .expect("count claims")
                    .get(0);
                if claims == 0 {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "the dead claim behind a full ring was never reclaimed"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            shutdown_tx.send(true).expect("signal shutdown");
        };
        tokio::join!(maintenance_loop(config, shutdown_rx), watcher);
    }

    /// A tombstone backlog bigger than one collection pass's per-ledger cap
    /// is worked off on the following ticks, not one pass per housekeeping
    /// interval, which would cap collection at 4,000 tombstones a second per
    /// ledger. The interval here is an hour: only the backlog rule can
    /// collect the rest.
    #[tokio::test]
    async fn a_tombstone_backlog_is_collected_tick_after_tick() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let schema = crate::config::DEFAULT_SCHEMA;
        let (mut raw, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        raw.batch_execute(&format!("set search_path to {schema}, public"))
            .await
            .expect("set search_path");
        raw.batch_execute(
            r#"
            create schema gc;
            create table gc."target__ledger" (
                "__from_key" text primary key,
                "__applied_lsn" pg_lsn,
                "__applied_seg" bigint,
                "__basis" pg_snapshot,
                "__tombstone" boolean not null default false
            );
            create index on gc."target__ledger" ("__from_key") where "__tombstone";
            insert into gc."target__ledger" ("__from_key", "__applied_seg", "__tombstone")
            select 'k' || i, 1, true from generate_series(1, 50000) i;
            insert into source_table_versions (source_table, version)
            values ('public.src', 1);
            insert into transform_definitions
                (target_table, source_table, source_version, definition_text)
            values ('gc.target', 'public.src', 1, 'n/a');
            "#,
        )
        .await
        .expect("a ledger holding more tombstones than one pass collects");
        let outcome = staging::seal(&mut raw, "wake").await.expect("seal");
        raw.execute(
            "update segments set state = 'drained' where seg_seq = $1",
            &[&outcome.sealed_seg_seq],
        )
        .await
        .expect("drain segment 1");

        let pool = crate::pool::Pool::new(
            &crate::config::Config::from_dsn(db.dsn().to_string()).expect("valid config"),
        )
        .expect("build a same-crate pool");
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let config = MaintenanceConfig {
            dsn: db.dsn().to_string(),
            schema: schema.to_string(),
            process: BackgroundProcess::for_test(pool.clone(), schema).await,
            active: watch::channel(true).1,
            pool,
            standby: false,
            session: Some(
                ProducerSession::connect(db.dsn(), schema)
                    .await
                    .expect("take the staging-worker singleton"),
            ),
            wake_channel: "wake".to_string(),
            interval: Duration::from_millis(20),
            housekeeping_interval: Duration::from_secs(3600),
            reclaim_ttl: Duration::from_secs(6 * 3600),
            drainer_window: staging::DEFAULT_DRAINER_WINDOW,
            reconcile_interval: Duration::from_secs(3600),
            held_key_retry: None,
            drain_batch_cap: staging::DEFAULT_DRAIN_BATCH_CAP,
        };
        let watcher = async {
            // An event, not a convergence budget: the bound only turns a
            // hang into a failure.
            let deadline = Instant::now() + Duration::from_secs(30);
            loop {
                let left: i64 = raw
                    .query_one(r#"select count(*) from gc."target__ledger""#, &[])
                    .await
                    .expect("count tombstones")
                    .get(0);
                if left == 0 {
                    break;
                }
                assert!(
                    Instant::now() < deadline,
                    "{left} tombstones were left for the next housekeeping pass"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            shutdown_tx.send(true).expect("signal shutdown");
        };
        tokio::join!(maintenance_loop(config, shutdown_rx), watcher);
    }
}

#[cfg(test)]
mod drain_failure_tests {
    //! [`app_worker_loop`] logs a failed drain it releases and
    //! retries.

    use super::log_capture::{CapturedEvent, install_capture};
    use super::*;

    fn field<'a>(event: &'a CapturedEvent, name: &str) -> &'a str {
        event
            .fields
            .get(name)
            .map(|v| v.trim_matches('"'))
            .unwrap_or_else(|| panic!("no `{name}` field on {event:?}"))
    }

    fn summary(events: &[CapturedEvent]) -> Vec<(tracing::Level, String, String)> {
        events
            .iter()
            .map(|e| {
                (
                    e.level,
                    field(e, "error").to_string(),
                    field(e, "collapsed").to_string(),
                )
            })
            .collect()
    }

    fn claim_lost() -> ApplyError {
        ApplyError::ClaimLost
    }

    fn hop_bound() -> ApplyError {
        ApplyError::HopBoundExceeded {
            hop_gen: 9,
            tables: vec!["public.a".to_string()],
        }
    }

    /// The first failure warns once, carrying the error, its quarantine
    /// class, the segments, the released buckets and the claimant.
    #[test]
    fn a_failed_drain_warns_once_with_its_context() {
        let (_guard, captured) = install_capture();
        let mut failures = DrainFailures::default();

        failures.failed(
            &claim_lost(),
            &[5, 6],
            &Ok(vec![(5, 0), (5, 3), (6, 1)]),
            "worker-a",
            Instant::now(),
        );

        let events = captured.0.lock().unwrap().clone();
        assert_eq!(events.len(), 1, "{events:?}");
        let event = &events[0];
        assert_eq!(event.level, tracing::Level::WARN);
        assert_eq!(
            field(event, "message"),
            "drain failed; released its claims to retry"
        );
        assert_eq!(field(event, "error"), claim_lost().to_string());
        assert_eq!(
            field(event, "class"),
            format!("{:?}", staging::quarantine::classify(&claim_lost()))
        );
        assert_eq!(field(event, "class"), "Isolate");
        assert_eq!(field(event, "segments"), "[5, 6]");
        assert_eq!(field(event, "buckets"), "5:[0,3] 6:[1]");
        assert_eq!(field(event, "claimant"), "worker-a");
        assert_eq!(field(event, "collapsed"), "0");
    }

    /// Repeats of one error inside the interval log at `debug`; the next
    /// `warn` for it, an interval on, reports how many it collapsed. A
    /// different error still warns straight away, with its own class.
    #[test]
    fn repeats_of_the_same_error_collapse_to_one_warn_per_interval() {
        let (_guard, captured) = install_capture();
        let mut failures = DrainFailures::default();
        let start = Instant::now();
        let lost = claim_lost().to_string();
        let hop = hop_bound().to_string();

        for tick in 0..4 {
            let now = start + Duration::from_millis(200 * tick);
            failures.failed(&claim_lost(), &[5], &Ok(vec![(5, 0)]), "worker-a", now);
        }
        failures.failed(
            &hop_bound(),
            &[5],
            &Ok(vec![(5, 0)]),
            "worker-a",
            start + Duration::from_secs(1),
        );
        failures.failed(
            &claim_lost(),
            &[5],
            &Ok(vec![(5, 0)]),
            "worker-a",
            start + DRAIN_FAILURE_WARN_INTERVAL,
        );

        let events = captured.0.lock().unwrap().clone();
        assert_eq!(
            summary(&events),
            vec![
                (tracing::Level::WARN, lost.clone(), "0".to_string()),
                (tracing::Level::DEBUG, lost.clone(), "1".to_string()),
                (tracing::Level::DEBUG, lost.clone(), "2".to_string()),
                (tracing::Level::DEBUG, lost.clone(), "3".to_string()),
                (tracing::Level::WARN, hop, "0".to_string()),
                (tracing::Level::WARN, lost, "3".to_string()),
            ],
            "{events:?}"
        );
        assert_eq!(field(&events[4], "class"), "Halting");
    }

    /// An error that hasn't recurred for a whole interval is forgotten, so
    /// the map stays bounded; its next occurrence warns as a new one.
    #[test]
    fn an_error_that_stopped_recurring_is_forgotten() {
        let (_guard, captured) = install_capture();
        let mut failures = DrainFailures::default();
        let start = Instant::now();

        failures.failed(&claim_lost(), &[5], &Ok(vec![]), "worker-a", start);
        failures.failed(
            &claim_lost(),
            &[5],
            &Ok(vec![]),
            "worker-a",
            start + Duration::from_secs(1),
        );
        let later = start + Duration::from_secs(1) + DRAIN_FAILURE_WARN_INTERVAL;
        failures.failed(&hop_bound(), &[7], &Ok(vec![]), "worker-a", later);
        assert_eq!(failures.recent.len(), 1, "the stale entry was pruned");
        failures.failed(&claim_lost(), &[5], &Ok(vec![]), "worker-a", later);

        let events = captured.0.lock().unwrap().clone();
        let levels: Vec<_> = summary(&events)
            .into_iter()
            .map(|(level, _, collapsed)| (level, collapsed))
            .collect();
        assert_eq!(
            levels,
            vec![
                (tracing::Level::WARN, "0".to_string()),
                (tracing::Level::DEBUG, "1".to_string()),
                (tracing::Level::WARN, "0".to_string()),
                (tracing::Level::WARN, "0".to_string()),
            ],
            "{events:?}"
        );
        assert_eq!(field(&events[0], "buckets"), "none");
    }

    /// A Postgres error's `DETAIL` can change on every occurrence (a
    /// deadlock names the pids involved). Repeats that differ only there
    /// still collapse, and each log line keeps the full text.
    #[test]
    fn repeats_differing_only_in_detail_still_collapse() {
        let (_guard, captured) = install_capture();
        let mut failures = DrainFailures::default();
        let start = Instant::now();
        let deadlock = |pids: &str| {
            ApplyError::Pool(crate::error::Error::Config(format!(
                "ERROR: deadlock detected\nDETAIL: Process {pids}."
            )))
        };

        let first = deadlock("101 waits for 202");
        let second = deadlock("303 waits for 404");
        failures.failed(&first, &[5], &Ok(vec![(5, 0)]), "worker-a", start);
        failures.failed(
            &second,
            &[5],
            &Ok(vec![(5, 0)]),
            "worker-a",
            start + Duration::from_millis(200),
        );

        let events = captured.0.lock().unwrap().clone();
        assert_eq!(
            summary(&events),
            vec![
                (tracing::Level::WARN, first.to_string(), "0".to_string()),
                (tracing::Level::DEBUG, second.to_string(), "1".to_string()),
            ],
            "{events:?}"
        );
        assert_eq!(failures.recent.len(), 1);
    }

    /// When the release itself fails the claims are still held (until the
    /// reclaim sweep), so the log must not report `none`.
    #[test]
    fn a_failed_release_is_reported_not_shown_as_no_buckets() {
        let (_guard, captured) = install_capture();
        let mut failures = DrainFailures::default();

        failures.failed(
            &claim_lost(),
            &[5],
            &Err("pool timed out".to_string()),
            "worker-a",
            Instant::now(),
        );

        let events = captured.0.lock().unwrap().clone();
        assert_eq!(events.len(), 1, "{events:?}");
        assert_eq!(
            field(&events[0], "buckets"),
            "unknown; release failed: pool timed out"
        );
    }

    #[test]
    fn released_buckets_group_by_segment() {
        assert_eq!(released_buckets(&[]), "none");
        assert_eq!(released_buckets(&[(3, 7)]), "3:[7]");
        assert_eq!(
            released_buckets(&[(3, 0), (3, 1), (4, 2), (9, 0), (9, 5)]),
            "3:[0,1] 4:[2] 9:[0,5]"
        );
    }
}

#[cfg(test)]
mod error_code_tests {
    use super::*;

    #[test]
    fn thread_panicked_is_internal() {
        assert_eq!(ClientError::ThreadPanicked.code(), ErrorCode::Internal);
    }

    /// [`ClientError::Config`] must delegate to [`crate::error::Error::code`]
    /// rather than hardcoding a category — this is the same nested-error a
    /// wrapped [`crate::error::Error::IncompatibleInstance`] should still
    /// report as [`ErrorCode::Conflict`] through the wrapper, not whatever a
    /// blanket "Config variant" category would be.
    #[test]
    fn config_delegates_to_the_wrapped_engine_error() {
        let inner = crate::error::Error::IncompatibleInstance("mismatched marker".to_string());
        let expected = inner.code();
        let wrapped = ClientError::Config(inner);

        assert_eq!(wrapped.code(), expected);
        assert_eq!(wrapped.code(), ErrorCode::Conflict);
    }
}

#[cfg(test)]
mod option_validation_tests {
    use super::*;

    fn options_with(heartbeat_interval: Duration, reclaim_ttl: Duration) -> ClientOptions {
        ClientOptions {
            application_threads: 1,
            reclaim_ttl,
            heartbeat: HeartbeatDaemonConfig {
                interval: heartbeat_interval,
                ..HeartbeatDaemonConfig::default()
            },
            ..ClientOptions::default()
        }
    }

    #[test]
    fn the_default_options_pass_validation() {
        assert!(validate_options(&ClientOptions::default()).is_ok());
    }

    /// The configuration this check exists for: a 200ms `reclaim_ttl` with
    /// the default 5s heartbeat. Chunk claims go stale 200ms into every
    /// chunk run, and a chunk that takes longer than that is reclaimed and
    /// re-run by the peer worker indefinitely.
    #[test]
    fn a_reclaim_ttl_shorter_than_the_heartbeat_interval_is_rejected() {
        let err = validate_options(&options_with(
            Duration::from_secs(5),
            Duration::from_millis(200),
        ))
        .expect_err("a TTL under the heartbeat interval must be rejected");
        assert!(matches!(
            err,
            ClientError::HeartbeatNotUnderReclaimTtl { .. }
        ));
        assert_eq!(err.code(), ErrorCode::Validation);
    }

    #[test]
    fn the_heartbeat_interval_must_be_at_most_half_the_reclaim_ttl() {
        assert!(
            validate_options(&options_with(
                Duration::from_millis(100),
                Duration::from_millis(200)
            ))
            .is_ok(),
            "exactly half is allowed"
        );
        assert!(
            validate_options(&options_with(
                Duration::from_millis(101),
                Duration::from_millis(200)
            ))
            .is_err(),
            "just over half is rejected"
        );
    }
}

#[cfg(test)]
mod reconcile_tests {
    //! ADR-0002, restated for trigger capture:
    //! the staging worker's reconcile pass is the only thing that installs
    //! or uninstalls capture, and the catalog is its only source of truth for
    //! what to capture. These call [`reconcile_source_tables`] directly
    //! rather than waiting on a running client.
    use super::*;
    use crate::capture::install::{Installed, installed};
    use crate::config::DEFAULT_SCHEMA;
    use crate::defs::ast::ValueType;

    struct Fixture {
        raw: tokio_postgres::Client,
        pool: Pool,
        _db: testkit::TestDatabase,
        _cluster: testkit::TestCluster,
    }

    /// `public.s`, with one registered definition per name in `readers`,
    /// captured by a first pass (as the worker's startup reconcile leaves
    /// it) when there is any.
    async fn fixture(readers: &[&str]) -> Fixture {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let raw = connect_plain(db.dsn(), DEFAULT_SCHEMA)
            .await
            .expect("connect");
        raw.batch_execute(
            "create table public.s (id bigint primary key, a numeric); \
             insert into public.s (id, a) select g, g from generate_series(1, 5) g;",
        )
        .await
        .expect("seed a source table");
        // `testkit`'s pool is the published crate's `Pool`, a different type
        // from this `--lib` build's own, so build one from the same DSN.
        let pool = Pool::new(&Config::from_dsn(db.dsn().to_string()).expect("valid config"))
            .expect("build a same-crate pool");
        for reader in readers {
            register(&pool, reader).await;
        }
        let mut f = Fixture {
            raw,
            pool,
            _db: db,
            _cluster: cluster,
        };
        if !readers.is_empty() {
            reconcile_pass(&mut f).await;
            assert!(is_captured(&f.raw).await, "the first pass captures `s`");
        }
        f
    }

    async fn register(pool: &Pool, reader: &str) {
        let columns = std::collections::HashMap::from([
            ("id".to_string(), ValueType::Numeric),
            ("a".to_string(), ValueType::Numeric),
        ]);
        defs::install_definition(
            pool,
            &format!("TRANSFORM {reader} FROM s SELECT a + 1 AS f"),
            &columns,
            "public",
        )
        .await
        .expect("register a reader of `s`");
    }

    async fn drop_reader(pool: &Pool, target: &str) {
        defs::lifecycle::pause_transform(pool, target)
            .await
            .expect("pause");
        let outcome = defs::lifecycle::drop_transform(pool, target)
            .await
            .expect("drop");
        assert_eq!(outcome, defs::lifecycle::DropOutcome::Dropped);
    }

    /// One pass of the staging worker's reconcile, as the maintenance loop
    /// runs it.
    async fn reconcile_pass(f: &mut Fixture) {
        reconcile_source_tables(&mut f.raw, &f.pool, DEFAULT_SCHEMA)
            .await
            .expect("reconcile pass");
    }

    async fn is_captured(raw: &tokio_postgres::Client) -> bool {
        match installed(raw, DEFAULT_SCHEMA, "public.s")
            .await
            .expect("read the capture")
        {
            Installed::Complete { current, .. } => current,
            Installed::Absent => false,
            partial => panic!("a pass leaves no partial install: {partial:?}"),
        }
    }

    /// A `setup_staging` whose first capture pass fails releases the
    /// staging-worker singleton before it returns, so a restart right
    /// after finds it free (and doesn't stand by). Here the pass can't
    /// read the catalog: the schema has no Trellis tables.
    ///
    /// Dropping the session isn't enough: its connection task only closes the
    /// connection once the runtime polls it, and the server only lets the
    /// lock go once it sees that. So the second session is taken on another
    /// thread while this (current-thread) runtime is blocked, which keeps a
    /// merely dropped session holding the lock and makes the test
    /// deterministic.
    #[tokio::test]
    async fn a_failed_setup_releases_the_singleton_before_returning() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let schema = "no_trellis_here";
        let config = Config::with_schema(db.dsn(), schema).expect("valid config");
        let pool = Pool::new(&config).expect("build a same-crate pool");
        // A registry, and this process's row in it, so the setup takes the
        // singleton and then fails on the catalog that isn't there.
        let process = BackgroundProcess::for_test(pool.clone(), schema).await;
        let err = setup_staging(db.dsn(), &config, &process)
            .await
            .expect_err("the pass can't read a catalog that isn't there");
        assert!(err.to_string().contains("does not exist"), "{err}");

        let dsn = db.dsn().to_string();
        let retaken = std::thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime")
                .block_on(async {
                    ProducerSession::connect(&dsn, schema)
                        .await
                        .map(|_| ())
                        .map_err(|err| err.to_string())
                })
        })
        .join()
        .expect("the retake thread");
        assert_eq!(retaken, Ok(()), "the failed setup still held the singleton");
    }

    /// The table was registered (and captured) before the worker started.
    /// Dropping its last reader must uninstall its capture on the next pass
    /// and keep it uninstalled (a startup copy of the set
    /// would re-add a dropped table on every pass).
    #[tokio::test]
    async fn a_pass_after_the_last_reader_drops_uninstalls_the_capture_for_good() {
        let mut f = fixture(&["t"]).await;
        drop_reader(&f.pool, "t").await;

        reconcile_pass(&mut f).await;
        assert!(
            !is_captured(&f.raw).await,
            "the pass uninstalls a table nothing reads any more"
        );

        reconcile_pass(&mut f).await;
        assert!(
            !is_captured(&f.raw).await,
            "a later pass must not install it again"
        );
    }

    #[tokio::test]
    async fn a_table_with_a_remaining_reader_stays_captured() {
        let mut f = fixture(&["t", "u"]).await;
        drop_reader(&f.pool, "t").await;

        reconcile_pass(&mut f).await;
        assert!(
            is_captured(&f.raw).await,
            "`u` still reads `s`, so it stays captured"
        );
    }

    /// A staging worker may start with nothing registered, so it
    /// captures nothing. The pass after the first registration must install
    /// the table's capture and start the registration's build in the same
    /// pass, not strand it `waiting_to_backfill`.
    #[tokio::test]
    async fn a_first_registration_after_an_empty_start_installs_capture() {
        let mut f = fixture(&[]).await;

        reconcile_pass(&mut f).await;
        assert!(
            !is_captured(&f.raw).await,
            "nothing reads `s` yet, so the pass leaves it alone"
        );

        register(&f.pool, "t").await;

        reconcile_pass(&mut f).await;
        assert!(
            is_captured(&f.raw).await,
            "the pass after the first registration captures its source"
        );
        let status: String = f
            .raw
            .query_one(
                "select status from transform_definitions where target_table = 'public.t'",
                &[],
            )
            .await
            .expect("read status")
            .get(0);
        assert_ne!(
            status, "waiting_to_backfill",
            "the registration is captured, so the same pass starts its build"
        );
    }
}

#[cfg(test)]
mod wake_channel_tests {
    //! The default wake channel is derived from the catalog
    //! schema. No Postgres.

    use super::*;

    #[test]
    fn the_default_instance_keeps_the_trellis_wake_name() {
        assert_eq!(default_wake_channel("trellis"), "trellis_wake");
    }

    #[test]
    fn distinct_schemas_get_distinct_stable_channels() {
        assert_ne!(default_wake_channel("a"), default_wake_channel("b"));
        // `a` and `a_wake` must not collide through the suffix.
        assert_ne!(default_wake_channel("a"), default_wake_channel("a_wake"));
        assert_eq!(default_wake_channel("a"), default_wake_channel("a"));
    }

    #[test]
    fn a_channel_never_exceeds_postgres_limit_and_long_schemas_keep_a_hash() {
        // Longest schema whose plain name fits, one past it, the validator's
        // 63-byte maximum, and multi-byte names cut on a char boundary.
        for schema in [
            "s".repeat(MAX_CHANNEL_BYTES - "_wake".len()),
            "s".repeat(MAX_CHANNEL_BYTES - "_wake".len() + 1),
            "s".repeat(63),
            "é".repeat(31),
            "😀".repeat(15),
        ] {
            let channel = default_wake_channel(&schema);
            assert!(channel.len() <= MAX_CHANNEL_BYTES, "{channel}");
            assert!(channel.ends_with("_wake"), "{channel}");
        }
        let fits = "s".repeat(MAX_CHANNEL_BYTES - "_wake".len());
        assert_eq!(default_wake_channel(&fits), format!("{fits}_wake"));
        // Two long schemas sharing a long prefix stay apart through the hash.
        let (x, y) = ("p".repeat(62) + "x", "p".repeat(62) + "y");
        assert_ne!(default_wake_channel(&x), default_wake_channel(&y));
    }

    #[test]
    fn an_explicit_wake_channel_overrides_the_derived_one() {
        let derived = ClientOptions::default();
        assert_eq!(derived.wake_channel_for("inst_a"), "inst_a_wake");
        let explicit = ClientOptions {
            wake_channel: Some("custom".to_string()),
            ..Default::default()
        };
        assert_eq!(explicit.wake_channel_for("inst_a"), "custom");
    }

    /// `pg_notify` takes the channel as a plain string, while `LISTEN` takes
    /// an identifier that Postgres case-folds unless it is quoted. A worker's
    /// `LISTEN` on the derived channel of a mixed-case schema, or one with a
    /// space or a double quote, must still hear a `pg_notify` of that name.
    #[tokio::test]
    async fn the_listener_hears_a_notify_on_a_mixed_case_schemas_channel() {
        use crate::config::DEFAULT_SCHEMA;

        let hang_guard = Duration::from_secs(30);
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let notifier = connect_plain(db.dsn(), DEFAULT_SCHEMA)
            .await
            .expect("connect");
        for schema in ["InstA", "Inst \"B\" é"] {
            let channel = default_wake_channel(schema);
            let wake = test_listener(db.dsn(), &channel);
            let next_wake = async || {
                tokio::time::timeout(hang_guard, wake.notified())
                    .await
                    .unwrap_or_else(|_| panic!("a wake on {channel:?} before the hang guard"))
            };
            // The catch-up wake, sent once the `LISTEN` has committed.
            next_wake().await;
            notifier
                .execute("select pg_notify($1, '')", &[&channel])
                .await
                .expect("notify");
            next_wake().await;
        }
    }
}

#[cfg(test)]
mod work_channel_tests {
    use super::*;

    /// The listener hears the database's work channel
    /// (`work_wake_channel()`) as well as the engine's wake channel, and
    /// reports itself up once both `LISTEN`s are in place.
    #[tokio::test]
    async fn the_listener_hears_the_work_channel_and_reports_up() {
        use crate::config::DEFAULT_SCHEMA;

        let hang_guard = Duration::from_secs(30);
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let notifier = connect_plain(db.dsn(), DEFAULT_SCHEMA)
            .await
            .expect("connect");
        let wake = test_listener(db.dsn(), &default_wake_channel(DEFAULT_SCHEMA));
        assert!(!wake.is_up(), "down until the LISTEN commits");
        // The catch-up wake, sent once the LISTENs have committed.
        tokio::time::timeout(hang_guard, wake.notified())
            .await
            .expect("the catch-up wake");
        assert!(wake.is_up());
        notifier
            .execute("select pg_notify(work_wake_channel(), '')", &[])
            .await
            .expect("notify");
        tokio::time::timeout(hang_guard, wake.notified())
            .await
            .expect("a wake from the work channel");
    }

    /// The `self_check` worker's listener hears the work channel
    /// and not the engine's, which every seal and apply notifies: under steady
    /// writes those would wake it several times a second to find no job.
    /// Notifications reach a listener in commit order, so once the work
    /// channel's wake is in, an engine wake it heard would already be too;
    /// the bounded wait after it is only for a wake that should not exist.
    #[tokio::test]
    async fn the_work_only_listener_does_not_hear_the_engine_channel() {
        use crate::config::DEFAULT_SCHEMA;

        let hang_guard = Duration::from_secs(30);
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let notifier = connect_plain(db.dsn(), DEFAULT_SCHEMA)
            .await
            .expect("connect");
        let hub = WakeHub::spawn(
            db.dsn().to_string(),
            DEFAULT_SCHEMA.to_string(),
            default_wake_channel(DEFAULT_SCHEMA),
            1,
        );
        let wake = hub.self_check;
        tokio::time::timeout(hang_guard, wake.notified())
            .await
            .expect("the catch-up wake");
        assert!(wake.is_up());
        notifier
            .execute(
                "select pg_notify($1, '')",
                &[&default_wake_channel(DEFAULT_SCHEMA)],
            )
            .await
            .expect("notify the engine channel");
        notifier
            .execute("select pg_notify(work_wake_channel(), '')", &[])
            .await
            .expect("notify the work channel");
        tokio::time::timeout(hang_guard, wake.notified())
            .await
            .expect("a wake from the work channel");
        assert!(
            tokio::time::timeout(Duration::from_millis(500), wake.notified())
                .await
                .is_err(),
            "the engine channel's notification woke the work-only listener"
        );
    }
}

#[cfg(test)]
mod runtime_tests {
    use super::*;

    /// An explicit `Some(n)` must actually cap the runtime's
    /// worker-thread count at `n`, not just get accepted and ignored.
    /// `RuntimeMetrics::num_workers` reports the runtime's real worker-thread
    /// count, so this exercises the same `Builder::worker_threads` call
    /// `BlockingTrellis::connect` makes, without needing a real
    /// database.
    #[test]
    fn worker_threads_some_caps_the_runtime_at_that_count() {
        for n in [1, 2, 3] {
            let runtime = build_runtime(Some(n)).expect("build runtime");
            assert_eq!(
                runtime.handle().metrics().num_workers(),
                n,
                "worker_threads(Some({n})) must produce a runtime with exactly {n} workers"
            );
        }
    }

    /// Leaving `worker_threads` at `None` (the default) must
    /// preserve today's behavior untouched — `tokio`'s own per-core default
    /// — rather than this crate silently substituting some other number.
    /// `tokio` computes that default from `std::thread::available_parallelism`
    /// (falling back to 1), so this asserts against that same source rather
    /// than a hardcoded count.
    #[test]
    fn worker_threads_none_preserves_tokios_own_default() {
        // `tokio` lets `TOKIO_WORKER_THREADS` override its default too; skip
        // rather than false-fail if this process happens to run with it set.
        if std::env::var_os("TOKIO_WORKER_THREADS").is_some() {
            return;
        }
        let expected = std::thread::available_parallelism().map_or(1, |n| n.get());
        let runtime = build_runtime(None).expect("build runtime");
        assert_eq!(
            runtime.handle().metrics().num_workers(),
            expected,
            "worker_threads(None) must preserve tokio's own default worker count"
        );
    }

    /// `tokio`'s own `Builder::worker_threads` panics on zero, which on the
    /// background thread would surface as the generic
    /// `BlockingThreadExitedBeforeReady` plus a stray panic on stderr. A
    /// zero from an FFI caller must come back as an ordinary error instead.
    /// The blocking wrapper's runtime carries the engine clock of the thread
    /// that builds it, as the client's does, so a call it times and the
    /// engine it starts read one clock.
    #[test]
    fn build_runtime_threads_read_the_building_threads_clock() {
        let lead = || crate::clock::now().saturating_duration_since(std::time::Instant::now());
        let clock = crate::clock::EngineClock::new();
        let entered = clock.enter();
        let runtime = build_runtime(Some(2)).expect("build runtime");
        drop(entered);
        clock.step(-2 * 86_400);
        clock.step(4 * 86_400);
        let (worker, blocking) = runtime.block_on(async move {
            let worker = tokio::spawn(async move { lead() }).await;
            let blocking = tokio::task::spawn_blocking(lead).await;
            (worker.expect("worker"), blocking.expect("blocking"))
        });
        let day = std::time::Duration::from_secs(2 * 86_400 - 1);
        assert!(worker >= day, "{worker:?}");
        assert!(blocking >= day, "{blocking:?}");
    }

    #[test]
    fn worker_threads_some_zero_is_an_error_not_a_panic() {
        let err = build_runtime(Some(0)).expect_err("Some(0) must not build a runtime");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
        assert!(
            err.to_string().contains("worker_threads"),
            "error should name the offending option, got: {err}"
        );
    }

    /// The client's own runtime honors [`ClientOptions::worker_threads`], so
    /// N handles don't take N x cores worker threads. This builds the runtime
    /// exactly as the client's thread does, without a database.
    #[test]
    fn client_runtime_is_built_with_the_configured_worker_threads() {
        for n in [1, 2, 3] {
            let options = ClientOptions {
                worker_threads: Some(n),
                ..ClientOptions::default()
            };
            let runtime =
                client_runtime(&options, std::sync::Arc::from("app/t")).expect("build runtime");
            assert_eq!(runtime.handle().metrics().num_workers(), n);
        }
    }

    /// A zero cap reaches the client thread as an ordinary error, not a
    /// `tokio` panic on the background thread.
    #[test]
    fn client_runtime_rejects_zero_worker_threads() {
        let options = ClientOptions {
            worker_threads: Some(0),
            ..ClientOptions::default()
        };
        let err = client_runtime(&options, std::sync::Arc::from("app/t"))
            .expect_err("zero workers must not build");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    }
}

#[cfg(test)]
mod worker_upkeep_tests {
    //! The process's one worker-registry heartbeat and
    //! chunk-reclaim sweep. The loop is stepped through its `pass` parameter
    //! rather than a clock, so none of this waits for a tick. The
    //! tests that start a real `Client` await a trigger's notification of
    //! the client's own write instead of polling for it.

    use super::*;

    async fn stale_registry_row(raw: &tokio_postgres::Client, worker_id: &str) {
        raw.execute(
            "update worker_registry set last_seen = now() - interval '10 seconds' \
             where worker_id = $1",
            &[&worker_id],
        )
        .await
        .expect("age the row");
    }

    /// The registry row is the handover pass's (ADR-0023): every pass
    /// refreshes it with the process's version and roles, whatever its drain
    /// threads are doing, and a process whose drain threads have all ended
    /// stays registered without the drain role, so it leaves
    /// `has_live_drain_workers` at once rather than once its row ages out.
    #[tokio::test]
    async fn every_pass_refreshes_the_row_and_drain_follows_the_threads() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let config = crate::config::Config::from_dsn(db.dsn().to_string()).expect("config");
        let pool = Pool::new(&config).expect("pool");
        let raw = pool.get().await.expect("connection");
        let ttl = Duration::from_secs(5);
        let mut process = BackgroundProcess::for_test(pool.clone(), config.schema()).await;
        process.staging = false;

        for n in 1..=3 {
            stale_registry_row(&raw, &process.worker_id).await;
            let verdict = handover_pass(&process, true).await.expect("pass").verdict;
            assert_eq!(verdict, Verdict::Work);
            assert!(
                staging::has_live_workers(&**raw, ttl).await.expect("read"),
                "pass {n} did not refresh the row"
            );
        }
        handover_pass(&process, false).await.expect("pass");
        assert!(!staging::has_live_workers(&**raw, ttl).await.expect("read"));
        let row = raw
            .query_one(
                "select version, drain, standby, last_seen > now() - interval '5 seconds' \
                 from worker_registry where worker_id = $1",
                &[&process.worker_id],
            )
            .await
            .expect("the row");
        assert_eq!(row.get::<_, String>(0), handover::BINARY_VERSION);
        assert!(!row.get::<_, bool>(1));
        assert!(!row.get::<_, bool>(2));
        assert!(row.get::<_, bool>(3), "still live");
    }

    /// A worker loop that panics drops its entry like one that returns.
    #[test]
    fn a_panicking_worker_loop_leaves_the_live_count() {
        let live_workers = LiveWorkers::default();
        assert!(!live_workers.any());
        let alive = live_workers.enter("a".to_string());
        let other = live_workers.enter("b".to_string());
        assert!(live_workers.any());
        let panicked = std::thread::spawn(move || {
            let _alive = alive;
            panic!("worker loop panic");
        })
        .join();
        assert!(panicked.is_err());
        assert!(live_workers.any(), "one worker loop is still running");
        drop(other);
        assert!(!live_workers.any());
    }

    /// The pass interval is bounded by the TTL the health check reads, not by
    /// a client's own `reclaim_ttl`, and by that `reclaim_ttl` when shorter.
    #[test]
    fn the_upkeep_interval_is_a_third_of_the_shorter_ttl() {
        let third = staging::DEFAULT_RECLAIM_TTL / 3;
        assert_eq!(upkeep_interval(staging::DEFAULT_RECLAIM_TTL), third);
        assert_eq!(upkeep_interval(Duration::from_secs(3600)), third);
        assert_eq!(
            upkeep_interval(Duration::from_secs(3)),
            Duration::from_secs(1)
        );
        assert_eq!(upkeep_interval(Duration::ZERO), MIN_UPKEEP_INTERVAL);
    }

    /// Connects to `db` and has every `op` (`update` or `delete`) of a
    /// `worker_registry` row send the row's `worker_id` to the returned
    /// receiver, so a test awaits a client's write instead of polling for it.
    /// The trigger's `NOTIFY` is part of the writing transaction, so it
    /// arrives once that write has committed.
    async fn registry_writes(
        db: &testkit::TestDatabase,
        op: &str,
    ) -> (
        tokio_postgres::Client,
        tokio::sync::mpsc::UnboundedReceiver<String>,
    ) {
        let (raw, mut connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect");
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Some(Ok(message)) =
                std::future::poll_fn(|cx| connection.poll_message(cx)).await
            {
                if let tokio_postgres::AsyncMessage::Notification(n) = message {
                    let _ = tx.send(n.payload().to_string());
                }
            }
        });
        raw.batch_execute(&format!(
            "set search_path to {schema}, public; \
             create function registry_{op}() returns trigger language plpgsql as $$ \
             begin perform pg_notify('registry_{op}', old.worker_id); return null; end $$; \
             create trigger registry_{op} after {op} on worker_registry \
             for each row execute function registry_{op}(); \
             listen registry_{op}",
            schema = crate::config::DEFAULT_SCHEMA
        ))
        .await
        .expect("notify on registry writes");
        (raw, rx)
    }

    /// `run` wires the loop: a started client's handover task refreshes its
    /// row with no maintenance loop (`staging_worker: false`). The startup
    /// pass inserts the row, so only a later pass updates it, one standby poll
    /// after the start. The test awaits that update; the timeout only bounds
    /// a failure.
    #[tokio::test]
    async fn a_started_client_refreshes_its_row_from_the_handover_task() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (raw, mut updated) = registry_writes(&db, "update").await;
        let client = Client::start(
            db.dsn(),
            ClientOptions {
                staging_worker: false,
                application_threads: 2,
                ..ClientOptions::default()
            },
        )
        .expect("start");

        let refreshed = tokio::time::timeout(Duration::from_secs(60), updated.recv())
            .await
            .expect("the handover task refreshed the row")
            .expect("listener");
        let registered: String = raw
            .query_one("select worker_id from worker_registry", &[])
            .await
            .expect("one registered row")
            .get(0);
        assert_eq!(refreshed, registered);

        client.shutdown().await.expect("shutdown");
    }

    /// The startup handover pass can't read the database: a staging worker's
    /// start fails then, where a process that only drains starts and retries.
    #[tokio::test]
    async fn a_staging_worker_start_fails_when_the_database_is_unreachable() {
        let dsn = "host=/nonexistent-trellis-start port=1 dbname=trellis";
        let staging = Client::start(
            dsn,
            ClientOptions {
                staging_worker: true,
                application_threads: 0,
                ..ClientOptions::default()
            },
        );
        assert!(staging.is_err(), "a staging worker can't start");

        let drain = Client::start(
            dsn,
            ClientOptions {
                staging_worker: false,
                application_threads: 1,
                ..ClientOptions::default()
            },
        )
        .expect("a drain-only process starts and retries");
        drain.shutdown().await.expect("shutdown");
    }

    /// A server that refuses the connection says why, and a staging worker's
    /// failed start carries that.
    #[tokio::test]
    async fn a_staging_worker_start_names_the_servers_refusal() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let err = Client::start(
            format!("{} dbname=trellis_no_such_database", db.dsn()),
            ClientOptions {
                staging_worker: true,
                application_threads: 0,
                ..ClientOptions::default()
            },
        )
        .expect_err("no such database");
        assert!(
            err.to_string()
                .contains(r#"database "trellis_no_such_database" does not exist"#),
            "{err}"
        );
    }

    /// A staging worker whose own `reclaim_ttl` is shorter than
    /// `DEFAULT_RECLAIM_TTL` still leaves a row `has_live_drain_workers`
    /// counts live: a peer with the default `reclaim_ttl` refreshes its row
    /// only every third of `DEFAULT_RECLAIM_TTL`, so a sweep at this
    /// client's TTL would delete it between two refreshes. A row past every
    /// TTL goes in the same sweep statement, and its deletion says the sweep
    /// has run.
    #[tokio::test]
    async fn the_registry_sweep_keeps_a_row_the_health_check_counts_live() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (raw, mut deleted) = registry_writes(&db, "delete").await;
        raw.batch_execute(&format!(
            "insert into worker_registry (worker_id, registered_at, last_seen, version) values \
                 ('crashed', now() - interval '1 hour', now() - interval '1 hour', '{v}'), \
                 ('between-refreshes', now() - interval '1 second', now() - interval '1 second', \
                  '{v}')",
            v = handover::BINARY_VERSION
        ))
        .await
        .expect("seed the registry");
        let client = Client::start(
            db.dsn(),
            ClientOptions {
                staging_worker: true,
                reclaim_ttl: Duration::from_millis(200),
                heartbeat: HeartbeatDaemonConfig {
                    interval: Duration::from_millis(100),
                    ..HeartbeatDaemonConfig::default()
                },
                ..ClientOptions::default()
            },
        )
        .expect("start");

        tokio::time::timeout(Duration::from_secs(60), deleted.recv())
            .await
            .expect("the maintenance loop swept the registry")
            .expect("listener");
        // The client's own row is there too: a staging-only process registers.
        let left: Vec<String> = raw
            .query(
                "select worker_id from worker_registry \
                 where worker_id in ('crashed', 'between-refreshes')",
                &[],
            )
            .await
            .expect("read the registry")
            .iter()
            .map(|row| row.get(0))
            .collect();
        assert_eq!(left, ["between-refreshes"]);

        client.shutdown().await.expect("shutdown");
    }
}

#[cfg(test)]
mod drainer_registration_tests {
    //! The drain threads' `drainers` rows are refreshed by one task on a
    //! cadence derived from `drainer_window`, not by each thread on every wake.
    //! The cadence is stepped with a paused clock and the pass is called
    //! directly, so none of this waits for a tick. The tests that start
    //! a real `Client` await a trigger's notification of its writes; the one
    //! negative assertion (no write per wake) ends on a sentinel the test sends
    //! itself.

    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    /// A raw connection with a trigger on `drainers` that notifies
    /// `drainer_writes` with `<op>:<drainer_id>` for each row written, and the
    /// receiver of those notifications.
    async fn drainer_writes(
        db: &testkit::TestDatabase,
    ) -> (
        tokio_postgres::Client,
        tokio::sync::mpsc::UnboundedReceiver<String>,
    ) {
        let (raw, mut connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect");
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Some(Ok(message)) =
                std::future::poll_fn(|cx| connection.poll_message(cx)).await
            {
                if let tokio_postgres::AsyncMessage::Notification(n) = message {
                    let _ = tx.send(n.payload().to_string());
                }
            }
        });
        raw.batch_execute(&format!(
            "set search_path to {schema}, public; \
             create function drainer_writes() returns trigger language plpgsql as $$ \
             begin perform pg_notify('drainer_writes', tg_op || ':' || new.drainer_id); \
             return null; end $$; \
             create trigger drainer_writes after insert or update on drainers \
             for each row execute function drainer_writes(); \
             listen drainer_writes",
            schema = crate::config::DEFAULT_SCHEMA
        ))
        .await
        .expect("notify on drainer writes");
        (raw, rx)
    }

    async fn age_drainers(raw: &tokio_postgres::Client) {
        raw.execute(
            "update drainers set last_seen = now() - interval '1 hour'",
            &[],
        )
        .await
        .expect("age the rows");
    }

    async fn live_drainers(raw: &tokio_postgres::Client, window: Duration) -> Vec<String> {
        let mut ids: Vec<String> = raw
            .query(
                "select drainer_id from drainers \
                 where last_seen > now() - (interval '1 second' * $1::float8)",
                &[&window.as_secs_f64()],
            )
            .await
            .expect("read drainers")
            .iter()
            .map(|row| row.get(0))
            .collect();
        ids.sort();
        ids
    }

    /// The interval is a third of the window, so a live row survives two
    /// missed passes, and a very small window cannot make the loop spin.
    #[test]
    fn the_registration_interval_is_a_third_of_the_drainer_window() {
        assert_eq!(
            drainer_registration_interval(staging::DEFAULT_DRAINER_WINDOW),
            Duration::from_secs(10)
        );
        assert_eq!(
            drainer_registration_interval(Duration::from_secs(90)),
            Duration::from_secs(30)
        );
        assert_eq!(
            drainer_registration_interval(Duration::ZERO),
            MIN_UPKEEP_INTERVAL
        );
    }

    /// The loop registers at once, then once per interval, and not per
    /// anything a worker does: the clock is the only thing that moves it.
    #[tokio::test(start_paused = true)]
    async fn registration_runs_at_start_then_once_per_interval() {
        let interval = drainer_registration_interval(staging::DEFAULT_DRAINER_WINDOW);
        let live_workers = LiveWorkers::default();
        let _alive = live_workers.enter("w".to_string());
        let passes = Arc::new(AtomicUsize::new(0));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let task = tokio::spawn(worker_upkeep_loop(interval, live_workers, shutdown_rx, {
            let passes = passes.clone();
            async move || {
                passes.fetch_add(1, Ordering::SeqCst);
            }
        }));

        tokio::task::yield_now().await;
        assert_eq!(
            passes.load(Ordering::SeqCst),
            1,
            "the first pass is at once"
        );
        tokio::time::sleep(interval - Duration::from_millis(1)).await;
        assert_eq!(
            passes.load(Ordering::SeqCst),
            1,
            "nothing before the interval"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
        assert_eq!(passes.load(Ordering::SeqCst), 2, "one pass per interval");
        tokio::time::sleep(interval * 3).await;
        assert_eq!(passes.load(Ordering::SeqCst), 5);

        shutdown_tx.send(true).expect("shutdown");
        task.await.expect("the loop stops on shutdown");
    }

    /// A busy thread's row stays inside the window and a dead thread's row
    /// ages out. Both threads are "inside a long drain" for as long as their
    /// guards are held (no pass from any worker loop runs here): each pass
    /// finds every row a long drain would have aged out and puts back the
    /// live threads'. Dropping a guard (a worker panic or exit) leaves that
    /// thread's row to age out while its sibling's stays fresh.
    #[tokio::test]
    async fn a_busy_threads_row_stays_inside_the_window_and_a_dead_threads_ages_out() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let config = crate::config::Config::from_dsn(db.dsn().to_string()).expect("config");
        let pool = Pool::new(&config).expect("pool");
        let raw = pool.get().await.expect("connection");
        let window = staging::DEFAULT_DRAINER_WINDOW;

        let live_workers = LiveWorkers::default();
        let busy = live_workers.enter("busy".to_string());
        let doomed = std::sync::Mutex::new(Some(live_workers.enter("doomed".to_string())));
        let busy = std::sync::Mutex::new(Some(busy));
        let passes = AtomicUsize::new(0);
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);

        tokio::time::timeout(
            Duration::from_secs(60),
            worker_upkeep_loop(
                Duration::from_millis(1),
                live_workers.clone(),
                shutdown_rx,
                async || {
                    let n = passes.fetch_add(1, Ordering::SeqCst) + 1;
                    age_drainers(&raw).await;
                    assert!(
                        live_drainers(&raw, window).await.is_empty(),
                        "the rows aged out before pass {n}"
                    );
                    drainer_registration_pass(&pool, &live_workers).await;
                    let live = live_drainers(&raw, window).await;
                    match n {
                        1 | 2 => assert_eq!(live, ["busy", "doomed"], "pass {n}"),
                        3 => {
                            assert_eq!(live, ["busy", "doomed"], "pass {n}");
                            // The doomed thread's worker loop ends.
                            doomed.lock().expect("lock").take();
                        }
                        4 => {
                            assert_eq!(live, ["busy"], "a dead thread is not registered");
                            // The last worker loop ends.
                            busy.lock().expect("lock").take();
                        }
                        _ => unreachable!("no pass after the last worker went"),
                    }
                },
            ),
        )
        .await
        .expect("the loop stops once no worker loop is alive");
        assert_eq!(passes.load(Ordering::SeqCst), 4);

        // Nothing left to register: a pass with no live thread writes nothing.
        age_drainers(&raw).await;
        drainer_registration_pass(&pool, &live_workers).await;
        assert!(live_drainers(&raw, window).await.is_empty());
    }

    /// A started client counts every drain thread before the first claim, and
    /// then writes no `drainers` row per wake: with a wake every few
    /// milliseconds and a window of an hour, the only writes are the
    /// registration at start and the registration task's first pass. The
    /// sentinel `notify` is sent from the test after shutdown, so everything
    /// the client wrote has been delivered by the time it arrives.
    #[tokio::test]
    async fn a_started_client_registers_at_start_and_not_per_wake() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (raw, mut writes) = drainer_writes(&db).await;
        let client = Client::start(
            db.dsn(),
            ClientOptions {
                staging_worker: false,
                application_threads: 2,
                poll_interval: Duration::from_millis(2),
                drainer_window: Duration::from_secs(3600),
                ..ClientOptions::default()
            },
        )
        .expect("start");

        // The registration at start, and the task's first pass, per thread.
        let mut seen = Vec::new();
        for _ in 0..4 {
            let write = tokio::time::timeout(Duration::from_secs(60), writes.recv())
                .await
                .expect("a registration write")
                .expect("listener");
            seen.push(write);
        }
        // Many wakes happen while the client stays up.
        tokio::time::sleep(Duration::from_millis(500)).await;
        client.shutdown().await.expect("shutdown");
        raw.batch_execute("notify drainer_writes, 'end'")
            .await
            .expect("sentinel");
        while let Some(write) = writes.recv().await {
            if write == "end" {
                break;
            }
            seen.push(write);
        }

        seen.sort();
        let ids: Vec<String> = raw
            .query("select drainer_id from drainers order by drainer_id", &[])
            .await
            .expect("read drainers")
            .iter()
            .map(|row| row.get(0))
            .collect();
        assert_eq!(ids.len(), 2);
        assert_eq!(
            seen,
            [
                format!("INSERT:{}", ids[0]),
                format!("INSERT:{}", ids[1]),
                format!("UPDATE:{}", ids[0]),
                format!("UPDATE:{}", ids[1]),
            ],
            "the registration at start and the task's first pass, nothing per wake"
        );
    }

    /// The cadence is wired from `drainer_window`: with a short window the
    /// task keeps refreshing both threads' rows after the first pass.
    #[tokio::test]
    async fn a_started_client_keeps_refreshing_its_threads_rows() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (_raw, mut writes) = drainer_writes(&db).await;
        let client = Client::start(
            db.dsn(),
            ClientOptions {
                staging_worker: false,
                application_threads: 2,
                drainer_window: Duration::from_millis(60),
                ..ClientOptions::default()
            },
        )
        .expect("start");

        // Inserts at start, then updates, two per pass: three passes' worth.
        // At the interval of this window they take well under a second; a
        // task on the default upkeep cadence (10 s) would need 20 s, so the
        // bound separates the two without being tight.
        let mut updates = 0;
        tokio::time::timeout(Duration::from_secs(15), async {
            while updates < 6 {
                if writes
                    .recv()
                    .await
                    .expect("listener")
                    .starts_with("UPDATE:")
                {
                    updates += 1;
                }
            }
        })
        .await
        .expect("the task keeps refreshing the rows at the window's cadence");

        client.shutdown().await.expect("shutdown");
    }
}

#[cfg(test)]
mod restore_gate_tests {
    //! A drain worker checks the logical-restore signal before its
    //! first claim, through [`app_worker_loop`] itself (the gate's own
    //! answers are tested in `tests/client_app/logical_restore.rs`).

    use super::log_capture::install_capture;
    use super::*;
    use crate::config::DEFAULT_SCHEMA;

    /// With the signal set and a sealed segment holding a ring row, a drain
    /// worker logs that it waits, and the segment is still sealed and
    /// unclaimed when it does: without the gate, its first claim takes the
    /// segment. Shutdown ends the wait, though the poll interval is an hour.
    #[tokio::test]
    async fn a_drain_worker_claims_nothing_while_a_restore_is_pending() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (_guard, captured) = install_capture();
        let mut raw = connect_plain(db.dsn(), DEFAULT_SCHEMA)
            .await
            .expect("connect");
        raw.batch_execute(
            "insert into seg_0 (src_table, key, op, hop_gen) values ('orders', 'k', 'recompute', 0); \
             insert into capture_triggers (table_name, trigger_name, trigger_oid, trigger_xmin, \
                 enabled, system_identifier, catalog_oid, node_oid) \
             values ('public.orders', 'restored', 1, '1', 'A', 'other', 1, 1)",
        )
        .await
        .expect("a ring row, and a record the dump brought from another database");
        let sealed = staging::seal(&mut raw, "wake").await.expect("seal");
        let seg_seq = sealed.sealed_seg_seq;

        let pool = crate::pool::Pool::new(
            &crate::config::Config::from_dsn(db.dsn().to_string()).expect("valid config"),
        )
        .expect("build a same-crate pool");
        assert!(
            !staging::next_claimable_segments(&**pool.get().await.unwrap(), 8)
                .await
                .expect("claimable")
                .is_empty(),
            "the segment is claimable: only the gate holds the worker back"
        );

        let live = LiveWorkers::default();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let config = AppWorkerConfig {
            pool: pool.clone(),
            claimed_by: "gate-test-app-0".to_string(),
            wake_channel: "wake".to_string(),
            wake: test_listener(db.dsn(), "wake"),
            drainer_window: staging::DEFAULT_DRAINER_WINDOW,
            heartbeat: Arc::new(HeartbeatDaemon::spawn(
                db.dsn().to_string(),
                DEFAULT_SCHEMA,
                HeartbeatDaemonConfig::default(),
            )),
            chunk_heartbeat_interval: HeartbeatDaemonConfig::default().interval,
            poll_interval: Duration::from_secs(3600),
            idle_wake_cap: Duration::from_secs(3600),
            reclaim_ttl: staging::DEFAULT_RECLAIM_TTL,
            alive: live.enter("gate-test-app-0".to_string()),
            active: watch::channel(true).1,
            drain_batch_cap: staging::DEFAULT_DRAIN_BATCH_CAP,
            build_chunk_rows: staging::build::DEFAULT_CHUNK_ROWS,
            loop_index: 0,
            loops: 1,
        };
        let waiting = || {
            captured.0.lock().unwrap().iter().any(|e| {
                e.level == tracing::Level::WARN
                    && e.fields
                        .get("message")
                        .is_some_and(|m| m.contains("a logical restore was detected"))
            })
        };
        let segment = async |raw: &tokio_postgres::Client| -> (String, i64) {
            let row = raw
                .query_one(
                    "select (select state::text from segments where seg_seq = $1), \
                            (select count(*) from seg_claims where seg_seq = $1)",
                    &[&seg_seq],
                )
                .await
                .expect("read the segment");
            (row.get(0), row.get(1))
        };
        let watcher = async {
            // An event, not a convergence budget: the bound only turns a
            // hang into a failure. A claim ends the wait early, as a failure.
            let deadline = Instant::now() + Duration::from_secs(30);
            while !waiting() && segment(&raw).await == ("sealed".to_string(), 0) {
                assert!(Instant::now() < deadline, "the worker never logged a wait");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(
                segment(&raw).await,
                ("sealed".to_string(), 0),
                "the worker claimed the pre-detection segment"
            );
            assert!(waiting(), "the wait was logged");
            shutdown_tx.send(true).expect("signal shutdown");
        };
        let ((), ()) = tokio::time::timeout(Duration::from_secs(60), async {
            tokio::join!(app_worker_loop(config, shutdown_rx), watcher)
        })
        .await
        .expect("shutdown ends the wait");
    }

    /// After a `rollback`'s wipe, a drain worker of a process standing by
    /// runs no restore check against the missing catalog; once
    /// active, it checks, and that check fails and is logged. Shutdown ends
    /// the stand-by.
    #[tokio::test]
    async fn a_standing_by_drain_worker_checks_nothing_in_a_wiped_catalog() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (_guard, captured) = install_capture();
        let raw = connect_plain(db.dsn(), DEFAULT_SCHEMA)
            .await
            .expect("connect");
        // What `rollback` leaves: the schema, without the catalog the check
        // reads.
        raw.batch_execute(&format!(
            "drop schema {DEFAULT_SCHEMA} cascade; create schema {DEFAULT_SCHEMA}"
        ))
        .await
        .expect("wipe the catalog");
        let pool = crate::pool::Pool::new(
            &crate::config::Config::from_dsn(db.dsn().to_string()).expect("valid config"),
        )
        .expect("build a same-crate pool");
        let live = LiveWorkers::default();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (active_tx, active) = watch::channel(false);
        let config = AppWorkerConfig {
            pool,
            claimed_by: "held-app-0".to_string(),
            wake_channel: "wake".to_string(),
            wake: test_listener(db.dsn(), "wake"),
            drainer_window: staging::DEFAULT_DRAINER_WINDOW,
            heartbeat: Arc::new(HeartbeatDaemon::spawn(
                db.dsn().to_string(),
                DEFAULT_SCHEMA,
                HeartbeatDaemonConfig::default(),
            )),
            chunk_heartbeat_interval: HeartbeatDaemonConfig::default().interval,
            poll_interval: Duration::from_millis(10),
            idle_wake_cap: Duration::from_millis(10),
            reclaim_ttl: staging::DEFAULT_RECLAIM_TTL,
            alive: live.enter("held-app-0".to_string()),
            active,
            drain_batch_cap: staging::DEFAULT_DRAIN_BATCH_CAP,
            build_chunk_rows: staging::build::DEFAULT_CHUNK_ROWS,
            loop_index: 0,
            loops: 1,
        };
        let failed_check = || {
            captured.0.lock().unwrap().iter().any(|e| {
                e.level == tracing::Level::WARN
                    && e.fields
                        .get("message")
                        .is_some_and(|m| m.contains("could not check for a logical restore"))
            })
        };
        let watcher = async {
            // A gate that checks while standing by fails its first check at
            // once; fifty poll intervals give it ample time to.
            tokio::time::sleep(Duration::from_millis(500)).await;
            assert!(
                !failed_check(),
                "the drain worker checked while standing by"
            );
            // The control: once active, the check runs, fails, and is
            // logged. An event, not a convergence budget.
            active_tx.send(true).expect("activate");
            let deadline = Instant::now() + Duration::from_secs(30);
            while !failed_check() {
                assert!(Instant::now() < deadline, "the active worker never checked");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            active_tx.send(false).expect("stand by again");
            shutdown_tx.send(true).expect("signal shutdown");
        };
        let ((), ()) = tokio::time::timeout(Duration::from_secs(60), async {
            tokio::join!(app_worker_loop(config, shutdown_rx), watcher)
        })
        .await
        .expect("shutdown ends the loop");
    }

    /// A process standing by under a `rollback` hold, its catalog wiped,
    /// reads no ring gauges: the ring is gone.
    #[tokio::test]
    async fn a_pass_under_the_rollback_hold_reads_no_ring_gauges() {
        const VERSION: &str = "9.9.9-held";
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (_guard, captured) = install_capture();
        let raw = connect_plain(db.dsn(), DEFAULT_SCHEMA)
            .await
            .expect("connect");
        raw.batch_execute(&format!(
            "drop schema {DEFAULT_SCHEMA} cascade; create schema {DEFAULT_SCHEMA}; \
             comment on schema {DEFAULT_SCHEMA} is {}",
            crate::pool::quote_literal(&handover::rollback_hold_comment(VERSION))
        ))
        .await
        .expect("what `rollback` leaves: no catalog, and the hold");
        let config = crate::config::Config::from_dsn(db.dsn().to_string())
            .expect("valid config")
            .with_binary_version(VERSION);
        let process = BackgroundProcess {
            pool: crate::pool::Pool::new(&config).expect("pool"),
            schema: config.schema().to_string(),
            worker_id: "held".to_string(),
            version: VERSION.to_string(),
            staging: false,
            staging_pid: Arc::new(AtomicI32::new(0)),
            migrate: Some(config.clone()),
            grace: Duration::from_secs(600),
            cannot_migrate: CannotMigrate::default(),
            refused_steps: Default::default(),
        };
        let outcome = handover_pass_reading_gauges(&process, true, async || {})
            .await
            .expect("pass");
        assert!(
            matches!(
                &outcome.verdict,
                Verdict::StandBy(handover::StandBy::NotOwner(n)) if n.rollback_hold.is_some()
            ),
            "{:?}",
            outcome.verdict
        );
        assert!(
            !captured.0.lock().unwrap().iter().any(|e| e
                .fields
                .get("message")
                .is_some_and(|m| m.contains("couldn't read the ring's gauges"))),
            "the pass read the ring's gauges"
        );
    }
}

#[cfg(test)]
mod restore_gate_standby_tests {
    //! A process standing by never runs the restore check. No
    //! Postgres.

    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;

    /// While standing by, the check never runs; once active, it runs and a
    /// clear check ends the wait.
    #[tokio::test(start_paused = true)]
    async fn a_standing_by_worker_runs_no_restore_check() {
        let calls = Arc::new(AtomicUsize::new(0));
        let (active_tx, mut active) = watch::channel(false);
        let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let counted = calls.clone();
        let gate = wait_out_restore(
            &mut active,
            Duration::from_millis(200),
            &mut shutdown_rx,
            async || {
                counted.fetch_add(1, Ordering::SeqCst);
                Ok(false)
            },
        );
        tokio::pin!(gate);
        tokio::select! {
            _ = &mut gate => panic!("the gate opened while standing by"),
            _ = tokio::time::sleep(Duration::from_secs(60)) => {}
        }
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        active_tx.send(true).unwrap();
        assert!(gate.await);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    /// A process that stands by again while its check keeps failing stops
    /// checking until it is active again.
    #[tokio::test(start_paused = true)]
    async fn standing_by_again_stops_the_retries() {
        let calls = Arc::new(AtomicUsize::new(0));
        let (active_tx, mut active) = watch::channel(true);
        let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);
        let counted = calls.clone();
        let gate = wait_out_restore(
            &mut active,
            Duration::from_millis(200),
            &mut shutdown_rx,
            async || {
                let n = counted.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    Err("relation \"capture_triggers\" does not exist".to_string())
                } else {
                    Ok(false)
                }
            },
        );
        tokio::pin!(gate);
        tokio::select! {
            _ = &mut gate => panic!("the gate opened on a failed check"),
            _ = tokio::time::sleep(Duration::from_millis(100)) => {}
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        active_tx.send(false).unwrap();
        tokio::select! {
            _ = &mut gate => panic!("the gate opened while standing by"),
            _ = tokio::time::sleep(Duration::from_secs(60)) => {}
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1, "checked while standing by");
        active_tx.send(true).unwrap();
        assert!(gate.await);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    /// Shutdown while standing by ends the wait without a check.
    #[tokio::test(start_paused = true)]
    async fn shutdown_while_standing_by_ends_the_gate() {
        let (_active_tx, mut active) = watch::channel(false);
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
        shutdown_tx.send(true).unwrap();
        let open = wait_out_restore(
            &mut active,
            Duration::from_millis(200),
            &mut shutdown_rx,
            async || panic!("checked while standing by"),
        )
        .await;
        assert!(!open);
    }
}
