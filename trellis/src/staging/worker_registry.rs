//! Worker registry (docs/decisions/0010-embeddable-clients.md,
//! decision 3, and docs/decisions/0023-version-handover.md): a row per live
//! background [`Client`](crate::client::Client) process, a staging-only one
//! included, with the version of its binary and its roles, independent of
//! whether it currently holds any claim.
//!
//! ADR-0008 decision 1 names the failure mode the drain role exists to
//! detect: a fleet where every connection runs `drain_threads: 0` leaves every
//! transform sitting in `waiting_to_backfill` forever — nothing errors,
//! nothing looks broken, the pipeline just never starts. [`super::liveness`]
//! heartbeats *claims* (one row per claimed work item, present only while a
//! worker is mid-batch), so a worker that's running, healthy, and idle
//! leaves no trace there — an empty claim table is indistinguishable from an
//! empty fleet. This module is the fix: [`register_worker`] upserts one row
//! per process at `Client::start` and again on every handover pass of the
//! client (`crate::handover`), [`deregister_worker`] removes it on clean
//! shutdown, and [`has_live_workers`] is the cheap, health-check-shaped read
//! `Trellis::has_live_drain_workers` sits behind: it counts the rows whose
//! drain threads run.
//!
//! The version and roles are what version handover reads: a process of one
//! version stands by while a process of another is live. [`claim_staging`]
//! names the session a process takes the staging-worker lock on, so the
//! lock's holder can be matched to its row.
//!
//! **Reuses the reclaim TTL's notion of liveness rather than inventing a
//! second one** — the issue's own instruction. [`has_live_workers`] does
//! *not* run a delete-based reclaim pass first; it compares `last_seen`
//! against the caller-supplied `ttl` directly in the read query, the exact
//! threshold [`super::liveness::reclaim_stale`] already compares a claim's
//! `claimed_at` against (see [`super::liveness::DEFAULT_RECLAIM_TTL`], the
//! same default value [`crate::client::ClientOptions::default`]'s own
//! `reclaim_ttl` uses). That makes the health check correct with zero
//! dependency on some other reclaim task having already run — which matters
//! because the fleet this feature most needs to get right (every
//! `drain_threads` at 0, so `Client::run`'s `maintenance_loop` never even
//! spawns — see that function's own doc comment) is also a fleet where
//! nothing would ever run a reclaim pass to begin with. A design that needed
//! reclaim-before-read would be wrong in precisely the case that matters
//! most. [`reclaim_stale_workers`] still exists — wired into
//! `maintenance_loop` next to every other table's own sweep — purely for
//! table hygiene (bounding row growth after an unclean shutdown);
//! [`has_live_workers`]'s correctness never depends on it having run.

use std::time::Duration;

use tokio_postgres::GenericClient;
use tokio_postgres::types::Type;

use super::error::StagingError;

/// What a process registers: its id, the version of its binary and its
/// roles (ADR-0023). Every background process registers, a staging-only one
/// included.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Registration<'a> {
    pub worker_id: &'a str,
    /// The binary's version, the exact crate version string.
    pub version: &'a str,
    /// It runs the staging worker (leading or standing by for the lock).
    pub staging: bool,
    /// Drain threads are running in it.
    pub drain: bool,
    /// It stands by for another version: it stages, drains and builds
    /// nothing.
    pub standby: bool,
    /// The backend pid of the session it holds the staging-worker lock on,
    /// written only when the row is inserted (a heartbeat leaves the
    /// column to [`claim_staging`] and [`clear_staging`]).
    pub staging_pid: Option<i32>,
}

impl<'a> Registration<'a> {
    /// A drain-only process of this build's version, active.
    #[cfg_attr(not(feature = "internals"), allow(dead_code))]
    pub fn drain_worker(worker_id: &'a str) -> Self {
        Registration {
            worker_id,
            version: crate::handover::BINARY_VERSION,
            staging: false,
            drain: true,
            standby: false,
            staging_pid: None,
        }
    }
}

/// Upserts `worker.worker_id`'s row, bumping `last_seen` to now and recording
/// the version and roles. Called by a client's first handover pass
/// (registration) and every pass after it (heartbeat) — one call serves both,
/// the same shape [`super::claim::register_drainers`] already uses for a
/// different registry.
pub async fn register_worker(
    client: &impl GenericClient,
    worker: &Registration<'_>,
) -> Result<(), StagingError> {
    client
        .execute(
            "insert into worker_registry \
               (worker_id, registered_at, last_seen, version, staging, drain, standby, staging_pid) \
             values ($1, now(), now(), $2, $3, $4, $5, $6) \
             on conflict (worker_id) do update set last_seen = excluded.last_seen, \
               version = excluded.version, staging = excluded.staging, \
               drain = excluded.drain, standby = excluded.standby",
            &[
                &worker.worker_id,
                &worker.version,
                &worker.staging,
                &worker.drain,
                &worker.standby,
                &worker.staging_pid,
            ],
        )
        .await?;
    Ok(())
}

/// Names the session `client` is as `worker_id`'s staging session
/// (`staging_pid`), before that session takes the staging-worker lock, so
/// whoever sees the lock held finds the row of the process holding it.
/// Returns the session's backend pid, or `None` when `worker_id` has no row
/// (it must register before it leads).
pub async fn claim_staging(
    client: &impl GenericClient,
    worker_id: &str,
) -> Result<Option<i32>, StagingError> {
    Ok(client
        .query_opt(
            "update worker_registry set staging_pid = pg_backend_pid() \
             where worker_id = $1 returning staging_pid",
            &[&worker_id],
        )
        .await?
        .map(|row| row.get(0)))
}

/// Clears `worker_id`'s `staging_pid` when it is still `pid`: the process
/// released the staging-worker lock, lost its session, or was refused it.
pub async fn clear_staging(
    client: &impl GenericClient,
    worker_id: &str,
    pid: i32,
) -> Result<(), StagingError> {
    client
        .execute(
            "update worker_registry set staging_pid = null \
             where worker_id = $1 and staging_pid = $2",
            &[&worker_id, &pid],
        )
        .await?;
    Ok(())
}

/// Deletes `worker_id`'s row outright — a clean shutdown, called once
/// `Client::run`'s own shutdown path has joined every task it started.
/// Scoped by primary key, so it can never touch another worker's row.
pub async fn deregister_worker(
    client: &impl GenericClient,
    worker_id: &str,
) -> Result<(), StagingError> {
    client
        .execute(
            "delete from worker_registry where worker_id = $1",
            &[&worker_id],
        )
        .await?;
    Ok(())
}

/// The statement a cleanly shutting-down process of the owner's version
/// sends before it deregisters: the heartbeat its row takes with it, kept on
/// the marker (`owner_seen_at`), so the owner's silence (ADR-0023, rule 6)
/// runs from its shutdown, not from its claim. `$1` is its version; another
/// version's process changes nothing (and its fence refuses it anyway).
pub(crate) const RECORD_OWNER_SEEN_SQL: &str =
    "update trellis_instance set owner_seen_at = now() where attached_version = $1";

/// Whether at least one drain worker of the owner's version has a `last_seen`
/// within `ttl` of now (its drain threads run and it doesn't stand by) — the
/// single, cheap `exists(...)` query (no joins) `Trellis::has_live_drain_workers`
/// sits behind, meant to run behind an application health check on a timer.
/// See the module doc comment for why this is a read-time comparison rather
/// than something that depends on [`reclaim_stale_workers`] having run.
pub async fn has_live_workers(
    client: &impl GenericClient,
    ttl: Duration,
) -> Result<bool, StagingError> {
    let ttl_secs = ttl.as_secs_f64();
    let live: bool = client
        .query_one(
            &format!("select exists(select 1 from worker_registry w {LIVE_DRAIN_WORKER_SQL})"),
            &[&ttl_secs],
        )
        .await?
        .get(0);
    Ok(live)
}

/// The filter that picks the live drain workers (the ones
/// [`has_live_workers`] and the staging worker's `trellis_drain_workers`
/// count) out of `worker_registry w`, with the TTL in seconds as `$1`: rows
/// of the version that owns the instance (ADR-0023) whose drain threads run
/// and that don't stand by. A process of another version, standing by or
/// killed just after a claim, doesn't count, however fresh its heartbeat.
/// Read through `to_jsonb`, so a catalog an older release left, before the
/// registry's version columns (V9) or the owner record (V21), counts nothing
/// instead of failing: no version owns it yet.
pub(crate) const LIVE_DRAIN_WORKER_SQL: &str = "\
    cross join lateral to_jsonb(w) j \
    where w.last_seen > now() - (interval '1 second' * $1) \
      and j->>'version' = \
          (select to_jsonb(m)->>'attached_version' from trellis_instance m limit 1) \
      and (j->>'drain')::boolean and not (j->>'standby')::boolean";

/// A row whose `staging_pid` session holds the instance's staging-worker lock
/// (`$2`, matched in this database as `crate::handover::observe` matches it)
/// is kept however old its heartbeat: after a database outage the process
/// that retook the lock would otherwise lose its row to this sweep before its
/// next heartbeat, and the handover check would read its own lock as a
/// release before 0.2.0's.
///
/// The `WITH ... DELETE` sweep behind [`reclaim_stale_workers`], mirroring
/// `super::liveness`'s own `RECLAIM_STALE_SQL` shape — including the `for
/// update skip locked`: a row a concurrent heartbeat is mid-upsert on is not
/// a dead worker, and this sweep must never block behind one.
const RECLAIM_STALE_WORKERS_SQL: &str = "\
    with dead as ( \
        select w.worker_id from worker_registry w \
        where w.last_seen < now() - (interval '1 second' * $1) \
          and not exists ( \
              select 1 from pg_locks l \
              where l.locktype = 'advisory' and l.granted and l.objsubid = 1 \
                and l.database = (select oid from pg_database \
                                  where datname = current_database()) \
                and ((l.classid::int8 << 32) | l.objid::int8) = $2 \
                and l.pid = (to_jsonb(w)->>'staging_pid')::int4) \
        for update of w skip locked \
    ) \
    delete from worker_registry where worker_id in (select worker_id from dead)";

/// Runs `RECLAIM_STALE_WORKERS_SQL`: sweeps every worker row whose
/// `last_seen` is older than `ttl`, returning how many it removed. Purely
/// table hygiene after an unclean shutdown elsewhere in the fleet (crash,
/// `kill -9`, a dropped `Client` that never called `shutdown`) — it bounds
/// the table's growth and nothing more. `maintenance_loop` passes its
/// `reclaim_ttl`, but never less than [`super::liveness::DEFAULT_RECLAIM_TTL`]
/// (what `Trellis::has_live_drain_workers` reads), so it never deletes a row
/// that check still counts as live.
///
/// [`has_live_workers`] never depends on this having run — see the module
/// doc comment for why requiring a reclaim pass before the read would be
/// wrong in precisely the fleet this feature exists to catch.
pub async fn reclaim_stale_workers(
    client: &impl GenericClient,
    schema: &str,
    ttl: Duration,
) -> Result<u64, StagingError> {
    let ttl_secs = ttl.as_secs_f64();
    let lock_key = super::session::producer_singleton_lock_key(schema);
    let n = client
        .execute_typed(
            RECLAIM_STALE_WORKERS_SQL,
            &[(&ttl_secs, Type::FLOAT8), (&lock_key, Type::INT8)],
        )
        .await?;
    Ok(n)
}
