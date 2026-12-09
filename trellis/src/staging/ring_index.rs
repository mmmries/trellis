//! The ring's `row_txid` index: where the staging worker builds it
//! (docs/staging-and-claiming/02-the-staging-ring.md#the-objects). No
//! migration creates it. It is built only where no application writer can
//! reach the slot, so no writer ever waits on it (ADR-0002 I6):
//!
//! 1. **Retire** (`indexes_after_truncate`): in retire's transaction, after
//!    the truncate, under the `ACCESS EXCLUSIVE` lock retire already holds.
//!    `TRUNCATE` rebuilds every index of the table and marks an `INVALID`
//!    one valid, so an existing index is left as it is. Retire also drops
//!    the slot's old `origin_lsn` index, which `row_txid`'s replaced
//!    (ADR-0002: the ring's only per-row index).
//! 2. **The flip** (`create_before_flip`): in the flip's transaction, on
//!    the next slot, before the pointer moves to it. The slot is free, so
//!    empty, and no writer reaches it before the mirror set, which follows
//!    the flip's commit.
//! 3. **Behind every writer** ([`bootstrap_ring_indexes`]): a slot holding
//!    rows, under `SHARE NOWAIT`, on a connection of its own with no
//!    `statement_timeout`, once `behind_every_writer_sql` holds. This
//!    covers slots that held rows when the release took over.
//!
//! Nothing waits for the index and nothing depends on it: a window read is
//! the same SQL with or without it, and a slot without it is read by
//! sequential scan. So an arm whose role may not build it (only the ring's
//! owner may) skips it, and the seal and retire go on without it; the slot
//! waits for a worker running as the owner. The `origin_lsn` drop is skipped
//! the same way. An index counts only if
//! `indisvalid`; an `INVALID` one outside retire is left for the slot's
//! next truncate (`if not exists` would skip it silently).

use tokio_postgres::{Client, GenericClient};

use super::append::{RING_SIZE, ring_table_name};
use super::error::StagingError;

/// The index's name on `seg_{slot}`.
pub fn row_txid_index_name(slot: i16) -> String {
    format!("seg_{slot}_row_txid_idx")
}

/// The name of the `origin_lsn` index the ring was created with
/// (`V2__staging_ring`), on `seg_{slot}`.
pub fn origin_lsn_index_name(slot: i16) -> String {
    format!("seg_{slot}_origin_lsn_idx")
}

/// What a slot's `row_txid` index is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotIndex {
    Valid,
    /// Present but not `indisvalid`: the planner ignores it, and only the
    /// slot's next truncate makes it valid.
    Invalid,
    Missing,
}

/// One slot's index state, and whether [`bootstrap_ring_indexes`] may
/// build it now (its index is missing and the slot is behind every writer).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotState {
    pub slot: i16,
    pub index: SlotIndex,
    pub buildable: bool,
}

impl SlotState {
    /// Whether `status` and the gauge name the slot: it has no valid index.
    pub fn unindexed(&self) -> bool {
        self.index != SlotIndex::Valid
    }
}

/// Whether every writer that could reach slot `slot` (an SQL expression)
/// has finished, so a lock on it can queue no writer.
///
/// The two-phase form: the slot's batch has a successor whose fence is
/// published, and the oldest running transaction is at or past that
/// fence's `xmax`. A writer takes its xid before it reads the mirror, and
/// phase 2 moves the mirror off the batch's slot before its bump and fence,
/// so every writer that read this slot has an xid below `xmax(S_k)`, which
/// is at most the successor's. A slot no registry row owns is free and left
/// to its flip; the active slot and the mirror's have no fenced successor.
///
/// #2197's slot table replaces the body with the `rot_xid` form: the slot
/// is `retiring` with `rot_xid` set and below
/// `pg_snapshot_xmin(pg_current_snapshot())`.
pub(crate) fn behind_every_writer_sql(slot: &str) -> String {
    format!(
        "exists (select 1 from segments k \
                 join segments n on n.seg_seq = k.seg_seq + 1 \
                 where k.ring_slot = {slot} \
                   and n.fence_snapshot is not null \
                   and pg_snapshot_xmin(pg_current_snapshot()) \
                       >= pg_snapshot_xmax(n.fence_snapshot))"
    )
}

/// Every slot's index state and whether it is buildable, slot 0 first.
fn slot_states_sql() -> String {
    format!(
        "select s.slot::int2, i.indexrelid is not null, coalesce(i.indisvalid, false), \
                i.indexrelid is null and {behind} \
         from generate_series(0, {last}) s(slot) \
         left join pg_catalog.pg_index i \
           on i.indexrelid = to_regclass(format('seg_%s_row_txid_idx', s.slot)) \
         order by s.slot",
        behind = behind_every_writer_sql("s.slot"),
        last = RING_SIZE - 1,
    )
}

fn slot_index(present: bool, valid: bool) -> SlotIndex {
    match (present, valid) {
        (true, true) => SlotIndex::Valid,
        (true, false) => SlotIndex::Invalid,
        (false, _) => SlotIndex::Missing,
    }
}

/// Every slot's state, slot 0 first: one statement over the catalog and the
/// registry, read on each housekeeping pass.
pub async fn slot_states(client: &impl GenericClient) -> Result<Vec<SlotState>, StagingError> {
    Ok(client
        .query(&slot_states_sql(), &[])
        .await?
        .into_iter()
        .map(|row| SlotState {
            slot: row.get(0),
            index: slot_index(row.get(1), row.get(2)),
            buildable: row.get(3),
        })
        .collect())
}

/// The slots without a valid `row_txid` index, which `status` and the
/// `ring_slot_unindexed` gauge name.
pub async fn unindexed_ring_slots(client: &impl GenericClient) -> Result<Vec<i16>, StagingError> {
    Ok(slot_states(client)
        .await?
        .into_iter()
        .filter(SlotState::unindexed)
        .map(|state| state.slot)
        .collect())
}

/// Whether `slot` has no `row_txid` index at all, valid or not.
async fn index_missing(txn: &impl GenericClient, slot: i16) -> Result<bool, StagingError> {
    relation_missing(txn, &row_txid_index_name(slot)).await
}

async fn relation_missing(txn: &impl GenericClient, name: &str) -> Result<bool, StagingError> {
    Ok(txn
        .query_one("select to_regclass($1) is null", &[&name])
        .await?
        .get(0))
}

/// Runs `ddl` under a savepoint of the caller's transaction, and rolls
/// back to it when a lock someone else holds turns it away (`NOWAIT`) or
/// the role doesn't own the slot (`42501`): the caller's transaction goes
/// on without the change.
async fn ddl_or_skip(txn: &impl GenericClient, ddl: &str) -> Result<(), StagingError> {
    txn.batch_execute("savepoint ring_index").await?;
    match txn.batch_execute(ddl).await {
        Ok(()) => txn.batch_execute("release savepoint ring_index").await?,
        Err(err)
            if crate::locks::is_lock_not_available(&err)
                || super::quarantine::is_insufficient_privilege(&err) =>
        {
            txn.batch_execute("rollback to savepoint ring_index")
                .await?
        }
        Err(err) => return Err(err.into()),
    }
    Ok(())
}

/// Retire's arm, after its `TRUNCATE` and under the `ACCESS EXCLUSIVE`
/// lock it holds: an empty build, and the `origin_lsn` index's drop, that
/// take no new lock. The existence checks come first because Postgres
/// checks ownership before `if [not] exists`: a non-owner's retire would
/// fail on an index that is already there (or already gone).
pub(crate) async fn indexes_after_truncate(
    txn: &impl GenericClient,
    slot: i16,
) -> Result<(), StagingError> {
    let table = ring_table_name(slot)?;
    let index = row_txid_index_name(slot);
    if index_missing(txn, slot).await? {
        ddl_or_skip(
            txn,
            &format!("create index if not exists {index} on {table} (row_txid)"),
        )
        .await?;
    }
    let old = origin_lsn_index_name(slot);
    if !relation_missing(txn, &old).await? {
        ddl_or_skip(txn, &format!("drop index if exists {old}")).await?;
    }
    Ok(())
}

/// The flip's arm, in its transaction, before the pointer moves to `slot`:
/// builds the index when the slot has none. The slot is free, so empty, and
/// nothing writes it, but `SHARE NOWAIT` keeps the flip from queueing
/// behind a lock someone else holds on it (a manual `VACUUM`, say): then
/// the flip goes ahead without the index, and the slot gets it at its
/// retire. An `INVALID` index is left for that truncate too.
pub(crate) async fn create_before_flip(
    txn: &impl GenericClient,
    slot: i16,
) -> Result<(), StagingError> {
    let table = ring_table_name(slot)?;
    let index = row_txid_index_name(slot);
    if index_missing(txn, slot).await? {
        ddl_or_skip(
            txn,
            &format!(
                "lock table {table} in share mode nowait; \
                 create index {index} on {table} (row_txid)"
            ),
        )
        .await?;
    }
    Ok(())
}

/// The behind-every-writer arm: builds each slot [`slot_states`] reports
/// buildable, each in its own transaction, and returns the slots built.
///
/// Runs on a connection of its own, never the seal's or rotation's: a large
/// slot's build holds its transaction and the slot's `SHARE` lock (which
/// turns retire's `NOWAIT` away) for seconds. A slot that is locked
/// (`NOWAIT`) or no longer qualifies under the lock is skipped and retried
/// on a later pass.
pub async fn bootstrap_ring_indexes(client: &mut Client) -> Result<Vec<i16>, StagingError> {
    let mut built = Vec::new();
    for state in slot_states(&*client).await? {
        if state.buildable && build_if_behind_every_writer(client, state.slot).await? {
            built.push(state.slot);
        }
    }
    Ok(built)
}

/// Builds `slot`'s index if, under the slot's `SHARE NOWAIT` lock, it is
/// still missing and the slot still behind every writer; whether it did.
/// [`slot_states`]' answer is read before the lock, so it is only a hint.
pub async fn build_if_behind_every_writer(
    client: &mut Client,
    slot: i16,
) -> Result<bool, StagingError> {
    let table = ring_table_name(slot)?;
    let index = row_txid_index_name(slot);
    let txn = crate::fence::begin(client).await?;
    if let Err(err) = txn
        .batch_execute(&format!("lock table {table} in share mode nowait"))
        .await
    {
        if crate::locks::is_lock_not_available(&err) {
            return Ok(false);
        }
        return Err(err.into());
    }
    // Asked again under the lock: no writer can reach the slot once it
    // holds, and retire (which would truncate and build) can't run now.
    let still: bool = txn
        .query_one(
            &format!(
                "select to_regclass($1) is null and {}",
                behind_every_writer_sql("$2::int2")
            ),
            &[&index, &slot],
        )
        .await?
        .get(0);
    if !still {
        return Ok(false);
    }
    txn.batch_execute(&format!(
        "set local statement_timeout = 0; \
         create index if not exists {index} on {table} (row_txid)"
    ))
    .await?;
    txn.commit().await?;
    Ok(true)
}

/// The behind-every-writer arm as the staging worker runs it: at most one
/// pass at a time, in a task of its own on a connection of its own, so a
/// long build holds up no tick. Dropping it (the maintenance loop ending)
/// aborts the pass; the server then rolls its transaction back.
#[derive(Default)]
pub(crate) struct BuildTask {
    task: Option<tokio::task::JoinHandle<Result<Vec<i16>, StagingError>>>,
    /// Holds a refused pass's warning to once a minute: a role that doesn't
    /// own the ring is refused on every pass.
    limiter: crate::refused_steps::LogLimiter,
}

impl BuildTask {
    /// Logs a pass that finished, then starts one when `states` names a
    /// buildable slot and none runs.
    pub(crate) async fn poll(&mut self, states: &[SlotState], pool: &crate::pool::Pool) {
        if self.task.as_ref().is_some_and(|task| task.is_finished())
            && let Some(task) = self.task.take()
        {
            match task.await {
                Ok(Ok(built)) => {
                    for slot in built {
                        crate::instance_log::info!(slot, "built the ring slot's row_txid index");
                    }
                }
                Ok(Err(err)) if super::quarantine::is_insufficient_privilege(&err) => {
                    let now = crate::clock::now();
                    let interval = crate::refused_steps::REFUSAL_LOG_INTERVAL;
                    if self.limiter.allow("ring_index", "", now, interval) {
                        crate::instance_log::warn!(
                            error = %err,
                            "the worker's role may not build a ring slot's row_txid index, \
                             which only the ring tables' owner can; the slot is read by \
                             sequential scan until a worker running as the owner builds it"
                        );
                    }
                }
                Ok(Err(err)) => crate::instance_log::warn!(
                    error = %err,
                    "building a ring slot's row_txid index failed; retried on a later pass"
                ),
                Err(err) => crate::instance_log::warn!(
                    error = %err,
                    "the ring index build task ended abnormally; retried on a later pass"
                ),
            }
        }
        if self.task.is_none() && states.iter().any(|state| state.buildable) {
            let pool = pool.clone();
            let pass = async move {
                let mut client = pool.connect_unpooled().await?;
                bootstrap_ring_indexes(&mut client).await
            };
            self.task = Some(tokio::spawn(crate::instance_log::scoped(
                crate::instance_log::current(),
                crate::fence::background_task(pass),
            )));
        }
    }

    /// Waits for the running pass, if any, and returns what it built.
    #[cfg(any(test, feature = "internals"))]
    pub(crate) async fn join(&mut self) -> Option<Result<Vec<i16>, StagingError>> {
        let task = self.task.take()?;
        Some(task.await.expect("the ring index build task"))
    }
}

impl Drop for BuildTask {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}
