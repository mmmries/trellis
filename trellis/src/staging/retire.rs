//! Retirement: truncating a `retiring` ring slot and freeing it for the next
//! rotation (stage 06's cleanup half; quarantine is stage 06's other half):
//! docs/staging-and-claiming/06-cleanup-and-reclaim.md#retiring-a-batch.
//!
//! **The guarantee: no cleanup step can retire un-applied work.** A slot is
//! truncated only once no writer that could land in it is in progress
//! ([`writers_finished_sql`], which asks `pg_locks` for the holders of the
//! mirror's lock rather than waiting on every older transaction), the slot
//! is locked, and every row it holds is applied ([`rows_applied_sql`]), in
//! that order. Registry rows are pruned apart from that, by the drained
//! prefix alone ([`prune_registry`]).
//!
//! [`retire_drained_segments`] is the retirement pass, run by
//! [`crate::client`]'s maintenance loop and before `rotate_if_due`'s one
//! retry of a deferred rotation
//! (docs/staging-and-claiming/06-cleanup-and-reclaim.md#who-runs-the-sweeps).
//!
//! [`collect_tombstones`] is the ledgers' half of the same cleanup:
//! a tombstone is only needed while an older change to its key can
//! still arrive, and the drained prefix says when none can. It collects the
//! group basis's zero groups by the same prefix, and a `JOIN`'s zero `T`
//! groups, which have no basis, whatever the prefix
//! ([`collect_zero_groups`], ADR-0002 R4).

use tokio_postgres::Client;
use tokio_postgres::types::Type;

use super::append::ring_table_name;
use super::error::StagingError;
use crate::defs::join_one_to_one::HiddenTable;
use crate::pool::quote_ident;

/// The sequence whose lock names a ring writer ([`lock_writers_sql`]).
pub(crate) const RING_MIRROR: &str = "ring_slot_mirror";

/// The writers in progress that hold a lock on sequence `relation`, as an
/// `xid8` column `xid` (with the holder's `pid`, null for a prepared
/// transaction, and its 32-bit `transactionid`): each other transaction in
/// this database that holds such a lock and has an xid. Retire's check (a) asks it of
/// [`RING_MIRROR`] ([`writers_finished_sql`]); a seam-fed build's fence of
/// `super::target_mutations::SEAM_MARKER`.
///
/// **Why the lock names a writer.** Every ring writer takes its xid, then
/// reads the mirror with `pg_sequence_last_value`
/// (docs/staging-and-claiming/03-sealing-and-the-fence.md#the-pointer-writers-read-is-a-mirror),
/// and every seam writer reads the marker the same way. That call takes
/// `ROW EXCLUSIVE` on the sequence before it reads, owned by the top-level
/// transaction until it ends: through a rolled-back savepoint and into
/// `PREPARE TRANSACTION`. Postgres doesn't document this;
/// `retire_writers`'s pin tests hold it for both sequences.
///
/// `pg_locks` gives a holder's xid in 32 bits, as the `transactionid` row
/// of the same `virtualtransaction`. It is matched against the in-progress
/// list of this statement's snapshot, which holds full top-level `xid8`s,
/// and never compared by itself. A holder with no xid is no writer, and
/// this transaction's own xid is never in its own list. The list holds only
/// xids below the snapshot's `xmax`; every writer below a committed xid,
/// such as `rot_xid` or a build's fence, is.
pub(crate) fn lock_writers_sql(relation: &str) -> String {
    format!(
        "select x.xid, l.pid, t.transactionid from pg_catalog.pg_locks l \
         join pg_catalog.pg_locks t \
           on t.locktype = 'transactionid' and t.mode = 'ExclusiveLock' and t.granted \
          and t.virtualtransaction = l.virtualtransaction \
         join pg_catalog.pg_snapshot_xip(pg_catalog.pg_current_snapshot()) x (xid) \
           on x.xid::text::bigint % 4294967296 = t.transactionid::text::bigint \
         where l.locktype = 'relation' and l.relation = '{relation}'::regclass \
           and l.database = (select oid from pg_catalog.pg_database \
                             where datname = pg_catalog.current_database())"
    )
}

/// No writer holding a lock on sequence `relation` ([`lock_writers_sql`])
/// with an xid below `below` (an SQL `xid8` expression, of a committed
/// transaction) is in progress. When nothing older than `below` is in
/// progress at all, the test passes without reading `pg_locks`. Its
/// statement must start after `below`'s transaction committed.
pub(crate) fn lock_writers_finished_sql(relation: &str, below: &str) -> String {
    format!(
        "(case when pg_snapshot_xmin(pg_current_snapshot()) > {below} then true \
               else not exists (select 1 from ({writers}) w \
                                where w.xid < {below}) end)",
        writers = lock_writers_sql(relation),
    )
}

/// How much of a writer's query [`ring_writers_below`] reads.
const WRITER_QUERY_CHARS: i32 = 200;

/// One ring writer still in progress below a slot's `rot_xid`: one that
/// keeps check (a) from passing for it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct RingWriter {
    /// Its full transaction id (`xid8`), as text.
    pub(crate) xid: String,
    /// `None` for a prepared transaction.
    pub(crate) pid: Option<i32>,
    pub(crate) prepared_gid: Option<String>,
    /// `pg_stat_activity.backend_type`; `prepared transaction` for one;
    /// `unknown` for a backend this role may not see.
    pub(crate) backend_type: String,
    pub(crate) application_name: String,
    /// Since its transaction began, or it was prepared; `None` where this
    /// role may not see it.
    pub(crate) open_for: Option<std::time::Duration>,
    /// The start of its current query, as far as this role may see it.
    pub(crate) query: String,
}

impl RingWriter {
    /// One line for a status.
    pub(crate) fn describe(&self) -> String {
        let who = match (self.pid, &self.prepared_gid) {
            (Some(pid), _) => format!("pid {pid}"),
            (None, Some(gid)) => format!("prepared transaction {gid:?}"),
            (None, None) => "no pid".to_string(),
        };
        let mut detail = vec![self.backend_type.clone()];
        if !self.application_name.is_empty() {
            detail.push(format!("{:?}", self.application_name));
        }
        detail.push(format!("xid {}", self.xid));
        if let Some(open) = self.open_for {
            detail.push(format!("open for {}s", open.as_secs()));
        }
        let mut line = format!("{who} ({})", detail.join(", "));
        if !self.query.is_empty() {
            line.push_str(": ");
            line.push_str(&self.query);
        }
        line
    }
}

/// The ring writers in progress with an xid below ring slot `slot`'s
/// `rot_xid`, oldest first: those check (a) waits for. None while the slot
/// isn't `retiring`. Run outside a transaction that holds an xid, so the
/// snapshot's in-progress list holds every writer below `rot_xid`.
pub(crate) async fn ring_writers_below(
    client: &impl tokio_postgres::GenericClient,
    slot: i16,
) -> Result<Vec<RingWriter>, StagingError> {
    // A prepared transaction's mirror lock has no pid; `pg_prepared_xacts`
    // lists its gid under the 32-bit xid its `transactionid` lock names, an
    // exact match while it is in progress.
    let sql = format!(
        "select distinct on (w.xid) w.xid::text, w.pid, p.gid, \
                case when w.pid is null then 'prepared transaction' \
                     else coalesce(a.backend_type, 'unknown') end, \
                coalesce(a.application_name, ''), \
                extract(epoch from pg_catalog.clock_timestamp() \
                        - case when w.pid is null then p.prepared else a.xact_start end)::float8, \
                coalesce(pg_catalog.left(a.query, $2), '') \
         from ({writers}) w \
         left join pg_catalog.pg_stat_activity a on a.pid = w.pid \
         left join pg_catalog.pg_prepared_xacts p \
           on w.pid is null and p.transaction = w.transactionid \
         where w.xid < (select r.rot_xid from ring_slots r where r.slot = $1) \
         order by w.xid",
        writers = lock_writers_sql(RING_MIRROR),
    );
    Ok(client
        .query(&sql, &[&slot, &WRITER_QUERY_CHARS])
        .await?
        .into_iter()
        .map(|row| RingWriter {
            xid: row.get(0),
            pid: row.get(1),
            prepared_gid: row.get(2),
            backend_type: row.get(3),
            application_name: row.get(4),
            open_for: row
                .get::<_, Option<f64>>(5)
                .map(|secs| std::time::Duration::from_secs_f64(secs.max(0.0))),
            query: row.get(6),
        })
        .collect())
}

/// Retire's check (a), over a `retiring` slot's `rot_xid` (an SQL
/// expression): no writer of the slot is in progress. A writer takes its
/// xid before it reads the mirror, and `rot_xid` was assigned after the
/// rotation's mirror set, so a writer that read the old slot has an xid
/// below `rot_xid` and holds the mirror's lock ([`lock_writers_sql`]). One
/// whose xid is below it but that hadn't read the mirror by the set reads
/// the new slot.
///
/// The one writer test: the `row_txid` index's behind-every-writer arm
/// (`super::ring_index`) asks it too.
pub(crate) fn writers_finished_sql(rot_xid: &str) -> String {
    lock_writers_finished_sql(RING_MIRROR, rot_xid)
}

/// Retire's check (b), over ring slot `slot` and its `rot_xid` (SQL
/// expressions), with the drained prefix `pfx`
/// (`super::page::pending_prefix_sql`) in scope: every row of the slot is
/// applied. A row `S_P` shows is in a batch at or below `P`, all drained.
/// The rows it doesn't show have a `row_txid` at or past `xmax(S_P)`, or in
/// `xip(S_P)`; the slot's `row_txid` index finds both. Every writer of the
/// slot is below `rot_xid`, so only the in-progress ids below it are
/// probed. The exception is the slot batch `P + 1` owns by its tag, whose
/// rows `S_P` can show and `P + 1` still has to apply (rule 16). With no
/// `S_P` (genesis, a restore) it is the empty snapshot, which shows no row:
/// the slot is applied only when it is empty, so a restore's emptied slots
/// retire on a quiet ring, where no batch seals to give them an `S_P`.
///
/// **Its snapshot comes after (a) and (c).** The statement sees only rows
/// committed before it starts. A writer that commits between an earlier
/// snapshot and (a)'s read of `pg_locks` would be missed by both, and one
/// (a) cannot see that commits before the lock would be truncated with its
/// row. So (b) is a statement of its own, after the lock
/// (docs/staging-and-claiming/06-cleanup-and-reclaim.md#retiring-a-batch).
///
/// It is a `CASE` over every slot's table, so its statement takes `ACCESS
/// SHARE` on all of them. Retire itself, under (c)'s lock, reads its own
/// slot's table alone ([`rows_applied_in_sql`]).
pub(crate) fn rows_applied_sql(slot: &str, rot_xid: &str) -> String {
    let arms = (0..super::append::RING_SIZE)
        .map(|s| {
            let table = ring_table_name(s).expect("every slot below RING_SIZE has a table");
            format!("when {s} then {}", slot_applied(table, rot_xid, true))
        })
        .collect::<Vec<_>>()
        .join(" ");
    applied_given_prefix(slot, &format!("case {slot} {arms} end"))
}

/// [`rows_applied_sql`] over ring slot `slot` (an SQL expression) whose
/// table is `table`, reading no other slot's table: under (c)'s `ACCESS
/// EXCLUSIVE` on one slot, a lock taken on another could wait on a retire
/// of that slot, which waits on this one. `xip_arm: false` is the
/// `retire_no_xip_arm` plant.
fn rows_applied_in_sql(slot: &str, table: &str, rot_xid: &str, xip_arm: bool) -> String {
    applied_given_prefix(slot, &slot_applied(table, rot_xid, xip_arm))
}

/// Check (b)'s condition on `pfx`: batch `P + 1` doesn't own `slot` by its
/// tag, and `applied` holds.
fn applied_given_prefix(slot: &str, applied: &str) -> String {
    format!(
        "exists (select 1 from pfx where pfx.p1_slot is distinct from {slot} \
                   and {applied})"
    )
}

/// Whether ring slot table `table` holds no row `S_P` doesn't show: none at
/// or past `xmax(S_P)`, and, with `xip_arm`, none in `xip(S_P)` below
/// `rot_xid`. A null `S_P` is the empty snapshot, whose `xmax` every row is
/// at or past: the `coalesce` keeps a null comparison from passing a row.
fn slot_applied(table: &str, rot_xid: &str, xip_arm: bool) -> String {
    let xip = if xip_arm {
        format!(
            " or exists (select 1 from {table} w where w.row_txid = any(array( \
                 select x from pg_snapshot_xip(pfx.sp) x where x < {rot_xid})))"
        )
    } else {
        String::new()
    };
    format!(
        "not (exists (select 1 from {table} w \
                      where w.row_txid >= coalesce(pg_snapshot_xmax(pfx.sp), \
                                                   '0'::xid8)){xip})"
    )
}

/// The planner setting every statement that reads check (b) runs under, for
/// its transaction only: the slot's `row_txid` index serves both arms.
pub(crate) const ROWS_APPLIED_PLAN_SETTINGS: &str = "set local enable_seqscan = off";

/// Whether ring slot row `r` (`ring_slots`) is retirable now: `retiring`,
/// with `rot_xid` set, and both checks hold. Needs `pfx` in scope. For a
/// reader that asks what retire would do without the lock
/// (`super::build::chunk_allowed`).
pub(crate) fn retirable_sql(r: &str) -> String {
    format!(
        "({r}.state = 'retiring' and {r}.rot_xid is not null and {a} and {b})",
        a = writers_finished_sql(&format!("{r}.rot_xid")),
        b = rows_applied_sql(&format!("{r}.slot"), &format!("{r}.rot_xid")),
    )
}

/// The candidates: `retiring` slots with `rot_xid` set that pass check (a),
/// each with its `rot_xid` (text), the oldest rotation first.
fn retire_candidates_sql() -> String {
    #[allow(unused_mut)]
    let mut a = writers_finished_sql("r.rot_xid");
    #[allow(unused_mut)]
    let mut b = String::new();
    // Planted bugs: retire with no writer test, with a 32-bit one, or with
    // (b) read in (a)'s statement, before the lock. See `crate::plant`.
    #[cfg(any(test, feature = "test-util"))]
    {
        use crate::plant::{Plant, fires};
        if fires(Plant::RetireNoWriterTest, true) {
            a = "true".to_string();
        } else if fires(Plant::RetireXid32, true) {
            a = planted_lock_writers_finished_32_sql(RING_MIRROR, "r.rot_xid");
        }
        if fires(Plant::RetireRowsBeforeLock, true) {
            b = format!(" and {}", rows_applied_sql("r.slot", "r.rot_xid"));
        }
    }
    let prefix = if b.is_empty() {
        String::new()
    } else {
        format!(
            "with pfx as materialized ({}) ",
            super::page::pending_prefix_sql()
        )
    };
    format!(
        "{prefix}select r.slot, r.rot_xid::text from ring_slots r \
         where r.state = 'retiring' and r.rot_xid is not null and {a}{b} \
         order by r.rotated_at, r.slot"
    )
}

/// Planted bugs `retire_xid32` and `seam_fence_xid32` (`crate::plant`):
/// [`lock_writers_finished_sql`] comparing the 32-bit xid `pg_locks` gives
/// against `below`'s low 32 bits, so a writer whose xid is below an epoch
/// boundary that `below` is past reads as younger than it.
#[cfg(any(test, feature = "test-util"))]
pub(crate) fn planted_lock_writers_finished_32_sql(relation: &str, below: &str) -> String {
    format!(
        "(case when pg_snapshot_xmin(pg_current_snapshot()) > {below} then true \
               else not exists ( \
                   select 1 from pg_catalog.pg_locks l \
                   join pg_catalog.pg_locks t \
                     on t.locktype = 'transactionid' and t.mode = 'ExclusiveLock' \
                    and t.granted and t.virtualtransaction = l.virtualtransaction \
                   where l.locktype = 'relation' \
                     and l.relation = '{relation}'::regclass \
                     and l.pid is distinct from pg_backend_pid() \
                     and t.transactionid::text::bigint \
                         < {below}::text::bigint % 4294967296) end)"
    )
}

/// Retires every eligible ring slot, each in its own transaction so one
/// slot's outcome (retired, skipped or raced) never blocks another's, then
/// prunes the registry ([`prune_registry`]).
///
/// Returns the ring slots actually retired this pass.
pub async fn retire_drained_segments(client: &mut Client) -> Result<Vec<i16>, StagingError> {
    let candidates: Vec<(i16, String)> = client
        .query_typed(&retire_candidates_sql(), &[])
        .await?
        .into_iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();

    let mut retired = Vec::with_capacity(candidates.len());
    for (slot, rot_xid) in candidates {
        if retire_one(client, slot, &rot_xid).await? {
            retired.push(slot);
        }
    }
    prune_registry(client).await?;
    Ok(retired)
}

/// One slot's retire, after check (a) passed for its rotation `rot_xid`:
/// (c) lock the slot `ACCESS EXCLUSIVE NOWAIT`, then (b) mark it `free` if
/// every row is applied, truncate it, and build its `row_txid` index if it
/// has none ([`super::ring_index`]'s first arm), all in one transaction
/// (docs/staging-and-claiming/06-cleanup-and-reclaim.md#retiring-a-batch).
///
/// **`NOWAIT`.** A held lock (an in-flight reader, or another reclaimer)
/// means skip and retry next pass: a blocking retire would turn a slow
/// drain into a stalled fleet. Lock contention is the one expected failure,
/// told from a genuine error (which propagates) by SQLSTATE
/// `lock_not_available`. The lock is on the slot alone: retire never locks
/// `segment_pointer` or `ring_slots` before it, so it adds no edge to the
/// seal's lock order.
///
/// **(b) after the lock, in its own statement** ([`rows_applied_sql`]).
/// Read Committed takes its snapshot after the lock is granted, and the
/// update re-checks the slot is still `retiring` with the `rot_xid` (a)
/// passed for: a racing reclaimer that freed it first, or freed it and a
/// later rotation made it `retiring` again, leaves nothing to match, and
/// the transaction rolls back without truncating. Until this commits the
/// slot isn't `free`, so no flip can rotate into it.
///
/// Returns whether this call retired the slot.
async fn retire_one(client: &mut Client, slot: i16, rot_xid: &str) -> Result<bool, StagingError> {
    let table = ring_table_name(slot)?;
    let txn = crate::fence::begin(client).await?;
    #[cfg(any(test, feature = "test-util"))]
    super::interleave::pause_at(
        &*txn,
        super::interleave::PausePoint::BeforeRetireLock,
        table,
    )
    .await?;

    if let Err(err) = txn
        .batch_execute(&format!(
            "lock table {table} in access exclusive mode nowait"
        ))
        .await
    {
        if is_lock_not_available(&err) {
            return Ok(false);
        }
        return Err(err.into());
    }
    // A ring slot has no statistics, so (b)'s `exists` arms plan a
    // sequential scan, which would read a large slot whole under the lock
    // that keeps the drain off it.
    txn.batch_execute(ROWS_APPLIED_PLAN_SETTINGS).await?;

    #[allow(unused_mut)]
    let mut b = rows_applied_in_sql("r.slot", table, "r.rot_xid", true);
    // Planted bugs: no (b), (b) without its `xip(S_P)` probe, or (b) taken
    // in the candidate scan (`retire_candidates_sql`). See `crate::plant`.
    #[cfg(any(test, feature = "test-util"))]
    {
        use crate::plant::{Plant, armed, fires};
        if fires(Plant::RetireNoRowsCheck, true) || armed() == Some(Plant::RetireRowsBeforeLock) {
            b = "true".to_string();
        } else if fires(Plant::RetireNoXipArm, true) {
            b = rows_applied_in_sql("r.slot", table, "r.rot_xid", false);
        }
    }
    let freed = txn.execute(&free_sql(&b), &[&slot, &rot_xid]).await?;
    if freed == 0 {
        // Not yet applied, or retired since the candidate scan. Dropping
        // `txn` rolls back: no truncate.
        return Ok(false);
    }

    txn.batch_execute(&format!("truncate {table}")).await?;
    super::ring_index::indexes_after_truncate(&*txn, slot).await?;
    txn.commit().await?;
    Ok(true)
}

/// [`retire_one`]'s statement under its lock: frees slot `$1` if it is
/// still `retiring` with `rot_xid` `$2` (text) and `applied`, its check (b).
fn free_sql(applied: &str) -> String {
    format!(
        "with pfx as materialized ({prefix}) \
         update ring_slots r set state = 'free', rot_xid = null, rotated_at = null, \
             retired_rot_xid = r.rot_xid \
         where r.slot = $1 and r.state = 'retiring' \
           and r.rot_xid = $2::text::xid8 and {applied}",
        prefix = super::page::pending_prefix_sql(),
    )
}

/// The plan [`retire_one`]'s statement for ring slot `slot` gets now, under
/// its pin, as `EXPLAIN (COSTS OFF)` text.
#[cfg(test)]
pub(crate) async fn free_plan(client: &mut Client, slot: i16) -> String {
    let table = ring_table_name(slot).expect("a ring slot");
    let txn = crate::fence::begin(client).await.expect("begin");
    txn.batch_execute(ROWS_APPLIED_PLAN_SETTINGS)
        .await
        .expect("pin");
    let applied = rows_applied_in_sql("r.slot", table, "r.rot_xid", true);
    let plan = txn
        .query(
            &format!("explain (costs off) {}", free_sql(&applied)),
            &[&slot, &"5"],
        )
        .await
        .expect("explain retire's statement")
        .iter()
        .map(|row| row.get::<_, String>(0))
        .collect::<Vec<_>>()
        .join("\n");
    txn.rollback().await.expect("rollback");
    plan
}

/// The writers in progress that hold a lock on sequence `relation`
/// ([`lock_writers_sql`]), as `xid8` text, for a test of what the writer
/// test sees from `client`'s session.
#[cfg(any(test, feature = "internals"))]
pub async fn lock_writers(client: &Client, relation: &str) -> Result<Vec<String>, StagingError> {
    Ok(client
        .query(
            &format!(
                "select w.xid::text from ({}) w order by 1",
                lock_writers_sql(relation)
            ),
            &[],
        )
        .await?
        .into_iter()
        .map(|row| row.get(0))
        .collect())
}

/// Fence pruning (ADR-0002, rule 9): deletes the registry rows below the
/// drained prefix's own row, the newest at or below `P`. That row's fence
/// `S_P` and every row above it are kept: batch `P + 1`'s window and every
/// pending read need `S_P`. Nothing ties a row's deletion to its slot's
/// truncation: a slot holds rows of any batch its writers' commits fell in.
/// The rows are locked in `seg_seq` order, as a page's completion and a
/// restore's response take them, so a prune never deadlocks against either.
async fn prune_registry(client: &Client) -> Result<(), StagingError> {
    crate::fence::execute(
        client,
        &format!(
            "with pfx as materialized ({prefix}), \
             doomed as materialized (select seg_seq from segments \
               where seg_seq < (select base from pfx) order by seg_seq for update) \
             delete from segments where seg_seq in (select seg_seq from doomed)",
            prefix = super::page::pending_prefix_sql(),
        ),
        &[],
    )
    .await?;
    Ok(())
}

/// The highest `seg_seq` at or below which every segment is drained (the
/// *contiguous drained prefix*), and the highest drained `seg_seq`. Segments
/// drain out of order, so the two differ while an older one lags. A retired
/// segment was drained, so the prefix is the segment below the oldest live
/// one that isn't, or the newest segment when none lags (in practice the
/// active one always does).
pub(crate) const DRAINED_PREFIX_SQL: &str = "\
    select coalesce(min(seg_seq) filter (where state <> 'drained') - 1, max(seg_seq)), \
           max(seg_seq) filter (where state = 'drained') \
    from segments";

/// Every ledger table there is, schema-qualified and quoted, with its
/// definition's id and whether a build of the definition stops its GC
/// ([`NOT_BUILDING_SQL`]): a plain 1-1 target's `<target>__ledger` (no), and
/// a 1-1 `JOIN`'s hidden ledgers `R` and each position's `M` (yes;
/// [`crate::defs::join_one_to_one::HiddenTable::every_ledger`], in the catalog schema, as
/// [`hidden_tables_sql`] finds the other hidden tables). A 1-1 target's
/// and a hidden ledger carry the same ordering-state columns, so
/// [`collect_tombstones`] collects them alike.
fn ledger_tables_sql() -> String {
    let names = HiddenTable::every_ledger()
        .iter()
        .map(|table| table.name_sql("d.id"))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "\
    select format('%I.%I', n.nspname, c.relname), d.id, false \
    from transform_definitions d \
    join pg_catalog.pg_namespace n on n.nspname = split_part(d.target_table, '.', 1) \
    join pg_catalog.pg_class c on c.relnamespace = n.oid \
     and c.relname = split_part(d.target_table, '.', 2) || $1 \
    union all \
    select format('%I.%I', n.nspname, c.relname), d.id, true \
    from transform_definitions d \
    join pg_catalog.pg_class c on c.relname in ( \
         {names}) \
     and c.relnamespace = (select relnamespace from pg_catalog.pg_class \
                           where oid = 'transform_definitions'::regclass) \
    join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
    order by 1"
    )
}

/// The most tombstones one GC transaction deletes.
const TOMBSTONE_BATCH: i64 = 5_000;

/// The most GC transactions one pass runs per ledger, so a backlog is worked
/// off over several passes rather than holding one up. While a pass may have
/// left one ([`may_leave_backlog`]), the maintenance loop runs the next pass
/// on its next tick, not a housekeeping interval later.
const TOMBSTONE_BATCHES_PER_PASS: usize = 4;

/// Whether a [`collect_tombstones`] pass that collected `collected`
/// tombstones may have stopped at a ledger's per-pass cap with more left.
/// Below the cap, every ledger it reached ran dry (or was skipped on a lock,
/// a build or a missing index, which waiting out does not change). At or
/// above it, one may not have, so the caller runs another pass soon: with
/// the cap at 20,000 a ledger and passes 5 s apart, collection would top out
/// at 4,000 tombstones a second per ledger, under a delete-heavy write rate.
pub(crate) fn may_leave_backlog(collected: u64) -> bool {
    collected >= TOMBSTONE_BATCH as u64 * TOMBSTONE_BATCHES_PER_PASS as u64
}

/// Deletes the tombstones no change can still need: in every
/// ledger, each `__tombstone` entry whose `__applied_seg` is at or below the
/// contiguous drained prefix `P` ([`DRAINED_PREFIX_SQL`]), and then the
/// group-basis aggregates' zero groups and the `JOIN`s' zero `P` and `M`
/// cells through `P`, and the `JOIN`s' zero `T` groups
/// ([`collect_zero_groups`]).
/// Returns how many of both went.
///
/// **Why it's sound.** A tombstone exists so that an older change to its key,
/// arriving after the delete, is skipped (ADR-0002 I2 and I4); once one is
/// collected, such a change would apply to a fresh entry and bring the row
/// back. None can arrive. Capture is by trigger, so a same-key predecessor
/// of the delete committed before the delete's trigger ran: every snapshot
/// that sees the delete sees it too. A batch is the rows its fence sees and
/// its predecessor's fence doesn't (`seal::fenced_window`), so the
/// predecessor is in the delete's batch or an earlier one, and `applied_seg`
/// is at least the delete's batch (a page writes the highest `seg_seq` it
/// drains, never lowering it). Only a write that leaves an entry a tombstone
/// stamps it, which is enough whatever the entry carried while it was live
/// (`defs::ledger::tombstone_seg_sql`). At or below `P` every batch is drained: the
/// predecessor has already been applied, or skipped. The highest drained
/// segment is not enough, since an older one may still lag (the
/// `early_tombstone_gc` plant).
///
/// A tombstone written by a Re-derive has a `basis` that the collection
/// forgets, so its `applied_seg` must outlast every change the basis saw,
/// not only the batches its writer drained. A Re-derive's read is live: a
/// page draining an old batch can see a later batch's delete. Once that
/// delete is refused (the basis saw it), nothing else would put the
/// tombstone back, and an older change still pending in a batch between
/// the two would apply to a fresh entry and bring the key back. So
/// every Re-derive stamps one past the newest segment its read's snapshot
/// sees (`super::seal::STAMP_SQL`), and every change the snapshot saw is in
/// that segment or an earlier one. A page's Re-derive reads the stamp with
/// its rows (`super::one_to_one_ledger::read_rows`), and a build chunk in
/// its one statement.
///
/// **Against a build.** A 1-1 `JOIN`'s hidden ledgers are skipped while
/// their definition is under a build ([`NOT_BUILDING_SQL`]): its build
/// chunk's insert of `R` entries needs the tombstones written since its
/// read's snapshot. A plain 1-1 target's ledger is collected during its
/// build: its chunks lock their entries before they read, as a page's
/// Re-derive does (see "Against a page").
///
/// **Against a page.** Each batch is a short transaction of its own. It
/// takes the ledger's `ROW EXCLUSIVE` lock `NOWAIT`, so a build or drop of
/// the ledger (or of its definition) makes this pass skip it rather than
/// wait. It skips the entries a page has locked, so it never waits on one,
/// and each delete re-checks its predicate on the row it locks: an entry a
/// page has just revived is no longer a tombstone. A delete that lands
/// between a page's placeholder insert and its lock fails the page's entry
/// lock with a transient error, and the page retries
/// (`one_to_one_ledger::lock_entries`).
pub async fn collect_tombstones(client: &mut Client) -> Result<u64, StagingError> {
    let row = client.query_typed_one(DRAINED_PREFIX_SQL, &[]).await?;
    let prefix: Option<i64> = row.get(0);
    #[cfg_attr(not(any(test, feature = "test-util")), allow(unused_variables))]
    let highest_drained: Option<i64> = row.get(1);
    let Some(through) = prefix else {
        return Ok(0);
    };
    // Planted bug: collect through the highest drained segment, not
    // the contiguous drained prefix. See `crate::plant`.
    #[cfg(any(test, feature = "test-util"))]
    let through = match highest_drained {
        Some(highest)
            if crate::plant::fires(crate::plant::Plant::EarlyTombstoneGc, highest > through) =>
        {
            highest
        }
        _ => through,
    };

    let ledgers: Vec<(String, i64, bool)> = client
        .query_typed(
            &ledger_tables_sql(),
            &[(&crate::defs::ledger::LEDGER_SUFFIX, Type::TEXT)],
        )
        .await?
        .into_iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect();
    let mut collected = 0;
    for (ledger, definition_id, build_stops_gc) in &ledgers {
        let sql = collect_statement(ledger);
        for _ in 0..TOMBSTONE_BATCHES_PER_PASS {
            let txn = crate::fence::begin(client).await?;
            if let Err(err) = txn
                .batch_execute(&format!(
                    "lock table {ledger} in row exclusive mode nowait; {GC_PLAN_SETTINGS}"
                ))
                .await
            {
                if is_lock_not_available(&err) || is_undefined_table(&err) {
                    break;
                }
                return Err(err.into());
            }
            if *build_stops_gc {
                match txn.query_opt(NOT_BUILDING_SQL, &[definition_id]).await {
                    Ok(Some(_)) => {}
                    Ok(None) => break,
                    Err(err) if is_lock_not_available(&err) => break,
                    Err(err) => return Err(err.into()),
                }
            }
            let indexed: bool = txn
                .query_one(
                    TOMBSTONE_INDEX_SQL,
                    &[&ledger.as_str(), &TOMBSTONE_INDEX_PREDICATE],
                )
                .await?
                .get(0);
            if !indexed {
                break;
            }
            let deleted = txn.execute(&sql, &[&through, &TOMBSTONE_BATCH]).await?;
            txn.commit().await?;
            collected += deleted;
            if deleted < TOMBSTONE_BATCH as u64 {
                break;
            }
        }
    }
    collected += collect_zero_groups(client, through).await?;
    Ok(collected)
}

/// Every table holding zero groups: each group-basis aggregate's hidden
/// table (`super::group_basis::hidden_table_name`) and each `JOIN`'s `P`,
/// `M` and `T` (`crate::defs::join::HiddenTable`), schema-qualified and
/// quoted, with the quoted key columns of its zero-group index, or `NULL`
/// while it has none valid, whether it has a basis column (`T` has
/// none), whether it has its extremes' basis (`__xbasis`: an aggregate
/// with `MIN`/`MAX`), its definition's id, and whether it is a plain
/// aggregate's. A `JOIN`'s `J` rows are never collected (ADR-0019).
fn hidden_tables_sql() -> String {
    use crate::defs::join::HiddenTable;
    format!(
        "select format('%I.%I', n.nspname, c.relname), \
                (select string_agg(format('%I', a.attname), ', ' order by k.ord) \
                 from pg_catalog.pg_index i \
                 cross join unnest(i.indkey::int2[]) with ordinality as k(attnum, ord) \
                 join pg_catalog.pg_attribute a \
                   on a.attrelid = i.indrelid and a.attnum = k.attnum \
                 where i.indrelid = c.oid and i.indisvalid and i.indpred is not null), \
                exists (select 1 from pg_catalog.pg_attribute a \
                        where a.attrelid = c.oid and a.attname = '__basis' \
                          and not a.attisdropped), \
                exists (select 1 from pg_catalog.pg_attribute a \
                        where a.attrelid = c.oid and a.attname = '__xbasis' \
                          and not a.attisdropped), \
                d.id, c.relname = {agg} \
         from transform_definitions d \
         join pg_catalog.pg_class c on c.relname in ({agg}, {p}, {m}, {t}) \
          and c.relnamespace = (select relnamespace from pg_catalog.pg_class \
                                where oid = 'transform_definitions'::regclass) \
         join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
         order by d.id, c.relname",
        agg = super::group_basis::hidden_table_name_sql("d.id"),
        p = HiddenTable::FromPartials.name_sql("d.id"),
        m = HiddenTable::JoinedPartials.name_sql("d.id"),
        t = HiddenTable::TargetPartials.name_sql("d.id"),
    )
}

/// Deletes the zero groups of every group-basis aggregate, and the zero
/// cells and groups of every `JOIN`'s `P`, `M` and `T`
/// ([`hidden_tables_sql`]), that no change can still need (ADR-0002 R4):
/// each hidden row whose partials are all zero (`__zero`) and that has no
/// basis, or one whose changes have all drained through the contiguous
/// drained prefix `through` (`super::group_basis`'s `basis_drained_sql`). `T`
/// has no basis, so each of its zero groups goes. Returns how many went. Why
/// that is sound:
/// docs/staging-and-claiming/group-basis.md#zero-groups-r4-rx7.
///
/// Batched as [`collect_tombstones`]' ledgers are: each batch is a short
/// transaction that takes the hidden table's `ROW EXCLUSIVE` lock `NOWAIT`
/// (a drop of the definition makes it skip the table), claims its rows
/// `for update skip locked` in key order, so it never waits on a page or a
/// recompute, and runs under [`GC_PLAN_SETTINGS`], so it walks the partial
/// `where __zero` index and its cost is the zero groups it walks.
///
/// **Against a build.** A plain aggregate under a fresh build or a resume is
/// skipped ([`FRESH_BUILD_PENDING_SQL`]), as a ledger under a build is: the
/// build inserts each group that has no hidden row from its own snapshot
/// (`super::group_basis::rebuild`), which is right only if no row a page
/// applied to is removed between that snapshot and the build's commit.
/// Everything else is collected under a build. A rebuild in place, a
/// recompute and a page lock their groups before their snapshot (R1), so
/// one that loses a group to the GC inserts it afresh and writes its own
/// basis. A `JOIN` build holds its keyed cells by `J` alone, so the GC may
/// delete one under its write, which then inserts the cell afresh with its
/// basis (`super::group_basis`'s `join_build_sql`).
async fn collect_zero_groups(client: &mut Client, through: i64) -> Result<u64, StagingError> {
    let tables: Vec<ZeroGroupTable> = client
        .query(&hidden_tables_sql(), &[])
        .await?
        .into_iter()
        .map(|row| ZeroGroupTable {
            hidden: row.get(0),
            group_cols: row.get(1),
            basis: row.get(2),
            xbasis: row.get(3),
            definition_id: row.get(4),
            aggregate: row.get(5),
        })
        .collect();
    let mut collected = 0;
    for table in &tables {
        let ZeroGroupTable {
            hidden,
            group_cols,
            basis,
            xbasis,
            ..
        } = table;
        let Some(group_cols) = group_cols else {
            continue;
        };
        let sql = super::group_basis::collect_zero_groups_sql(hidden, group_cols, *basis, *xbasis);
        for _ in 0..TOMBSTONE_BATCHES_PER_PASS {
            let txn = crate::fence::begin(client).await?;
            if let Err(err) = txn
                .batch_execute(&format!(
                    "lock table {hidden} in row exclusive mode nowait; {GC_PLAN_SETTINGS}"
                ))
                .await
            {
                if is_lock_not_available(&err) || is_undefined_table(&err) {
                    break;
                }
                return Err(err.into());
            }
            if table.aggregate {
                match txn
                    .execute(DEFINITION_KEY_SHARE_SQL, &[&table.definition_id])
                    .await
                {
                    Ok(_) => {}
                    Err(err) if is_lock_not_available(&err) => break,
                    Err(err) => return Err(err.into()),
                }
                let building: bool = txn
                    .query_one(
                        FRESH_BUILD_PENDING_SQL,
                        &[&table.definition_id, &crate::defs::chunk_queue::KIND_PLAN],
                    )
                    .await?
                    .get(0);
                // Planted bug: collect under a fresh build. See `crate::plant`.
                #[cfg(any(test, feature = "test-util"))]
                let building =
                    building && !crate::plant::fires(crate::plant::Plant::GbGcIgnoresBuild, true);
                if building {
                    break;
                }
            }
            // Planted bug: collect every zero group, whatever its
            // basis and stamp. See `crate::plant`.
            #[cfg(any(test, feature = "test-util"))]
            if *basis && crate::plant::visit(crate::plant::Plant::GbEarlyZeroGc) {
                let row = txn
                    .query_one(
                        &planted_collect_every_zero_group_sql(hidden, group_cols),
                        &[&TOMBSTONE_BATCH, &through],
                    )
                    .await?;
                let (deleted, early): (i64, i64) = (row.get(0), row.get(1));
                crate::plant::fires(crate::plant::Plant::GbEarlyZeroGc, early > 0);
                txn.commit().await?;
                collected += deleted as u64;
                if deleted < TOMBSTONE_BATCH {
                    break;
                }
                continue;
            }
            let deleted = if *basis {
                txn.execute(&sql, &[&TOMBSTONE_BATCH, &through]).await?
            } else {
                txn.execute(&sql, &[&TOMBSTONE_BATCH]).await?
            };
            txn.commit().await?;
            collected += deleted;
            if deleted < TOMBSTONE_BATCH as u64 {
                break;
            }
        }
    }
    Ok(collected)
}

/// A table [`collect_zero_groups`] reads, a row of [`hidden_tables_sql`].
struct ZeroGroupTable {
    hidden: String,
    group_cols: Option<String>,
    basis: bool,
    xbasis: bool,
    definition_id: i64,
    aggregate: bool,
}

/// Planted bug `gb_early_zero_gc` (`crate::plant`): one zero-group GC
/// batch on `hidden` that deletes up to `$1` zero groups whatever their basis
/// and stamp, returning how many it deleted and how many of those the real
/// rule keeps (a basis whose stamp is missing or above `$2`).
#[cfg(any(test, feature = "test-util"))]
fn planted_collect_every_zero_group_sql(hidden: &str, group_cols: &str) -> String {
    format!(
        "with d as ( \
             delete from {hidden} where ctid = any(array( \
                 select ctid from {hidden} where __zero \
                 order by {group_cols} limit $1 for update skip locked)) \
             returning __basis is not null and coalesce(__stamp > $2, true) as early \
         ) \
         select count(*), count(*) filter (where early) from d"
    )
}

/// The plan of one zero-group GC batch's statement on the hidden table
/// `hidden` (schema-qualified and quoted) through `through`, as `explain`'s
/// text, under the settings a batch runs it with. For tests of the plan's
/// shape. It deletes nothing.
#[cfg(any(test, feature = "internals"))]
pub async fn explain_collect_zero_groups(
    client: &mut Client,
    hidden: &str,
    through: i64,
) -> Result<String, StagingError> {
    let tables = client.query(&hidden_tables_sql(), &[]).await?;
    let row = tables.iter().find(|row| row.get::<_, String>(0) == hidden);
    let group_cols: String = row
        .and_then(|row| row.get::<_, Option<String>>(1))
        .unwrap_or_default();
    let basis = row.is_none_or(|row| row.get::<_, bool>(2));
    let xbasis = row.is_some_and(|row| row.get::<_, bool>(3));
    let sql = format!(
        "explain {}",
        super::group_basis::collect_zero_groups_sql(hidden, &group_cols, basis, xbasis)
    );
    let txn = crate::fence::begin(client).await?;
    txn.batch_execute(GC_PLAN_SETTINGS).await?;
    let rows = if basis {
        txn.query(&sql, &[&TOMBSTONE_BATCH, &through]).await?
    } else {
        txn.query(&sql, &[&TOMBSTONE_BATCH]).await?
    };
    txn.rollback().await?;
    Ok(rows
        .iter()
        .map(|row| row.get::<_, String>(0))
        .collect::<Vec<_>>()
        .join("\n"))
}

/// Locks definition `$1`'s row `for key share`, without waiting, and
/// returns it unless the definition is under a build: `backfilling`, or
/// with a Re-derive build a pause or a quarantine froze (`build` set). A
/// GC batch collects nothing from a ledger this returns no row for,
/// and holds the lock until it commits.
///
/// **Why.** A 1-1 `JOIN`'s build chunk inserts the `R` entries of rows that
/// have none from a read in the same statement
/// (`super::join_one_to_one::build`'s `insert_from_read`), whose snapshot
/// is taken before the insert's uniqueness check. That is right only if no
/// Apply has written the key since the snapshot. A tombstone a page wrote
/// since then, and collected before the check, would let the insert write
/// a deleted row live, and nothing would retract it.
///
/// A plain 1-1 target's ledger is never checked here: its build chunk, its
/// field build's chunk and its sweep lock their entries before they read
/// (`super::one_to_one_ledger::lock_entries`, then one statement that takes
/// the snapshot), as a page's Re-derive does beside the GC. A tombstone
/// collected before the lock gets a fresh placeholder and the snapshot sees
/// the delete; one collected between the placeholder insert and the
/// `for update` fails the lock with a transient
/// `ApplyError::LedgerEntryCollected`.
///
/// **Why the lock makes the skip enough.** A build starts by taking the
/// definition's row `for update` (`super::build`'s `start`), which waits
/// for a batch holding this lock, and a chunk's snapshot comes after the
/// start commits. So a batch that collects either committed before the
/// start, and every tombstone it collected predates every chunk's
/// snapshot, or ran its check after the start committed, and skipped. A
/// build is over only once its last chunk has committed: `try_complete`
/// needs every chunk done, and a resume waits on every chunk a worker
/// still holds (`super::quarantine::resume_transform`).
///
/// A build's start doesn't wait long: one batch is a few milliseconds. The
/// tombstones of deletes applied during a build wait for its end, which
/// bounds them by the write rate times the build's length. `nowait`, so a
/// batch skips a definition another transaction holds `for update` rather
/// than queue on it.
const NOT_BUILDING_SQL: &str = "\
    select 1 from transform_definitions \
    where id = $1 and status <> 'backfilling' and build is null \
    for key share nowait";

/// Locks definition `$1`'s row `for key share`, without waiting: a plain
/// aggregate's zero-group GC batch ([`collect_zero_groups`]) holds it until
/// it commits, then reads [`FRESH_BUILD_PENDING_SQL`].
const DEFINITION_KEY_SHARE_SQL: &str = "\
    select 1 from transform_definitions where id = $1 for key share nowait";

/// [`NOT_BUILDING_SQL`] for a plain aggregate's zero groups
/// ([`collect_zero_groups`]): whether definition `$1`'s plan job (`$2`,
/// `chunk_queue::KIND_PLAN`) is pending, which is a fresh build or a
/// resume. A rebuild in place runs as a sweep job alone
/// (`super::build::start_rebuilds`).
///
/// **Why the lock makes the skip enough.** A build's start inserts the plan
/// job in the transaction that takes the definition's row `for update`
/// (`super::build`'s `start`), and the job marks itself done in the
/// transaction of its write. This runs after [`DEFINITION_KEY_SHARE_SQL`],
/// in a snapshot of its own, so a batch either holds the lock before the
/// start takes it, and commits before the write's first snapshot, or sees
/// the start's job and skips until the write's commit. One statement that
/// locked and checked would read the job in the snapshot it took before
/// the lock: a start committing between the two leaves the row's own
/// columns to recheck, not the job.
const FRESH_BUILD_PENDING_SQL: &str = "\
    select exists (select 1 from backfill_chunks \
                   where definition_id = $1 and kind = $2 and not done)";

/// The plan settings a GC batch's statement runs under: no
/// sequential scan and no bitmap scan, so the batch walks the ledger's
/// partial `where __tombstone` index and stops at its `limit`. Its cost is
/// then the tombstones it walks, not the ledger's size.
///
/// Left to itself, the planner seq-scans the ledger whenever it expects many
/// tombstones at or below the prefix: a scan that stops at the batch's
/// `limit` looks cheap. A ledger a build has just filled has no column
/// statistics until `analyze` reaches it, and the planner's defaults then
/// put a sixth of the ledger there (a half for `__tombstone`, a third for
/// `__applied_seg <= $1`). An `analyze` right after a burst of deletes
/// misleads it the same way. That scan reads the whole ledger to find the
/// few tombstones there are: measured at 100M entries (28.6 GB), a 33 s
/// transaction holding `xmin` back for every table, against 65 ms at most
/// under these settings. A bitmap scan would build the bitmap of every
/// collectable tombstone before the `limit` applies.
///
/// The index scan keeps the per-row re-check: the inner select locks its
/// rows, so the planner keeps the index's predicate as a filter for
/// read committed's re-check of a row updated under it.
///
/// The planner can only keep to that plan while the index exists, so a
/// batch first checks it does ([`TOMBSTONE_INDEX_SQL`]). The settings are
/// `set local`, and only that check and the statement run in the batch's
/// transaction, which commits right after the statement, or rolls back
/// when the lock, the check or the statement stops it. Nothing else plans
/// under them.
const GC_PLAN_SETTINGS: &str = "set local enable_seqscan = off; set local enable_bitmapscan = off";

/// Whether the ledger `$1` has its partial tombstone index (the one whose
/// predicate is `$2`, [`TOMBSTONE_INDEX_PREDICATE`]), valid. An aggregate
/// build drops a ledger's indexes for its load and builds them again in a
/// later transaction (`defs::backfill`'s `load_emptied_ledger`). Between
/// the two, the batch's only plan would be a sequential scan of the
/// just-loaded ledger, so it skips the ledger instead. The batch holds the
/// ledger's `ROW EXCLUSIVE` lock when it asks, which conflicts with both
/// `drop index` and `create index`, so the answer holds until it commits.
const TOMBSTONE_INDEX_SQL: &str = "\
    select exists ( \
        select 1 from pg_catalog.pg_index \
        where indrelid = $1::text::regclass and indisvalid \
          and pg_catalog.pg_get_expr(indpred, indrelid) = $2)";

/// The predicate of a ledger's tombstone index, as `pg_get_expr` prints it
/// (`defs::ledger`'s DDL for both kinds of ledger).
const TOMBSTONE_INDEX_PREDICATE: &str = crate::defs::ledger::TOMBSTONE_COLUMN;

/// One GC batch's statement on `ledger`: deletes up to `$2` tombstones
/// whose `applied_seg` is at or below `$1`. Run under [`GC_PLAN_SETTINGS`].
fn collect_statement(ledger: &str) -> String {
    let tombstone = quote_ident(crate::defs::ledger::TOMBSTONE_COLUMN);
    let seg = quote_ident(crate::defs::ledger::APPLIED_SEG_COLUMN);
    format!(
        "delete from {ledger} where ctid = any(array( \
             select ctid from {ledger} where {tombstone} and {seg} <= $1 \
             limit $2 for update skip locked))"
    )
}

/// The plan of one GC batch's statement on `ledger` (schema-qualified and
/// quoted) through `through`, as `explain`'s text, under the settings a
/// batch runs it with. For tests of the plan's shape. It deletes nothing.
#[cfg(any(test, feature = "internals"))]
pub async fn explain_collect(
    client: &mut Client,
    ledger: &str,
    through: i64,
) -> Result<String, StagingError> {
    let txn = crate::fence::begin(client).await?;
    txn.batch_execute(GC_PLAN_SETTINGS).await?;
    let rows = txn
        .query(
            &format!("explain {}", collect_statement(ledger)),
            &[&through, &TOMBSTONE_BATCH],
        )
        .await?;
    txn.rollback().await?;
    Ok(rows
        .iter()
        .map(|row| row.get::<_, String>(0))
        .collect::<Vec<_>>()
        .join("\n"))
}

fn is_undefined_table(err: &tokio_postgres::Error) -> bool {
    err.code() == Some(&tokio_postgres::error::SqlState::UNDEFINED_TABLE)
}

fn is_lock_not_available(err: &tokio_postgres::Error) -> bool {
    matches!(
        err.code(),
        Some(code) if *code == tokio_postgres::error::SqlState::LOCK_NOT_AVAILABLE
    )
}

#[cfg(test)]
mod ledger_tables_tests {
    use super::ledger_tables_sql;

    /// The 1-1 `JOIN` arm names its hidden ledgers, `R` and the `M` of
    /// every position up to the cap, by `HiddenTable::name_sql`, which
    /// renders them as the catalog creates them.
    #[test]
    fn ledger_tables_sql_names_the_hidden_ledgers() {
        assert!(
            ledger_tables_sql().contains(
                "c.relname in ( ('join1_' || d.id || '_r'), ('join1_' || d.id || '_m'), \
             ('join1_' || d.id || '_m2'), ('join1_' || d.id || '_m3'), \
             ('join1_' || d.id || '_m4')) \
             and c.relnamespace"
            ),
            "{}",
            ledger_tables_sql()
        );
    }
}
