//! The ring line `status` reports: the staging ring's bytes, the age of its
//! oldest undrained change, and a backlog warning that names its likely
//! cause (`docs/status-reference.md#ring`): the drain, or reclaim holding
//! rotation back.
//!
//! The age is the registry's, as the `ring_oldest_undrained_age_seconds` gauge
//! reads it ([`oldest_undrained_age_sql`]): a held rotation or an open ring
//! writer leaves old rows in a slot without the drain being behind.
//!
//! One statement reads it from the database, so it is right while no Trellis
//! process runs, and it stays cheap on a ring of any size: the bytes are
//! `pg_total_relation_size` of each slot, the reclaim age is the slot
//! table's, and the tables are read from at most [`TABLE_ROWS`] rows of each
//! slot, never from a scan of one. Those are rows the drained prefix's fence
//! doesn't show ([`shown_by_prefix_sql`]), found through the slot's
//! `row_txid` index, so a slot whose first pages are drained batches' rows
//! (a held rotation) still names the batch to drain. The tables named are
//! those of the oldest of those rows still pending
//! ([`ring_row_pending_sql`]), so a bucket that already drained is not named.
//!
//! The statement runs under a short `lock_timeout` ([`LOCK_WAIT`]): a slot
//! held `ACCESS EXCLUSIVE` (retire's truncate, an operator's `VACUUM FULL`,
//! or one queued behind a dump) makes the read fail fast rather than hold
//! `status` for the call's whole budget.
//!
//! The warning is report-only: nothing reads it but `status` and
//! `self_check`. [`warning`] decides it from the reading alone; a
//! `ReclaimWaiting` then names what holds the slot ([`holders`]).

use std::time::Duration;

use tokio_postgres::Client;
use tokio_postgres::types::Type;

use super::append::RING_SIZE;
use super::converge::per_ring_table;
use super::error::StagingError;
use super::page::{
    PendingFence, pending_prefix_sql, ring_pending_range_sql, ring_row_pending_sql,
    shown_by_prefix_sql,
};
use super::ring_gauges::{NEWEST_FENCE_CTE, oldest_undrained_age_sql};
use super::session::{OWNER_LEADS_SQL, producer_singleton_lock_key};

/// The default [`crate::TrellisOptions::ring_warn_bytes`]: 1 GiB.
pub const DEFAULT_RING_WARN_BYTES: u64 = 1 << 30;

/// The age of the oldest undrained batch past which the ring warns,
/// whatever its size.
pub(crate) const AGE_HINT: Duration = Duration::from_secs(300);

/// The most rows of an undrained slot its tables are read from.
const TABLE_ROWS: u32 = 1000;

/// How long the read waits for a lock on a ring slot before it fails.
const LOCK_WAIT: Duration = Duration::from_secs(1);

/// The staging ring as `status` reads it: its size, how long its oldest
/// undrained change has waited, and a warning when either is high.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RingStatus {
    /// The ring's size on disk: `pg_total_relation_size` (heap, index and
    /// TOAST) of every ring slot, drained segments awaiting retirement
    /// included.
    pub bytes: u64,
    /// How long the oldest batch not fully drained has waited, as the
    /// `ring_oldest_undrained_age_seconds` gauge reads it from the segment
    /// registry. `None` when nothing is waiting.
    pub oldest_undrained_age: Option<Duration>,
    /// The pending 1-1 JOIN fan-out markers of every transform
    /// ([`DefinitionStatus::pending_fan_out`](crate::DefinitionStatus::pending_fan_out)
    /// per transform), which the ring's age doesn't show. `None` when none
    /// are pending.
    pub pending_fan_out: Option<super::fan_out_status::PendingFanOut>,
    /// The bound [`Self::bytes`] is checked against
    /// ([`crate::TrellisOptions::ring_warn_bytes`]); `0` checks none.
    pub warn_bytes: u64,
    /// Set when the ring is over [`Self::warn_bytes`], its oldest undrained
    /// batch has waited more than 5 minutes, or rotation waits on a slot
    /// unreclaimed for more than 5 minutes. Report-only: nothing is paused, dropped or
    /// slowed.
    pub warning: Option<RingWarning>,
}

/// Why the ring is large or old, as far as the reading tells
/// ([`RingStatus::warning`]).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum RingWarning {
    /// The oldest undrained batch has waited more than 5 minutes: the drain
    /// is behind, no drain worker or staging worker runs, or a page is stuck
    /// (see [`crate::DefinitionStatus::drain_failure`]).
    DrainBehind {
        /// The qualified source tables of the oldest changes still pending,
        /// read from at most 1000 undrained rows of each slot.
        tables: Vec<String>,
    },
    /// No batch has waited 5 minutes, a staging worker runs, and rotation
    /// is deferred behind a ring slot that has waited more than 5 minutes to
    /// be reclaimed. The active slot grows meanwhile. What holds the slot is
    /// read with the warning; both lists empty means it let go since.
    ReclaimWaiting {
        /// One line per ring writer open since before the slot rotated,
        /// oldest first: its pid (or prepared transaction gid), backend
        /// type, `application_name`, full transaction id (`xid8`), how long
        /// it has been open, and the start of its query. A role without
        /// `pg_read_all_stats` sees another role's pid and xid but not its
        /// query or start.
        writers: Vec<String>,
        /// One line per other session holding or queued for a lock on the
        /// slot's table (a dump, a build), as in
        /// [`crate::CaptureWait::blockers`]. A writer listed above is not
        /// repeated here.
        lockers: Vec<String>,
    },
    /// The ring is over its bound and no batch has waited 5 minutes: capture is
    /// outrunning the drain, a large write just landed, or a stall began less
    /// than 5 minutes ago.
    OverBound,
}

/// What one read found, before the warning is decided.
#[derive(Debug, Clone, PartialEq, Default)]
pub(crate) struct Reading {
    pub(crate) bytes: u64,
    /// The oldest undrained batch's age and the source tables of the
    /// oldest changes still pending.
    pub(crate) oldest: Option<(Duration, Vec<String>)>,
    /// How long the oldest `retiring` slot has waited to be reclaimed, as
    /// the `ring_reclaim_age_seconds` gauge reads it.
    pub(crate) reclaim_age: Option<Duration>,
    /// Whether rotation is deferred: the active slot holds a row and the
    /// next slot isn't retired yet ([`super::seal::rotate_if_due`]).
    pub(crate) rotation_deferred: bool,
    /// The slot rotation would move to next: the one it waits on.
    pub(crate) next_slot: i16,
    /// Whether a staging worker of the owner's version leads
    /// ([`super::session::owner_leads`]): with none, nothing seals or
    /// reclaims, whatever holds the slots.
    pub(crate) staging_leads: bool,
}

/// The warning a reading gives under bound `warn_bytes` (`0`: no bound).
///
/// An old change is the drain's: a seal waits on no reclaim, so nothing but a
/// slow drain, or no staging worker, leaves one waiting. With none, rotation
/// deferred behind a slot reclaim has held for 5 minutes, under a leading
/// staging worker, is reclaim's: a dump or an old ring writer holds the slot.
/// Rotation not due (an idle active slot, as after a restore) or a slot
/// with no leader to retire it says nothing. A large ring of young changes
/// says nothing about either.
pub(crate) fn warning(reading: &Reading, warn_bytes: u64) -> Option<RingWarning> {
    let old = reading.oldest.as_ref().filter(|(age, _)| *age > AGE_HINT);
    let over = warn_bytes > 0 && reading.bytes > warn_bytes;
    let reclaim_waits = reading.staging_leads
        && reading.rotation_deferred
        && reading.reclaim_age.is_some_and(|age| age > AGE_HINT);
    match old {
        Some((_, tables)) => Some(RingWarning::DrainBehind {
            tables: tables.clone(),
        }),
        None if reclaim_waits => Some(RingWarning::ReclaimWaiting {
            writers: Vec::new(),
            lockers: Vec::new(),
        }),
        None if over => Some(RingWarning::OverBound),
        None => None,
    }
}

/// The statement: one row per ring slot (its bytes, the age of its oldest
/// undrained row read, the tables of its oldest pending changes, its number and
/// whether it holds a row), each with the pointer's slot, whether the next
/// slot is taken, [`Reading::reclaim_age`], [`Reading::staging_leads`] and
/// the oldest undrained batch's age.
/// `$1` is the instance's [`producer_singleton_lock_key`].
fn sql(fence: &PendingFence) -> String {
    let slots = per_ring_table("\n union all\n", |slot, table| {
        // The tables are those of the oldest rows read still pending,
        // falling back to the oldest rows' when none of them is.
        format!(
            "select pg_total_relation_size('{table}'::regclass)::bigint as bytes, \
                    extract(epoch from now() - o.at)::float8 as age, o.tables, \
                    {slot}::int2 as slot, exists (select 1 from {table}) as holds_row \
             from (select exists (select 1 from {table} r cross join pfx \
                                  where {range} and not {shown}) as undrained) u \
             cross join lateral ( \
                 select min(w.oldest) as at, \
                        coalesce( \
                            array_agg(distinct w.src_table order by w.src_table) \
                                filter (where w.pending and w.appended_at = w.oldest_pending), \
                            array_agg(distinct w.src_table order by w.src_table) \
                                filter (where w.appended_at = w.oldest)) as tables \
                 from (select v.*, min(v.appended_at) over () as oldest, \
                              min(v.appended_at) filter (where v.pending) over () \
                                  as oldest_pending \
                       from (select r.appended_at, r.src_table, {pending} as pending \
                             from (select r.* from {table} r cross join pfx \
                                   where u.undrained and {range} and not {shown} \
                                   limit {TABLE_ROWS}) r \
                             cross join pfx) v) w) o",
            range = ring_pending_range_sql(slot, None, fence),
            shown = shown_by_prefix_sql(slot, "r"),
            pending = ring_row_pending_sql(slot, None),
        )
    });
    let prefix = pending_prefix_sql();
    let age = oldest_undrained_age_sql();
    format!(
        "with pfx as materialized ({prefix}), {NEWEST_FENCE_CTE} \
         select r.bytes, r.age, r.tables, r.slot, r.holds_row, \
                (select ring_slot from segment_pointer), \
                exists (select 1 from segment_pointer a \
                        join ring_slots n on n.slot = (a.ring_slot + 1) % {RING_SIZE} \
                        where n.state <> 'free'), \
                (select extract(epoch from now() - min(k.rotated_at))::float8 \
                 from ring_slots k where k.state = 'retiring'), \
                {OWNER_LEADS_SQL}, {age} \
         from ({slots}) r"
    )
}

/// Reads the ring of the instance in `schema`, checked against `warn_bytes`.
pub(crate) async fn read(
    client: &mut Client,
    schema: &str,
    warn_bytes: u64,
) -> Result<RingStatus, StagingError> {
    let reading = read_reading(client, schema).await?;
    let mut warning = warning(&reading, warn_bytes);
    if let Some(RingWarning::ReclaimWaiting { writers, lockers }) = &mut warning {
        (*writers, *lockers) = holders(client, reading.next_slot).await?;
    }
    let pending_fan_out = super::fan_out_status::all(&*client).await?;
    Ok(RingStatus {
        bytes: reading.bytes,
        oldest_undrained_age: reading.oldest.as_ref().map(|(age, _)| *age),
        pending_fan_out,
        warn_bytes,
        warning,
    })
}

/// What holds ring slot `slot` from retire, one line each: the ring writers
/// open below its `rot_xid`, and the other sessions holding or queued for a
/// lock on its table, less those writers. Read outside a transaction, so the
/// writer test's snapshot sees every writer below `rot_xid`. Nothing once
/// the slot is no longer `retiring`: a rotation since the reading made it
/// the active slot, whose lockers are live ring writers, not holders.
async fn holders(client: &Client, slot: i16) -> Result<(Vec<String>, Vec<String>), StagingError> {
    let retiring: bool = client
        .query_one(
            "select exists (select 1 from ring_slots where slot = $1 and state = 'retiring')",
            &[&slot],
        )
        .await?
        .get(0);
    if !retiring {
        return Ok((Vec::new(), Vec::new()));
    }
    let writers = super::retire::ring_writers_below(client, slot).await?;
    let table = super::append::ring_table_name(slot)?;
    let at: std::time::SystemTime = client
        .query_one("select pg_catalog.clock_timestamp()", &[])
        .await?
        .get(0);
    let lockers = crate::capture::install::table_lockers(client, table)
        .await?
        .into_iter()
        .filter(|locker| {
            !writers.iter().any(|writer| {
                (locker.pid.is_some() && locker.pid == writer.pid)
                    || (locker.prepared_gid.is_some() && locker.prepared_gid == writer.prepared_gid)
            })
        })
        .map(|locker| locker.describe(at))
        .collect();
    Ok((
        writers.iter().map(|writer| writer.describe()).collect(),
        lockers,
    ))
}

async fn read_reading(client: &mut Client, schema: &str) -> Result<Reading, StagingError> {
    let txn = crate::fence::build(client).read_only(true).start().await?;
    crate::locks::set_local_lock_timeout(&*txn, LOCK_WAIT).await?;
    let key = producer_singleton_lock_key(schema);
    let fence = PendingFence::read(&*txn).await?;
    let rows = txn.query_typed(&sql(&fence), &[(&key, Type::INT8)]).await?;
    txn.commit().await?;
    let mut reading = Reading::default();
    let mut tables: Option<(f64, Vec<String>)> = None;
    let mut registry_age: Option<f64> = None;
    for row in &rows {
        reading.bytes += row.get::<_, i64>(0).max(0) as u64;
        let (slot, holds_row, active_slot): (i16, bool, i16) = (row.get(3), row.get(4), row.get(5));
        let next_taken: bool = row.get(6);
        if slot == active_slot {
            reading.rotation_deferred = holds_row && next_taken;
        }
        reading.next_slot = (active_slot + 1) % RING_SIZE;
        reading.reclaim_age = row
            .get::<_, Option<f64>>(7)
            .map(|age| Duration::from_secs_f64(age.max(0.0)));
        reading.staging_leads = row.get(8);
        registry_age = row.get(9);
        // The tables are those of the slot whose undrained rows are oldest.
        if let Some(at) = row.get::<_, Option<f64>>(1)
            && tables.as_ref().is_none_or(|(seen, _)| at > *seen)
        {
            tables = Some((at, row.get::<_, Option<Vec<String>>>(2).unwrap_or_default()));
        }
    }
    reading.oldest = registry_age.map(|age: f64| {
        (
            Duration::from_secs_f64(age.max(0.0)),
            tables.map(|(_, tables)| tables).unwrap_or_default(),
        )
    });
    Ok(reading)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::DEFAULT_SCHEMA as SCHEMA;

    const MIN: Duration = Duration::from_secs(60);

    /// A reading of `bytes` with its oldest change `age` old, and rotation
    /// deferred (or not) behind a slot reclaim has held for `reclaim`.
    fn reading(
        bytes: u64,
        age: Option<Duration>,
        reclaim: Option<Duration>,
        rotation_deferred: bool,
    ) -> Reading {
        Reading {
            bytes,
            oldest: age.map(|age| (age, vec!["public.orders".to_string()])),
            reclaim_age: reclaim,
            rotation_deferred,
            next_slot: 1,
            staging_leads: true,
        }
    }

    fn reclaim_waiting() -> Option<RingWarning> {
        Some(RingWarning::ReclaimWaiting {
            writers: Vec::new(),
            lockers: Vec::new(),
        })
    }

    fn drain_behind() -> Option<RingWarning> {
        Some(RingWarning::DrainBehind {
            tables: vec!["public.orders".to_string()],
        })
    }

    #[test]
    fn a_young_ring_under_its_bound_warns_of_nothing() {
        assert_eq!(warning(&reading(100, Some(MIN), None, false), 1000), None);
        assert_eq!(warning(&reading(100, None, Some(MIN), true), 1000), None);
    }

    #[test]
    fn a_ring_over_its_bound_with_young_changes_is_over_bound() {
        assert_eq!(
            warning(&reading(2000, Some(MIN), None, false), 1000),
            Some(RingWarning::OverBound)
        );
        // Rotation deferred behind a slot held for a moment: a dump that
        // just started.
        assert_eq!(
            warning(&reading(2000, None, Some(MIN), true), 1000),
            Some(RingWarning::OverBound)
        );
        // At the bound is not over it.
        assert_eq!(warning(&reading(1000, Some(MIN), None, false), 1000), None);
    }

    #[test]
    fn a_zero_bound_checks_no_size_and_keeps_the_age_hint() {
        assert_eq!(warning(&reading(u64::MAX, Some(MIN), None, false), 0), None);
        assert_eq!(
            warning(&reading(u64::MAX, Some(10 * MIN), None, false), 0),
            drain_behind()
        );
    }

    #[test]
    fn an_old_change_is_the_drains_whatever_reclaim_holds() {
        assert_eq!(
            warning(&reading(2000, Some(10 * MIN), Some(10 * MIN), true), 1000),
            drain_behind()
        );
        assert_eq!(
            warning(&reading(100, Some(10 * MIN), None, false), 1000),
            drain_behind()
        );
    }

    #[test]
    fn rotation_deferred_behind_a_slot_held_past_five_minutes_waits_on_reclaim() {
        assert_eq!(
            warning(&reading(2000, None, Some(10 * MIN), true), 1000),
            reclaim_waiting()
        );
        assert_eq!(
            warning(&reading(100, Some(MIN), Some(10 * MIN), true), 0),
            reclaim_waiting()
        );
        // Held exactly 5 minutes is not past them.
        assert_eq!(warning(&reading(100, None, Some(AGE_HINT), true), 0), None);
    }

    /// A slot held long while rotation isn't deferred (the next slot free,
    /// or an idle active slot, as after a restore) holds nothing back.
    #[test]
    fn a_held_slot_with_rotation_not_deferred_warns_of_nothing() {
        assert_eq!(
            warning(&reading(100, None, Some(10 * MIN), false), 1000),
            None
        );
    }

    #[test]
    fn a_held_slot_with_no_staging_worker_warns_of_nothing() {
        let mut parked = reading(100, None, Some(10 * MIN), true);
        parked.staging_leads = false;
        assert_eq!(warning(&parked, 1000), None);
    }

    #[test]
    fn the_age_hint_is_past_five_minutes_not_at_them() {
        assert_eq!(warning(&reading(0, Some(AGE_HINT), None, false), 0), None);
        assert_eq!(
            warning(
                &reading(0, Some(AGE_HINT + Duration::from_secs(1)), None, false),
                0
            ),
            drain_behind()
        );
    }

    /// Ring rows of `table` in slot `slot`, `age` old.
    async fn seed(conn: &tokio_postgres::Client, slot: u8, table: &str, rows: u32, age: &str) {
        conn.batch_execute(&format!(
            "insert into seg_{slot} (src_table, key, op, new_image, appended_at) \
             select '{table}', lpad(i::text, 12, '0'), 'insert', \
                    jsonb_build_object('id', i, 'pad', repeat('x', 100)), \
                    now() - interval '{age}' \
             from generate_series(1, {rows}) i"
        ))
        .await
        .expect("seed the slot");
    }

    async fn ring_size(conn: &tokio_postgres::Client) -> u64 {
        let size: i64 = conn
            .query_one(
                "select sum(pg_total_relation_size(c))::bigint \
                 from unnest(array['seg_0', 'seg_1', 'seg_2', 'seg_3']::regclass[]) c",
                &[],
            )
            .await
            .expect("size")
            .get(0);
        size as u64
    }

    fn age_of(status: &RingStatus) -> Duration {
        status.oldest_undrained_age.expect("an undrained change")
    }

    fn near(age: Duration, expected: Duration) -> bool {
        age >= expected && age < expected + MIN
    }

    /// A session standing in for the staging worker: it holds the instance's
    /// lock under a registry row of the owner's version, as a leader does,
    /// until it unlocks or its session ends.
    async fn lead(leader: &tokio_postgres::Client) {
        let version = env!("CARGO_PKG_VERSION");
        leader
            .batch_execute(&format!(
                "update trellis_instance set attached_version = '{version}'; \
                 insert into worker_registry (worker_id, registered_at, last_seen, version, \
                                              staging, drain, standby, staging_pid) \
                 values ('leader', now(), now(), '{version}', true, true, false, \
                         pg_backend_pid()); \
                 select pg_advisory_lock({})",
                producer_singleton_lock_key(SCHEMA)
            ))
            .await
            .expect("lead");
        assert!(
            super::super::session::owner_leads(leader, SCHEMA)
                .await
                .expect("owner_leads"),
            "the stand-in leads"
        );
    }

    /// The ring parked as a dump leaves it: segments 2, 3 and 4 drained in
    /// slots 1 to 3, which went `retiring` 10 minutes ago, and segment 5,
    /// untagged and drained, over the active slot 0's rows, so nothing is
    /// left to drain and rotation is deferred behind slot 1.
    async fn park(conn: &tokio_postgres::Client) {
        conn.batch_execute(
            "delete from segments; \
             insert into segments (seg_seq, ring_slot, state) \
             values (2, 1, 'drained'), (3, 2, 'drained'), (4, 3, 'drained'), \
                    (5, null, 'drained'), (6, null, 'active'); \
             update ring_slots set state = 'retiring', rot_xid = pg_current_xact_id(), \
                                   rotated_at = now() - interval '10 minutes' \
             where slot <> 0",
        )
        .await
        .expect("segments");
        for slot in 1..4 {
            seed(conn, slot, "public.old", 100, "2 hours").await;
        }
        seed(conn, 0, "public.orders", 100, "1 minute").await;
        // The drained batches' fences show their rows, as their seals' did.
        conn.batch_execute(
            "update segments set fence_snapshot = pg_current_snapshot() where state = 'drained'",
        )
        .await
        .expect("fence the drained batches");
    }

    /// A migrated ring with no worker: its slots' bytes, nothing waiting,
    /// no warning; and a bound under even the empty slots' size warns.
    #[tokio::test]
    async fn an_empty_ring_reads_its_bytes_and_nothing_undrained() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let mut conn = db.pool.get().await.expect("connection");

        let status = read(&mut conn, SCHEMA, DEFAULT_RING_WARN_BYTES)
            .await
            .expect("read");
        assert_eq!(status.bytes, ring_size(&conn).await);
        assert_eq!(status.oldest_undrained_age, None);
        assert_eq!(status.warn_bytes, DEFAULT_RING_WARN_BYTES);
        assert_eq!(status.warning, None);

        let status = read(&mut conn, SCHEMA, 1).await.expect("read");
        assert_eq!(status.warning, Some(RingWarning::OverBound));
        assert_eq!(
            read(&mut conn, SCHEMA, 0).await.expect("read").warning,
            None
        );
    }

    /// The age is the oldest undrained change's, a drained slot's older rows
    /// not counting, and the warning names the tables of the oldest changes.
    #[tokio::test]
    async fn a_ring_behind_a_sealed_batch_reads_its_age_and_tables() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let mut conn = db.pool.get().await.expect("connection");
        // Slot 2 drained, its fence showing its rows; slot 1 sealed; slot 0
        // active.
        conn.batch_execute(
            "delete from segments; \
             insert into segments (seg_seq, ring_slot, state) \
             values (2, 2, 'drained'), (3, 1, 'sealed'), (4, 0, 'active'); \
             update segments set sealed_at = now() - interval '20 minutes' where seg_seq = 3; \
             update segments set created_at = now() - interval '1 minute' where seg_seq = 4",
        )
        .await
        .expect("segments");
        seed(&conn, 2, "public.drained", 10, "3 hours").await;
        conn.batch_execute(
            "update segments set fence_snapshot = pg_current_snapshot() where seg_seq = 2",
        )
        .await
        .expect("fence slot 2");
        seed(&conn, 0, "public.recent", 10, "1 minute").await;
        seed(&conn, 1, "public.orders", 10, "20 minutes").await;
        seed(&conn, 1, "public.accounts", 10, "20 minutes").await;
        seed(&conn, 1, "public.later", 10, "15 minutes").await;

        let status = read(&mut conn, SCHEMA, DEFAULT_RING_WARN_BYTES)
            .await
            .expect("read");
        assert!(near(age_of(&status), 20 * MIN), "{status:?}");
        assert_eq!(status.bytes, ring_size(&conn).await);
        // Both tables' rows are 20 minutes old, from one statement each, so
        // the oldest timestamp is whichever ran first: one of them.
        let Some(RingWarning::DrainBehind { tables }) = &status.warning else {
            panic!("{status:?}");
        };
        assert!(
            tables == &["public.orders"] || tables == &["public.accounts"],
            "{tables:?}"
        );

        // Young changes under the bound: no warning, the age still read.
        conn.batch_execute(
            "truncate seg_1; \
             update segments set state = 'drained', fence_snapshot = pg_current_snapshot() \
             where seg_seq = 3",
        )
        .await
        .expect("drain slot 1");
        let status = read(&mut conn, SCHEMA, DEFAULT_RING_WARN_BYTES)
            .await
            .expect("read");
        assert!(near(age_of(&status), MIN), "{status:?}");
        assert_eq!(status.warning, None);
    }

    /// The age is the segment registry's, as the gauge reads it: rows an
    /// open ring writer or a held rotation left old in a slot don't make a
    /// batch sealed seconds ago old, while a batch that sealed long ago and
    /// is still undrained does.
    #[tokio::test]
    async fn the_age_is_the_batchs_not_its_rows() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let mut conn = db.pool.get().await.expect("connection");
        conn.batch_execute(
            "delete from segments; \
             insert into segments (seg_seq, ring_slot, state, sealed_at) \
             values (3, 1, 'sealed', now() - interval '30 seconds'), (4, 0, 'active', null)",
        )
        .await
        .expect("segments");
        seed(&conn, 1, "public.orders", 10, "2 hours").await;

        let status = read(&mut conn, SCHEMA, DEFAULT_RING_WARN_BYTES)
            .await
            .expect("read");
        assert!(near(age_of(&status), Duration::from_secs(30)), "{status:?}");
        assert!(age_of(&status) < MIN, "{status:?}");
        assert_eq!(status.warning, None, "{status:?}");

        conn.batch_execute(
            "update segments set sealed_at = now() - interval '10 minutes' where seg_seq = 3",
        )
        .await
        .expect("age the seal");
        let status = read(&mut conn, SCHEMA, DEFAULT_RING_WARN_BYTES)
            .await
            .expect("read");
        assert!(near(age_of(&status), 10 * MIN), "{status:?}");
        assert_eq!(
            status.warning,
            Some(RingWarning::DrainBehind {
                tables: vec!["public.orders".to_string()]
            }),
            "{status:?}"
        );
    }

    /// Under a held rotation the active slot's first pages are drained
    /// batches' rows: the tables named are still those of the batch to
    /// drain, read past them.
    #[tokio::test]
    async fn the_tables_are_the_undrained_batchs_past_a_drained_one_in_its_slot() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let mut conn = db.pool.get().await.expect("connection");
        conn.batch_execute(
            "delete from segments; \
             insert into segments (seg_seq, ring_slot, state) values (2, null, 'drained')",
        )
        .await
        .expect("segments");
        // Well past the first 32 pages of slot 0.
        seed(&conn, 0, "public.drained", 3000, "30 minutes").await;
        conn.batch_execute(
            "update segments set fence_snapshot = pg_current_snapshot() where seg_seq = 2",
        )
        .await
        .expect("fence segment 2");
        seed(&conn, 0, "public.orders", 10, "10 minutes").await;
        conn.batch_execute(
            "insert into segments (seg_seq, ring_slot, state, fence_snapshot, sealed_at, \
                                   bucket_count) \
             values (3, null, 'sealed', pg_current_snapshot(), \
                     now() - interval '10 minutes', 1), \
                    (4, null, 'active', null, null, 1)",
        )
        .await
        .expect("seal segment 3");

        let status = read(&mut conn, SCHEMA, DEFAULT_RING_WARN_BYTES)
            .await
            .expect("read");
        assert!(near(age_of(&status), 10 * MIN), "{status:?}");
        assert_eq!(
            status.warning,
            Some(RingWarning::DrainBehind {
                tables: vec!["public.orders".to_string()]
            }),
            "{status:?}"
        );
    }

    /// The tables named are those of the oldest changes' transaction, all of
    /// them.
    #[tokio::test]
    async fn the_warning_names_every_table_of_the_oldest_transaction() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let mut conn = db.pool.get().await.expect("connection");
        conn.batch_execute(
            "delete from segments; \
             insert into segments (seg_seq, ring_slot, state, sealed_at) \
             values (2, 1, 'sealed', now() - interval '10 minutes')",
        )
        .await
        .expect("segments");
        conn.batch_execute(
            "insert into seg_1 (src_table, key, op, new_image, appended_at) \
             values ('public.b', '1', 'insert', '{}', now() - interval '10 minutes'), \
                    ('public.a', '1', 'insert', '{}', now() - interval '10 minutes'), \
                    ('public.c', '1', 'insert', '{}', now() - interval '9 minutes')",
        )
        .await
        .expect("seed");
        let status = read(&mut conn, SCHEMA, 0).await.expect("read");
        assert_eq!(
            status.warning,
            Some(RingWarning::DrainBehind {
                tables: vec!["public.a".to_string(), "public.b".to_string()],
            })
        );
    }

    /// Hand-stepped: a transaction holding `ACCESS SHARE` on the drained
    /// slots, as a dump does, keeps retire from reclaiming them, so rotation
    /// is deferred and the warning says reclaim is waiting, though no change
    /// waits. Once it ends, retire reclaims them and nothing warns.
    #[tokio::test]
    async fn a_transaction_holding_the_drained_slots_reads_as_reclaim_waiting() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let mut conn = db.pool.get().await.expect("connection");
        let leader = db.pool.get().await.expect("connection");
        lead(&leader).await;
        park(&conn).await;

        let dump = db.pool.get().await.expect("connection");
        dump.batch_execute(
            "begin isolation level repeatable read; \
             select count(*) from seg_1; select count(*) from seg_2; select count(*) from seg_3",
        )
        .await
        .expect("hold the slots");

        let retired = crate::staging::retire_drained_segments(&mut conn)
            .await
            .expect("retire");
        assert!(retired.is_empty(), "{retired:?}");
        let status = read(&mut conn, SCHEMA, 0).await.expect("read");
        assert_eq!(status.oldest_undrained_age, None, "{status:?}");
        // The dump is named as a locker of the slot rotation waits on, not
        // as a ring writer: it holds no xid.
        let dump_pid: i32 = dump
            .query_one("select pg_backend_pid()", &[])
            .await
            .expect("pid")
            .get(0);
        let Some(RingWarning::ReclaimWaiting { writers, lockers }) = &status.warning else {
            panic!("{status:?}");
        };
        assert!(writers.is_empty(), "{writers:?}");
        assert_eq!(lockers.len(), 1, "{lockers:?}");
        assert!(
            lockers[0].starts_with(&format!("pid {dump_pid} (client backend, "))
                && lockers[0].contains("holds AccessShareLock for "),
            "{lockers:?}"
        );

        dump.batch_execute("commit").await.expect("end the dump");
        let retired = crate::staging::retire_drained_segments(&mut conn)
            .await
            .expect("retire");
        assert_eq!(retired, vec![1, 2, 3]);
        let status = read(&mut conn, SCHEMA, 0).await.expect("read");
        assert_eq!(status.warning, None, "{status:?}");
    }

    /// Hand-stepped: ring writers open since before the slot rotation waits
    /// on rotated are named with their full xids, a prepared one by its gid,
    /// and not again as lockers of the slot; a write transaction that never
    /// read the mirror is not named.
    #[tokio::test]
    async fn ring_writers_open_before_the_rotation_are_named() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let mut conn = db.pool.get().await.expect("connection");
        let leader = db.pool.get().await.expect("connection");
        lead(&leader).await;
        conn.batch_execute("create table public.unrelated (v int)")
            .await
            .expect("an unrelated table");

        // As a ring writer does: takes its xid, reads the mirror, inserts.
        let writer = db.pool.get().await.expect("connection");
        writer.batch_execute("begin").await.expect("begin");
        let row = writer
            .query_one(
                "select pg_current_xact_id()::text, pg_backend_pid(), \
                        pg_sequence_last_value('ring_slot_mirror')",
                &[],
            )
            .await
            .expect("take an xid and read the mirror");
        let (writer_xid, writer_pid): (String, i32) = (row.get(0), row.get(1));
        writer
            .batch_execute(
                "insert into seg_1 (src_table, key, op, hop_gen) \
                 values ('public.orders', '1', 'recompute', 0)",
            )
            .await
            .expect("the writer's ring row");
        let prepared_gid = format!("{}_ring_writer", db.name());
        let preparer = db.pool.get().await.expect("connection");
        preparer
            .batch_execute(&format!(
                "begin; select pg_current_xact_id(), pg_sequence_last_value('ring_slot_mirror'); \
                 prepare transaction '{prepared_gid}'"
            ))
            .await
            .expect("a prepared ring writer");
        let unrelated = db.pool.get().await.expect("connection");
        unrelated
            .batch_execute("begin; insert into public.unrelated values (1)")
            .await
            .expect("an unrelated writer");
        park(&conn).await;

        let status = read(&mut conn, SCHEMA, 0).await.expect("read");
        let Some(RingWarning::ReclaimWaiting { writers, lockers }) = &status.warning else {
            panic!("{status:?}");
        };
        assert_eq!(writers.len(), 2, "{writers:?}");
        assert!(
            writers[0].starts_with(&format!("pid {writer_pid} (client backend, "))
                && writers[0].contains(&format!(", xid {writer_xid}, open for ")),
            "{writers:?}"
        );
        assert!(
            writers[1].starts_with(&format!(
                "prepared transaction {prepared_gid:?} (prepared transaction, xid "
            )),
            "{writers:?}"
        );
        assert!(lockers.is_empty(), "{lockers:?}");
        // A rotation between the reading and the holders' read makes the
        // slot active: its writers then are live, not holders.
        conn.batch_execute(
            "create temp table rotated as select rot_xid from ring_slots where slot = 1; \
             update ring_slots set state = 'active', rot_xid = null where slot = 1",
        )
        .await
        .expect("as if rotated into");
        assert_eq!(
            holders(&conn, 1).await.expect("holders"),
            (Vec::new(), Vec::new())
        );
        conn.batch_execute(
            "update ring_slots set state = 'retiring', rot_xid = (select rot_xid from rotated) \
             where slot = 1",
        )
        .await
        .expect("back to retiring");

        preparer
            .batch_execute(&format!("rollback prepared '{prepared_gid}'"))
            .await
            .expect("rollback prepared");
        writer.batch_execute("rollback").await.expect("rollback");
        unrelated.batch_execute("rollback").await.expect("rollback");
        let status = read(&mut conn, SCHEMA, 0).await.expect("read");
        assert_eq!(status.warning, reclaim_waiting(), "{status:?}");
    }

    /// Hand-stepped: a write transaction older than the last batch's fence
    /// holds no seal, so with the next slot free an old change is the
    /// drain's, before and after the writer ends.
    #[tokio::test]
    async fn an_open_write_transaction_older_than_the_last_batch_holds_no_reclaim() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let mut conn = db.pool.get().await.expect("connection");
        let leader = db.pool.get().await.expect("connection");
        lead(&leader).await;
        let writer = db.pool.get().await.expect("connection");
        writer
            .batch_execute("begin; select pg_current_xact_id()")
            .await
            .expect("take an xid");
        // Segment 4 drained in slot 3, fenced while the writer is open (and
        // after a later transaction committed, so the fence's `xmax` is past
        // the writer); the active segment 5 in slot 0; slot 1 free.
        conn.batch_execute("select pg_current_xact_id()")
            .await
            .expect("commit a later transaction");
        conn.batch_execute(
            "delete from segments; \
             insert into segments (seg_seq, ring_slot, state, fence_snapshot, created_at) \
             values (4, 3, 'drained', pg_current_snapshot(), now() - interval '11 minutes'), \
                    (5, 0, 'active', null, now() - interval '10 minutes')",
        )
        .await
        .expect("segments");
        seed(&conn, 0, "public.orders", 100, "10 minutes").await;

        let behind = Some(RingWarning::DrainBehind {
            tables: vec!["public.orders".to_string()],
        });
        let status = read(&mut conn, SCHEMA, 0).await.expect("read");
        assert!(near(age_of(&status), 10 * MIN), "{status:?}");
        assert_eq!(status.warning, behind);

        writer
            .batch_execute("commit")
            .await
            .expect("end the writer");
        let status = read(&mut conn, SCHEMA, 0).await.expect("read");
        assert_eq!(status.warning, behind);
    }

    /// The ring parked with no staging worker leading warns of nothing:
    /// with no leader nothing rotates or retires, and a change written
    /// meanwhile ages into the drain's warning, which names the remedy.
    #[tokio::test]
    async fn a_parked_ring_with_no_staging_worker_warns_of_no_reclaim() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let mut conn = db.pool.get().await.expect("connection");
        park(&conn).await;

        assert_eq!(
            read(&mut conn, SCHEMA, 0).await.expect("read").warning,
            None
        );
        let leader = db.pool.get().await.expect("connection");
        lead(&leader).await;
        assert_eq!(
            read(&mut conn, SCHEMA, 0).await.expect("read").warning,
            reclaim_waiting()
        );
        leader
            .batch_execute("select pg_advisory_unlock_all()")
            .await
            .expect("stop leading");
        assert_eq!(
            read(&mut conn, SCHEMA, 0).await.expect("read").warning,
            None
        );
    }

    /// Reclaim is named only while it holds rotation back: an old change is
    /// the drain's whatever reclaim holds; a free next slot, or an empty
    /// active slot (nothing to rotate, as after a restore), holds nothing
    /// back, whatever a slot further on waits for.
    #[tokio::test]
    async fn reclaim_is_named_only_while_it_defers_rotation() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let mut conn = db.pool.get().await.expect("connection");
        let leader = db.pool.get().await.expect("connection");
        lead(&leader).await;
        park(&conn).await;
        conn.batch_execute(
            "update segments set created_at = now() - interval '10 minutes' where seg_seq = 6",
        )
        .await
        .expect("age the active batch");
        seed(&conn, 0, "public.late", 10, "10 minutes").await;
        assert_eq!(
            read(&mut conn, SCHEMA, 0).await.expect("read").warning,
            Some(RingWarning::DrainBehind {
                tables: vec!["public.late".to_string()],
            })
        );
        conn.batch_execute("delete from seg_0 where src_table = 'public.late'")
            .await
            .expect("drop the late rows");

        // The active slot empty: no rotation is due.
        conn.batch_execute("truncate seg_0")
            .await
            .expect("empty the active slot");
        assert_eq!(
            read(&mut conn, SCHEMA, 0).await.expect("read").warning,
            None
        );
        seed(&conn, 0, "public.orders", 10, "1 minute").await;
        conn.batch_execute(
            "update segments set fence_snapshot = pg_current_snapshot() where seg_seq = 5",
        )
        .await
        .expect("fence the active slot's rows");
        assert_eq!(
            read(&mut conn, SCHEMA, 0).await.expect("read").warning,
            reclaim_waiting()
        );

        // Slot 1, the next, free; slot 2 still waits.
        conn.batch_execute(
            "delete from segments where seg_seq = 2; truncate seg_1; \
             update ring_slots set state = 'free', rot_xid = null, rotated_at = null \
             where slot = 1",
        )
        .await
        .expect("free slot 1");
        assert_eq!(
            read(&mut conn, SCHEMA, 0).await.expect("read").warning,
            None
        );
    }

    /// The tables named are those of the oldest changes still pending: a
    /// bucket of the oldest segment that already drained is not named,
    /// though its rows still set the age.
    #[tokio::test]
    async fn the_warning_names_the_tables_still_pending_not_a_drained_bucket() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let mut conn = db.pool.get().await.expect("connection");
        conn.batch_execute(
            "insert into seg_1 (src_table, key, op, new_image, appended_at) \
             values ('public.drained', '1', 'insert', '{}', now() - interval '20 minutes'), \
                    ('public.stuck', '2', 'insert', '{}', now() - interval '15 minutes')",
        )
        .await
        .expect("seed");
        // Segment 2 fenced over both rows, two buckets, the bucket of
        // `public.drained`'s row drained.
        conn.batch_execute(
            "delete from segments; \
             insert into segments (seg_seq, ring_slot, state, fence_snapshot, bucket_count, \
                                   sealed_at) \
             values (2, 1, 'draining', pg_current_snapshot(), 2, now() - interval '20 minutes'); \
             update segments set drained_mask = 1::bigint << ( \
                 (select route from seg_1 where src_table = 'public.drained') % 2)::int \
             where seg_seq = 2",
        )
        .await
        .expect("segments");
        let routes: Vec<i64> = conn
            .query("select route % 2 from seg_1 order by src_table", &[])
            .await
            .expect("routes")
            .iter()
            .map(|row| row.get(0))
            .collect();
        assert_ne!(
            routes[0], routes[1],
            "the two rows share a bucket: {routes:?}"
        );

        let status = read(&mut conn, SCHEMA, 0).await.expect("read");
        assert!(near(age_of(&status), 20 * MIN), "{status:?}");
        assert_eq!(
            status.warning,
            Some(RingWarning::DrainBehind {
                tables: vec!["public.stuck".to_string()],
            })
        );
    }

    /// A slot held `ACCESS EXCLUSIVE` fails the read within its short lock
    /// wait, instead of holding `status` for the call's budget.
    #[tokio::test]
    async fn a_slot_locked_exclusive_fails_the_read_fast() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let mut conn = db.pool.get().await.expect("connection");
        let holder = db.pool.get().await.expect("connection");
        holder
            .batch_execute("begin; lock table seg_2 in access exclusive mode")
            .await
            .expect("lock the slot");

        let started = std::time::Instant::now();
        let err = read(&mut conn, SCHEMA, 0).await.expect_err("a locked slot");
        assert!(crate::locks::is_lock_not_available(&err), "{err:?}");
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "{:?}",
            started.elapsed()
        );

        holder.batch_execute("rollback").await.expect("unlock");
        read(&mut conn, SCHEMA, 0)
            .await
            .expect("read once released");
    }
}
