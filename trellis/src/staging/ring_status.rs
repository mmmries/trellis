//! The ring line `status` reports: the staging ring's bytes, the age of its
//! oldest undrained change, and a backlog warning that names its likely
//! cause (`docs/status-reference.md#ring`).
//!
//! One statement reads it from the database, so it is right while no Trellis
//! process runs, and it stays cheap on a ring of any size: the bytes are
//! `pg_total_relation_size` of each slot, the segment counts are registry
//! rows, and the age is read as the ring gauges read it
//! ([`super::ring_gauges`]): from the first [`AGE_PAGES`] pages of each
//! undrained slot, never from a scan of one.
//!
//! The warning is report-only: nothing reads it but `status` and
//! `self_check`. [`warning`] decides it from the reading alone.

use std::time::Duration;

use tokio_postgres::Client;

use super::append::RING_SIZE;
use super::converge::per_ring_table;
use super::error::StagingError;
use super::page::ring_slot_applied_sql;
use super::ring_gauges::{AGE_PAGES, AGE_ROWS};

/// The default [`crate::TrellisOptions::ring_warn_bytes`]: 1 GiB.
pub const DEFAULT_RING_WARN_BYTES: u64 = 1 << 30;

/// The age of the oldest undrained change past which the ring warns,
/// whatever its size.
pub(crate) const AGE_HINT: Duration = Duration::from_secs(300);

/// The staging ring as `status` reads it: its size, how long its oldest
/// undrained change has waited, and a warning when either is high.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RingStatus {
    /// The ring's size on disk: `pg_total_relation_size` (heap, index and
    /// TOAST) of every ring slot, drained segments awaiting retirement
    /// included.
    pub bytes: u64,
    /// The age of the oldest change still to drain (by its writer's
    /// transaction start), read from the first rows of each segment that has
    /// not fully drained. `None` when nothing is waiting.
    pub oldest_undrained_age: Option<Duration>,
    /// The bound [`Self::bytes`] is checked against
    /// ([`crate::TrellisOptions::ring_warn_bytes`]); `0` checks none.
    pub warn_bytes: u64,
    /// Set when the ring is over [`Self::warn_bytes`] or its oldest
    /// undrained change is more than 5 minutes old. Report-only: nothing is
    /// paused, dropped or slowed.
    pub warning: Option<RingWarning>,
}

/// Why the ring is large or old, as far as the reading tells
/// ([`RingStatus::warning`]).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum RingWarning {
    /// The oldest undrained change is more than 5 minutes old, and reclaim
    /// does not explain it: the drain is behind, no drain worker or staging
    /// worker runs, or a page is stuck (see
    /// [`crate::DefinitionStatus::drain_failure`]).
    DrainBehind {
        /// The qualified source tables of the oldest undrained changes.
        tables: Vec<String>,
    },
    /// The oldest undrained change is more than 5 minutes old, every sealed
    /// batch has drained, and the next seal waits on reclaim: a dump holds a
    /// drained slot so it can't be reclaimed, or a transaction older than the
    /// last batch is still open (see `pg_stat_activity`).
    ReclaimWaiting,
    /// The ring is over its bound and its oldest change is young: capture is
    /// outrunning the drain, or a large write just landed.
    OverBound,
}

/// What one read found, before the warning is decided.
#[derive(Debug, Clone, PartialEq, Default)]
pub(crate) struct Reading {
    pub(crate) bytes: u64,
    /// The oldest undrained change's age and its source tables.
    pub(crate) oldest: Option<(Duration, Vec<String>)>,
    /// Segments `sealed` or `draining`: batches still to drain.
    pub(crate) undrained_batches: i64,
    /// Whether the active segment can't seal for reclaim's sake: the slot it
    /// seals into still holds a drained batch, or a transaction older than its
    /// predecessor's fence is still open (the seal's two guards,
    /// [`super::seal::seal_phase1`]).
    pub(crate) seal_held: bool,
}

/// The warning a reading gives under bound `warn_bytes` (`0`: no bound).
///
/// An old change behind a sealed batch is the drain's. One with every sealed
/// batch drained, and the seal held, waits on reclaim: that is how the ring
/// parks while a dump or an old transaction holds it. Otherwise nothing seals
/// because no staging worker runs, which is the drain's too. A large ring of
/// young changes says nothing about either.
pub(crate) fn warning(reading: &Reading, warn_bytes: u64) -> Option<RingWarning> {
    let old = reading.oldest.as_ref().filter(|(age, _)| *age > AGE_HINT);
    let over = warn_bytes > 0 && reading.bytes > warn_bytes;
    match old {
        Some(_) if reading.undrained_batches == 0 && reading.seal_held => {
            Some(RingWarning::ReclaimWaiting)
        }
        Some((_, tables)) => Some(RingWarning::DrainBehind {
            tables: tables.clone(),
        }),
        None if over => Some(RingWarning::OverBound),
        None => None,
    }
}

/// The statement: one row per ring slot (its bytes, and its oldest undrained
/// changes' age and tables), each with [`Reading::undrained_batches`] and
/// [`Reading::seal_held`].
fn sql() -> String {
    let slots = per_ring_table("\n union all\n", |slot, table| {
        let first = format!("ctid < '({AGE_PAGES},0)'::tid");
        format!(
            "select pg_total_relation_size('{table}'::regclass)::bigint as bytes, \
                    extract(epoch from now() - o.at)::float8 as age, o.tables \
             from (select not {applied} as undrained) u \
             left join lateral ( \
                 select a.appended_at as at, \
                        array_agg(distinct a.src_table order by a.src_table) as tables \
                 from (select appended_at, src_table from {table} where {first} \
                       union all \
                       select l.appended_at, l.src_table \
                       from (select appended_at, src_table from {table} limit {AGE_ROWS}) l \
                       where not exists (select 1 from {table} where {first})) a \
                 where u.undrained \
                 group by a.appended_at order by a.appended_at limit 1) o on true",
            applied = ring_slot_applied_sql(slot),
        )
    });
    format!(
        "select r.bytes, r.age, r.tables, \
                (select count(*) from segments where state in ('sealed', 'draining')), \
                exists (select 1 from segments a \
                        join segments n on n.ring_slot = (a.ring_slot + 1) % {RING_SIZE} \
                        where a.state = 'active') \
                or exists (select 1 from segments a \
                           join segments p on p.seg_seq = a.seg_seq - 1 \
                           where a.state = 'active' and p.fence_snapshot is not null \
                             and pg_snapshot_xmin(pg_current_snapshot()) \
                                 < pg_snapshot_xmax(p.fence_snapshot)) \
         from ({slots}) r"
    )
}

/// Reads the ring, checked against `warn_bytes`.
pub(crate) async fn read(client: &Client, warn_bytes: u64) -> Result<RingStatus, StagingError> {
    let reading = read_reading(client).await?;
    Ok(RingStatus {
        bytes: reading.bytes,
        oldest_undrained_age: reading.oldest.as_ref().map(|(age, _)| *age),
        warn_bytes,
        warning: warning(&reading, warn_bytes),
    })
}

async fn read_reading(client: &Client) -> Result<Reading, StagingError> {
    let rows = client.query_typed(&sql(), &[]).await?;
    let mut reading = Reading::default();
    let mut oldest: Option<(f64, Vec<String>)> = None;
    for row in &rows {
        reading.bytes += row.get::<_, i64>(0).max(0) as u64;
        reading.undrained_batches = row.get(3);
        reading.seal_held = row.get(4);
        if let Some(age) = row.get::<_, Option<f64>>(1)
            && oldest.as_ref().is_none_or(|(seen, _)| age > *seen)
        {
            oldest = Some((
                age,
                row.get::<_, Option<Vec<String>>>(2).unwrap_or_default(),
            ));
        }
    }
    reading.oldest = oldest.map(|(age, tables)| (Duration::from_secs_f64(age.max(0.0)), tables));
    Ok(reading)
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIN: Duration = Duration::from_secs(60);

    fn reading(
        bytes: u64,
        age: Option<Duration>,
        undrained_batches: i64,
        seal_held: bool,
    ) -> Reading {
        Reading {
            bytes,
            oldest: age.map(|age| (age, vec!["public.orders".to_string()])),
            undrained_batches,
            seal_held,
        }
    }

    fn drain_behind() -> Option<RingWarning> {
        Some(RingWarning::DrainBehind {
            tables: vec!["public.orders".to_string()],
        })
    }

    #[test]
    fn a_young_ring_under_its_bound_warns_of_nothing() {
        assert_eq!(warning(&reading(100, Some(MIN), 1, false), 1000), None);
        assert_eq!(warning(&reading(100, None, 0, true), 1000), None);
    }

    #[test]
    fn a_ring_over_its_bound_with_young_changes_is_over_bound() {
        assert_eq!(
            warning(&reading(2000, Some(MIN), 1, false), 1000),
            Some(RingWarning::OverBound)
        );
        // Young, with reclaim held: a dump that just started.
        assert_eq!(
            warning(&reading(2000, Some(MIN), 0, true), 1000),
            Some(RingWarning::OverBound)
        );
        assert_eq!(
            warning(&reading(2000, None, 0, true), 1000),
            Some(RingWarning::OverBound)
        );
        // At the bound is not over it.
        assert_eq!(warning(&reading(1000, Some(MIN), 1, false), 1000), None);
    }

    #[test]
    fn a_zero_bound_checks_no_size_and_keeps_the_age_hint() {
        assert_eq!(warning(&reading(u64::MAX, Some(MIN), 1, false), 0), None);
        assert_eq!(
            warning(&reading(u64::MAX, Some(10 * MIN), 1, false), 0),
            drain_behind()
        );
    }

    #[test]
    fn an_old_change_behind_a_sealed_batch_is_the_drains_whatever_the_size() {
        // Over the bound, and under it; a held seal doesn't matter while a
        // sealed batch is still to drain.
        assert_eq!(
            warning(&reading(2000, Some(10 * MIN), 1, true), 1000),
            drain_behind()
        );
        assert_eq!(
            warning(&reading(100, Some(10 * MIN), 2, false), 1000),
            drain_behind()
        );
        // Only the active segment, its seal not held: no staging worker
        // seals it.
        assert_eq!(
            warning(&reading(100, Some(10 * MIN), 0, false), 1000),
            drain_behind()
        );
    }

    #[test]
    fn an_old_change_with_every_sealed_batch_drained_and_the_seal_held_waits_on_reclaim() {
        assert_eq!(
            warning(&reading(2000, Some(10 * MIN), 0, true), 1000),
            Some(RingWarning::ReclaimWaiting)
        );
        assert_eq!(
            warning(&reading(100, Some(10 * MIN), 0, true), 0),
            Some(RingWarning::ReclaimWaiting)
        );
    }

    #[test]
    fn the_age_hint_is_past_five_minutes_not_at_them() {
        assert_eq!(warning(&reading(0, Some(AGE_HINT), 1, false), 0), None);
        assert_eq!(
            warning(
                &reading(0, Some(AGE_HINT + Duration::from_secs(1)), 1, false),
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

    /// A migrated ring with no worker: its slots' bytes, nothing waiting,
    /// no warning; and a bound under even the empty slots' size warns.
    #[tokio::test]
    async fn an_empty_ring_reads_its_bytes_and_nothing_undrained() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let conn = db.pool.get().await.expect("connection");

        let status = read(&conn, DEFAULT_RING_WARN_BYTES).await.expect("read");
        assert_eq!(status.bytes, ring_size(&conn).await);
        assert_eq!(status.oldest_undrained_age, None);
        assert_eq!(status.warn_bytes, DEFAULT_RING_WARN_BYTES);
        assert_eq!(status.warning, None);

        let status = read(&conn, 1).await.expect("read");
        assert_eq!(status.warning, Some(RingWarning::OverBound));
        assert_eq!(read(&conn, 0).await.expect("read").warning, None);
    }

    /// The age is the oldest undrained change's, a drained slot's older rows
    /// not counting, and the warning names the tables of the oldest changes.
    #[tokio::test]
    async fn a_ring_behind_a_sealed_batch_reads_its_age_and_tables() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let conn = db.pool.get().await.expect("connection");
        // Slot 0 active (the migration's segment), slot 1 sealed, slot 2
        // drained.
        conn.batch_execute(
            "insert into segments (seg_seq, ring_slot, state) \
             values (2, 1, 'sealed'), (3, 2, 'drained')",
        )
        .await
        .expect("segments");
        seed(&conn, 0, "public.recent", 10, "1 minute").await;
        seed(&conn, 1, "public.orders", 10, "20 minutes").await;
        seed(&conn, 1, "public.accounts", 10, "20 minutes").await;
        seed(&conn, 1, "public.later", 10, "15 minutes").await;
        seed(&conn, 2, "public.drained", 10, "3 hours").await;

        let status = read(&conn, DEFAULT_RING_WARN_BYTES).await.expect("read");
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
            "truncate seg_1; update segments set state = 'drained' where seg_seq = 2",
        )
        .await
        .expect("drain slot 1");
        let status = read(&conn, DEFAULT_RING_WARN_BYTES).await.expect("read");
        assert!(near(age_of(&status), MIN), "{status:?}");
        assert_eq!(status.warning, None);
    }

    /// The tables named are those of the oldest changes' transaction, all of
    /// them.
    #[tokio::test]
    async fn the_warning_names_every_table_of_the_oldest_transaction() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let conn = db.pool.get().await.expect("connection");
        conn.batch_execute(
            "insert into segments (seg_seq, ring_slot, state) values (2, 1, 'sealed')",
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
        let status = read(&conn, 0).await.expect("read");
        assert_eq!(
            status.warning,
            Some(RingWarning::DrainBehind {
                tables: vec!["public.a".to_string(), "public.b".to_string()],
            })
        );
    }

    /// Hand-stepped: a transaction holding `ACCESS SHARE` on the drained
    /// slots, as a dump does, keeps retire from reclaiming them, so the
    /// active segment's changes age with nowhere to seal, and the warning says
    /// reclaim is waiting. Once it ends, retire reclaims them; the changes
    /// still wait for a seal no worker runs, which is the drain's.
    #[tokio::test]
    async fn a_transaction_holding_the_drained_slots_reads_as_reclaim_waiting() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let mut conn = db.pool.get().await.expect("connection");
        // Seal order 2, 3, 4 into slots 1..3, all drained and their
        // successors sealed; the active segment 5 back in slot 0.
        conn.batch_execute(
            "delete from segments; \
             insert into segments (seg_seq, ring_slot, state, seal_step2) \
             values (2, 1, 'drained', pg_current_xact_id()), \
                    (3, 2, 'drained', pg_current_xact_id()), \
                    (4, 3, 'drained', pg_current_xact_id()), \
                    (5, 0, 'active', null)",
        )
        .await
        .expect("segments");
        for slot in 1..4 {
            seed(&conn, slot, "public.old", 100, "2 hours").await;
        }
        seed(&conn, 0, "public.orders", 100, "10 minutes").await;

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
        let status = read(&conn, 0).await.expect("read");
        assert!(near(age_of(&status), 10 * MIN), "{status:?}");
        assert_eq!(status.warning, Some(RingWarning::ReclaimWaiting));

        dump.batch_execute("commit").await.expect("end the dump");
        // Segment 4 waits for its successor, the active one, to drain.
        let retired = crate::staging::retire_drained_segments(&mut conn)
            .await
            .expect("retire");
        assert_eq!(retired, vec![2, 3]);
        let status = read(&conn, 0).await.expect("read");
        assert!(near(age_of(&status), 10 * MIN), "{status:?}");
        assert_eq!(
            status.warning,
            Some(RingWarning::DrainBehind {
                tables: vec!["public.orders".to_string()],
            })
        );
    }

    /// Hand-stepped: a write transaction older than the last batch's fence
    /// holds the next seal (its gate), with a free slot to seal into. The
    /// warning says reclaim is waiting until it ends.
    #[tokio::test]
    async fn an_open_write_transaction_older_than_the_last_batch_reads_as_reclaim_waiting() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let conn = db.pool.get().await.expect("connection");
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
             insert into segments (seg_seq, ring_slot, state, fence_snapshot) \
             values (4, 3, 'drained', pg_current_snapshot()), (5, 0, 'active', null)",
        )
        .await
        .expect("segments");
        seed(&conn, 0, "public.orders", 100, "10 minutes").await;

        let status = read(&conn, 0).await.expect("read");
        assert!(near(age_of(&status), 10 * MIN), "{status:?}");
        assert_eq!(status.warning, Some(RingWarning::ReclaimWaiting));

        writer
            .batch_execute("commit")
            .await
            .expect("end the writer");
        let status = read(&conn, 0).await.expect("read");
        assert_eq!(
            status.warning,
            Some(RingWarning::DrainBehind {
                tables: vec!["public.orders".to_string()],
            })
        );
    }
}
