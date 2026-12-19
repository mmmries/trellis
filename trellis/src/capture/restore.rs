//! A logical restore of a Trellis database: every definition pauses for a
//! rebuild (ADR-0017; ADR-0002 I2).
//!
//! A `pg_dump` and `pg_restore` brings back every table Trellis keeps into a
//! cluster whose WAL position and transaction counter have nothing to do
//! with the original's. Each definition's ledger, group basis and truncate
//! floor then hold positions from the other cluster, and the apply rule
//! skips every later change to a key that existed before the dump.
//!
//! - **The signal** ([`stale`], [`detect`]): `capture_triggers` and
//!   `partition_sources` each store the oid of their own table, and a restore
//!   creates the tables again under new oids. Every shape of logical restore
//!   trips it, one into the same cluster too; nothing that keeps the WAL and
//!   xid counters does. A changed `system_identifier` under the same oid is
//!   `pg_upgrade`: [`super::triggers`] re-records and nothing pauses.
//! - **The response** ([`respond`]), in one transaction: every definition
//!   pauses (`PauseReason::Restore`, `capture_failures.restored`); every change
//!   in the ring is discarded, since the restored sources already contain
//!   them; the segment registry starts again; and what the dump brought of
//!   the capture record (triggers, baselines, partition trees, queued
//!   corrections) and the capture gates are forgotten, for the next pass to
//!   record what it finds. A change captured after the detection stays in
//!   the ring.
//! - **The drain side.** A drain worker never responds. Before its first
//!   claim it checks [`stale`] and claims nothing while the signal is set.
//!   It checks once: a drain-only client already running when the database
//!   is restored under it can apply rows staged before the detection, until
//!   a staging pass runs. The `RESUME` the restore forces rebuilds those
//!   targets.
//!
//! Nothing rebuilds on its own. `RESUME` of a definition paused here resets
//! its ordering state before the rebuild (`staging::quarantine`).

use tokio_postgres::Client;

use super::CaptureError;

/// Whether a record that stores the oid of its own table came from another
/// database: a stored oid that isn't the live one.
const STALE_RECORDS: &str = "select exists (select 1 from capture_triggers \
         where catalog_oid is distinct from 'capture_triggers'::pg_catalog.regclass::pg_catalog.oid) \
     or exists (select 1 from partition_sources \
         where catalog_oid is distinct from 'partition_sources'::pg_catalog.regclass::pg_catalog.oid) \
     or exists (select 1 from definition_keys k \
         where k.catalog_oid <> 0 and k.catalog_oid <> k.tableoid)";

/// Whether the signal is set: a read-only look that responds to nothing. A
/// drain worker's gate before its first claim (`client::wait_out_restore`).
pub(crate) async fn stale(
    client: &impl tokio_postgres::GenericClient,
) -> Result<bool, CaptureError> {
    Ok(client.query_one(STALE_RECORDS, &[]).await?.get(0))
}

/// The capture pass's check, before it looks at any table: when a stored
/// table oid differs from the live one, responds ([`respond`]) and returns
/// `true`.
pub(crate) async fn detect(client: &mut Client) -> Result<bool, CaptureError> {
    if !stale(client).await? {
        return Ok(false);
    }
    respond(client, true).await
}

/// Pauses everything and discards what a restore left, in one transaction. With `recheck`, a concurrent pass that already
/// responded (the records are forgotten, so none is stale any more) leaves
/// nothing to do and this returns `false`.
pub(crate) async fn respond(client: &mut Client, recheck: bool) -> Result<bool, CaptureError> {
    let txn = crate::fence::begin(client).await?;
    // Every definition's row, in one sorted statement, before the pointer
    // (ADR-0028 I5): a build's start holds its row while it takes the
    // pointer. These are the rows the pauses below take
    // (`lifecycle::lock_for_pause`'s mode).
    let definitions = txn
        .query(
            "select id, source_table from transform_definitions order by id for update",
            &[],
        )
        .await?;
    // Two passes responding at once take turns, and a seal waits. The order
    // is definition rows, then this pointer, then `segments` rows, then
    // `ring_slots` rows (with #2452's rotation), and a seal takes them the
    // same way (`staging::seal::active_pointer_for_update`): the delete
    // below waits on a seal's active-row lock, so a seal that held that row
    // before the pointer would deadlock with this response.
    txn.execute("select 1 from segment_pointer for update", &[])
        .await?;
    if recheck && !txn.query_one(STALE_RECORDS, &[]).await?.get::<_, bool>(0) {
        return Ok(false);
    }
    let pauses = definitions.iter().map(|row| {
        let table = row.get(1);
        (
            row.get(0),
            crate::staging::pause_message::PauseReason::Restore { table },
        )
    });
    for (id, reason) in crate::defs::lifecycle::pause_many(&txn, pauses).await? {
        crate::instance_log::warn!(transform_id = id, table = %reason.table(), "definition paused: {reason}");
    }
    // The registry holds the original cluster's fences and transaction ids,
    // and the seal gate compares them with this cluster's (`staging::seal`),
    // so it starts again: one empty active segment in the slot writers
    // already target, numbered above every segment the dump held (a segment
    // number is never reused).
    let next: i64 = txn
        .query_one(
            "select greatest((select coalesce(max(seg_seq), 0) from segments), \
                             (select active_seq from segment_pointer)) + 1",
            &[],
        )
        .await?
        .get(0);
    txn.execute("delete from segments", &[]).await?;
    txn.execute(
        "insert into segments (seg_seq, ring_slot, state) \
         select $1, ring_slot, 'active' from segment_pointer",
        &[&next],
    )
    .await?;
    txn.execute("update segment_pointer set active_seq = $1", &[&next])
        .await?;
    // Writers resolve their slot from `ring_slot_mirror`, which a dump reads
    // outside its snapshot: taken during a seal, it names another slot than
    // the restored pointer, and every write until the next seal would land in
    // a slot no segment covers. Pointed at the active slot again (`setval` is
    // not transactional; the value is the pointer's either way).
    txn.execute(
        "select pg_catalog.setval('ring_slot_mirror', ring_slot, true) from segment_pointer",
        &[],
    )
    .await?;
    // A resume request was made against the original database's state.
    txn.batch_execute(
        "delete from resume_requests; \
         delete from seg_0; delete from seg_1; delete from seg_2; delete from seg_3; \
         delete from capture_triggers; \
         delete from capture_baselines; \
         delete from partition_corrections; \
         delete from partition_sources; \
         delete from capture_gates",
    )
    .await?;
    // The recorded keys came with the tables at their names: tied to them
    // again, so a later drop and create unties them.
    crate::defs::recorded_keys::retie_restored(&*txn, false).await?;
    txn.commit().await?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    /// A restore's response takes every definition row before the segment
    /// pointer, as a build's start does (ADR-0028 I5, #2095): the start
    /// takes its definition row `FOR UPDATE`, then the pointer `FOR SHARE`.
    /// Frozen with a definition's row held by a transaction that then takes
    /// the pointer, as a start would: had the response taken the pointer
    /// first, the two would deadlock.
    #[tokio::test]
    async fn a_restore_response_locks_definitions_before_the_segment_pointer() {
        use std::collections::HashMap;

        use crate::defs::ast::ValueType;

        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let config = crate::config::Config::from_dsn(db.dsn().to_string()).expect("config");
        let pool = crate::pool::Pool::new(&config).expect("pool");
        let connect = || async {
            let (client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
                .await
                .expect("connect");
            tokio::spawn(async move {
                let _ = connection.await;
            });
            client
                .batch_execute(&format!(
                    "set search_path to {}, public",
                    crate::config::DEFAULT_SCHEMA
                ))
                .await
                .expect("search path");
            client
        };
        let mut responder = connect().await;
        responder
            .batch_execute("create table public.s (id bigint primary key, x numeric)")
            .await
            .expect("source");
        let columns: HashMap<String, ValueType> = ["id", "x"]
            .iter()
            .map(|name| (name.to_string(), ValueType::Numeric))
            .collect();
        let def = crate::defs::catalog::create_definition(
            &pool,
            "TRANSFORM t FROM public.s SELECT x AS v",
            &columns,
        )
        .await
        .expect("define");
        responder
            .execute(
                "update transform_definitions set status = 'live' where id = $1",
                &[&def.id],
            )
            .await
            .expect("live");

        let mut taker = connect().await;
        let start = crate::fence::begin(&mut taker).await.expect("txn");
        start
            .execute(
                "select 1 from transform_definitions where id = $1 for update",
                &[&def.id],
            )
            .await
            .expect("lock the definition");
        let start_pid: i32 = start
            .query_one("select pg_backend_pid()", &[])
            .await
            .expect("pid")
            .get(0);
        let responder_pid: i32 = responder
            .query_one("select pg_backend_pid()", &[])
            .await
            .expect("pid")
            .get(0);
        let responding = tokio::spawn(async move {
            let responded = super::respond(&mut responder, false).await;
            (responder, responded)
        });
        // Wait for the response to queue behind the definition's row: a
        // lock state, which it reaches once, not a convergence.
        let watcher = connect().await;
        loop {
            let blocked: bool = watcher
                .query_one(
                    "select $2 = any(pg_blocking_pids($1))",
                    &[&responder_pid, &start_pid],
                )
                .await
                .expect("blocking pids")
                .get(0);
            if blocked {
                break;
            }
            assert!(
                !responding.is_finished(),
                "the response finished without queuing behind the definition's row"
            );
            tokio::task::yield_now().await;
        }
        start
            .execute("select 1 from segment_pointer for share", &[])
            .await
            .expect("the response holds no pointer while it waits on a definition");
        start.commit().await.expect("commit");
        let (responder, responded) = responding.await.expect("response task");
        assert!(responded.expect("respond"), "the response ran");
        let status: String = responder
            .query_one(
                "select status from transform_definitions where id = $1",
                &[&def.id],
            )
            .await
            .expect("status")
            .get(0);
        assert_eq!(status, "paused");
    }

    /// A seal's phase 1 and a restore's response, interleaved the way that
    /// deadlocked when the seal took the active segment row before the
    /// pointer (#2453): the seal is held mid-transaction after it has written
    /// the active row, the response then starts, and the seal is released.
    /// With the pointer first in both, the response queues behind the seal
    /// and both finish; with the seal's pointer last, each waits on the
    /// other (`40P01`).
    #[tokio::test]
    async fn a_seal_and_a_restore_response_take_the_pointer_and_segments_in_one_order() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let connect = || async {
            let (client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
                .await
                .expect("connect");
            tokio::spawn(async move {
                let _ = connection.await;
            });
            client
                .batch_execute(&format!(
                    "set search_path to {}, public; \
                     set lock_timeout = '20s'; set deadlock_timeout = '100ms'",
                    crate::config::DEFAULT_SCHEMA
                ))
                .await
                .expect("session settings");
            client
        };
        let pid = async |client: &tokio_postgres::Client| -> i32 {
            client
                .query_one("select pg_backend_pid()", &[])
                .await
                .expect("pid")
                .get(0)
        };
        // A predecessor row whose fence has settled, so the seal gate is open
        // and the seal's last-but-one write has a row to wait on.
        let mut sealer = connect().await;
        crate::staging::seal::seal_phase1(&mut sealer)
            .await
            .expect("first seal");
        sealer
            .execute(
                "update segments set fence_snapshot = pg_current_snapshot() where seg_seq = 1",
                &[],
            )
            .await
            .expect("settle the fence");

        // Holds the predecessor's row, where the seal's write to it stops.
        let mut holder = connect().await;
        let hold = crate::fence::begin(&mut holder).await.expect("txn");
        hold.execute("select 1 from segments where seg_seq = 1 for update", &[])
            .await
            .expect("hold the predecessor row");

        let sealer_pid = pid(&sealer).await;
        let sealing = tokio::spawn(async move {
            let sealed = crate::staging::seal::seal_phase1(&mut sealer).await;
            (sealer, sealed)
        });
        let watcher = connect().await;
        let wait_on_a_lock = async |backend: i32| {
            loop {
                let waiting: bool = watcher
                    .query_one(
                        "select coalesce((select wait_event_type = 'Lock' \
                                            from pg_stat_activity where pid = $1), false)",
                        &[&backend],
                    )
                    .await
                    .expect("wait state")
                    .get(0);
                if waiting {
                    return;
                }
                tokio::task::yield_now().await;
            }
        };
        // The seal has written the active row and queued on the held one: a
        // lock state, which it reaches once, not a convergence.
        wait_on_a_lock(sealer_pid).await;

        let mut responder = connect().await;
        let responder_pid = pid(&responder).await;
        let responding = tokio::spawn(async move {
            let responded = super::respond(&mut responder, false).await;
            (responder, responded)
        });
        wait_on_a_lock(responder_pid).await;
        hold.commit().await.expect("release the predecessor row");

        let (_, sealed) = sealing.await.expect("seal task");
        let (_, responded) = responding.await.expect("response task");
        sealed.expect("the seal finishes");
        assert!(
            responded.expect("the response finishes"),
            "the response ran"
        );
    }
}
