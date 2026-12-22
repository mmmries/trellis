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
    // (ADR-0028 I5). These are the rows the pauses below take
    // (`lifecycle::lock_for_pause`'s mode).
    let definitions = txn
        .query(
            "select id, source_table from transform_definitions order by id for update",
            &[],
        )
        .await?;
    // Two passes responding at once take turns, and a seal waits. A seal,
    // like this response, takes the pointer before any `segments` row (and a
    // retire takes no pointer).
    txn.execute("select 1 from segment_pointer for update", &[])
        .await?;
    if recheck && !txn.query_one(STALE_RECORDS, &[]).await?.get::<_, bool>(0) {
        return Ok(false);
    }
    // The slot tables, before any `segments` or `ring_slots` row. A retire
    // takes its slot table `ACCESS EXCLUSIVE` (`NOWAIT`) and then frees its
    // `ring_slots` row; the delete from each slot table below would take the
    // same two in the opposite order once this response holds every row, so
    // each side would wait on the other (`40P01`). `ROW EXCLUSIVE` is the mode that
    // delete takes, so this lock adds none of its own. Retire's `NOWAIT`
    // then skips a slot this response holds, and this wait never meets a
    // reader (they take `ACCESS SHARE`, which `ROW EXCLUSIVE` admits): it
    // meets only a retire mid-transaction or a `row_txid` index build
    // (`SHARE`, `staging::ring_index`). Neither waits on a lock this
    // response holds: a rotation, whose `ring_slots` rows a retire can wait
    // on, takes the pointer first, and a build takes no row lock.
    txn.batch_execute("lock table seg_0, seg_1, seg_2, seg_3 in row exclusive mode")
        .await?;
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
    // which mean nothing against this cluster's, so it starts again: one
    // empty active segment, numbered above every segment the dump held (a
    // segment number is never reused). It owns no slot, as every segment a
    // fence-only seal creates.
    let next: i64 = txn
        .query_one(
            "select greatest((select coalesce(max(seg_seq), 0) from segments), \
                             (select active_seq from segment_pointer)) + 1",
            &[],
        )
        .await?
        .get(0);
    // In `seg_seq` order, as a page's completion takes them: a bare delete
    // takes them in heap order, a newer row before an older one held by a
    // page that then waits on the newer (`40P01`).
    txn.execute("select 1 from segments order by seg_seq for update", &[])
        .await?;
    txn.execute("delete from segments", &[]).await?;
    txn.execute(
        "insert into segments (seg_seq, ring_slot, state) values ($1, null, 'active')",
        &[&next],
    )
    .await?;
    txn.execute("update segment_pointer set active_seq = $1", &[&next])
        .await?;
    // Writers resolve their slot from `ring_slot_mirror`, which a dump reads
    // outside its snapshot: taken during a rotation, it names another slot
    // than the restored pointer, which is `retiring` below. Pointed at the
    // active slot again (`setval` is not transactional; the value is the
    // pointer's either way).
    txn.execute(
        "select pg_catalog.setval('ring_slot_mirror', ring_slot, true) from segment_pointer",
        &[],
    )
    .await?;
    // The slot table holds the original cluster's transaction ids. Every
    // slot but the pointer's is `retiring` with no `rot_xid`, so none
    // retires until rotation recovery (`staging::seal`) has set the mirror
    // and taken a `rot_xid` of this cluster's: a writer that read the mirror
    // before the `setval` above and lands in another slot after this commits
    // then holds that slot until it ends, and its row until a batch applies
    // it. Nothing waits on that: a seal needs no free slot. The ring is
    // emptied below, so no retired lifetime has truncated a row a batch of
    // this registry holds (`retired_rot_xid`, read by self-check).
    txn.execute(
        "update ring_slots r set rot_xid = null, retired_rot_xid = null, \
                state = case when r.slot = p.ring_slot then 'active' else 'retiring' end, \
                rotated_at = now() \
         from segment_pointer p",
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
    /// pointer (ADR-0028 I5). Frozen with a definition's row held by a
    /// transaction that then takes the pointer, in that order: had the
    /// response taken the pointer first, the two would deadlock.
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
        let holder = crate::fence::begin(&mut taker).await.expect("txn");
        holder
            .execute(
                "select 1 from transform_definitions where id = $1 for update",
                &[&def.id],
            )
            .await
            .expect("lock the definition");
        let holder_pid: i32 = holder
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
                    &[&responder_pid, &holder_pid],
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
        holder
            .execute("select 1 from segment_pointer for share", &[])
            .await
            .expect("the response holds no pointer while it waits on a definition");
        holder.commit().await.expect("commit");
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

    /// Rule 20's restored ring is never wedged: every slot but the pointer's
    /// is `retiring` with no `rot_xid` and no retired lifetime, and a seal
    /// goes through at once. Rotation takes a `rot_xid` of this cluster's
    /// for every slot. A slot a straggler wrote to after the response (it
    /// read the mirror before the `setval`) defers rotation until a batch
    /// holding the row has drained; then it retires and writers move onto it.
    #[tokio::test]
    async fn a_restored_ring_seals_at_once_and_rotates_once_a_batch_drains() {
        use crate::staging::Rotation;
        use crate::staging::seal;

        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let mut client = testkit::connect_raw(db.dsn()).await;
        client
            .batch_execute(
                "update ring_slots set retired_rot_xid = '4000000000'::xid8; \
                 insert into seg_1 (src_table, key, op, hop_gen) \
                 values ('t', 'gone', 'recompute', 0)",
            )
            .await
            .expect("the original cluster's slot state");
        assert!(super::respond(&mut client, false).await.expect("respond"));
        let slots: Vec<(i16, String, bool, bool)> = client
            .query(
                "select slot, state, rot_xid is null, retired_rot_xid is null \
                 from ring_slots order by slot",
                &[],
            )
            .await
            .expect("slots")
            .iter()
            .map(|row| (row.get(0), row.get(1), row.get(2), row.get(3)))
            .collect();
        assert_eq!(
            slots,
            [
                (0, "active".to_string(), true, true),
                (1, "retiring".to_string(), true, true),
                (2, "retiring".to_string(), true, true),
                (3, "retiring".to_string(), true, true),
            ]
        );
        client
            .batch_execute(
                "insert into seg_1 (src_table, key, op, hop_gen) \
                 values ('t', 'straggler', 'recompute', 0)",
            )
            .await
            .expect("a straggler's row in a retiring slot");
        let sealed = seal::seal(&mut client, "wake")
            .await
            .expect("a seal needs no free slot")
            .sealed_seg_seq;
        assert_eq!(
            seal::rotate(&mut client).await.expect("rotate"),
            Rotation::Deferred { ring_slot: 1 },
            "no batch has drained"
        );
        client
            .execute(
                "update segments set state = 'drained' where seg_seq = $1",
                &[&sealed],
            )
            .await
            .expect("drain the batch");
        assert_eq!(
            seal::rotate(&mut client).await.expect("rotate"),
            Rotation::Rotated { from: 0, to: 1 }
        );
        let held: i64 = client
            .query_one(
                "select count(*) from ring_slots where state = 'retiring' and rot_xid is null",
                &[],
            )
            .await
            .expect("unfinished slots")
            .get(0);
        assert_eq!(held, 0, "rotation recovery took a rot_xid for every slot");
    }

    /// A restored ring nothing writes to never seals, so no batch drains to
    /// give retire an `S_P`. Its emptied slots retire anyway: with no `S_P`
    /// an empty slot is applied. Were they held `retiring`, the build chunk
    /// gate (`staging::build::chunk_allowed`) would wait forever, and every
    /// `RESUME` after the restore that rebuilds over chunks with it.
    #[tokio::test]
    async fn a_quiet_restored_ring_frees_its_empty_slots() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let mut client = testkit::connect_raw(db.dsn()).await;
        assert!(super::respond(&mut client, false).await.expect("respond"));
        assert_eq!(
            crate::staging::seal::rotate(&mut client)
                .await
                .expect("rotate"),
            crate::staging::Rotation::Rotated { from: 0, to: 1 },
            "the next slot is empty, so it retires and the ring rotates"
        );
        assert!(
            crate::staging::build::chunk_allowed(&mut client, 1)
                .await
                .expect("chunk gate"),
            "the slot after the new pointer's is empty and retirable"
        );
    }

    /// A seal and a restore's response, interleaved the way that deadlocked
    /// when the seal took the active segment row before the pointer (#2453):
    /// the seal is held mid-transaction on the active row, the response then
    /// starts, and the seal is released. With the pointer first in both, the
    /// response queues behind the seal and both finish; with the seal's
    /// pointer last, the response queues behind the active row's holder
    /// instead.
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
        let mut sealer = connect().await;

        // Holds the active row, which the seal fences after it locks the
        // pointer.
        let mut holder = connect().await;
        let holder_pid = pid(&holder).await;
        let hold = crate::fence::begin(&mut holder).await.expect("txn");
        hold.execute(
            "select 1 from segments \
             where seg_seq = (select active_seq from segment_pointer) for update",
            &[],
        )
        .await
        .expect("hold the active row");

        let sealer_pid = pid(&sealer).await;
        let sealing = tokio::spawn(async move {
            let sealed = crate::staging::seal::seal(&mut sealer, "wake").await;
            (sealer, sealed)
        });
        let watcher = connect().await;
        // A lock state each side reaches once, not a convergence; a side
        // that never queues fails the wait rather than hanging the test.
        let queued_behind = async |blocker: i32| {
            testkit::wait_blocked_behind(
                &watcher,
                blocker,
                std::time::Duration::from_secs(60),
                || false,
            )
            .await
        };
        // The seal has locked the pointer and queued on the active row.
        assert_eq!(queued_behind(holder_pid).await, Some(sealer_pid));

        let mut responder = connect().await;
        let responder_pid = pid(&responder).await;
        let responding = tokio::spawn(async move {
            let responded = super::respond(&mut responder, false).await;
            (responder, responded)
        });
        // The response has queued behind the seal, on the pointer.
        assert_eq!(queued_behind(sealer_pid).await, Some(responder_pid));
        hold.commit().await.expect("release the active row");

        let (_, sealed) = sealing.await.expect("seal task");
        let (_, responded) = responding.await.expect("response task");
        sealed.expect("the seal finishes");
        assert!(
            responded.expect("the response finishes"),
            "the response ran"
        );
    }

    /// A retire's slot lock and a restore's response, interleaved the way
    /// that deadlocked when the response wrote the registry's rows before it
    /// touched the slot tables (#2463): a retire holds its slot table and is
    /// about to free its `ring_slots` row; the response starts. With the slot
    /// tables first the response queues on the table and the retire
    /// finishes; with the rows first the response holds the retire's row
    /// while it queues on the table (`40P01`).
    #[tokio::test]
    async fn a_retire_and_a_restore_response_take_the_slot_table_and_ring_slots_in_one_order() {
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
        let mut setup = connect().await;
        let crate::staging::Rotation::Rotated { from: slot, .. } =
            crate::staging::seal::rotate(&mut setup)
                .await
                .expect("rotate")
        else {
            panic!("the rotation ran");
        };
        let table = crate::staging::append::ring_table_name(slot).expect("slot table");

        // The retire's two statements (`staging::retire::retire_one`), with
        // the pause between them that the test needs.
        let mut retirer = connect().await;
        let retirer_pid: i32 = retirer
            .query_one("select pg_backend_pid()", &[])
            .await
            .expect("pid")
            .get(0);
        let retire = crate::fence::begin(&mut retirer).await.expect("txn");
        retire
            .batch_execute(&format!(
                "lock table {table} in access exclusive mode nowait"
            ))
            .await
            .expect("the retire's slot lock");

        let mut responder = connect().await;
        let responder_pid: i32 = responder
            .query_one("select pg_backend_pid()", &[])
            .await
            .expect("pid")
            .get(0);
        let responding = tokio::spawn(async move {
            let responded = super::respond(&mut responder, false).await;
            (responder, responded)
        });
        let watcher = connect().await;
        // A lock state the response reaches once, not a convergence; a
        // response that never queues fails the wait rather than hanging.
        assert_eq!(
            testkit::wait_blocked_behind(
                &watcher,
                retirer_pid,
                std::time::Duration::from_secs(60),
                || false,
            )
            .await,
            Some(responder_pid)
        );
        let freed = retire
            .execute(
                "update ring_slots set state = 'free', rot_xid = null, rotated_at = null \
                 where slot = $1 and state = 'retiring'",
                &[&slot],
            )
            .await
            .expect("the retire's row update waits on no one");
        assert_eq!(freed, 1);
        retire.commit().await.expect("retire commits");

        let (_, responded) = responding.await.expect("response task");
        assert!(
            responded.expect("the response finishes"),
            "the response ran"
        );
    }

    /// A multi-segment page's completion and a restore's response: the page
    /// takes each segment's row `FOR NO KEY UPDATE`, ascending `seg_seq`, one
    /// statement per segment, and holds them to its commit. The response
    /// takes every row; in heap order, a newer row stored before an older
    /// one is taken first, and the two wait on each other (`40P01`). Taken
    /// in `seg_seq` order, the response queues on the older row holding no
    /// row the page still needs.
    #[tokio::test]
    async fn a_page_completion_and_a_restore_response_take_segments_in_one_order() {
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
        let mut setup = connect().await;
        crate::staging::seal::seal(&mut setup, "wake")
            .await
            .expect("seal");
        // Rewrites segment 1's row so it is stored after segment 2's: a heap
        // scan meets 2 first.
        setup
            .execute("update segments set state = state where seg_seq = 1", &[])
            .await
            .expect("move segment 1's row");
        let heap_order: Vec<i64> = setup
            .query("select seg_seq from segments", &[])
            .await
            .expect("heap order")
            .into_iter()
            .map(|row| row.get(0))
            .collect();
        assert_eq!(heap_order, [2, 1], "the scan meets the newer row first");

        // The page's completion, segment by segment
        // (`staging::apply::end_segment_step`'s row lock), paused between
        // its two segments.
        let mut pager = connect().await;
        let pager_pid: i32 = pager
            .query_one("select pg_backend_pid()", &[])
            .await
            .expect("pid")
            .get(0);
        let page = crate::fence::begin(&mut pager).await.expect("txn");
        page.execute(
            "select bucket_count from segments where seg_seq = 1 for no key update",
            &[],
        )
        .await
        .expect("the page's first segment");

        let mut responder = connect().await;
        let responder_pid: i32 = responder
            .query_one("select pg_backend_pid()", &[])
            .await
            .expect("pid")
            .get(0);
        let responding = tokio::spawn(async move {
            let responded = super::respond(&mut responder, false).await;
            (responder, responded)
        });
        let watcher = connect().await;
        // A lock state the response reaches once, not a convergence.
        assert_eq!(
            testkit::wait_blocked_behind(
                &watcher,
                pager_pid,
                std::time::Duration::from_secs(60),
                || false,
            )
            .await,
            Some(responder_pid)
        );
        page.execute(
            "select bucket_count from segments where seg_seq = 2 for no key update",
            &[],
        )
        .await
        .expect("the page's second segment waits on no one");
        page.commit().await.expect("page commits");

        let (_, responded) = responding.await.expect("response task");
        assert!(
            responded.expect("the response finishes"),
            "the response ran"
        );
    }
}
