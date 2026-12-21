//! Integration tests for sealing, rotation and the fence (stage 03), run
//! against a real, ephemeral Postgres instance via the shared harness
//! (`testkit::TestCluster`).
//!
//! See docs/staging-and-claiming/03-sealing-and-the-fence.md for the design
//! these tests hold the implementation to. Every test here is meant to fail
//! on a naive implementation: a window located by `xmax(S_k)` alone (the
//! xmax trap), sizing outside the fence's own statement, a notify sent
//! before the fence commits, a rotation that records `rot_xid` before the
//! mirror set, or a mirror set that isn't guarded on the pointer.

use std::time::Duration;
use testkit::connect_raw;

use testkit::TestCluster;
use tokio_postgres::types::PgLsn;
use tokio_postgres::{Client, GenericClient, IsolationLevel, NoTls};
use trellis::config::DEFAULT_SCHEMA;
use trellis::staging::interleave::{PausePoint, PauseScope, with_scope};
use trellis::staging::seal::{self, Rotation};
use trellis::staging::{StagedChange, StagingError, TRUNCATE_SENTINEL_KEY};

use crate::support::pipeline::leave_unfenced;

/// The advisory lock a paused rotation waits on.
const GATE: i64 = 2198;

async fn insert_recompute(client: &Client, table: &str, key: &str) {
    client
        .execute(
            &format!(
                "insert into {table} (src_table, key, op, hop_gen) \
                 values ('orders', $1, 'recompute', 0)"
            ),
            &[&key],
        )
        .await
        .expect("insert recompute row");
}

async fn insert_truncate(client: &Client, table: &str) {
    client
        .execute(
            &format!(
                "insert into {table} (src_table, key, op, lsn, hop_gen) \
                 values ('orders', $1, 'truncate', pg_current_wal_insert_lsn(), 0)"
            ),
            &[&TRUNCATE_SENTINEL_KEY],
        )
        .await
        .expect("insert truncate row");
}

async fn active_pointer(client: &Client) -> (i64, i16) {
    let row = client
        .query_one("select active_seq, ring_slot from segment_pointer", &[])
        .await
        .expect("read pointer");
    (row.get(0), row.get(1))
}

/// The physical identity (`tableoid:ctid`) of the one row matching
/// `(src_table, key)`, wherever in the ring it lives. Used to check
/// "claimed exactly once" without the fold (stage 04).
async fn row_identity(client: &Client, key: &str) -> String {
    let row = client
        .query_one(
            "select tableoid::text || ':' || ctid::text from (
                 select tableoid, ctid, key from seg_0
                 union all select tableoid, ctid, key from seg_1
                 union all select tableoid, ctid, key from seg_2
                 union all select tableoid, ctid, key from seg_3
             ) rows where key = $1",
            &[&key],
        )
        .await
        .expect("locate row by key");
    row.get(0)
}

/// Asserts the row `key` appears in exactly one of `batches`' fence reads —
/// the partition-of-all-rows check the design doc's "disjoint and complete"
/// argument promises — and that each batch's read is the visibility
/// definition ([`assert_window_is_the_visibility_read`]).
async fn assert_claimed_exactly_once(client: &Client, batches: &[i64], key: &str) {
    let identity = row_identity(client, key).await;
    let mut hits = Vec::new();
    for &seg_seq in batches {
        let rows = assert_window_is_the_visibility_read(client, seg_seq).await;
        if rows.contains(&identity) {
            hits.push(seg_seq);
        }
    }
    assert_eq!(
        hits.len(),
        1,
        "row {key:?} should be claimed by exactly one of {batches:?}, but was claimed by {hits:?}"
    );
}

/// The window's definition with nothing located: every row of every slot
/// visible in `S_k` and not in `S_{k-1}` (no predecessor row: no lower
/// bound). The window's `row_txid` literals only locate rows, so its read
/// must equal this one for every batch this build seals.
async fn visibility_oracle(client: &Client, seg_seq: i64) -> Vec<String> {
    let row = client
        .query_one(
            "select k.fence_snapshot::text, p.fence_snapshot::text \
             from segments k left join segments p on p.seg_seq = k.seg_seq - 1 \
             where k.seg_seq = $1",
            &[&seg_seq],
        )
        .await
        .expect("read the batch's fences");
    let (fence, pred): (String, Option<String>) = (row.get(0), row.get(1));
    let arms: Vec<String> = (0..4)
        .map(|slot| {
            format!(
                "select tableoid::text || ':' || ctid::text from seg_{slot} \
                 where pg_visible_in_snapshot(row_txid, $1::text::pg_snapshot) \
                   and ($2::text is null \
                        or not pg_visible_in_snapshot(row_txid, $2::text::pg_snapshot))"
            )
        })
        .collect();
    let mut rows: Vec<String> = client
        .query(&arms.join(" union all "), &[&fence, &pred])
        .await
        .expect("the visibility read")
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    rows.sort();
    rows
}

/// Batch `seg_seq`'s window ([`seal::fenced_rows`]) holds exactly the rows of
/// [`visibility_oracle`]. Returns them.
async fn assert_window_is_the_visibility_read(client: &Client, seg_seq: i64) -> Vec<String> {
    let mut rows = seal::fenced_rows(client, seg_seq)
        .await
        .unwrap_or_else(|e| panic!("fenced_rows({seg_seq}) failed: {e}"));
    rows.sort();
    assert_eq!(
        rows,
        visibility_oracle(client, seg_seq).await,
        "batch {seg_seq}'s window differs from the visibility read"
    );
    rows
}

async fn seal_batch(sealer: &mut Client) -> i64 {
    seal::seal(sealer, "wake")
        .await
        .expect("seal")
        .sealed_seg_seq
}

/// A forced rotation, then a seal: one batch per slot, as the slot numbers
/// of the tests that name them expect.
async fn seal_and_fence(sealer: &mut Client) -> i64 {
    seal::rotate(sealer).await.expect("rotate");
    seal_batch(sealer).await
}

/// The fenced read across the 32-bit xid epoch boundary. The cluster is
/// aged to just short of the boundary ([`TestCluster::age_xids_to_epoch_edge`]).
/// Batch 1 holds a row from epoch 0 and is sealed while a straddler from
/// epoch 0 is still open; the cluster then crosses into epoch 1, the
/// straddler commits, and batch 2 holds a row from epoch 1 and the
/// straddler. Each row is claimed by exactly one batch: `row_txid` and the
/// fences are full `xid8`s. The `fence_xid32` plant, which cuts the fences to
/// 32 bits, loses batch 2's rows.
#[tokio::test]
async fn a_batch_fenced_past_the_epoch_boundary_reads_its_rows() {
    const EPOCH: i64 = 1 << 32;
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    cluster.age_xids_to_epoch_edge(testkit::XID_PAGE);
    let mut sealer = connect_raw(db.dsn()).await;

    insert_recompute(&sealer, "seg_0", "before").await;
    let mut writer = connect_raw(db.dsn()).await;
    let writer_txn = writer.transaction().await.expect("begin writer");
    writer_txn
        .execute(
            "insert into seg_0 (src_table, key, op, hop_gen) \
             values ('orders', 'straddler', 'recompute', 0)",
            &[],
        )
        .await
        .expect("insert straddler");
    assert_eq!(seal_batch(&mut sealer).await, 1);

    cluster.burn_xids(testkit::XID_PAGE);
    writer_txn.commit().await.expect("commit straddler");
    let (_, slot) = active_pointer(&sealer).await;
    insert_recompute(&sealer, &format!("seg_{slot}"), "after").await;
    assert_eq!(seal_batch(&mut sealer).await, 2);

    let txids: Vec<i64> = sealer
        .query(
            "select row_txid::text::bigint from (select row_txid, key from seg_0 \
             union all select row_txid, key from seg_1) r order by key",
            &[],
        )
        .await
        .expect("read the ring's txids")
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    assert!(
        txids[0] > EPOCH && txids[1] < EPOCH && txids[2] < EPOCH,
        "after, before, straddler: {txids:?}"
    );
    for key in ["before", "straddler", "after"] {
        assert_claimed_exactly_once(&sealer, &[1, 2], key).await;
    }
}

/// A writer open across a seal is in that fence's in-progress list: the
/// batch sealed under it can't see its row, and the next batch claims it.
#[tokio::test]
async fn the_straddler_is_claimed_exactly_once() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = connect_raw(db.dsn()).await;

    let mut writer = connect_raw(db.dsn()).await;
    let writer_txn = writer.transaction().await.expect("begin writer");
    writer_txn
        .execute(
            "insert into seg_0 (src_table, key, op, hop_gen) values ('orders', 'straddler', 'recompute', 0)",
            &[],
        )
        .await
        .expect("insert straddler");
    complete_a_later_xid(&sealer).await;

    assert_eq!(seal_batch(&mut sealer).await, 1);
    writer_txn.commit().await.expect("commit straddler");
    assert_eq!(seal_batch(&mut sealer).await, 2);

    assert!(in_fence_xip(&sealer, 1, "straddler").await);
    assert_claimed_exactly_once(&sealer, &[1, 2], "straddler").await;
}

/// Commits a transaction with an xid, so a writer open since before it sits
/// below the next fence's `xmax`, in its in-progress list (a seal takes no
/// xid of its own before its fence).
async fn complete_a_later_xid(client: &Client) {
    client
        .batch_execute("select pg_current_xact_id()")
        .await
        .expect("complete a later xid");
}

/// Whether ring row `key` is in batch `seg_seq`'s fence's in-progress list.
async fn in_fence_xip(client: &Client, seg_seq: i64, key: &str) -> bool {
    client
        .query_one(
            "select exists (select 1 from seg_0 r join segments s on s.seg_seq = $1 \
             where r.key = $2 and r.row_txid in (select pg_snapshot_xip(s.fence_snapshot)))",
            &[&seg_seq, &key],
        )
        .await
        .expect("read the fence's in-progress list")
        .get(0)
}

/// A writer that reads the mirror while a rotation waits to move it lands
/// in the slot rotated away, and stays open across the rest of the
/// rotation and a seal. Its row is claimed exactly once, and a writer after
/// the rotation lands in the new slot.
#[tokio::test]
async fn a_writer_that_reads_the_mirror_before_the_set_is_claimed_exactly_once() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = connect_raw(db.dsn()).await;
    let mut writer = connect_raw(db.dsn()).await;
    let gate = connect_raw(db.dsn()).await;
    gate.execute("select pg_advisory_lock($1)", &[&GATE])
        .await
        .expect("hold the gate");

    let writer_txn = writer.transaction().await.expect("begin writer");
    let scope = PauseScope::new();
    let reached = scope.arm(PausePoint::BeforeMirrorSet, "seg_0", GATE);
    let (rotated, ()) = tokio::join!(with_scope(scope, seal::rotate(&mut sealer)), async {
        reached.await.expect("the rotation reached the mirror set");
        trellis::staging::append(&writer_txn, &[recompute("mid-rotation")])
            .await
            .expect("append while the rotation waits");
        gate.execute("select pg_advisory_unlock($1)", &[&GATE])
            .await
            .expect("release the gate");
    });
    assert_eq!(
        rotated.expect("rotate"),
        Rotation::Rotated { from: 0, to: 1 }
    );
    assert_eq!(ring_table_of(&writer_txn, "mid-rotation").await, "seg_0");

    append_committed(&mut sealer, "after-rotation").await;
    assert_eq!(ring_table_of(&sealer, "after-rotation").await, "seg_1");
    assert_eq!(seal_batch(&mut sealer).await, 1);
    writer_txn.commit().await.expect("commit writer");
    assert_eq!(seal_batch(&mut sealer).await, 2);

    for key in ["mid-rotation", "after-rotation"] {
        assert_claimed_exactly_once(&sealer, &[1, 2], key).await;
    }
}

/// The xmax trap: a writer takes its xid before a seal, as the newest xid in
/// the system, and stays open across it. `xmax(S_1)` is the oldest xid not
/// yet completed when `S_1` was taken, so it is at or below the writer's xid
/// and the writer is not in `S_1`'s in-progress list. Batch 2 must still
/// claim its row (the window's `[xmax(S_1), xmax(S_2))` range), and the idle
/// rule must find it once it commits, or nothing would ever seal it.
#[tokio::test]
async fn the_high_xid_writer_is_claimed_exactly_once_and_makes_a_seal_due() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = connect_raw(db.dsn()).await;

    let mut writer = connect_raw(db.dsn()).await;
    let writer_txn = writer.transaction().await.expect("begin writer");
    writer_txn
        .execute(
            "insert into seg_0 (src_table, key, op, hop_gen) values ('orders', 'xmax-case', 'recompute', 0)",
            &[],
        )
        .await
        .expect("insert xmax-case row");
    let writer_xid: String = writer_txn
        .query_one("select pg_current_xact_id()::text", &[])
        .await
        .expect("the writer's xid")
        .get(0);

    assert_eq!(seal_batch(&mut sealer).await, 1);
    let trapped: bool = sealer
        .query_one(
            "select pg_snapshot_xmax(fence_snapshot) <= $1::text::xid8 \
             from segments where seg_seq = 1",
            &[&writer_xid],
        )
        .await
        .expect("read S_1")
        .get(0);
    assert!(trapped, "the writer's xid is at or above xmax(S_1)");

    writer_txn.commit().await.expect("commit writer");
    let sealed = seal::seal_if_due(&mut sealer, "wake")
        .await
        .expect("seal_if_due")
        .expect("a committed row no fence shows makes a seal due");
    assert_eq!(sealed.sealed_seg_seq, 2);

    assert_claimed_exactly_once(&sealer, &[1, 2], "xmax-case").await;
}

/// A `Recompute` for `key`, the plainest [`trellis::staging::StagedChange`]:
/// the tests below append through the real `trellis::staging::append`, so
/// they exercise the writer's own slot read rather than naming a slot.
fn recompute(key: &str) -> StagedChange {
    StagedChange::Recompute {
        src_table: "orders".to_string(),
        key: key.to_string(),
        hop_gen: 0,
        src_changed: None,
        prior_image: None,
        origin_lsn: None,
    }
}

/// A writer at a snapshot isolation level takes its snapshot with a first
/// `SELECT`, two rotations move the active slot past it, and only then does
/// it append. Read from `segment_pointer`, the active slot comes out of its
/// snapshot (slot 0, two rotations stale), a slot whose `rot_xid` is older
/// than the writer's xid, so retirement may free it under the writer. The
/// writer must read the slot from the snapshot-independent mirror instead,
/// so it lands in the live slot.
async fn a_snapshot_isolation_writer_is_claimed_exactly_once(level: IsolationLevel) {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = connect_raw(db.dsn()).await;

    let mut writer = connect_raw(db.dsn()).await;
    let writer_txn = writer
        .build_transaction()
        .isolation_level(level)
        .start()
        .await
        .expect("begin writer");
    // The first statement fixes the transaction's snapshot: slot 0 active.
    let seen: i16 = writer_txn
        .query_one("select ring_slot from segment_pointer", &[])
        .await
        .expect("take the writer's snapshot")
        .get(0);
    assert_eq!(seen, 0);

    assert_eq!(seal_and_fence(&mut sealer).await, 1);
    assert_eq!(seal_and_fence(&mut sealer).await, 2);

    trellis::staging::append(&writer_txn, &[recompute("snapshot-writer")])
        .await
        .expect("append from the snapshot-isolation writer");
    writer_txn.commit().await.expect("commit writer");
    assert_eq!(ring_table_of(&sealer, "snapshot-writer").await, "seg_2");

    assert_eq!(seal_batch(&mut sealer).await, 3);

    assert_claimed_exactly_once(&sealer, &[1, 2, 3], "snapshot-writer").await;
}

#[tokio::test]
async fn a_repeatable_read_writer_that_took_its_snapshot_before_a_seal_is_claimed_exactly_once() {
    a_snapshot_isolation_writer_is_claimed_exactly_once(IsolationLevel::RepeatableRead).await;
}

#[tokio::test]
async fn a_serializable_writer_that_took_its_snapshot_before_a_seal_is_claimed_exactly_once() {
    a_snapshot_isolation_writer_is_claimed_exactly_once(IsolationLevel::Serializable).await;
}

/// A test-only copy of the pending predicate every release before 0.5.0
/// asks, over ring row `r` of `slot`: the row's batch is the slot's segment
/// when its fence shows the row, else the segment after it; a missing
/// successor is retired, so drained.
fn one_segment_per_slot_pending_sql(slot: i16) -> String {
    let applied = |owner: &str| {
        let bucket = format!("(r.route % {owner}.bucket_count)::int");
        format!(
            "({owner}.state = 'drained' \
              or {owner}.drained_mask & (1::bigint << {bucket}) <> 0 \
              or exists (select 1 from drain_cursor c \
                         where c.seg_seq = {owner}.seg_seq and c.bucket = {bucket} \
                           and (r.route, r.src_table collate \"C\", r.key collate \"C\") \
                               <= (c.after_route, c.after_src_table collate \"C\", \
                                   c.after_key collate \"C\")))"
        )
    };
    format!(
        "exists (select 1 from segments s where s.ring_slot = {slot} and \
             case when s.fence_snapshot is null then true \
                  when pg_visible_in_snapshot(r.row_txid, s.fence_snapshot) then not {own} \
                  else exists (select 1 from segments n \
                               where n.seg_seq = s.seg_seq + 1 \
                                 and not (n.fence_snapshot is not null \
                                          and pg_visible_in_snapshot(r.row_txid, n.fence_snapshot) \
                                          and {successor})) end)",
        own = applied("s"),
        successor = applied("n"),
    )
}

/// Every ring row judged by the owner-batch predicate
/// ([`trellis::staging::converge::ring_rows_pending`]) as by
/// [`one_segment_per_slot_pending_sql`], and kept by the pending range when
/// pending. Returns how many rows are pending.
pub(crate) async fn assert_pending_is_the_one_segment_read(client: &Client, when: &str) -> usize {
    let mut old = std::collections::BTreeMap::new();
    for slot in 0..4i16 {
        for row in client
            .query(
                &format!(
                    "select tableoid::text || ':' || ctid::text, key, {} from seg_{slot} r",
                    one_segment_per_slot_pending_sql(slot)
                ),
                &[],
            )
            .await
            .expect("the one-segment-per-slot predicate")
        {
            old.insert(
                row.get::<_, String>(0),
                (row.get::<_, String>(1), row.get::<_, bool>(2)),
            );
        }
    }
    let new = trellis::staging::converge::ring_rows_pending(client)
        .await
        .expect("the owner-batch predicate");
    assert_eq!(new.len(), old.len(), "{when}: every row is judged once");
    let mut pending = 0;
    for (id, now, in_range) in new {
        let (key, before) = &old[&id];
        assert_eq!(now, *before, "{when}: row {key} ({id})");
        assert!(
            in_range || !now,
            "{when}: the range drops pending row {key}"
        );
        pending += usize::from(now);
    }
    pending
}

/// A batch whose predecessor's registry row is gone while an older row is
/// still live can't read `S_{k-1}`: the window fails loud rather than read
/// the predecessor's rows again. With no row below at all (genesis, a
/// restore, every lower batch retired) the window reads with no lower
/// bound.
#[tokio::test]
async fn a_missing_predecessor_with_an_older_row_live_fails_loud() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = connect_raw(db.dsn()).await;
    let mut app = connect_raw(db.dsn()).await;
    for seg_seq in 1..=3 {
        append_committed(&mut app, &format!("row-{seg_seq}")).await;
        assert_eq!(seal_and_fence(&mut sealer).await, seg_seq);
    }
    sealer
        .execute("delete from segments where seg_seq = 2", &[])
        .await
        .expect("drop batch 2's registry row");
    match seal::fenced_rows(&sealer, 3).await {
        Err(err @ StagingError::MissingFence { .. }) => {
            assert!(
                matches!(
                    err,
                    StagingError::MissingFence {
                        seg_seq: 3,
                        missing: 2
                    }
                ),
                "{err:?}"
            );
            assert!(err.to_string().starts_with("T0258"), "{err}");
        }
        other => panic!("expected MissingFence, got {other:?}"),
    }

    // As a retire leaves them: registry rows gone, their slots empty.
    sealer
        .batch_execute("delete from segments where seg_seq = 1; truncate seg_0, seg_1")
        .await
        .expect("retire batches 1 and 2 by hand");
    let rows = seal::fenced_rows(&sealer, 3)
        .await
        .expect("no row below reads from the empty snapshot");
    let ids = [row_identity(&sealer, "row-3").await];
    assert_eq!(rows, ids, "batch 3 reads its own row, and no older slot's");
}

/// Which ring table (`seg_0`..`seg_3`) holds the one row keyed `key`, as
/// `client` sees the ring.
async fn ring_table_of(client: &impl GenericClient, key: &str) -> String {
    client
        .query_one(
            "select tableoid::regclass::text from (
                 select tableoid, key from seg_0
                 union all select tableoid, key from seg_1
                 union all select tableoid, key from seg_2
                 union all select tableoid, key from seg_3
             ) rows where key = $1",
            &[&key],
        )
        .await
        .expect("locate row's ring table")
        .get(0)
}

/// Appends `key` through the real `trellis::staging::append` in its own
/// committed transaction.
async fn append_committed(client: &mut Client, key: &str) {
    let txn = client.transaction().await.expect("begin append");
    trellis::staging::append(&txn, &[recompute(key)])
        .await
        .expect("append");
    txn.commit().await.expect("commit append");
}

/// `ring_slots.rot_xid` of `slot`, as a full xid.
async fn rot_xid(client: &Client, slot: i16) -> Option<u64> {
    client
        .query_one(
            "select rot_xid::text from ring_slots where slot = $1",
            &[&slot],
        )
        .await
        .expect("read rot_xid")
        .get::<_, Option<String>>(0)
        .map(|xid| xid.parse().expect("an xid8"))
}

/// The crash case: the rotating session dies at `point`, after its flip
/// committed and before `rot_xid` is recorded, with slot 0 `retiring` and
/// no `rot_xid`. A writer that took its xid and read the mirror while it was
/// stopped there lands in `lands_in` and stays open. The next rotation
/// finishes the cut one first: the mirror leaves slot 0, and slot 0's
/// `rot_xid` comes after the writer's xid, so retirement waits for the
/// writer. Its row is claimed exactly once.
async fn a_rotation_cut_at_is_recovered(point: PausePoint, lands_in: &str) {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = connect_raw(db.dsn()).await;
    let monitor = connect_raw(db.dsn()).await;
    let gate = connect_raw(db.dsn()).await;
    gate.execute("select pg_advisory_lock($1)", &[&GATE])
        .await
        .expect("hold the gate");

    let mut writer = connect_raw(db.dsn()).await;
    let writer_txn = writer.transaction().await.expect("begin writer");
    let scope = PauseScope::new();
    let reached = scope.arm(point, "seg_0", GATE);
    let rotation = tokio::spawn(with_scope(
        scope,
        async move { seal::rotate(&mut sealer).await },
    ));
    let at = reached.await.expect("the rotation reached its pause");
    trellis::staging::append(&writer_txn, &[recompute("cut")])
        .await
        .expect("append while the rotation is stopped");
    assert_eq!(ring_table_of(&writer_txn, "cut").await, lands_in);
    let writer_xid: u64 = writer_txn
        .query_one("select pg_current_xact_id()::text", &[])
        .await
        .expect("the writer's xid")
        .get::<_, String>(0)
        .parse()
        .expect("an xid8");

    monitor
        .execute("select pg_terminate_backend($1)", &[&at.backend_pid])
        .await
        .expect("terminate the rotating session");
    let cut = rotation.await.expect("rotation task");
    assert!(cut.is_err(), "the rotation died at {point:?}: {cut:?}");
    gate.execute("select pg_advisory_unlock($1)", &[&GATE])
        .await
        .expect("release the gate");
    assert_eq!(rot_xid(&monitor, 0).await, None, "the cut left no rot_xid");

    let mut recoverer = connect_raw(db.dsn()).await;
    assert_eq!(
        seal::rotate(&mut recoverer).await.expect("rotate"),
        Rotation::Rotated { from: 1, to: 2 }
    );
    let recorded = rot_xid(&recoverer, 0)
        .await
        .expect("recovery records rot_xid");
    assert!(
        recorded > writer_xid,
        "slot 0's rot_xid ({recorded}) is after the writer that read it ({writer_xid})"
    );
    append_committed(&mut recoverer, "after-recovery").await;
    assert_eq!(ring_table_of(&recoverer, "after-recovery").await, "seg_2");

    assert_eq!(seal_batch(&mut recoverer).await, 1);
    writer_txn.commit().await.expect("commit writer");
    assert_eq!(seal_batch(&mut recoverer).await, 2);
    for key in ["cut", "after-recovery"] {
        assert_claimed_exactly_once(&recoverer, &[1, 2], key).await;
    }
}

#[tokio::test]
async fn a_rotation_cut_before_the_mirror_set_is_recovered_and_the_writer_is_claimed_exactly_once()
{
    a_rotation_cut_at_is_recovered(PausePoint::BeforeMirrorSet, "seg_0").await;
}

#[tokio::test]
async fn a_rotation_cut_before_rot_xid_is_recovered_and_the_writer_is_claimed_exactly_once() {
    a_rotation_cut_at_is_recovered(PausePoint::BeforeRotXid, "seg_1").await;
}

/// The guard on the mirror set: a rotation stalled before its mirror set is
/// finished by the next rotation, which then rotates again and moves the
/// mirror to slot 2. When the stalled one resumes, setting the mirror back
/// to slot 1 would send writers into a `retiring` slot whose `rot_xid` they
/// are younger than, so retirement could free it under them. The stalled
/// set must leave the mirror alone.
#[tokio::test]
async fn a_stalled_rotation_does_not_move_the_mirror_backwards() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = connect_raw(db.dsn()).await;
    let mut other = connect_raw(db.dsn()).await;
    let gate = connect_raw(db.dsn()).await;
    gate.execute("select pg_advisory_lock($1)", &[&GATE])
        .await
        .expect("hold the gate");

    let scope = PauseScope::new();
    let reached = scope.arm(PausePoint::BeforeMirrorSet, "seg_0", GATE);
    let (stalled, overtaking) = tokio::join!(with_scope(scope, seal::rotate(&mut sealer)), async {
        reached.await.expect("the rotation reached the mirror set");
        let rotated = seal::rotate(&mut other)
            .await
            .expect("rotate past the stall");
        gate.execute("select pg_advisory_unlock($1)", &[&GATE])
            .await
            .expect("release the gate");
        rotated
    });
    assert_eq!(overtaking, Rotation::Rotated { from: 1, to: 2 });
    assert_eq!(
        stalled.expect("the stalled rotation"),
        Rotation::Rotated { from: 0, to: 1 }
    );

    let (first, second) = (rot_xid(&other, 0).await, rot_xid(&other, 1).await);
    assert!(
        first.is_some() && first < second,
        "slot 0 finished before slot 1 rotated: {first:?}, {second:?}"
    );
    append_committed(&mut other, "after-stall").await;
    assert_eq!(ring_table_of(&other, "after-stall").await, "seg_2");
}

/// Two seals on two connections at once take turns on the pointer row: both
/// succeed, one after the other, and seal distinct batches.
#[tokio::test]
async fn a_raced_seal_seals_in_turn_instead_of_double_sealing() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;

    let mut client_a = connect_raw(db.dsn()).await;
    let mut client_b = connect_raw(db.dsn()).await;
    insert_recompute(&client_a, "seg_0", "raced").await;

    let (result_a, result_b) = tokio::join!(
        seal::seal(&mut client_a, "wake"),
        seal::seal(&mut client_b, "wake"),
    );
    let mut sealed = [
        result_a.expect("seal a").sealed_seg_seq,
        result_b.expect("seal b").sealed_seg_seq,
    ];
    sealed.sort();
    assert_eq!(sealed, [1, 2], "each seal fenced its own batch");
    assert_eq!(active_pointer(&client_a).await, (3, 0));
    let fenced: i64 = client_a
        .query_one(
            "select count(*) from segments where state = 'sealed' and fence_snapshot is not null",
            &[],
        )
        .await
        .expect("count sealed segments")
        .get(0);
    assert_eq!(fenced, 2);
    assert_claimed_exactly_once(&client_a, &[1, 2], "raced").await;
}

/// A seal queued on the pointer row behind another sealer reads the pointer
/// that sealer left, not the one its own statement first saw, and seals the
/// next batch rather than reporting `Raced`. The first sealer is played by
/// hand so it holds the pointer until the second has queued.
#[tokio::test]
async fn a_seal_queued_behind_another_seals_the_next_batch() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut first = connect_raw(db.dsn()).await;
    let mut second = connect_raw(db.dsn()).await;
    let observer = connect_raw(db.dsn()).await;
    insert_recompute(&first, "seg_0", "before").await;

    let held = first.transaction().await.expect("begin");
    let pid: i32 = held
        .query_one(
            "select pg_backend_pid() from segment_pointer for update",
            &[],
        )
        .await
        .expect("hold the pointer")
        .get(0);
    let queued = tokio::spawn(async move {
        let outcome = seal::seal(&mut second, "wake").await;
        (second, outcome)
    });
    testkit::wait_blocked_behind(&observer, pid, Duration::from_secs(60), || {
        queued.is_finished()
    })
    .await
    .expect("the second seal queues on the pointer");
    held.batch_execute(
        "update segments set state = 'sealed', sealed_at = now(), \
                fence_snapshot = pg_current_snapshot(), row_count = 1, bucket_count = 1, \
                src_tables = '{}', truncated_tables = '{}' \
          where seg_seq = 1; \
         insert into segments (seg_seq, ring_slot, state) values (2, null, 'active'); \
         update segment_pointer set active_seq = 2",
    )
    .await
    .expect("the first seal");
    held.commit().await.expect("commit the first seal");
    let (_, outcome) = queued.await.expect("the second seal's task");
    assert_eq!(
        outcome.expect("the second seal").sealed_seg_seq,
        2,
        "the queued seal fenced the batch the first one left active"
    );
    assert_eq!(active_pointer(&observer).await, (3, 0));
}

async fn mark_drained(client: &Client, seg_seq: i64) {
    client
        .execute(
            "update segments set state = 'drained' where seg_seq = $1",
            &[&seg_seq],
        )
        .await
        .expect("mark segment drained");
}

/// Three rotations with nothing drained leave no free slot: the next
/// rotation runs one retirement pass, still finds none, and is deferred.
/// Writers stay on the active slot and seals go on. Once the oldest batches
/// drain, the rotation's retirement pass frees slot 0 and its retried flip
/// takes it.
#[tokio::test]
async fn a_deferred_rotation_runs_retirement_then_retries_once() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = connect_raw(db.dsn()).await;

    for seg_seq in 1..=3 {
        assert_eq!(seal_and_fence(&mut sealer).await, seg_seq);
    }
    assert_eq!(active_pointer(&sealer).await, (4, 3));

    append_committed(&mut sealer, "deferred").await;
    assert_eq!(
        seal::rotate(&mut sealer).await.expect("rotate"),
        Rotation::Deferred { ring_slot: 0 }
    );
    assert_eq!(seal_batch(&mut sealer).await, 4);
    append_committed(&mut sealer, "still-deferred").await;
    assert_eq!(ring_table_of(&sealer, "still-deferred").await, "seg_3");

    mark_drained(&sealer, 1).await;
    mark_drained(&sealer, 2).await;
    assert_eq!(
        seal::rotate(&mut sealer).await.expect("rotate"),
        Rotation::Rotated { from: 3, to: 0 }
    );
    append_committed(&mut sealer, "after").await;
    assert_eq!(ring_table_of(&sealer, "after").await, "seg_0");

    // Pruning deletes the registry rows below the drained prefix's own row,
    // segment 2's; segment 2 stays, as `S_P`.
    let remaining: Vec<i64> = sealer
        .query("select seg_seq from segments order by seg_seq", &[])
        .await
        .expect("read segments")
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(remaining, vec![2, 3, 4, 5]);

    assert_eq!(seal_batch(&mut sealer).await, 5);
    for key in ["deferred", "still-deferred", "after"] {
        assert_claimed_exactly_once(&sealer, &[3, 4, 5], key).await;
    }
}

/// A `sealed` row with no fence, as an older release's seal left it when
/// cut between its phases: the window fails loud rather than guess.
#[tokio::test]
async fn a_sealed_but_unfenced_segment_fails_loud_rather_than_guessing() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let sealer = connect_raw(db.dsn()).await;

    let unfenced = leave_unfenced(&sealer).await;

    match seal::fenced_rows(&sealer, unfenced).await {
        Err(err @ StagingError::MissingFence { seg_seq, missing }) => {
            assert_eq!((seg_seq, missing), (unfenced, unfenced));
            assert!(err.to_string().starts_with("T0258"), "{err}");
        }
        other => panic!("expected MissingFence, got {other:?}"),
    }
}

/// The truncate barrier's seal-time half: a batch containing a
/// truncate sentinel must seal single-bucket regardless of its row count —
/// the whole-keyspace clear and any same-batch post-truncate writes need to
/// run as one atomic Phase-3 transaction, never split across workers — and
/// `segments.has_truncate` must be set so `apply::next_claimable_segment`
/// can find it. A batch with no truncate at all, well past the split
/// threshold, is sealed alongside it in the same test as the negative case.
#[tokio::test]
async fn a_truncate_bearing_batch_seals_single_bucket_with_has_truncate_set() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = connect_raw(db.dsn()).await;

    // Enough rows to clear MIN_ROWS_TO_SPLIT on its own — proving
    // `has_truncate` overrides the row-count-driven split, not merely
    // coincides with a small batch.
    for i in 0..2000 {
        insert_recompute(&sealer, "seg_0", &format!("row-{i}")).await;
    }
    insert_truncate(&sealer, "seg_0").await;
    sealer
        .execute(
            "insert into seg_0 (src_table, key, op, hop_gen) \
             values ('customers', 'c-1', 'recompute', 0)",
            &[],
        )
        .await
        .expect("insert a row of another table");

    let sealed = seal_batch(&mut sealer).await;
    assert_eq!(
        seal_tables(&sealer, sealed).await,
        (
            Some(vec!["customers".to_string(), "orders".to_string()]),
            Some(vec!["orders".to_string()])
        ),
        "the seal records every table the batch holds, and the one it truncates"
    );

    let (bucket_count, has_truncate, _) = seal_decisions(&sealer, sealed).await;
    assert_eq!(
        bucket_count, 1,
        "a truncate-bearing batch must seal single-bucket even past the split threshold"
    );
    assert!(has_truncate, "has_truncate must be set at seal time");

    // A second, ordinary batch (well past the split threshold, no truncate)
    // seals normally — has_truncate must not spill over from the first.
    for i in 0..2000 {
        insert_recompute(&sealer, "seg_0", &format!("row2-{i}")).await;
    }
    let sealed2 = seal_batch(&mut sealer).await;
    let (bucket_count2, has_truncate2, _) = seal_decisions(&sealer, sealed2).await;
    assert!(
        bucket_count2 > 1,
        "a truncate-free batch past the split threshold must still split"
    );
    assert!(
        !has_truncate2,
        "has_truncate must not spill over from an earlier segment"
    );
    assert_eq!(
        seal_tables(&sealer, sealed2).await,
        (Some(vec!["orders".to_string()]), Some(vec![])),
        "a batch with no truncate truncates no table"
    );

    // An empty batch holds no table: `NULL` would mean every table.
    let sealed3 = seal_batch(&mut sealer).await;
    assert_eq!(
        seal_tables(&sealer, sealed3).await,
        (Some(vec![]), Some(vec![])),
        "an empty batch records empty sets"
    );
}

/// `(src_tables, truncated_tables)` for `seg_seq`, each sorted.
async fn seal_tables(client: &Client, seg_seq: i64) -> (Option<Vec<String>>, Option<Vec<String>>) {
    let row = client
        .query_one(
            "select (select array_agg(t order by t) filter (where t is not null) \
                     from unnest(src_tables) t), \
                    (select array_agg(t order by t) filter (where t is not null) \
                     from unnest(truncated_tables) t), \
                    src_tables is null, truncated_tables is null \
             from segments where seg_seq = $1",
            &[&seg_seq],
        )
        .await
        .expect("read segment tables");
    let sorted = |i: usize, null: usize| -> Option<Vec<String>> {
        if row.get::<_, bool>(null) {
            None
        } else {
            Some(row.get::<_, Option<Vec<String>>>(i).unwrap_or_default())
        }
    };
    (sorted(0, 2), sorted(1, 3))
}

/// A truncate row, as capture would stage one.
fn truncate_change() -> StagedChange {
    StagedChange::Truncate {
        src_table: "orders".to_string(),
        lsn: PgLsn::from(1),
        origin_lsn: None,
        src_changed: None,
    }
}

/// Appends enough committed rows through the real `append` to clear
/// `MIN_ROWS_TO_SPLIT` on their own, so a batch holding them would split
/// into `SEG_BUCKETS` buckets unless a truncate forces one.
async fn append_past_the_split_threshold(client: &mut Client, prefix: &str) -> i64 {
    let rows = trellis::staging::MIN_ROWS_TO_SPLIT * 2;
    let changes: Vec<StagedChange> = (0..rows)
        .map(|i| recompute(&format!("{prefix}-{i}")))
        .collect();
    let txn = client.transaction().await.expect("begin bulk append");
    trellis::staging::append(&txn, &changes)
        .await
        .expect("bulk append");
    txn.commit().await.expect("commit bulk append");
    rows
}

/// `(bucket_count, has_truncate, row_count)` for `seg_seq`.
async fn seal_decisions(client: &Client, seg_seq: i64) -> (i16, bool, i64) {
    let row = client
        .query_one(
            "select bucket_count, has_truncate, row_count from segments where seg_seq = $1",
            &[&seg_seq],
        )
        .await
        .expect("read segment row");
    (row.get(0), row.get(1), row.get(2))
}

/// A writer's truncate open across seal 1 is in `S_1`'s in-progress list, so
/// batch 2 claims it. Batch 2 also holds enough rows of its own to split;
/// the barrier must still see the truncate, so batch 2 carries
/// `has_truncate` and seals single-bucket, and batch 1 does not.
#[tokio::test]
async fn a_truncate_open_across_a_seal_reaches_the_next_batchs_barrier() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = connect_raw(db.dsn()).await;

    append_committed(&mut sealer, "batch-1").await;

    let mut writer = connect_raw(db.dsn()).await;
    let writer_txn = writer.transaction().await.expect("begin writer");
    trellis::staging::append(&writer_txn, &[truncate_change()])
        .await
        .expect("append the truncate before the seal");

    assert_eq!(seal_batch(&mut sealer).await, 1);
    writer_txn.commit().await.expect("commit writer");

    let bulk = append_past_the_split_threshold(&mut sealer, "batch-2").await;
    assert_eq!(seal_batch(&mut sealer).await, 2);

    assert_claimed_exactly_once(&sealer, &[1, 2], TRUNCATE_SENTINEL_KEY).await;
    let rows_2 = seal::fenced_rows(&sealer, 2).await.expect("fenced rows 2");
    assert!(
        rows_2.contains(&row_identity(&sealer, TRUNCATE_SENTINEL_KEY).await),
        "batch 2 claims the truncate"
    );

    let (bucket_count_1, has_truncate_1, row_count_1) = seal_decisions(&sealer, 1).await;
    assert!(!has_truncate_1, "batch 1 never sees the truncate");
    assert_eq!(seal_tables(&sealer, 1).await.1, Some(vec![]));
    assert_eq!(
        seal_tables(&sealer, 2).await.1,
        Some(vec!["orders".to_string()]),
        "batch 2 records the truncate it holds"
    );
    assert_eq!((bucket_count_1, row_count_1), (1, 1));

    let (bucket_count_2, has_truncate_2, row_count_2) = seal_decisions(&sealer, 2).await;
    assert!(
        has_truncate_2,
        "batch 2 holds the truncate, so has_truncate"
    );
    assert_eq!(
        bucket_count_2, 1,
        "a truncate-bearing batch seals single-bucket"
    );
    assert_eq!(
        row_count_2,
        bulk + 1,
        "row_count counts the late truncate with the batch's own rows"
    );
}

/// A late row of another table, open across seal 1 and so claimed by
/// batch 2, is in batch 2's `src_tables`: batch 2 applies it, so a truncate
/// of that table must order against batch 2.
#[tokio::test]
async fn a_late_row_open_across_a_seal_records_its_table_in_the_next_batch() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = connect_raw(db.dsn()).await;

    append_committed(&mut sealer, "batch-1").await;
    let mut writer = connect_raw(db.dsn()).await;
    let writer_txn = writer.transaction().await.expect("begin writer");
    let late = StagedChange::Recompute {
        src_table: "customers".to_string(),
        key: "late".to_string(),
        hop_gen: 0,
        src_changed: None,
        prior_image: None,
        origin_lsn: None,
    };
    trellis::staging::append(&writer_txn, &[late])
        .await
        .expect("append the late row before the seal");
    assert_eq!(seal_batch(&mut sealer).await, 1);
    writer_txn.commit().await.expect("commit writer");

    append_committed(&mut sealer, "batch-2").await;
    assert_eq!(seal_batch(&mut sealer).await, 2);

    assert_eq!(
        seal_tables(&sealer, 1).await,
        (Some(vec!["orders".to_string()]), Some(vec![]))
    );
    assert_eq!(
        seal_tables(&sealer, 2).await,
        (
            Some(vec!["customers".to_string(), "orders".to_string()]),
            Some(vec![])
        ),
        "batch 2 records the table of the late row it holds"
    );
}

/// The seal `pg_notify`s `wake_channel` from the statement that publishes
/// the fence, so the notify is delivered when the seal's transaction
/// commits: a `LISTEN` connection never observes it before a separate
/// connection can see the fence it announces.
#[tokio::test]
async fn seal_notify_is_only_delivered_after_the_fence_is_visible() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;

    // A dedicated LISTEN connection, driven on its own task so its
    // `Connection` future keeps polling for asynchronous notifications
    // rather than being spawned-and-ignored like `connect_raw`.
    let (listener, mut connection) = tokio_postgres::connect(db.dsn(), NoTls)
        .await
        .expect("connect listener");

    // Drive `connection` *before* issuing anything on `listener`: nothing is
    // flushed or read back until something polls `connection`, so issuing
    // `batch_execute` first would hang forever.
    let (notify_tx, mut notify_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
    tokio::spawn(async move {
        loop {
            match std::future::poll_fn(|cx| connection.poll_message(cx)).await {
                Some(Ok(tokio_postgres::AsyncMessage::Notification(_))) => {
                    let _ = notify_tx.send(());
                }
                Some(Ok(_)) => continue,
                _ => break,
            }
        }
    });

    listener
        .batch_execute(&format!(
            "set search_path to {DEFAULT_SCHEMA}, public; set datestyle to 'ISO, YMD'; set bytea_output to 'hex'; listen wake"
        ))
        .await
        .expect("listen");

    let mut sealer = connect_raw(db.dsn()).await;
    insert_recompute(&sealer, "seg_0", "k1").await;
    let sealed = seal_batch(&mut sealer).await;

    tokio::time::timeout(Duration::from_secs(5), notify_rx.recv())
        .await
        .expect("must receive the notification")
        .expect("channel must not have closed");

    let observer = connect_raw(db.dsn()).await;
    let fence_is_published: bool = observer
        .query_one(
            "select fence_snapshot is not null from segments where seg_seq = $1",
            &[&sealed],
        )
        .await
        .expect("read segment fence")
        .get(0);
    assert!(
        fence_is_published,
        "the fence must already be published by the time the notify is observed"
    );
}

/// A segment's `has_truncate`, `row_count` and `bucket_count` are column
/// defaults until its fence is published, so `next_claimable_segments` must
/// not hand out a segment before then. Here segment 2 holds a truncate and
/// is left `sealed` without a fence, as an older release's seal cut between
/// its phases leaves it. Returned unfenced, it would read as an ordinary
/// empty batch and be coalesced behind segment 1. The next seal completes
/// it, sized, and moves the pointer no further.
#[tokio::test]
async fn next_claimable_segments_skips_a_segment_whose_fence_is_not_published() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = connect_raw(db.dsn()).await;

    append_committed(&mut sealer, "batch-1").await;
    assert_eq!(seal_batch(&mut sealer).await, 1);

    let txn = sealer.transaction().await.expect("begin truncate");
    trellis::staging::append(&txn, &[truncate_change()])
        .await
        .expect("append the truncate");
    txn.commit().await.expect("commit truncate");

    assert_eq!(leave_unfenced(&sealer).await, 2);

    let before = trellis::staging::apply::next_claimable_segments(&sealer, 1_000_000)
        .await
        .expect("next claimable before the fence");
    assert_eq!(before, vec![1], "an unfenced segment is not claimable");

    assert_eq!(seal_batch(&mut sealer).await, 2, "the seal completes it");
    assert_eq!(active_pointer(&sealer).await.0, 3);
    let (bucket_count, has_truncate, row_count) = seal_decisions(&sealer, 2).await;
    assert_eq!((bucket_count, has_truncate, row_count), (1, true, 1));

    let after = trellis::staging::apply::next_claimable_segments(&sealer, 1_000_000)
        .await
        .expect("next claimable after the fence");
    assert_eq!(
        after,
        vec![1],
        "the fenced truncate-bearing segment is a barrier, never coalesced"
    );
}
