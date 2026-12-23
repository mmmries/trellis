//! The ring's `row_txid` index (`trellis::staging::ring_index`): each test
//! is one transition of where it is built, on a real ring. Retire's
//! truncate, the flip onto a free slot, a slot behind every writer, a slot a
//! writer may still reach, a locked slot, an `INVALID` index, a build that
//! dies before its commit, and the window's plan with and without it
//! (docs/staging-and-claiming/02-the-staging-ring.md#the-objects).
//!
//! Nothing here waits on a clock: a step that must not block runs under a
//! timeout that only a hang reaches.

use std::time::Duration;

use testkit::TestCluster;
use testkit::connect_raw;
use tokio_postgres::Client;
use trellis::staging::ring_index::{
    SlotIndex, bootstrap_ring_indexes, build_if_behind_every_writer, slot_states,
};
use trellis::staging::{converge, retire, seal};

/// Long enough for a loaded box, and reached only by a step that blocks.
const NEVER_BLOCKS: Duration = Duration::from_secs(30);

/// A forced rotation, then a seal.
async fn seal_and_fence(sealer: &mut Client) -> i64 {
    seal::rotate(sealer).await.expect("rotate");
    let outcome = seal::seal(sealer, "wake").await.expect("seal");
    outcome.sealed_seg_seq
}

async fn mark_drained(client: &Client, seg_seq: i64) {
    client
        .execute(
            "update segments set state = 'drained' where seg_seq = $1",
            &[&seg_seq],
        )
        .await
        .expect("mark drained");
}

async fn insert_rows(client: &Client, slot: i16, n: i64) {
    client
        .execute(
            &format!(
                "insert into seg_{slot} (src_table, key, op, hop_gen) \
                 select 'orders', g::text, 'recompute', 0 from generate_series(1, $1::int8) g"
            ),
            &[&n],
        )
        .await
        .expect("insert rows");
}

async fn indexes(client: &Client) -> Vec<SlotIndex> {
    slot_states(client)
        .await
        .expect("slot states")
        .into_iter()
        .map(|state| state.index)
        .collect()
}

async fn index_oid(client: &Client, slot: i16) -> Option<u32> {
    client
        .query_one(
            &format!("select to_regclass('seg_{slot}_row_txid_idx')::oid"),
            &[],
        )
        .await
        .expect("index oid")
        .get(0)
}

async fn active_slot(client: &Client) -> i16 {
    client
        .query_one("select ring_slot from segment_pointer", &[])
        .await
        .expect("pointer")
        .get(0)
}

/// The behind-every-writer pass, failing the test if it blocks.
async fn pass(client: &mut Client) -> Vec<i16> {
    tokio::time::timeout(NEVER_BLOCKS, bootstrap_ring_indexes(client))
        .await
        .expect("the pass never waits on a lock")
        .expect("bootstrap pass")
}

/// Leaves an `INVALID` `seg_{slot}_row_txid_idx`: a `CONCURRENTLY` build
/// cancelled while it waits out an open writer on the slot.
async fn plant_invalid_index(dsn: &str, slot: i16) {
    let mut holder = connect_raw(dsn).await;
    let hold = holder.transaction().await.expect("begin holder");
    hold.execute(
        &format!(
            "insert into seg_{slot} (src_table, key, op, hop_gen) \
             values ('orders', 'h', 'recompute', 0)"
        ),
        &[],
    )
    .await
    .expect("holder insert");
    let builder = connect_raw(dsn).await;
    builder
        .batch_execute("set statement_timeout = '300ms'")
        .await
        .expect("timeout");
    let err = builder
        .batch_execute(&format!(
            "create index concurrently seg_{slot}_row_txid_idx on seg_{slot} (row_txid)"
        ))
        .await
        .expect_err("the build waits on the holder and is cancelled");
    assert!(format!("{err:?}").contains("57014"), "{err:?}");
    hold.rollback().await.expect("rollback holder");
}

/// Retire builds the index after the truncate, and every later truncate
/// keeps it (the same index, by OID): one build per slot for life.
#[tokio::test]
async fn retire_builds_the_index_and_later_truncates_keep_it() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = connect_raw(db.dsn()).await;

    insert_rows(&sealer, 0, 1000).await;
    seal_and_fence(&mut sealer).await; // 1, slot 0
    insert_rows(&sealer, 1, 1).await; // batch 2 holds slot 1
    seal_and_fence(&mut sealer).await; // 2, slot 1
    mark_drained(&sealer, 1).await;
    assert_eq!(indexes(&sealer).await[0], SlotIndex::Missing);

    let retired = retire::retire_drained_segments(&mut sealer)
        .await
        .expect("retire");
    assert_eq!(retired, vec![0]);
    assert_eq!(indexes(&sealer).await[0], SlotIndex::Valid);
    let oid = index_oid(&sealer, 0).await;

    // Reused: the ring wraps back onto slot 0 (batch 5), which retires again.
    for _ in 0..6 {
        let slot = active_slot(&sealer).await;
        insert_rows(&sealer, slot, 10).await;
        seal_and_fence(&mut sealer).await;
        sealer
            .batch_execute("update segments set state = 'drained' where state = 'sealed'")
            .await
            .expect("drain");
        retire::retire_drained_segments(&mut sealer)
            .await
            .expect("retire");
    }
    let batch_5_live: bool = sealer
        .query_one(
            "select exists (select 1 from segments where seg_seq = 5)",
            &[],
        )
        .await
        .expect("registry")
        .get(0);
    assert!(!batch_5_live, "slot 0's second batch retired");
    assert_eq!(indexes(&sealer).await[0], SlotIndex::Valid);
    assert_eq!(index_oid(&sealer, 0).await, oid, "the truncate keeps it");
}

async fn has_origin_lsn_index(client: &Client, slot: i16) -> bool {
    client
        .query_one(
            &format!("select to_regclass('seg_{slot}_origin_lsn_idx') is not null"),
            &[],
        )
        .await
        .expect("origin_lsn index")
        .get(0)
}

/// `row_txid`'s is the ring's only per-row index: a ring no writer reaches
/// yet (no capture triggers) is migrated without the `origin_lsn` index.
#[tokio::test]
async fn a_new_ring_has_no_origin_lsn_index() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let client = connect_raw(db.dsn()).await;
    for slot in 0..4 {
        assert!(!has_origin_lsn_index(&client, slot).await, "slot {slot}");
    }
}

/// A ring migrated while writers reached it keeps V2's `origin_lsn` index
/// until each slot's retire drops it after the truncate; the other slots
/// keep theirs until their own retire.
#[tokio::test]
async fn retire_drops_an_older_rings_origin_lsn_index() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = connect_raw(db.dsn()).await;
    for slot in 0..4 {
        sealer
            .batch_execute(&format!(
                "create index seg_{slot}_origin_lsn_idx on seg_{slot} (origin_lsn)"
            ))
            .await
            .expect("an older ring's index");
    }

    insert_rows(&sealer, 0, 1000).await;
    seal_and_fence(&mut sealer).await; // 1, slot 0
    insert_rows(&sealer, 1, 1).await; // batch 2 holds slot 1
    seal_and_fence(&mut sealer).await; // 2, slot 1
    mark_drained(&sealer, 1).await;
    let retired = tokio::time::timeout(NEVER_BLOCKS, retire::retire_drained_segments(&mut sealer))
        .await
        .expect("retire takes no new lock")
        .expect("retire");
    assert_eq!(retired, vec![0]);
    assert!(!has_origin_lsn_index(&sealer, 0).await, "retired slot 0");
    for slot in 1..4 {
        assert!(has_origin_lsn_index(&sealer, slot).await, "slot {slot}");
    }
}

/// An `INVALID` index (a failed `CONCURRENTLY` build) counts as missing for
/// status, is left alone by the pass and the flip, and is made valid by the
/// truncate in retire's transaction: no drop, no rebuild.
#[tokio::test]
async fn an_invalid_index_is_left_for_retire_whose_truncate_makes_it_valid() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = connect_raw(db.dsn()).await;

    insert_rows(&sealer, 0, 1000).await;
    seal_and_fence(&mut sealer).await;
    insert_rows(&sealer, 1, 1).await; // batch 2 holds slot 1
    seal_and_fence(&mut sealer).await;
    plant_invalid_index(db.dsn(), 0).await;
    assert_eq!(indexes(&sealer).await[0], SlotIndex::Invalid);
    let unindexed = trellis::staging::ring_index::unindexed_ring_slots(&sealer)
        .await
        .expect("unindexed");
    assert!(unindexed.contains(&0), "{unindexed:?}");

    // Slot 0 is behind every writer, but its index isn't missing.
    let states = slot_states(&sealer).await.expect("states");
    assert!(!states[0].buildable, "{states:?}");
    assert!(!pass(&mut sealer).await.contains(&0));
    assert_eq!(indexes(&sealer).await[0], SlotIndex::Invalid);

    mark_drained(&sealer, 1).await;
    let retired = retire::retire_drained_segments(&mut sealer)
        .await
        .expect("retire");
    assert_eq!(retired, vec![0]);
    assert_eq!(indexes(&sealer).await[0], SlotIndex::Valid);
}

/// The flip builds the (free, empty) next slot's index before the pointer
/// moves; the pass leaves free slots and builds the rotated-away genesis
/// slot once it is behind every writer.
#[tokio::test]
async fn the_flip_builds_the_next_slot_and_the_pass_leaves_free_slots() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut c = connect_raw(db.dsn()).await;

    assert!(pass(&mut c).await.is_empty());
    assert_eq!(indexes(&c).await, vec![SlotIndex::Missing; 4]);
    insert_rows(&c, 0, 10).await;
    seal_and_fence(&mut c).await; // flip to slot 1
    use SlotIndex::{Missing, Valid};
    assert_eq!(indexes(&c).await, vec![Missing, Valid, Missing, Missing]);
    assert_eq!(pass(&mut c).await, vec![0]);
    assert_eq!(indexes(&c).await, vec![Valid, Valid, Missing, Missing]);
}

/// Around the ring twice, every flip activates a slot that has its index,
/// whatever arm built it.
#[tokio::test]
async fn the_flip_never_activates_a_slot_without_its_index() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut c = connect_raw(db.dsn()).await;

    for round in 0..8 {
        let slot = active_slot(&c).await;
        insert_rows(&c, slot, 10).await;
        seal_and_fence(&mut c).await;
        let active = active_slot(&c).await;
        assert_eq!(
            indexes(&c).await[active as usize],
            SlotIndex::Valid,
            "round {round}: slot {active} active without its index"
        );
        c.batch_execute("update segments set state = 'drained' where state = 'sealed'")
            .await
            .expect("drain");
        retire::retire_drained_segments(&mut c)
            .await
            .expect("retire");
    }
}

/// A rotation's flip from slot 0 to slot 1, as one that stopped before its
/// mirror set leaves it (with no index built on slot 1).
async fn flip_without_mirror_set(c: &Client) {
    c.batch_execute(
        "update ring_slots set state = 'active', rotated_at = now() where slot = 1; \
         update ring_slots set state = 'retiring', rot_xid = null, rotated_at = now() \
          where slot = 0; \
         update segment_pointer set ring_slot = 1",
    )
    .await
    .expect("flip");
}

/// A free next slot that someone else holds a lock on (a manual `VACUUM`)
/// doesn't hold the flip: it goes ahead without the index, which the slot
/// gets at its retire.
#[tokio::test]
async fn a_locked_free_slot_never_holds_the_flip() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut c = connect_raw(db.dsn()).await;
    insert_rows(&c, 0, 10).await;

    let mut holder = connect_raw(db.dsn()).await;
    let hold = holder.transaction().await.expect("begin");
    hold.batch_execute("lock table seg_1 in share update exclusive mode")
        .await
        .expect("hold seg_1");
    let rotated = tokio::time::timeout(NEVER_BLOCKS, seal::rotate(&mut c))
        .await
        .expect("the flip never waits on the next slot's lock")
        .expect("rotate");
    assert_eq!(
        rotated,
        trellis::staging::Rotation::Rotated { from: 0, to: 1 }
    );
    assert_eq!(indexes(&c).await[1], SlotIndex::Missing);
    hold.rollback().await.expect("release");
}

/// A rotation stopped between its flip and its mirror set: the pointer has
/// flipped but the mirror still names the old slot, so a writer can still
/// reach it. Not built.
#[tokio::test]
async fn the_old_slot_of_a_phase_gap_is_not_built() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut c = connect_raw(db.dsn()).await;

    insert_rows(&c, 0, 10).await;
    flip_without_mirror_set(&c).await; // pointer -> 1, mirror on 0
    assert!(pass(&mut c).await.is_empty());
    assert_eq!(indexes(&c).await[0], SlotIndex::Missing);
}

/// A rotated-away slot holding rows is built once nothing older than its
/// `rot_xid` runs. A writer still open in the slot holds it back, without
/// being waited on.
#[tokio::test]
async fn a_writer_mid_transaction_in_the_slot_holds_it_back_without_a_wait() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut c = connect_raw(db.dsn()).await;

    insert_rows(&c, 0, 50_000).await;
    let mut writer = connect_raw(db.dsn()).await;
    let open = writer.transaction().await.expect("begin");
    open.query_one(
        "select pg_current_xact_id(), pg_sequence_last_value('ring_slot_mirror')",
        &[],
    )
    .await
    .expect("take an xid and read the mirror, as every ring writer does");
    open.execute(
        "insert into seg_0 (src_table, key, op, hop_gen) values ('orders', 'w', 'recompute', 0)",
        &[],
    )
    .await
    .expect("open writer insert");

    seal_and_fence(&mut c).await; // 1 (slot 0) rotated away, the writer below its rot_xid
    assert!(!slot_states(&c).await.expect("states")[0].buildable);
    assert!(pass(&mut c).await.is_empty());
    assert_eq!(indexes(&c).await[0], SlotIndex::Missing);
    open.commit().await.expect("commit open writer");

    assert_eq!(pass(&mut c).await, vec![0]);
    assert_eq!(indexes(&c).await[0], SlotIndex::Valid);
}

/// A ring writer whose xid is below the slot's `rot_xid` holds the slot
/// back though it never inserted: it read the old slot from the mirror and
/// may yet write there. A transaction below `rot_xid` that never read the
/// mirror doesn't, nor does one that took its xid after the rotation.
#[tokio::test]
async fn a_writer_older_than_the_rotation_holds_the_slot_back() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut c = connect_raw(db.dsn()).await;

    insert_rows(&c, 0, 10).await;
    let mut old = connect_raw(db.dsn()).await;
    let old_txn = old.transaction().await.expect("begin");
    old_txn
        .query_one(
            "select pg_current_xact_id(), pg_sequence_last_value('ring_slot_mirror')",
            &[],
        )
        .await
        .expect("assign xid and read the mirror");
    let mut unrelated = connect_raw(db.dsn()).await;
    let unrelated_txn = unrelated.transaction().await.expect("begin");
    unrelated_txn
        .query_one("select pg_current_xact_id()", &[])
        .await
        .expect("assign xid");
    seal_and_fence(&mut c).await; // 1: slot 0 rotated away, both below its rot_xid
    let mut young = connect_raw(db.dsn()).await;
    let young_txn = young.transaction().await.expect("begin");
    young_txn
        .query_one(
            "select pg_current_xact_id(), pg_sequence_last_value('ring_slot_mirror')",
            &[],
        )
        .await
        .expect("assign xid and read the mirror");
    assert!(!pass(&mut c).await.contains(&0));
    old_txn.commit().await.expect("commit");
    assert!(pass(&mut c).await.contains(&0));
    young_txn.commit().await.expect("commit");
    unrelated_txn.commit().await.expect("commit");
}

/// A slot whose lock another transaction holds is skipped at once
/// (`SHARE NOWAIT`), and built on a later pass.
#[tokio::test]
async fn a_locked_slot_is_skipped_not_waited_for() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut c = connect_raw(db.dsn()).await;

    insert_rows(&c, 0, 10).await;
    seal_and_fence(&mut c).await;
    seal_and_fence(&mut c).await; // slot 0 is behind every writer
    let mut holder = connect_raw(db.dsn()).await;
    let hold = holder.transaction().await.expect("begin");
    hold.batch_execute("lock table seg_0 in row exclusive mode")
        .await
        .expect("hold seg_0");
    assert!(pass(&mut c).await.is_empty());
    hold.rollback().await.expect("release");
    assert_eq!(pass(&mut c).await, vec![0]);
}

/// The pass never touches the active slot or the mirror's: a writer open on
/// the mirror's slot doesn't hold the pass up, and neither slot is built.
#[tokio::test]
async fn the_pass_never_builds_or_waits_on_the_active_or_mirror_slot() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut c = connect_raw(db.dsn()).await;

    insert_rows(&c, 0, 10).await;
    seal_and_fence(&mut c).await; // 1 slot 0
    seal_and_fence(&mut c).await; // 2 slot 1; pointer and mirror on slot 2
    // Drop what the flips built, so every slot is a candidate by index.
    for slot in 1..4 {
        c.batch_execute(&format!("drop index if exists seg_{slot}_row_txid_idx"))
            .await
            .expect("drop");
    }
    insert_rows(&c, 2, 10).await;
    let mut writer = connect_raw(db.dsn()).await;
    let open = writer.transaction().await.expect("begin");
    open.execute(
        "insert into seg_2 (src_table, key, op, hop_gen) values ('orders', 'm', 'recompute', 0)",
        &[],
    )
    .await
    .expect("mirror writer");

    let built = pass(&mut c).await;
    assert_eq!(built, vec![0, 1], "slot 2 is active and the mirror's");
    let states = slot_states(&c).await.expect("states");
    assert!(states.iter().all(|state| !state.buildable), "{states:?}");
    assert_eq!(indexes(&c).await[2], SlotIndex::Missing);
    open.commit().await.expect("commit");
}

/// The per-slot build asks again under its lock rather than trusting the
/// pass's earlier read: asked for the active slot, a slot the mirror still
/// names or a free one, it builds nothing.
#[tokio::test]
async fn the_build_rechecks_its_slot_under_the_lock() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut c = connect_raw(db.dsn()).await;

    insert_rows(&c, 0, 10).await;
    flip_without_mirror_set(&c).await; // pointer -> 1, mirror still on 0

    for slot in 0..4 {
        let built = tokio::time::timeout(NEVER_BLOCKS, build_if_behind_every_writer(&mut c, slot))
            .await
            .expect("never blocks")
            .expect("build");
        assert!(!built, "slot {slot}");
    }
    assert_eq!(indexes(&c).await, vec![SlotIndex::Missing; 4]);
}

/// A build that dies before its commit leaves nothing (the build is
/// transactional), and the next pass builds the slot.
#[tokio::test]
async fn a_build_killed_before_its_commit_leaves_nothing_and_is_redone() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut c = connect_raw(db.dsn()).await;

    insert_rows(&c, 0, 10).await;
    seal_and_fence(&mut c).await;
    seal_and_fence(&mut c).await;
    let mut builder = connect_raw(db.dsn()).await;
    let pid: i32 = builder
        .query_one("select pg_backend_pid()", &[])
        .await
        .expect("pid")
        .get(0);
    let txn = builder.transaction().await.expect("begin");
    txn.batch_execute(
        "lock table seg_0 in share mode nowait; \
         create index seg_0_row_txid_idx on seg_0 (row_txid)",
    )
    .await
    .expect("uncommitted build");
    // With a timeout, Postgres returns once the backend has exited, its
    // transaction rolled back and its locks released.
    let gone: bool = c
        .query_one("select pg_terminate_backend($1, 30000)", &[&pid])
        .await
        .expect("terminate")
        .get(0);
    assert!(gone);
    drop(txn);
    drop(builder);
    assert_eq!(indexes(&c).await[0], SlotIndex::Missing);
    assert_eq!(pass(&mut c).await, vec![0]);
    assert_eq!(indexes(&c).await[0], SlotIndex::Valid);
}

/// The build runs with no `statement_timeout`, whatever the session's: a
/// large slot's build outlasts a timeout the role or database sets, and a
/// cancelled build would be redone, and cancelled, on every pass. A
/// transaction holding the index's name makes the build wait, as a long
/// one runs, past the session's timeout.
#[tokio::test]
async fn the_build_outlasts_the_sessions_statement_timeout() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut c = connect_raw(db.dsn()).await;
    insert_rows(&c, 0, 10).await;
    seal_and_fence(&mut c).await;
    seal_and_fence(&mut c).await; // slot 0 is behind every writer

    let mut holder = connect_raw(db.dsn()).await;
    let holder_pid: i32 = holder
        .query_one("select pg_backend_pid()", &[])
        .await
        .expect("pid")
        .get(0);
    let hold = holder.transaction().await.expect("begin");
    hold.batch_execute("create table seg_0_row_txid_idx (x int)")
        .await
        .expect("hold the index's name");

    c.batch_execute("set statement_timeout = '1s'")
        .await
        .expect("session timeout");
    let build = tokio::spawn(async move {
        let built = bootstrap_ring_indexes(&mut c).await;
        (c, built)
    });
    let observer = connect_raw(db.dsn()).await;
    let waiter =
        testkit::wait_blocked_behind(&observer, holder_pid, NEVER_BLOCKS, || build.is_finished())
            .await;
    assert!(waiter.is_some(), "the build never reached the held name");
    // Past the session's timeout: a build under it is cancelled by now.
    tokio::time::sleep(Duration::from_secs(2)).await;
    hold.rollback().await.expect("release the name");

    let (c, built) = tokio::time::timeout(NEVER_BLOCKS, build)
        .await
        .expect("the build ends")
        .expect("build task");
    assert_eq!(built.expect("the build was not cancelled"), vec![0]);
    assert_eq!(indexes(&c).await[0], SlotIndex::Valid);
}

/// The leader's tick starts the pass in a task of its own and reports the
/// unindexed slots; the task builds slot 0.
#[tokio::test]
async fn the_leader_runs_the_pass_beside_its_tick() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut c = connect_raw(db.dsn()).await;
    insert_rows(&c, 0, 10).await;
    seal_and_fence(&mut c).await;
    seal_and_fence(&mut c).await;

    let config = trellis::Config::from_dsn(db.dsn()).expect("config");
    let pool = trellis::pool::Pool::new(&config).expect("pool");
    let mut leader = trellis::client::LeaderTick::new(pool, "trellis");
    assert!(!leader.tick(&mut c).await, "tick failed");
    let built = tokio::time::timeout(NEVER_BLOCKS, leader.ring_index_pass())
        .await
        .expect("the pass ends")
        .expect("the tick started a pass")
        .expect("the pass");
    assert_eq!(built, vec![0]);
    assert_eq!(indexes(&c).await[0], SlotIndex::Valid);
}

/// Writes `n` fabricated in-progress xids into batch `seg_seq`'s fence, just
/// below its `xmax`: only the window's `in` list reads them.
async fn fabricate_xip(c: &Client, seg_seq: i64, n: u64) {
    let fence: String = c
        .query_one(
            "select fence_snapshot::text from segments where seg_seq = $1",
            &[&seg_seq],
        )
        .await
        .expect("fence")
        .get(0);
    let xmax: u64 = fence.split(':').nth(1).unwrap().parse().unwrap();
    assert!(xmax > n + 3, "too few xids to fabricate {n} below {xmax}");
    let xmin = xmax - n;
    let xip: Vec<String> = (xmin..xmax).map(|x| x.to_string()).collect();
    c.execute(
        "update segments set fence_snapshot = $1::text::pg_snapshot where seg_seq = $2",
        &[&format!("{xmin}:{xmax}:{}", xip.join(",")), &seg_seq],
    )
    .await
    .expect("fabricate fence");
}

fn reads_by_index(plan: &str, slot: i16) -> bool {
    let index = format!("seg_{slot}_row_txid_idx");
    plan.contains(&format!("Bitmap Index Scan on {index}"))
        || plan.contains(&format!("Index Scan using {index}"))
}

/// The window reads a large slot that isn't the batch's own through the
/// index once it exists, by sequential scan before, and keeps the index
/// with a long in-progress list, whose read is pinned. No statistics on the
/// slot, as on a real ring. Asserts plan shape only. ~500k rows.
#[tokio::test]
async fn the_window_reads_a_large_slot_through_the_index() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut c = connect_raw(db.dsn()).await;

    insert_rows(&c, 0, 500_000).await;
    seal_and_fence(&mut c).await; // 1, slot 0 holds 500k rows
    insert_rows(&c, 1, 100).await;
    seal_and_fence(&mut c).await; // 2, slot 1: its window locates slot 0 by row_txid
    seal_and_fence(&mut c).await; // 3

    let (before, _) = seal::fenced_window_plan(&mut c, 2).await.expect("plan");
    eprintln!("--- no index\n{before}");
    assert!(before.contains("Seq Scan on seg_0"), "{before}");
    assert!(!reads_by_index(&before, 0), "{before}");

    assert!(pass(&mut c).await.contains(&0));
    let (short, pinned) = seal::fenced_window_plan(&mut c, 2).await.expect("plan");
    eprintln!("--- index, no in-progress list\n{short}");
    assert!(reads_by_index(&short, 0), "{short}");
    assert!(!pinned, "no in-progress list, no pin");

    // 300 literals: past where every version tips an unpinned plan to a
    // sequential scan.
    fabricate_xip(&c, 1, 300).await;
    let (long, pinned) = seal::fenced_window_plan(&mut c, 2).await.expect("plan");
    eprintln!("--- index, 300 in-progress literals, pinned\n{long}");
    assert!(pinned);
    assert!(reads_by_index(&long, 0), "{long}");
    assert!(long.contains("row_txid = ANY"), "the in list: {long}");
    assert_eq!(
        enable_seqscan(&c).await,
        "on",
        "the pin outlived its transaction"
    );
}

/// Every line of `plan` that reads `seg_{slot}`, and the index conditions
/// under them: an index scan on `row_txid` with no filter, never a
/// sequential scan.
fn reads_slot_only_by_index_cond(plan: &str, slot: i16) -> bool {
    let table = format!(" on seg_{slot} ");
    let scans: Vec<&str> = plan
        .lines()
        .filter(|line| line.contains(&table) || line.ends_with(&format!(" on seg_{slot}")))
        .collect();
    !scans.is_empty()
        && scans.iter().all(|line| line.contains("Index"))
        && !plan.contains("Filter: ((row_txid")
}

/// The idle rule finds a row its newest fence doesn't show through the
/// slot's `row_txid` index, never by reading the slot: without statistics
/// an `exists` would plan a sequential scan that reads every older row
/// first, a cost that grows with the slot. Both arms, the range and the
/// in-progress list. Asserts plan shape only. ~200k rows.
#[tokio::test]
async fn the_idle_rule_probes_a_large_slot_through_the_index() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut c = connect_raw(db.dsn()).await;

    insert_rows(&c, 0, 200_000).await;
    seal_and_fence(&mut c).await; // 1, slot 0 holds 200k rows, all fenced
    assert!(pass(&mut c).await.contains(&0));

    let plan = seal::idle_probe_plan(&mut c).await.expect("plan");
    eprintln!("--- no in-progress list\n{plan}");
    assert!(reads_slot_only_by_index_cond(&plan, 0), "{plan}");
    assert!(plan.contains("Index Cond: (row_txid >= "), "{plan}");

    fabricate_xip(&c, 1, 300).await;
    let plan = seal::idle_probe_plan(&mut c).await.expect("plan");
    eprintln!("--- 300 in-progress literals\n{plan}");
    assert!(reads_slot_only_by_index_cond(&plan, 0), "{plan}");
    assert!(plan.contains("Index Cond: (row_txid = ANY"), "{plan}");
    assert_eq!(
        enable_seqscan(&c).await,
        "on",
        "the pin outlived its transaction"
    );
}

/// Whether every scan of `seg_0` in `plan` (each arm, aliased or not) reads
/// through the `row_txid` index with the `row_txid` test as an `Index Cond`,
/// never a `Filter`. The scan is a plain index scan, or (Postgres 15/16) a
/// bitmap heap scan over exactly one `Bitmap Index Scan` on that index, not
/// an `or`'s `BitmapOr`.
fn slot_zero_probed_by_index_cond(plan: &str) -> bool {
    let lines: Vec<&str> = plan.lines().collect();
    // The node's own detail lines, up to its first child.
    let own_of = |i: usize| -> Vec<&str> {
        lines[i + 1..]
            .iter()
            .take_while(|l| !l.contains("->"))
            .copied()
            .collect()
    };
    let scans: Vec<usize> = (0..lines.len())
        .filter(|&i| lines[i].ends_with(" on seg_0") || lines[i].contains(" on seg_0 "))
        .collect();
    !scans.is_empty()
        && scans.iter().all(|&i| {
            let own = own_of(i);
            let no_row_txid_filter = !own
                .iter()
                .any(|l| l.contains("Filter:") && l.contains("row_txid"));
            if lines[i].contains("Index Scan using seg_0_row_txid_idx") {
                return no_row_txid_filter
                    && own.iter().any(|l| l.contains("Index Cond: (row_txid"));
            }
            if !lines[i].contains("Bitmap Heap Scan") {
                return false;
            }
            // The heap scan's only child is the one index scan, whose
            // detail lines hold the `Index Cond`.
            let indent = |l: &str| l.len() - l.trim_start().len();
            let children: Vec<usize> = (i + 1..lines.len())
                .take_while(|&j| indent(lines[j]) > indent(lines[i]))
                .filter(|&j| lines[j].trim_start().starts_with("->"))
                .collect();
            no_row_txid_filter
                && children.len() == 1
                && lines[children[0]].contains("Bitmap Index Scan on seg_0_row_txid_idx")
                && own_of(children[0])
                    .iter()
                    .any(|l| l.contains("Index Cond: (row_txid"))
        })
}

/// Canned plans for `slot_zero_probed_by_index_cond`: one `Append` arm per
/// `seg_0` scan, `scan` being the scan node and its subtree.
fn canned_plan(arms: &[&str]) -> String {
    let mut plan = String::from("Result\n  InitPlan 1 (returns $0)\n    ->  Append\n");
    for (n, scan) in arms.iter().enumerate() {
        plan.push_str(&format!(
            "          ->  Subquery Scan on \"*SELECT* {}\"\n",
            n + 1
        ));
        for line in scan.lines() {
            plan.push_str("                ");
            plan.push_str(line);
            plan.push('\n');
        }
    }
    plan.push_str("  InitPlan 2 (returns $1)\n    ->  Seq Scan on poison_held\n");
    plan
}

const PLAIN_RANGE: &str = "\
->  Index Scan using seg_0_row_txid_idx on seg_0
      Index Cond: (row_txid >= '765'::xid8)
      Filter: ((origin_lsn IS NULL) OR (origin_lsn <= '0/10'::pg_lsn))";

const BITMAP_RANGE: &str = "\
->  Bitmap Heap Scan on seg_0
      Recheck Cond: (row_txid >= '765'::xid8)
      Filter: ((origin_lsn IS NULL) OR (origin_lsn <= '0/10'::pg_lsn))
      ->  Bitmap Index Scan on seg_0_row_txid_idx
            Index Cond: (row_txid >= '765'::xid8)";

const BITMAP_LIST: &str = "\
->  Bitmap Heap Scan on seg_0 seg_0_1
      Recheck Cond: (row_txid = ANY ('{465,466}'::xid8[]))
      Filter: ((origin_lsn IS NULL) OR (origin_lsn <= '0/10'::pg_lsn))
      ->  Bitmap Index Scan on seg_0_row_txid_idx
            Index Cond: (row_txid = ANY ('{465,466}'::xid8[]))";

#[test]
fn the_index_cond_probe_accepts_plain_and_single_bitmap_scans() {
    assert!(slot_zero_probed_by_index_cond(&canned_plan(&[PLAIN_RANGE])));
    assert!(slot_zero_probed_by_index_cond(&canned_plan(&[
        BITMAP_RANGE,
        BITMAP_LIST
    ])));
    assert!(slot_zero_probed_by_index_cond(&canned_plan(&[
        PLAIN_RANGE,
        BITMAP_LIST
    ])));
}

#[test]
fn the_index_cond_probe_rejects_other_shapes() {
    let bitmap_or = "\
->  Bitmap Heap Scan on seg_0
      Recheck Cond: ((row_txid >= '765'::xid8) OR (row_txid = ANY ('{465}'::xid8[])))
      ->  BitmapOr
            ->  Bitmap Index Scan on seg_0_row_txid_idx
                  Index Cond: (row_txid >= '765'::xid8)
            ->  Bitmap Index Scan on seg_0_row_txid_idx
                  Index Cond: (row_txid = ANY ('{465}'::xid8[]))";
    let two_children = "\
->  Bitmap Heap Scan on seg_0
      Recheck Cond: (row_txid >= '765'::xid8)
      ->  Bitmap Index Scan on seg_0_row_txid_idx
            Index Cond: (row_txid >= '765'::xid8)
      ->  Bitmap Index Scan on seg_0_row_txid_idx
            Index Cond: (row_txid >= '765'::xid8)";
    let row_txid_filter = "\
->  Bitmap Heap Scan on seg_0
      Recheck Cond: (origin_lsn <= '0/10'::pg_lsn)
      Filter: (row_txid >= '765'::xid8)
      ->  Bitmap Index Scan on seg_0_row_txid_idx
            Index Cond: (row_txid >= '765'::xid8)";
    let other_cond = "\
->  Bitmap Heap Scan on seg_0
      Recheck Cond: (origin_lsn <= '0/10'::pg_lsn)
      Filter: ((row_txid >= '765'::xid8))
      ->  Bitmap Index Scan on seg_0_origin_lsn_idx
            Index Cond: (origin_lsn <= '0/10'::pg_lsn)";
    let other_cond_same_index = "\
->  Bitmap Heap Scan on seg_0
      Recheck Cond: (src_table = 'orders'::text)
      ->  Bitmap Index Scan on seg_0_row_txid_idx
            Index Cond: (src_table = 'orders'::text)";
    let plain_filter = "\
->  Index Scan using seg_0_row_txid_idx on seg_0
      Index Cond: (row_txid >= '765'::xid8)
      Filter: (row_txid <> '7'::xid8)";
    let seq = "\
->  Seq Scan on seg_0
      Filter: (row_txid >= '765'::xid8)";
    for bad in [
        bitmap_or,
        two_children,
        row_txid_filter,
        other_cond,
        other_cond_same_index,
        plain_filter,
        seq,
    ] {
        let plan = canned_plan(&[BITMAP_RANGE, bad]);
        assert!(!slot_zero_probed_by_index_cond(&plan), "{plan}");
    }
    assert!(!slot_zero_probed_by_index_cond(&canned_plan(&[])));
}

/// The convergence check's last statement finds the tail's rows the newest
/// fence doesn't show through each fenced slot's `row_txid` index, as the
/// idle rule does: one index scan per arm (the range, the in-progress
/// list), not an `or`'s `BitmapOr`. Asserts plan shape only. ~200k rows.
#[tokio::test]
async fn the_converge_tail_probes_a_large_slot_through_the_index() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut c = connect_raw(db.dsn()).await;
    let token = "0/10".parse().expect("a token");

    insert_rows(&c, 0, 200_000).await;
    seal_and_fence(&mut c).await; // 1, slot 0 holds 200k rows, all fenced
    assert!(pass(&mut c).await.contains(&0));

    let plan = converge::last_statement_plan(&c, token)
        .await
        .expect("plan");
    eprintln!("--- no in-progress list\n{plan}");
    assert!(slot_zero_probed_by_index_cond(&plan), "{plan}");
    assert!(plan.contains("Index Cond: (row_txid >= "), "{plan}");

    fabricate_xip(&c, 1, 300).await;
    let plan = converge::last_statement_plan(&c, token)
        .await
        .expect("plan");
    eprintln!("--- 300 in-progress literals\n{plan}");
    assert!(slot_zero_probed_by_index_cond(&plan), "{plan}");
    assert!(plan.contains("Index Cond: (row_txid = ANY"), "{plan}");
    assert_eq!(
        enable_seqscan(&c).await,
        "on",
        "the pin outlived its statement"
    );
}

async fn enable_seqscan(c: &Client) -> String {
    c.query_one("select current_setting('enable_seqscan')", &[])
        .await
        .expect("enable_seqscan")
        .get(0)
}

/// The seal's sizing statement runs with `enable_seqscan` off exactly when
/// its window has an in-progress list, and the setting ends with it. A
/// trigger on `segments` records the setting the publishing statement runs
/// under, since that statement's plan can't be asked for from outside.
#[tokio::test]
async fn the_seals_sizing_runs_pinned_only_with_an_in_progress_list() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut c = connect_raw(db.dsn()).await;
    c.batch_execute(
        "create table pin_seen (seg_seq bigint, seqscan text); \
         create function pin_seen() returns trigger language plpgsql as $$ \
         begin \
             insert into pin_seen values (new.seg_seq, current_setting('enable_seqscan')); \
             return new; \
         end $$; \
         create trigger pin_seen before update on segments for each row \
             when (old.fence_snapshot is null and new.fence_snapshot is not null) \
             execute function pin_seen()",
    )
    .await
    .expect("record the publishing statement's setting");

    insert_rows(&c, 0, 10).await;
    // Open at batch 1's fence, so batch 2's window has an in-progress list;
    // committed before batch 2 seals.
    let mut writer = connect_raw(db.dsn()).await;
    let open = writer.transaction().await.expect("begin");
    open.query_one(
        "select pg_current_xact_id(), pg_sequence_last_value('ring_slot_mirror')",
        &[],
    )
    .await
    .expect("take an xid and read the mirror, as every ring writer does");
    open.execute(
        "insert into seg_0 (src_table, key, op, hop_gen) values ('orders', 'w', 'recompute', 0)",
        &[],
    )
    .await
    .expect("open writer insert");
    seal_and_fence(&mut c).await; // 1: genesis, no list
    open.commit().await.expect("commit");
    seal_and_fence(&mut c).await; // 2: batch 1's fence lists the writer

    let seen: Vec<(i64, String)> = c
        .query(
            "select seg_seq, seqscan from pin_seen order by seg_seq",
            &[],
        )
        .await
        .expect("seen")
        .into_iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert_eq!(seen, vec![(1, "on".to_string()), (2, "off".to_string())]);
    assert_eq!(enable_seqscan(&c).await, "on", "the pin outlived the seal");
}
