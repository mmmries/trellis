//! Integration tests for stage 06's retirement pass, run
//! against a real, ephemeral Postgres instance via the shared harness
//! (`testkit::TestCluster`).
//!
//! See docs/staging-and-claiming/06-cleanup-and-reclaim.md, "Retiring a
//! slot", for the rule these tests hold the implementation to: a slot is
//! truncated once every writer that could have landed in it has finished
//! and every batch holding its rows has drained.

use testkit::TestCluster;
use testkit::connect_raw;
use tokio_postgres::Client;
use trellis::staging::{Rotation, retire, seal};

/// A forced rotation, then a seal: the batch sealed holds every row the
/// rotated slot's finished writers left.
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

async fn live_seg_seqs(client: &Client) -> Vec<i64> {
    client
        .query("select seg_seq from segments order by seg_seq", &[])
        .await
        .expect("read segments")
        .into_iter()
        .map(|row| row.get(0))
        .collect()
}

async fn slot_state(client: &Client, slot: i16) -> String {
    client
        .query_one("select state from ring_slots where slot = $1", &[&slot])
        .await
        .expect("read ring_slots")
        .get(0)
}

async fn rows_in(client: &Client, slot: i16) -> i64 {
    client
        .query_one(&format!("select count(*) from seg_{slot}"), &[])
        .await
        .expect("count the slot")
        .get(0)
}

async fn stage_row(client: &Client, slot: i16) {
    client
        .execute(
            &format!(
                "insert into seg_{slot} (src_table, key, op, hop_gen) \
                 values ('orders', 'k', 'recompute', 0)"
            ),
            &[],
        )
        .await
        .expect("stage a row");
}

/// A ring writer as production writes: takes its xid and reads the slot
/// from the mirror, and stays open. Returns the slot it read.
async fn open_writer(writer: &mut Client) -> (tokio_postgres::Transaction<'_>, i16) {
    let txn = writer.transaction().await.expect("begin the writer");
    let slot: i64 = txn
        .query_one(
            "select pg_current_xact_id()::text, pg_sequence_last_value('ring_slot_mirror')",
            &[],
        )
        .await
        .expect("take an xid and read the mirror")
        .get(1);
    (txn, slot as i16)
}

/// The writer's insert into the slot it read.
async fn write_row(txn: &tokio_postgres::Transaction<'_>, slot: i16) {
    txn.execute(
        &format!(
            "insert into seg_{slot} (src_table, key, op, hop_gen) \
             values ('orders', 'late', 'recompute', 0)"
        ),
        &[],
    )
    .await
    .expect("the writer's row");
}

/// The straight-line case: a drained batch whose writers have all finished
/// retires its slot, truncated and `free`, without waiting for its
/// successor. Its registry row stays: it is the drained prefix's fence.
#[tokio::test]
async fn a_drained_batch_retires_its_slot_without_waiting_for_its_successor() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = connect_raw(db.dsn()).await;

    stage_row(&sealer, 0).await;
    seal_and_fence(&mut sealer).await; // segment 1, slot 0
    stage_row(&sealer, 1).await;
    seal_and_fence(&mut sealer).await; // segment 2, slot 1: sealed, not drained
    assert_eq!(slot_state(&sealer, 0).await, "retiring");
    mark_drained(&sealer, 1).await;

    let retired = retire::retire_drained_segments(&mut sealer)
        .await
        .expect("retire");
    assert_eq!(retired, vec![0]);
    assert_eq!(rows_in(&sealer, 0).await, 0, "retire truncates the slot");
    assert_eq!(slot_state(&sealer, 0).await, "free");
    assert_eq!(live_seg_seqs(&sealer).await, vec![1, 2, 3]);
}

/// The retire bridge: a rotation records the slot it leaves as `retiring`
/// with a `rot_xid` below the next seal's fence, and the next slot is the
/// active one.
#[tokio::test]
async fn a_rotation_records_the_slots_rot_xid_below_the_next_fence() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = connect_raw(db.dsn()).await;

    seal_and_fence(&mut sealer).await; // segment 1, slot 0
    let row = sealer
        .query_one(
            "select r.state, r.rot_xid < pg_snapshot_xmax(s.fence_snapshot), \
                    r.rotated_at is not null, \
                    (select state from ring_slots where slot = 1) \
             from ring_slots r, segments s where r.slot = 0 and s.seg_seq = 1",
            &[],
        )
        .await
        .expect("read the slots");
    assert_eq!(row.get::<_, String>(0), "retiring");
    assert!(row.get::<_, bool>(1), "rot_xid is below xmax(S_1)");
    assert!(row.get::<_, bool>(2));
    assert_eq!(row.get::<_, String>(3), "active");
}

/// Whether slot 0's `rot_xid` was assigned after the last mirror set. The
/// mirror set locks the pointer row `for update`, which leaves its xid as
/// the row's `xmax`; `age` compares the two across any epoch.
async fn rot_xid_follows_the_mirror_set(client: &Client) -> bool {
    client
        .query_one(
            "select age(p.xmax) > age(r.rot_xid::xid) \
             from ring_slots r, segment_pointer p where r.slot = 0",
            &[],
        )
        .await
        .expect("read the pointer's lock and rot_xid")
        .get(0)
}

/// Rule 7's order: `rot_xid` is assigned after the mirror set, by the
/// rotation and by its recovery alike. Assigned before it, a writer
/// that takes its xid in between still reads the old slot, with an xid
/// above `rot_xid`, and retire frees the slot under it.
#[tokio::test]
async fn rot_xid_is_assigned_after_the_mirror_set() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = connect_raw(db.dsn()).await;

    seal::rotate(&mut sealer).await.expect("rotate"); // slot 0 retiring
    assert!(
        rot_xid_follows_the_mirror_set(&sealer).await,
        "the rotation"
    );

    sealer
        .execute("update ring_slots set rot_xid = null where slot = 0", &[])
        .await
        .expect("lose the rot_xid");
    seal::finish_rotations(&sealer).await.expect("recover");
    assert!(
        rot_xid_follows_the_mirror_set(&sealer).await,
        "the rotation recovery"
    );
}

/// Retire compares full `xid8`s: past the 32-bit epoch boundary a slot
/// holding a row of a batch that hasn't drained still waits, where ids cut
/// to 32 bits would put the row below `S_1` and free it.
#[tokio::test]
async fn retire_holds_an_undrained_slot_past_the_epoch_boundary() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    cluster.age_xids_to_epoch_edge(testkit::XID_PAGE);
    cluster.burn_xids(testkit::XID_PAGE);
    let mut sealer = connect_raw(db.dsn()).await;

    seal_and_fence(&mut sealer).await; // segment 1, slot 0
    mark_drained(&sealer, 1).await;
    seal_and_fence(&mut sealer).await; // segment 2, slot 1: `P + 1`'s, excluded
    stage_row(&sealer, 2).await;
    seal_and_fence(&mut sealer).await; // segment 3, slot 2: sealed, not drained
    let epoch: i64 = sealer
        .query_one(
            "select (pg_snapshot_xmin(fence_snapshot)::text::numeric / 4294967296)::int8 \
             from segments where seg_seq = 1",
            &[],
        )
        .await
        .expect("read S_1")
        .get(0);
    assert!(epoch >= 1, "S_1 is past the boundary");

    let retired = retire::retire_drained_segments(&mut sealer)
        .await
        .expect("retire");
    assert_eq!(
        retired,
        vec![0, 1],
        "slot 2's row is in batch 3, not drained"
    );
}

/// Retire waits for the writers: one that read slot 0 from the mirror
/// before the rotation and is still open holds the slot, though every
/// batch sealed so far has drained. It hasn't inserted yet, so it holds no
/// lock on the slot either. The spike's `no_writer_wait` mutation (retire
/// once every sealed batch has drained) frees the slot under it.
#[tokio::test]
async fn an_open_writer_of_the_slot_holds_it_though_every_sealed_batch_drained() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = connect_raw(db.dsn()).await;
    let mut writer = connect_raw(db.dsn()).await;

    let (txn, slot) = open_writer(&mut writer).await;
    assert_eq!(slot, 0);
    seal_and_fence(&mut sealer).await; // segment 1, slot 0: the writer in flight
    mark_drained(&sealer, 1).await;

    let retired = retire::retire_drained_segments(&mut sealer)
        .await
        .expect("retire");
    assert!(retired.is_empty(), "{retired:?}");
    assert_eq!(slot_state(&sealer, 0).await, "retiring");

    write_row(&txn, slot).await;
    txn.commit().await.expect("the writer commits");
    assert_eq!(
        rows_in(&sealer, 0).await,
        1,
        "the writer's row is still in its slot"
    );
}

/// Retire waits for the batches holding the writers' rows: a writer that
/// was in flight at `S_1` and committed after it is batch 2's, so slot 0
/// waits for batch 2 to drain, though every writer has finished. The
/// spike's `no_drain_wait` mutation (retire once the writers have
/// finished) truncates the row before batch 2 applies it.
#[tokio::test]
async fn a_late_writers_row_holds_the_slot_until_its_batch_drains() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = connect_raw(db.dsn()).await;
    let mut writer = connect_raw(db.dsn()).await;

    let (txn, slot) = open_writer(&mut writer).await;
    assert_eq!(slot, 0);
    write_row(&txn, slot).await;
    seal_and_fence(&mut sealer).await; // segment 1, slot 0
    txn.commit().await.expect("the writer commits after S_1");
    mark_drained(&sealer, 1).await;

    let retired = retire::retire_drained_segments(&mut sealer)
        .await
        .expect("retire");
    assert!(retired.is_empty(), "{retired:?}");

    seal_and_fence(&mut sealer).await; // segment 2, slot 1: takes the row
    assert_eq!(
        seal::fenced_rows(&sealer, 2).await.expect("window").len(),
        1,
        "batch 2 holds the late writer's row"
    );
    let retired = retire::retire_drained_segments(&mut sealer)
        .await
        .expect("retire");
    assert_eq!(retired, vec![1], "slot 1 is empty; batch 2 hasn't drained");
    assert_eq!(rows_in(&sealer, 0).await, 1);

    mark_drained(&sealer, 2).await;
    let retired = retire::retire_drained_segments(&mut sealer)
        .await
        .expect("retire");
    assert_eq!(retired, vec![0]);
}

/// A stuck batch holds every slot whose rows may be in it or after it,
/// whatever drained later. (An empty slot holds no row, so it retires.)
#[tokio::test]
async fn a_stuck_older_batch_holds_the_slots_after_it() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = connect_raw(db.dsn()).await;

    stage_row(&sealer, 0).await;
    seal_and_fence(&mut sealer).await; // segment 1, slot 0: left sealed
    stage_row(&sealer, 1).await;
    seal_and_fence(&mut sealer).await; // segment 2, slot 1
    stage_row(&sealer, 2).await;
    seal_and_fence(&mut sealer).await; // segment 3, slot 2
    mark_drained(&sealer, 2).await;
    mark_drained(&sealer, 3).await;

    let retired = retire::retire_drained_segments(&mut sealer)
        .await
        .expect("retire");
    assert!(retired.is_empty(), "{retired:?}");
    assert_eq!(live_seg_seqs(&sealer).await, vec![1, 2, 3, 4]);

    mark_drained(&sealer, 1).await;
    let retired = retire::retire_drained_segments(&mut sealer)
        .await
        .expect("retire");
    assert_eq!(retired, vec![0, 1, 2]);
    assert_eq!(
        live_seg_seqs(&sealer).await,
        vec![3, 4],
        "rows below the drained prefix's are pruned"
    );
}

/// A `retiring` slot with no `rot_xid` never retires. The rotation recovery
/// gives it a fresh one, after the mirror set; a row that landed in the slot
/// after `S_1` then holds it until a later batch claims the row and drains.
#[tokio::test]
async fn a_slot_without_rot_xid_waits_for_the_rotation_recovery() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = connect_raw(db.dsn()).await;

    seal_and_fence(&mut sealer).await; // segment 1, slot 0
    mark_drained(&sealer, 1).await;
    sealer
        .execute("update ring_slots set rot_xid = null where slot = 0", &[])
        .await
        .expect("lose the rot_xid");
    stage_row(&sealer, 0).await;
    let retired = retire::retire_drained_segments(&mut sealer)
        .await
        .expect("retire");
    assert!(retired.is_empty(), "{retired:?}");

    seal::finish_rotations(&sealer).await.expect("recover");
    let recovered: bool = sealer
        .query_one(
            "select rot_xid is not null from ring_slots where slot = 0",
            &[],
        )
        .await
        .expect("read")
        .get(0);
    assert!(recovered);
    let retired = retire::retire_drained_segments(&mut sealer)
        .await
        .expect("retire");
    assert!(retired.is_empty(), "S_1 doesn't show the row: {retired:?}");

    stage_row(&sealer, 1).await;
    seal_and_fence(&mut sealer).await; // segment 2, slot 1
    mark_drained(&sealer, 2).await;
    let retired = retire::retire_drained_segments(&mut sealer)
        .await
        .expect("retire");
    assert_eq!(retired, vec![0, 1]);
}

/// `NOWAIT`: a held lock on the slot's table means skip-and-retry, never an
/// error and never a block.
#[tokio::test]
async fn a_locked_slot_is_skipped_not_errored() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = connect_raw(db.dsn()).await;

    seal_and_fence(&mut sealer).await; // segment 1, slot 0
    mark_drained(&sealer, 1).await;

    let mut locker = connect_raw(db.dsn()).await;
    let locker_txn = locker.transaction().await.expect("begin locker");
    locker_txn
        .batch_execute("lock table seg_0 in access share mode")
        .await
        .expect("lock seg_0");

    let retired = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        retire::retire_drained_segments(&mut sealer),
    )
    .await
    .expect("retire skips a locked slot, never waits on it")
    .expect("retire must not error on lock contention");
    assert!(retired.is_empty(), "{retired:?}");
    assert_eq!(slot_state(&sealer, 0).await, "retiring");

    locker_txn.commit().await.expect("release the lock");

    let retired = retire::retire_drained_segments(&mut sealer)
        .await
        .expect("retire after the lock releases");
    assert_eq!(retired, vec![0]);
}

/// Two reclaimers racing the same slot: exactly one truncates, the other's
/// update finds it `free` and rolls back without truncating.
#[tokio::test]
async fn two_concurrent_retirement_passes_never_double_retire() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = connect_raw(db.dsn()).await;

    seal_and_fence(&mut sealer).await; // segment 1, slot 0
    mark_drained(&sealer, 1).await;

    let mut racer_a = connect_raw(db.dsn()).await;
    let mut racer_b = connect_raw(db.dsn()).await;

    let (result_a, result_b) = tokio::join!(
        retire::retire_drained_segments(&mut racer_a),
        retire::retire_drained_segments(&mut racer_b),
    );
    let retired_a = result_a.expect("racer a");
    let retired_b = result_b.expect("racer b");
    assert_eq!(
        retired_a.len() + retired_b.len(),
        1,
        "exactly one racer retires slot 0: a={retired_a:?} b={retired_b:?}"
    );
    assert_eq!(slot_state(&sealer, 0).await, "free");
}

/// The liveness unblock: three rotations with nothing drained leave no free
/// slot, so the next rotation is deferred (seals go on); once the oldest
/// batch drains, the rotation's one retirement pass frees slot 0 and the
/// retried flip takes it.
#[tokio::test]
async fn a_deferred_rotation_self_heals_once_the_oldest_slot_is_retirable() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = connect_raw(db.dsn()).await;

    seal_and_fence(&mut sealer).await; // segment 1, slot 0
    seal_and_fence(&mut sealer).await; // segment 2, slot 1
    seal_and_fence(&mut sealer).await; // segment 3, slot 2: slot 3 active

    assert_eq!(
        seal::rotate(&mut sealer).await.expect("rotate"),
        Rotation::Deferred { ring_slot: 0 }
    );
    let sealed = seal::seal(&mut sealer, "wake")
        .await
        .expect("a seal needs no free slot");
    assert_eq!(sealed.sealed_seg_seq, 4);

    mark_drained(&sealer, 1).await;
    assert_eq!(
        seal::rotate(&mut sealer).await.expect("rotate"),
        Rotation::Rotated { from: 3, to: 0 }
    );
}

// -------------------------------------------------- tombstone GC

/// `collect_tombstones`' `LEDGER_TABLES_SQL` finds a ledger by
/// `split_part`ting `transform_definitions.target_table` on `.` and joining
/// back to `pg_catalog` by raw (unquoted) name — never by re-parsing quoted
/// SQL text. A schema or table with mixed case or an embedded space is
/// legal Postgres (quoted at creation) and must resolve the same way a
/// plain-cased one does; catches a regression that instead builds the
/// ledger's identifier by naively splicing/quoting the stored string.
#[tokio::test]
async fn collect_tombstones_finds_a_mixed_case_spaced_ledger() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut client = connect_raw(db.dsn()).await;

    client
        .batch_execute(
            r#"
            create schema "Weird Schema";
            create table "Weird Schema"."Weird Target__ledger" (
                "__from_key" text primary key,
                "__applied_lsn" pg_lsn,
                "__applied_seg" bigint,
                "__basis" pg_snapshot,
                "__tombstone" boolean not null default false
            );
            create index on "Weird Schema"."Weird Target__ledger" ("__from_key")
                where "__tombstone";
            insert into "Weird Schema"."Weird Target__ledger"
                ("__from_key", "__applied_seg", "__tombstone")
            values ('k1', 1, true);

            insert into source_table_versions (source_table, version)
            values ('public.src', 1);
            insert into transform_definitions
                (target_table, source_table, source_version, definition_text)
            values ('Weird Schema.Weird Target', 'public.src', 1, 'n/a');
            "#,
        )
        .await
        .expect("create the mixed-case, spaced ledger and its catalog row");

    seal_and_fence(&mut client).await; // segment 1
    mark_drained(&client, 1).await;

    let collected = retire::collect_tombstones(&mut client)
        .await
        .expect("collect_tombstones");
    assert_eq!(collected, 1);

    let remaining: i64 = client
        .query_one(
            r#"select count(*) from "Weird Schema"."Weird Target__ledger""#,
            &[],
        )
        .await
        .expect("count remaining rows")
        .get(0);
    assert_eq!(remaining, 0);
}

/// A ledger without its tombstone index is left for a later pass: an
/// aggregate build drops the ledger's indexes for its load and adds them
/// back in a later transaction, and between the two the GC's only plan
/// would be a sequential scan of the whole ledger. Once the
/// index is back, the GC collects as usual.
#[tokio::test]
async fn collect_tombstones_skips_a_ledger_without_its_tombstone_index() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut client = connect_raw(db.dsn()).await;

    client
        .batch_execute(
            r#"
            create table public.t__ledger (
                "__from_key" text primary key,
                "__applied_lsn" pg_lsn,
                "__applied_seg" bigint,
                "__basis" pg_snapshot,
                "__tombstone" boolean not null default false
            );
            insert into public.t__ledger ("__from_key", "__applied_seg", "__tombstone")
            values ('k1', 1, true), ('k2', 1, false);

            insert into source_table_versions (source_table, version)
            values ('public.src', 1);
            insert into transform_definitions
                (target_table, source_table, source_version, definition_text)
            values ('public.t', 'public.src', 1, 'n/a');
            "#,
        )
        .await
        .expect("create a ledger with no tombstone index");

    seal_and_fence(&mut client).await; // segment 1
    mark_drained(&client, 1).await;

    let collected = retire::collect_tombstones(&mut client)
        .await
        .expect("collect_tombstones");
    assert_eq!(collected, 0, "no index, no collection");

    client
        .batch_execute(r#"create index on public.t__ledger ("__applied_seg") where "__tombstone""#)
        .await
        .expect("add the tombstone index");
    let collected = retire::collect_tombstones(&mut client)
        .await
        .expect("collect_tombstones");
    assert_eq!(collected, 1, "k1's tombstone goes once the index is back");
}

/// The GC skips a 1-1 `JOIN`'s hidden ledgers while their definition is
/// under a build: one that is `backfilling`, or whose Re-derive build a
/// pause froze (`build` still set), and one whose row another transaction
/// holds `for update`, as a build's start does. The `JOIN`'s build chunk
/// inserts `R` entries from a read whose snapshot predates the insert's
/// uniqueness check, which a tombstone collected in between would make
/// wrong. A plain 1-1 target's ledger is collected throughout: its chunks
/// lock their entries before they read (#2018). Once the build is over,
/// the GC collects the hidden ledger as usual.
#[tokio::test]
async fn collect_tombstones_skips_only_a_joins_hidden_ledger_under_a_build() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut client = connect_raw(db.dsn()).await;

    let ledger = |name: &str| {
        format!(
            r#"
            create table {name} (
                "__from_key" text primary key,
                "__applied_lsn" pg_lsn,
                "__applied_seg" bigint,
                "__basis" pg_snapshot,
                "__tombstone" boolean not null default false
            );
            create index on {name} ("__applied_seg") where "__tombstone";
            insert into {name} ("__from_key", "__applied_seg", "__tombstone")
            values ('k1', 1, true);
            "#
        )
    };
    client
        .batch_execute(&format!(
            r#"
            {}
            insert into source_table_versions (source_table, version)
            values ('public.src', 1);
            insert into transform_definitions
                (target_table, source_table, source_version, definition_text, status, build)
            values ('public.t', 'public.src', 1, 'n/a', 'backfilling', 'rederive'),
                   ('public.joined', 'public.src', 1, 'n/a', 'backfilling', 'rederive');
            "#,
            ledger("public.t__ledger")
        ))
        .await
        .expect("create the definitions, building");
    let id: i64 = client
        .query_one(
            "select id from transform_definitions where target_table = 'public.joined'",
            &[],
        )
        .await
        .expect("read the id")
        .get(0);
    client
        .batch_execute(&ledger(&format!(r#""join1_{id}_r""#)))
        .await
        .expect("create a hand-made hidden ledger");

    seal_and_fence(&mut client).await; // segment 1
    mark_drained(&client, 1).await;

    let collected = retire::collect_tombstones(&mut client)
        .await
        .expect("collect_tombstones");
    assert_eq!(
        collected, 1,
        "backfilling: the plain ledger's tombstone alone"
    );
    let plain: i64 = client
        .query_one("select count(*) from public.t__ledger", &[])
        .await
        .expect("count")
        .get(0);
    assert_eq!(
        plain, 0,
        "the plain 1-1 ledger is collected under its build"
    );

    client
        .batch_execute("update transform_definitions set status = 'paused'")
        .await
        .expect("pause the build");
    let collected = retire::collect_tombstones(&mut client)
        .await
        .expect("collect_tombstones");
    assert_eq!(collected, 0, "a paused build is still a build");

    client
        .batch_execute("update transform_definitions set status = 'live', build = null")
        .await
        .expect("finish the build");
    let mut starting = connect_raw(db.dsn()).await;
    let start = starting.transaction().await.expect("begin");
    start
        .batch_execute("select 1 from transform_definitions for update")
        .await
        .expect("hold the definition's row as a build's start does");
    let collected = retire::collect_tombstones(&mut client)
        .await
        .expect("collect_tombstones");
    assert_eq!(collected, 0, "a start in flight");
    start.rollback().await.expect("roll back");

    let collected = retire::collect_tombstones(&mut client)
        .await
        .expect("collect_tombstones");
    assert_eq!(collected, 1, "R's tombstone goes once no build runs");
}

/// A 1-1 `JOIN`'s hidden ledgers `R` and `M` (`join1_{id}_{r|m}`, in the
/// catalog schema) are collected like a target's ledger: their tombstones at
/// or below the drained prefix go, and their live entries stay. The
/// GC finds them by definition id, not through the target's name.
#[tokio::test]
async fn collect_tombstones_collects_a_one_to_one_joins_hidden_ledgers() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut client = connect_raw(db.dsn()).await;

    client
        .batch_execute(
            r#"
            insert into source_table_versions (source_table, version)
            values ('public.src', 1);
            insert into transform_definitions
                (target_table, source_table, source_version, definition_text)
            values ('public.joined', 'public.src', 1, 'n/a');
            "#,
        )
        .await
        .expect("create the catalog row");
    let id: i64 = client
        .query_one(
            "select id from transform_definitions where target_table = 'public.joined'",
            &[],
        )
        .await
        .expect("read the id")
        .get(0);
    for side in ["r", "m"] {
        client
            .batch_execute(&format!(
                r#"
                create table "join1_{id}_{side}" (
                    "__from_key" text primary key,
                    "__applied_lsn" pg_lsn,
                    "__applied_seg" bigint,
                    "__basis" pg_snapshot,
                    "__tombstone" boolean not null default false
                );
                create index on "join1_{id}_{side}" ("__applied_seg") where "__tombstone";
                insert into "join1_{id}_{side}"
                    ("__from_key", "__applied_seg", "__tombstone")
                values ('dead', 1, true), ('live', 1, false);
                "#
            ))
            .await
            .expect("create a hand-made hidden ledger");
    }

    seal_and_fence(&mut client).await; // segment 1
    mark_drained(&client, 1).await;

    let collected = retire::collect_tombstones(&mut client)
        .await
        .expect("collect_tombstones");
    assert_eq!(collected, 2, "one tombstone from each of R and M");
    for side in ["r", "m"] {
        let keys: Vec<String> = client
            .query(
                &format!(r#"select "__from_key" from "join1_{id}_{side}" order by 1"#),
                &[],
            )
            .await
            .expect("read the ledger")
            .into_iter()
            .map(|row| row.get(0))
            .collect();
        assert_eq!(keys, ["live"], "{side}: only the live entry stays");
    }
}
