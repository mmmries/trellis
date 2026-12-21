//! Retire's writer test against real writers, in two or more sessions:
//! which transactions hold a slot back (check (a)), the Postgres lock it
//! reads them by, and the order of (a), (c) and (b).
//! docs/staging-and-claiming/06-cleanup-and-reclaim.md#retiring-a-batch
//! states the rule.
//!
//! Each writer here does what a production ring writer does: takes its xid,
//! reads its slot from `ring_slot_mirror`, then inserts. Each writer spans
//! one rotation.

use std::time::Duration;

use testkit::{TestCluster, TestDatabase, XID_PAGE, connect_raw, connect_with, wait_until};
use tokio_postgres::Client;
use trellis::staging::interleave::{PausePoint, PauseScope, with_scope};
use trellis::staging::{retire, seal};

/// The advisory key a test's gate session holds while a pause is armed.
const GATE: i64 = 2426;

async fn seal_and_fence(sealer: &mut Client) -> i64 {
    seal::rotate(sealer).await.expect("rotate");
    let outcome = seal::seal(sealer, "wake").await.expect("seal");
    outcome.sealed_seg_seq
}

/// Drains batch `seg_seq` as a drain would: reads the keys its fenced read
/// claims, then marks it drained. Returns the keys.
async fn drain(client: &Client, seg_seq: i64) -> Vec<String> {
    let keys = seal::fenced_keys(client, seg_seq)
        .await
        .expect("the batch's window");
    client
        .execute(
            "update segments set state = 'drained' where seg_seq = $1",
            &[&seg_seq],
        )
        .await
        .expect("mark drained");
    keys
}

async fn retire_pass(client: &mut Client) -> Vec<i16> {
    retire::retire_drained_segments(client)
        .await
        .expect("retire")
}

async fn rows_in(client: &Client, slot: i16) -> i64 {
    client
        .query_one(&format!("select count(*) from seg_{slot}"), &[])
        .await
        .expect("count the slot")
        .get(0)
}

/// Takes an xid on a table the ring never captures, in `writer`'s open
/// transaction.
async fn take_unrelated_xid(writer: &Client) {
    writer
        .batch_execute("insert into public.unrelated values (1)")
        .await
        .expect("an unrelated write");
}

/// What every ring writer does before it inserts (8b): takes its xid, then
/// reads the mirror. Returns its xid (text) and the slot it read.
async fn read_mirror(writer: &Client) -> (String, i16) {
    let row = writer
        .query_one(
            "select pg_current_xact_id()::text, pg_sequence_last_value('ring_slot_mirror')",
            &[],
        )
        .await
        .expect("take an xid and read the mirror");
    (row.get(0), row.get::<_, i64>(1) as i16)
}

/// Takes an xid and reads sequence `seq` in one statement, as a ring writer
/// reads the mirror and a seam writer the marker. Returns the xid (text).
async fn read_sequence(writer: &Client, seq: &str) -> String {
    writer
        .query_one(
            &format!("select pg_current_xact_id()::text, pg_sequence_last_value('{seq}')"),
            &[],
        )
        .await
        .expect("take an xid and read the sequence")
        .get(0)
}

async fn write_ring(writer: &Client, slot: i16, key: &str) {
    writer
        .execute(
            &format!(
                "insert into seg_{slot} (src_table, key, op, hop_gen) \
                 values ('orders', $1, 'recompute', 0)"
            ),
            &[&key],
        )
        .await
        .expect("the writer's ring row");
}

fn times(batches: &[Vec<String>], key: &str) -> usize {
    batches.iter().flatten().filter(|k| *k == key).count()
}

async fn setup(db: &TestDatabase) -> Client {
    let sealer = connect_raw(db.dsn()).await;
    sealer
        .batch_execute("create table public.unrelated (v int)")
        .await
        .expect("the unrelated table");
    sealer
}

/// A prepared transaction's gid, unique to the database: gids are
/// cluster-wide.
fn gid(db: &TestDatabase, what: &str) -> String {
    format!("{}_{what}", db.name())
}

/// **Retire depends on this Postgres behaviour, which is not documented.**
/// `pg_sequence_last_value` takes `ROW EXCLUSIVE` on the sequence before it
/// reads, owned by the top-level transaction until that transaction ends.
/// Check (a) finds the ring writers in progress by that lock
/// (`staging::retire`'s `lock_writers_sql`), so a writer that read a slot
/// from the mirror holds the slot until it ends ([`pin_the_sequence_lock`]).
///
/// **If this fails on a new Postgres major, do not weaken it.** Retire would
/// miss ring writers on that major; how to find them there is decided then.
#[tokio::test]
async fn the_mirror_read_takes_a_lock_retire_can_see() {
    pin_the_sequence_lock("ring_slot_mirror").await;
}

/// **A seam-fed build's fence depends on the same behaviour.** Every seam
/// writer reads `seam_marker` in the statement that takes its xid, before
/// it checks for readers, and the fence waits for the holders of its lock
/// below the fence (`staging::build`'s `seam_writers_finished_sql`).
///
/// **If this fails on a new Postgres major, do not weaken it.** The fence
/// would miss seam writers on that major; how to find them there is decided
/// then.
#[tokio::test]
async fn the_seam_marker_read_takes_a_lock_the_build_fence_can_see() {
    pin_the_sequence_lock("seam_marker").await;
}

/// The lock `pg_sequence_last_value` takes on sequence `seq`, as a role
/// that is not a superuser sees it through `staging::retire::lock_writers`:
/// it shows in `pg_locks` with the writer's `transactionid` row when taken
/// in the statement that takes the xid; it survives a rolled-back savepoint
/// and a plpgsql exception block; it stays until the transaction ends; it
/// shows for a prepared transaction; and it is taken before the read.
async fn pin_the_sequence_lock(seq: &str) {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let admin = setup(&db).await;
    let role = format!("w{}", db.name().replace('-', "_"));
    admin
        .batch_execute(&format!(
            "create role {role} login; grant usage on schema {} to {role}",
            trellis::dev::config::DEFAULT_SCHEMA
        ))
        .await
        .expect("the watching role");
    let watcher = connect_with(
        &db.dsn().replace("user=postgres", &format!("user={role}")),
        &testkit::raw::engine_session(),
    )
    .await;
    let superuser: bool = watcher
        .query_one(
            "select rolsuper from pg_roles where rolname = current_user",
            &[],
        )
        .await
        .expect("read the role")
        .get(0);
    assert!(!superuser);
    // As retire asks it: after a later xid (its `rot_xid`) has committed,
    // so every writer below it is in the snapshot's in-progress list.
    let writers = async || {
        admin
            .batch_execute("select pg_current_xact_id()")
            .await
            .expect("commit a later xid");
        retire::lock_writers(&watcher, seq)
            .await
            .expect("the lock's writers")
    };

    // A plain writer, until it ends.
    let writer = connect_raw(db.dsn()).await;
    writer.batch_execute("begin").await.expect("begin");
    let xid = read_sequence(&writer, seq).await;
    writer
        .batch_execute("insert into public.unrelated values (1); select 1")
        .await
        .expect("more statements");
    assert_eq!(writers().await, vec![xid.clone()], "the plain writer");
    writer.batch_execute("commit").await.expect("commit");
    assert!(writers().await.is_empty(), "released at commit");

    // The read in a savepoint that rolls back.
    writer
        .batch_execute(&format!(
            "begin; savepoint s; insert into public.unrelated values (2); \
             select pg_sequence_last_value('{seq}'); rollback to savepoint s"
        ))
        .await
        .expect("a read in a rolled-back savepoint");
    let xid: String = writer
        .query_one("select pg_current_xact_id()::text", &[])
        .await
        .expect("the xid")
        .get(0);
    assert_eq!(
        writers().await,
        vec![xid],
        "after the rolled-back savepoint"
    );
    writer.batch_execute("rollback").await.expect("rollback");

    // The read in a plpgsql exception block.
    writer
        .batch_execute(&format!(
            "begin; select pg_current_xact_id(); \
             do $$ begin \
                 perform pg_sequence_last_value('{seq}'); \
                 raise exception 'undo the block'; \
             exception when others then null; end $$"
        ))
        .await
        .expect("a read in an exception block");
    let xid: String = writer
        .query_one("select pg_current_xact_id()::text", &[])
        .await
        .expect("the xid")
        .get(0);
    assert_eq!(writers().await, vec![xid], "after the exception block");
    writer.batch_execute("rollback").await.expect("rollback");

    // A prepared transaction.
    let prepared = gid(&db, &format!("pin_{seq}"));
    writer.batch_execute("begin").await.expect("begin");
    let xid = read_sequence(&writer, seq).await;
    writer
        .batch_execute(&format!("prepare transaction '{prepared}'"))
        .await
        .expect("prepare");
    assert_eq!(writers().await, vec![xid], "the prepared transaction");
    writer
        .batch_execute(&format!("rollback prepared '{prepared}'"))
        .await
        .expect("rollback prepared");
    assert!(writers().await.is_empty());

    // Taken before the read: a reader queued on the lock reads the value
    // set while it waited, where one that read first would return the old.
    // Null for a sequence never set (the marker); 1 to 3 fit both.
    let before: Option<i64> = admin
        .query_one(&format!("select pg_sequence_last_value('{seq}')"), &[])
        .await
        .expect("the sequence")
        .get(0);
    let moved = before.unwrap_or(0) % 3 + 1;
    let mut locker = connect_raw(db.dsn()).await;
    let lock = locker.transaction().await.expect("begin");
    // `ALTER SEQUENCE` holds `SHARE ROW EXCLUSIVE`, which the read's `ROW
    // EXCLUSIVE` queues behind (`LOCK` refuses a sequence).
    lock.batch_execute(&format!("alter sequence {seq} cache 1"))
        .await
        .expect("lock the mirror");
    let writer_pid: i32 = writer
        .query_one("select pg_backend_pid()", &[])
        .await
        .expect("pid")
        .get(0);
    writer.batch_execute("begin").await.expect("begin");
    let (read, ()) = tokio::join!(
        async {
            writer
                .query_one(
                    &format!("select pg_current_xact_id()::text, pg_sequence_last_value('{seq}')"),
                    &[],
                )
                .await
                .expect("the queued read")
                .get::<_, i64>(1)
        },
        async {
            wait_until(
                "the read queues on the mirror's lock",
                Duration::from_secs(30),
                async || {
                    admin
                        .query_one(
                            &format!(
                                "select exists (select 1 from pg_locks where pid = $1 \
                                 and relation = '{seq}'::regclass and not granted)"
                            ),
                            &[&writer_pid],
                        )
                        .await
                        .expect("read pg_locks")
                        .get(0)
                },
            )
            .await;
            lock.batch_execute(&format!("select setval('{seq}', {moved}, true)"))
                .await
                .expect("move the mirror");
            lock.commit().await.expect("release the lock");
        },
    );
    assert_eq!(read, moved, "the read follows the lock");
    writer.batch_execute("rollback").await.expect("rollback");
    if let Some(before) = before {
        admin
            .batch_execute(&format!("select setval('{seq}', {before}, true)"))
            .await
            .expect("restore the sequence");
    }
}

/// A transaction that never read the mirror holds no slot, whatever its
/// age: an open write on an unrelated table and a prepared one, both older
/// than slot 1's rotation, leave slots 0 and 1 to retire. Waiting for every
/// older transaction (`xmin > rot_xid`) would hold slot 1.
#[tokio::test]
async fn an_unrelated_transaction_holds_no_slot() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = setup(&db).await;

    seal_and_fence(&mut sealer).await; // segment 1, slot 0
    let open = connect_raw(db.dsn()).await;
    open.batch_execute("begin").await.expect("begin");
    take_unrelated_xid(&open).await;
    let prepared = gid(&db, "unrelated");
    let preparer = connect_raw(db.dsn()).await;
    preparer
        .batch_execute(&format!(
            "begin; insert into public.unrelated values (1); prepare transaction '{prepared}'"
        ))
        .await
        .expect("a prepared unrelated write");
    seal_and_fence(&mut sealer).await; // segment 2, slot 1: both below its rot_xid
    drain(&sealer, 1).await;
    drain(&sealer, 2).await;

    let retired = retire_pass(&mut sealer).await;
    sealer
        .batch_execute(&format!("rollback prepared '{prepared}'"))
        .await
        .expect("rollback prepared");
    open.batch_execute("commit").await.expect("commit");
    assert_eq!(retired, vec![0, 1]);
}

/// Rule 8a's order: (b)'s snapshot is taken after (c)'s lock. A row that
/// (a) cannot see a writer of (here a direct insert that skipped the
/// mirror, as a writer would with its `rot_xid` taken too early) commits
/// between the candidate scan and the lock; (b) sees it and the slot
/// stays. Read before the lock (`retire_rows_before_lock`), it is
/// truncated.
#[tokio::test]
async fn rows_committed_before_the_lock_hold_the_slot() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = setup(&db).await;
    let other = connect_raw(db.dsn()).await;
    let gate = connect_raw(db.dsn()).await;

    write_ring(&sealer, 0, "early").await;
    seal_and_fence(&mut sealer).await; // segment 1, slot 0
    drain(&sealer, 1).await;

    gate.execute("select pg_advisory_lock($1)", &[&GATE])
        .await
        .expect("hold the gate");
    let scope = PauseScope::new();
    let reached = scope.arm(PausePoint::BeforeRetireLock, "seg_0", GATE);
    let (retired, ()) = tokio::join!(with_scope(scope, retire_pass(&mut sealer)), async {
        reached.await.expect("retire reached its lock");
        write_ring(&other, 0, "between").await;
        gate.execute("select pg_advisory_unlock($1)", &[&GATE])
            .await
            .expect("release the gate");
    });
    assert!(retired.is_empty(), "{retired:?}");
    assert_eq!(rows_in(&sealer, 0).await, 2, "the row (b) saw is kept");
}

/// Rule 7's order: a writer that reads the mirror between a rotation's flip
/// and its mirror set reads the rotated slot, and its xid is below `rot_xid`,
/// assigned after the set, so it holds the slot until it ends. With
/// `rot_xid` taken before the set (`rot_xid_before_mirror_set`), the writer
/// is younger than the rotation, retire frees the slot, and the writer's
/// row lands in a `free` slot.
#[tokio::test]
async fn a_writer_that_reads_the_mirror_before_the_set_holds_the_old_slot() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = setup(&db).await;
    let writer = connect_raw(db.dsn()).await;
    let gate = connect_raw(db.dsn()).await;

    gate.execute("select pg_advisory_lock($1)", &[&GATE])
        .await
        .expect("hold the gate");
    let scope = PauseScope::new();
    let reached = scope.arm(PausePoint::BeforeMirrorSet, "seg_0", GATE);
    let (rotated, slot) = tokio::join!(with_scope(scope, seal::rotate(&mut sealer)), async {
        reached.await.expect("the rotation reached the mirror set");
        writer.batch_execute("begin").await.expect("begin");
        let (_, slot) = read_mirror(&writer).await;
        gate.execute("select pg_advisory_unlock($1)", &[&GATE])
            .await
            .expect("release the gate");
        slot
    });
    rotated.expect("rotate");
    seal::seal(&mut sealer, "wake").await.expect("seal"); // segment 1
    assert_eq!(slot, 0, "the writer read the rotated slot");
    let mut batches = vec![drain(&sealer, 1).await];

    let retired = retire_pass(&mut sealer).await;
    assert!(retired.is_empty(), "the writer holds slot 0: {retired:?}");

    write_ring(&writer, slot, "late").await;
    writer.batch_execute("commit").await.expect("commit");
    seal_and_fence(&mut sealer).await; // segment 2, slot 1: claims the row
    batches.push(drain(&sealer, 2).await);
    assert_eq!(retire_pass(&mut sealer).await, vec![0, 1]);
    assert_eq!(times(&batches, "late"), 1);
}

/// Rule 7's order in recovery (#2193 `c2`): a rotation cut after its flip
/// leaves slot 0 `retiring` with no `rot_xid` and the mirror on it. The next
/// rotation step finishes it, mirror set first. A writer that reads the
/// mirror before that set reads slot 0 with an xid below the `rot_xid`
/// recorded after it, so it holds the slot until it ends. Recorded before
/// the set (`rot_xid_before_mirror_set`, the model's `recover_xid_first`),
/// the writer is younger than the rotation and retire frees the slot under
/// it.
#[tokio::test]
async fn a_writer_that_reads_the_mirror_while_a_cut_rotation_is_finished_holds_the_old_slot() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = setup(&db).await;
    let writer = connect_raw(db.dsn()).await;
    let gate = connect_raw(db.dsn()).await;

    // The cut: the flip committed, the mirror set and `rot_xid` did not.
    seal::rotate(&mut sealer).await.expect("rotate");
    sealer
        .batch_execute(
            "update ring_slots set rot_xid = null where slot = 0; \
             select setval('ring_slot_mirror', 0, true)",
        )
        .await
        .expect("cut the rotation after its flip");

    gate.execute("select pg_advisory_lock($1)", &[&GATE])
        .await
        .expect("hold the gate");
    let scope = PauseScope::new();
    let reached = scope.arm(PausePoint::BeforeMirrorSet, "seg_0", GATE);
    let (finished, slot) =
        tokio::join!(with_scope(scope, seal::finish_rotations(&sealer)), async {
            reached.await.expect("recovery reached the mirror set");
            writer.batch_execute("begin").await.expect("begin");
            let (_, slot) = read_mirror(&writer).await;
            gate.execute("select pg_advisory_unlock($1)", &[&GATE])
                .await
                .expect("release the gate");
            slot
        });
    finished.expect("finish the cut rotation");
    assert_eq!(slot, 0, "the writer read the rotated slot");
    seal::seal(&mut sealer, "wake").await.expect("seal"); // segment 1
    let mut batches = vec![drain(&sealer, 1).await];
    let retired = retire_pass(&mut sealer).await;
    assert!(retired.is_empty(), "the writer holds slot 0: {retired:?}");

    write_ring(&writer, slot, "late").await;
    writer.batch_execute("commit").await.expect("commit");
    seal_and_fence(&mut sealer).await; // segment 2: claims the row
    batches.push(drain(&sealer, 2).await);
    assert_eq!(retire_pass(&mut sealer).await, vec![0, 1]);
    assert_eq!(times(&batches, "late"), 1);
}

/// (a) matches `pg_locks`' 32-bit xids against full ones, on both sides of
/// the 32-bit epoch boundary. A writer that took its xid below the boundary,
/// read slot 0, and stays open while the rotation's `rot_xid` lands past
/// the boundary, holds the slot; so does a writer that took its xid past
/// the boundary. Compared in 32 bits (`retire_xid32`), the first reads as
/// younger than `rot_xid`; matched against the in-progress list without
/// reducing it to 32 bits, the second is never found. Either way its slot
/// is freed under it.
#[tokio::test]
async fn writers_on_both_sides_of_the_epoch_boundary_hold_their_slot() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    cluster.age_xids_to_epoch_edge(XID_PAGE);
    let mut sealer = setup(&db).await;
    let writer = connect_raw(db.dsn()).await;
    let epoch = |xid: &str| xid.parse::<u64>().expect("an xid8") >> 32;
    let rot_xid = async |sealer: &Client, slot: i16| -> String {
        sealer
            .query_one(
                "select rot_xid::text from ring_slots where slot = $1",
                &[&slot],
            )
            .await
            .expect("rot_xid")
            .get(0)
    };

    // Below the boundary, with `rot_xid` past it.
    writer.batch_execute("begin").await.expect("begin");
    let (xid, slot) = read_mirror(&writer).await;
    assert_eq!(slot, 0);
    cluster.burn_xids(XID_PAGE);
    seal_and_fence(&mut sealer).await; // segment 1, slot 0
    let rot = rot_xid(&sealer, 0).await;
    assert!(
        epoch(&rot) > epoch(&xid),
        "rot_xid {rot} is past the boundary the writer ({xid}) is below"
    );
    let mut batches = vec![drain(&sealer, 1).await];

    let retired = retire_pass(&mut sealer).await;
    assert!(retired.is_empty(), "the writer holds slot 0: {retired:?}");

    write_ring(&writer, slot, "below").await;
    writer.batch_execute("commit").await.expect("commit");
    seal_and_fence(&mut sealer).await; // segment 2, slot 1: claims the row
    batches.push(drain(&sealer, 2).await);
    assert_eq!(retire_pass(&mut sealer).await, vec![0, 1]);

    // Past the boundary.
    writer.batch_execute("begin").await.expect("begin");
    let (xid, slot) = read_mirror(&writer).await;
    assert_eq!(slot, 2);
    assert_eq!(epoch(&xid), epoch(&rot), "the writer ({xid}) is past it");
    seal_and_fence(&mut sealer).await; // segment 3, slot 2
    batches.push(drain(&sealer, 3).await);

    let retired = retire_pass(&mut sealer).await;
    assert!(retired.is_empty(), "the writer holds slot 2: {retired:?}");

    write_ring(&writer, slot, "past").await;
    writer.batch_execute("commit").await.expect("commit");
    seal_and_fence(&mut sealer).await; // segment 4, slot 3: claims the row
    batches.push(drain(&sealer, 4).await);
    assert_eq!(retire_pass(&mut sealer).await, vec![2, 3]);
    assert_eq!(times(&batches, "below"), 1, "{batches:?}");
    assert_eq!(times(&batches, "past"), 1, "{batches:?}");
}

/// How a late writer runs ([`a_late_writer_is_applied_once`]).
#[derive(Clone, Copy, PartialEq)]
enum Late {
    ReadCommitted,
    RepeatableRead,
    /// Also reads the mirror and writes a row inside a savepoint it rolls
    /// back, before the rotation.
    RolledBackSavepoint,
}

/// A writer that takes its xid on an unrelated table, stays open across a
/// rotation and that slot's retire, then writes the ring, is applied
/// exactly once. Until it reads the mirror it holds nothing: the slot
/// sealed meanwhile retires. One whose savepoint read the mirror and rolled
/// back holds that slot to its end (the lock survives the rollback), and
/// the rolled-back row is applied nowhere.
async fn a_late_writer_is_applied_once(late: Late) {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = setup(&db).await;
    let writer = connect_raw(db.dsn()).await;

    write_ring(&sealer, 0, "early").await;
    seal_and_fence(&mut sealer).await; // segment 1, slot 0
    let mut batches = vec![drain(&sealer, 1).await];
    assert_eq!(retire_pass(&mut sealer).await, vec![0]);

    writer
        .batch_execute(match late {
            Late::RepeatableRead => "begin isolation level repeatable read",
            _ => "begin",
        })
        .await
        .expect("begin");
    take_unrelated_xid(&writer).await;
    if late == Late::RolledBackSavepoint {
        writer
            .batch_execute("savepoint s")
            .await
            .expect("savepoint");
        let (_, slot) = read_mirror(&writer).await;
        assert_eq!(slot, 1);
        write_ring(&writer, slot, "rolled back").await;
        writer
            .batch_execute("rollback to savepoint s")
            .await
            .expect("rollback to savepoint");
    }
    seal_and_fence(&mut sealer).await; // segment 2, slot 1: the writer in flight
    batches.push(drain(&sealer, 2).await);
    let retired = retire_pass(&mut sealer).await;
    if late == Late::RolledBackSavepoint {
        assert!(
            retired.is_empty(),
            "the savepoint's read holds slot 1: {retired:?}"
        );
    } else {
        assert_eq!(retired, vec![1], "an unrelated xid holds nothing");
    }

    let (_, slot) = read_mirror(&writer).await;
    assert_eq!(slot, 2);
    write_ring(&writer, slot, "late").await;
    writer.batch_execute("commit").await.expect("commit");
    seal_and_fence(&mut sealer).await; // segment 3, slot 2: claims the row
    batches.push(drain(&sealer, 3).await);
    let retired = retire_pass(&mut sealer).await;
    assert!(retired.contains(&2), "{retired:?}");
    assert!(
        late != Late::RolledBackSavepoint || retired.contains(&1),
        "slot 1 goes once the writer ends: {retired:?}"
    );
    assert_eq!(times(&batches, "late"), 1, "{batches:?}");
    assert_eq!(times(&batches, "rolled back"), 0, "{batches:?}");
    assert_eq!(times(&batches, "early"), 1, "{batches:?}");
}

#[tokio::test]
async fn a_late_writer_at_read_committed_is_applied_once() {
    a_late_writer_is_applied_once(Late::ReadCommitted).await;
}

#[tokio::test]
async fn a_late_writer_at_repeatable_read_is_applied_once() {
    a_late_writer_is_applied_once(Late::RepeatableRead).await;
}

#[tokio::test]
async fn a_late_writer_after_a_rolled_back_savepoint_is_applied_once() {
    a_late_writer_is_applied_once(Late::RolledBackSavepoint).await;
}

/// A prepared writer holds the slot it wrote: it read the mirror, so its
/// lock outlives its session, and (b) can't see its uncommitted row. Once
/// committed, the row is applied exactly once and the slot retires.
#[tokio::test]
async fn a_prepared_writer_holds_its_slot_and_is_applied_once() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = setup(&db).await;
    let writer = connect_raw(db.dsn()).await;
    let prepared = gid(&db, "writer");

    seal_and_fence(&mut sealer).await; // segment 1, slot 0
    let mut batches = vec![drain(&sealer, 1).await];
    writer.batch_execute("begin").await.expect("begin");
    take_unrelated_xid(&writer).await;
    let (_, slot) = read_mirror(&writer).await;
    assert_eq!(slot, 1);
    write_ring(&writer, slot, "late").await;
    writer
        .batch_execute(&format!("prepare transaction '{prepared}'"))
        .await
        .expect("prepare");
    drop(writer);
    seal_and_fence(&mut sealer).await; // segment 2, slot 1: the writer prepared
    batches.push(drain(&sealer, 2).await);
    let retired = retire_pass(&mut sealer).await;
    assert_eq!(retired, vec![0], "the prepared writer holds slot 1");

    sealer
        .batch_execute(&format!("commit prepared '{prepared}'"))
        .await
        .expect("commit prepared");
    seal_and_fence(&mut sealer).await; // segment 3, slot 2: claims the row
    batches.push(drain(&sealer, 3).await);
    assert_eq!(retire_pass(&mut sealer).await, vec![1, 2]);
    assert_eq!(times(&batches, "late"), 1, "{batches:?}");
}

/// (b) reads only the slot it retires. Under (c)'s lock it then takes no
/// lock on another slot, so a lock held on another slot (another retire's,
/// mid-truncate) never makes it wait, and two retires of different slots
/// can't deadlock.
#[tokio::test]
async fn retire_takes_no_lock_on_another_slot() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut sealer = setup(&db).await;
    let mut other = connect_raw(db.dsn()).await;

    write_ring(&sealer, 0, "early").await;
    seal_and_fence(&mut sealer).await; // segment 1, slot 0
    drain(&sealer, 1).await;

    let held = other.transaction().await.expect("begin");
    held.batch_execute("lock table seg_1 in access exclusive mode")
        .await
        .expect("lock the active slot");
    let retired = tokio::time::timeout(Duration::from_secs(10), retire_pass(&mut sealer))
        .await
        .expect("retire waits on no other slot's lock");
    held.rollback().await.expect("release");
    assert_eq!(retired, vec![0]);
}
