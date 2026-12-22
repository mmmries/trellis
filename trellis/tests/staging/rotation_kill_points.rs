//! A rotation's chaos kill points (#2200, the #2193 Decision's C.2): the
//! worker dies after the rotation's flip, or after its mirror set, while a
//! real application writer is frozen in its capture trigger between reading
//! the mirror and inserting its ring row. A restarted worker's rotation step
//! (`rotate_if_due`, which runs `finish_rotations` first) completes the
//! rotation, the writer's slot stays out of retire until it ends, and the
//! targets match the source exactly once.
//!
//! The kill is a hard one: the worker's task is aborted and its backend
//! terminated while it waits at a pause point, so only what it committed
//! survives. The writer is frozen by an `ACCESS EXCLUSIVE` lock on its ring
//! slot, which its trigger's insert queues behind; the test waits for that
//! queue, never for a clock.

use testkit::connect_raw;
use tokio_postgres::Client;
use trellis::defs::ValueType;
use trellis::staging::interleave::{PausePoint, PauseScope, with_scope};
use trellis::staging::seal;

use crate::support::drain_driver::{Driver, int4};

const DDL: &str = "create table public.t (id integer primary key, g integer, v numeric); \
                   insert into public.t select i, i % 3, i from generate_series(1, 30) i;";
const COPY: &str = "TRANSFORM t_copy FROM public.t SELECT g AS g, v AS v";
const SUM: &str =
    "TRANSFORM t_sum FROM public.t GROUP BY g WITHOUT SOURCE INDEX SELECT sum(v) AS total";

/// The advisory keys the gate holds while the worker's pauses are armed.
const AT_MIRROR_SET: i64 = 22_001;
const AT_ROT_XID: i64 = 22_002;

/// Where the worker dies.
#[derive(Clone, Copy, Debug)]
enum Kill {
    /// The flip committed: the old slot is `retiring` with no `rot_xid`,
    /// the pointer moved, and the mirror still names the old slot.
    AfterFlip,
    /// The mirror set committed too; `rot_xid` did not.
    AfterMirrorSet,
}

async fn start() -> Driver {
    let mut d = Driver::start(
        DDL,
        &[("id", int4()), ("g", int4()), ("v", ValueType::Numeric)],
        &[COPY, SUM],
        &["public.t"],
    )
    .await;
    d.step("update public.t set v = v + 1 where id <= 6").await;
    d
}

async fn targets_match(d: &Driver) {
    assert_eq!(
        d.rows("select id, g, v from public.t_copy order by id")
            .await,
        d.rows("select id, g, v from public.t order by id").await,
        "t_copy"
    );
    assert_eq!(
        d.rows("select g, total from public.t_sum order by g").await,
        d.rows("select g, sum(v) from public.t group by g order by g")
            .await,
        "t_sum: a row lost or applied twice"
    );
}

/// The ring's pointer slot and the mirror's.
async fn pointer_and_mirror(c: &Client) -> (i16, i16) {
    let row = c
        .query_one(
            "select ring_slot, pg_sequence_last_value('ring_slot_mirror')::smallint \
             from segment_pointer",
            &[],
        )
        .await
        .expect("read the pointer and the mirror");
    (row.get(0), row.get(1))
}

/// Slot `slot`'s state and its `rot_xid`, as text.
async fn slot_state(c: &Client, slot: i16) -> (String, Option<String>) {
    let row = c
        .query_one(
            "select state, rot_xid::text from ring_slots where slot = $1",
            &[&slot],
        )
        .await
        .expect("read the slot");
    (row.get(0), row.get(1))
}

/// Whether backend `pid` is a writer retire's check (a) holds slot `slot`
/// back for: it holds the mirror's lock, with an xid older than the slot's
/// `rot_xid`.
async fn held_back_by(c: &Client, pid: i32, slot: i16) -> bool {
    c.query_one(
        "select exists (select 1 from pg_locks l \
                        where l.pid = $1 and l.relation = 'ring_slot_mirror'::regclass) \
                and age(a.backend_xid) > age(r.rot_xid::xid) \
         from pg_stat_activity a, ring_slots r where a.pid = $1 and r.slot = $2",
        &[&pid, &slot],
    )
    .await
    .expect("read the writer's lock and xid")
    .get(0)
}

async fn kill_after(kill: Kill) {
    let mut d = start().await;
    let (old, mirror) = pointer_and_mirror(&d.ctl).await;
    assert_eq!(old, mirror, "no rotation is unfinished at the start");
    let ring = format!("seg_{old}");

    // The worker that dies, on a connection of its own.
    let mut worker = connect_raw(d.db.dsn()).await;
    let worker_pid: i32 = worker
        .query_one("select pg_backend_pid()", &[])
        .await
        .expect("the worker's pid")
        .get(0);
    let gate = connect_raw(d.db.dsn()).await;
    gate.execute(
        "select pg_advisory_lock($1), pg_advisory_lock($2)",
        &[&AT_MIRROR_SET, &AT_ROT_XID],
    )
    .await
    .expect("hold the gate");
    let scope = PauseScope::new();
    let at_mirror_set = scope.arm(PausePoint::BeforeMirrorSet, &ring, AT_MIRROR_SET);
    let at_rot_xid = scope.arm(PausePoint::BeforeRotXid, &ring, AT_ROT_XID);
    let rotation = tokio::spawn(with_scope(scope, async move {
        seal::rotate(&mut worker).await.map(|_| ())
    }));
    at_mirror_set
        .await
        .expect("the rotation flipped and reached its mirror set");
    assert_eq!(
        slot_state(&d.ctl, old).await,
        ("retiring".to_string(), None),
        "the flip committed"
    );

    // The writer: it takes its xid and reads the mirror (the old slot) in
    // its capture trigger, then queues on the blocker's lock on that slot.
    let mut blocker = connect_raw(d.db.dsn()).await;
    let blocker_pid: i32 = blocker
        .query_one("select pg_backend_pid()", &[])
        .await
        .expect("the blocker's pid")
        .get(0);
    let block = blocker.transaction().await.expect("begin the blocker");
    block
        .batch_execute(&format!("lock table {ring} in access exclusive mode"))
        .await
        .expect("lock the writer's slot");
    let writer = d.user().await;
    let writer_pid: i32 = writer
        .query_one("select pg_backend_pid()", &[])
        .await
        .expect("the writer's pid")
        .get(0);
    writer.batch_execute("begin").await.expect("begin");
    let insert = tokio::spawn(async move {
        writer
            .execute("insert into public.t values (100, 1, 1000)", &[])
            .await
            .expect("the writer's insert");
        writer
    });
    d.wait_blocked_behind(blocker_pid).await;

    if let Kill::AfterMirrorSet = kill {
        gate.execute("select pg_advisory_unlock($1)", &[&AT_MIRROR_SET])
            .await
            .expect("let the mirror set run");
        at_rot_xid
            .await
            .expect("the rotation set the mirror and reached its rot_xid");
        let (pointer, mirror) = pointer_and_mirror(&d.ctl).await;
        assert_eq!(mirror, pointer, "the mirror set committed");
    }

    // The kill.
    rotation.abort();
    let _ = rotation.await;
    d.ctl
        .execute("select pg_terminate_backend($1)", &[&worker_pid])
        .await
        .expect("terminate the worker's backend");
    assert_eq!(
        slot_state(&d.ctl, old).await,
        ("retiring".to_string(), None),
        "the dead worker recorded no rot_xid"
    );

    // The restart: the maintenance tick's rotation step finishes the cut
    // rotation before anything else.
    let mut restarted = connect_raw(d.db.dsn()).await;
    seal::rotate_if_due(&mut restarted)
        .await
        .expect("the restarted rotation step");
    let (pointer, mirror) = pointer_and_mirror(&d.ctl).await;
    assert_eq!(mirror, pointer, "the recovery set the mirror");
    assert_ne!(mirror, old);
    let recovered = slot_state(&d.ctl, old).await;
    assert!(
        recovered.0 == "retiring" && recovered.1.is_some(),
        "the recovery recorded rot_xid: {recovered:?}"
    );
    assert!(
        held_back_by(&d.ctl, writer_pid, old).await,
        "retire's writer test sees the frozen writer below rot_xid"
    );

    // The writer's row lands in the old slot; it stays open. Every batch
    // sealed so far drains, and retire still keeps the slot.
    block.rollback().await.expect("release the writer");
    let writer = insert.await.expect("the writer's task");
    d.settle().await;
    d.retire().await;
    assert_eq!(
        slot_state(&d.ctl, old).await,
        recovered,
        "the open writer holds its slot"
    );

    writer.batch_execute("commit").await.expect("commit");
    d.settle().await;
    targets_match(&d).await;
    d.retire().await;
    assert_ne!(
        slot_state(&d.ctl, old).await,
        recovered,
        "the slot retires once its writer's batch drained"
    );
    gate.execute("select pg_advisory_unlock_all()", &[])
        .await
        .expect("release the gate");
}

/// The worker dies after the rotation's flip: the mirror still names the
/// old slot, which the frozen writer read.
#[tokio::test]
async fn a_worker_killed_after_the_flip_is_finished_on_restart() {
    kill_after(Kill::AfterFlip).await;
}

/// The worker dies after the mirror set, before `rot_xid`: the frozen
/// writer read the old slot before the set.
#[tokio::test]
async fn a_worker_killed_after_the_mirror_set_is_finished_on_restart() {
    kill_after(Kill::AfterMirrorSet).await;
}
