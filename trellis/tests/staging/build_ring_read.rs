//! An aggregate's build and a `JOIN`'s build read the ring's images in a
//! statement of their own, after the one that reads the hidden table, the
//! target and the source, between a savepoint and its rollback
//! (`docs/staging-and-claiming/builds.md#an-aggregates-or-a-joins-build`).
//! The rollback releases every lock the read took on the ring's slots, so
//! retire's `ACCESS EXCLUSIVE NOWAIT` takes any slot while the build runs.
//!
//! The slot tests freeze a build at each of its pause points and try
//! retire's lock on every slot. The interleaving tests freeze a fresh `JOIN`
//! or aggregate build between its first statement and its ring statement
//! ([`PausePoint::BeforeBuildRingRead`]), or an aggregate's between its ring
//! statement and its insert-or-lock statement
//! ([`PausePoint::AfterBuildRingRead`]), and commit, apply or retire there.
//! None sleeps or polls for convergence: the one wait is for a statement to
//! queue on a lock the frozen build holds.

use crate::support::{drain_driver, pipeline};

use drain_driver::Driver;
use trellis::defs::ValueType;
use trellis::defs::chunk_queue::KIND_PLAN;
use trellis::staging::interleave::PausePoint;

const OPTIONS: trellis::staging::build::WorkerOptions = trellis::staging::build::WorkerOptions {
    chunk_rows: 1_000,
    drain_batch_cap: usize::MAX,
    heartbeat_interval: std::time::Duration::from_secs(5),
    reclaim_ttl: std::time::Duration::from_secs(600),
};

/// The slots (`seg_N`) retire's `lock table ... access exclusive mode
/// nowait` is refused on.
async fn blocked_slots(d: &Driver) -> Vec<i16> {
    let mut blocked = Vec::new();
    for slot in 0..4i16 {
        let refused = d
            .user()
            .await
            .batch_execute(&format!(
                "begin; lock table seg_{slot} in access exclusive mode nowait; rollback"
            ))
            .await
            .is_err();
        if refused {
            blocked.push(slot);
        }
    }
    blocked
}

/// Freezes `job` at each of `points` in order and returns the slots retire
/// is refused on at each.
async fn blocked_at_each(
    d: &Driver,
    job: &'static str,
    target: &str,
    points: &[PausePoint],
) -> Vec<(PausePoint, Vec<i16>)> {
    let armed: Vec<(PausePoint, &str)> = points.iter().map(|p| (*p, target)).collect();
    let mut running = d
        .run_frozen(&armed, move |pool| async move {
            claim_and_run(pool, job).await;
            Ok(())
        })
        .await;
    let mut out = Vec::new();
    for point in points {
        running.reached(*point).await;
        out.push((*point, blocked_slots(d).await));
        d.release(&mut running, *point).await;
    }
    running.finish().await;
    out
}

async fn claim_and_run(pool: trellis::pool::Pool, kind: &'static str) {
    let claimed = trellis::defs::chunk_queue::claim_chunks_of(
        &**pool.get().await.expect("pool"),
        "build",
        1,
        &[kind],
    )
    .await
    .expect("claim the job");
    assert_eq!(claimed.len(), 1, "one {kind} job");
    trellis::staging::build::run_claimed(&pool, &claimed[0], "build", &OPTIONS).await;
}

const AGG_DDL: &str = "create table public.t (id integer primary key, g integer, v numeric); \
     insert into public.t select i, i % 50, i from generate_series(1, 5000) i;";
const AGG_DEF: &str =
    "TRANSFORM t_sum FROM public.t GROUP BY g WITHOUT SOURCE INDEX SELECT sum(v) AS total";

/// An aggregate's rebuild in place (the sweep job) holds no slot at any of
/// its pause points, with an undrained change in the ring for its ring read
/// to find.
#[tokio::test]
async fn an_aggregate_rebuild_in_place_holds_no_slot() {
    let mut d = Driver::start(
        AGG_DDL,
        &[
            ("id", drain_driver::int4()),
            ("g", ValueType::Numeric),
            ("v", ValueType::Numeric),
        ],
        &[AGG_DEF],
        &["public.t"],
    )
    .await;
    d.write("update public.t set v = v + 1 where id = 1").await;
    pipeline::definer(d.db.dsn())
        .await
        .request_backfill("t")
        .await
        .expect("request a rebuild");
    let blocked = blocked_at_each(
        &d,
        "sweep",
        "public.t_sum",
        &[
            PausePoint::BeforeBuildRingRead,
            PausePoint::AfterRebuildEnumerate,
            PausePoint::AfterRebuildLock,
            PausePoint::BeforeRebuildCommit,
        ],
    )
    .await;
    assert!(blocked.iter().all(|(_, b)| b.is_empty()), "{blocked:?}");
    d.settle().await;
    assert_eq!(
        d.rows("select g, sum(v) from public.t group by g order by g")
            .await,
        d.rows("select g, total from public.t_sum order by g").await
    );
}

/// [`AGG_DEF`] over `t` seeded before capture, its fresh build registered
/// and not run. Group 70 has one row, id 9000.
async fn unbuilt_aggregate() -> Driver {
    Driver::start_unbuilt(
        &[],
        &format!("{AGG_DDL} insert into public.t values (9000, 70, 7);"),
        &[
            ("id", drain_driver::int4()),
            ("g", ValueType::Numeric),
            ("v", ValueType::Numeric),
        ],
        &[AGG_DEF],
        &["public.t"],
    )
    .await
}

/// `t_sum` matches `t`, settled, before and after a new row in group 70
/// (which a wrong partial of that group would miscount).
async fn assert_aggregate_exact(d: &mut Driver) {
    for step in ["", "insert into public.t values (9002, 70, 5)"] {
        if step.is_empty() {
            d.settle().await;
        } else {
            d.step_settle(step).await;
        }
        assert_eq!(
            d.rows("select g, total from public.t_sum order by g").await,
            d.rows("select g, sum(v) from public.t group by g order by g")
                .await,
            "t_sum (left) differs from t (right) after {step:?}"
        );
    }
}

/// An aggregate's fresh build (the plan job, the write-once form) holds no
/// slot at any of its pause points, with an undrained change in the ring for
/// its ring statement to find. At its commit it may hold the active one,
/// which its seam flush appends to.
#[tokio::test]
async fn a_fresh_aggregate_build_holds_no_slot() {
    let mut d = unbuilt_aggregate().await;
    d.write("update public.t set v = v + 1 where id = 1").await;
    let blocked = blocked_at_each(
        &d,
        KIND_PLAN,
        "public.t_sum",
        &[
            PausePoint::AfterRebuildEnumerate,
            PausePoint::BeforeBuildRingRead,
            PausePoint::AfterBuildRingRead,
            PausePoint::AfterRebuildLock,
            PausePoint::BeforeRebuildCommit,
        ],
    )
    .await;
    let (last, before) = blocked.split_last().expect("points");
    assert!(before.iter().all(|(_, b)| b.is_empty()), "{blocked:?}");
    assert!(last.1.len() <= 1, "{blocked:?}");
    assert_aggregate_exact(&mut d).await;
}

/// Starts the fresh aggregate build and freezes it at `point`.
async fn aggregate_build_at(d: &Driver, point: PausePoint) -> (drain_driver::Running<()>, i32) {
    let mut building = d
        .run_frozen(&[(point, "public.t_sum")], |pool| async move {
            claim_and_run(pool, KIND_PLAN).await;
            Ok(())
        })
        .await;
    let reached = building.reached(point).await;
    (building, reached.backend_pid)
}

/// Starts the fresh aggregate build and freezes it between its first
/// statement and its ring statement.
async fn aggregate_build_between_statements(d: &Driver) -> (drain_driver::Running<()>, i32) {
    aggregate_build_at(d, PausePoint::BeforeBuildRingRead).await
}

/// A delete of group 70's only row, committed before the build's first
/// statement, whose read therefore has no such group. Its page
/// applies between the two statements, and its slot is retired before the
/// ring statement, which no longer finds the delete. It finds the hidden
/// row the page left with no basis, so the build locks and rewrites the
/// group; without that read the page's `-1` would stand.
#[tokio::test]
async fn a_change_applied_and_retired_between_a_fresh_aggregates_statements_is_enumerated() {
    let mut d = unbuilt_aggregate().await;
    d.write("delete from public.t where id = 9000").await;
    let deleted_slot: i16 = d
        .ctl
        .query_one(
            &format!(
                "select ring_slot from {}.segment_pointer",
                trellis::config::DEFAULT_SCHEMA
            ),
            &[],
        )
        .await
        .expect("the delete's slot")
        .get(0);
    let deleted = d.seal().await;
    // A sealed successor, so retire can take the delete's slot once both
    // drain, sealed before the build (see the `JOIN` form of this test). Its
    // group has no row when the first statement runs, so the build doesn't
    // lock it and its page doesn't wait.
    d.write("insert into public.t values (9001, 90, 1); delete from public.t where id = 9001")
        .await;
    let successor = d.seal().await;
    let (mut building, _) = aggregate_build_between_statements(&d).await;
    d.drain(deleted, "delete").await;
    d.drain(successor, "successor").await;
    let retired = trellis::staging::retire_drained_segments(&mut d.ctl)
        .await
        .expect("retire");
    assert!(
        retired.contains(&deleted_slot),
        "the delete's slot is retired under the build: {retired:?}"
    );
    d.release(&mut building, PausePoint::BeforeBuildRingRead)
        .await;
    building.finish().await;
    assert_aggregate_exact(&mut d).await;
}

/// A delete of group 70's only row committed between the two statements:
/// the first read the group, the insert-or-lock statement writes it with
/// that read's snapshot as its basis, and the delete's page applies against
/// it. With the insert's own snapshot as the basis the page would refuse
/// the delete; had the ring been read first, neither read would name the
/// group, and the page would drive a group the build never wrote below
/// zero.
#[tokio::test]
async fn a_delete_committed_between_a_fresh_aggregates_statements_is_counted() {
    let mut d = unbuilt_aggregate().await;
    let (mut building, _) = aggregate_build_between_statements(&d).await;
    d.write("delete from public.t where id = 9000").await;
    d.release(&mut building, PausePoint::BeforeBuildRingRead)
        .await;
    building.finish().await;
    assert_aggregate_exact(&mut d).await;
}

/// A same-type `USING` rewrite of the source between the two statements
/// waits for the build's commit: the first statement took the source's
/// lock, and the savepoint's rollback releases only what the ring statement
/// took.
#[tokio::test]
async fn a_rewrite_between_a_fresh_aggregates_statements_waits_for_the_build() {
    let d = unbuilt_aggregate().await;
    let (mut building, pid) = aggregate_build_between_statements(&d).await;
    let user = d.user().await;
    let rewrite = tokio::spawn(async move {
        user.batch_execute("alter table public.t alter column v type numeric using v + 0")
            .await
            .expect("rewrite");
    });
    d.wait_blocked_behind(pid).await;
    assert!(!rewrite.is_finished(), "the rewrite waits for the build");
    d.release(&mut building, PausePoint::BeforeBuildRingRead)
        .await;
    building.finish().await;
    rewrite.await.expect("the rewrite's task");
    assert_eq!(
        d.rows("select status from transform_definitions where target_table = 'public.t_sum'")
            .await,
        ["(live)"],
        "the build committed before the rewrite"
    );
}

/// The review's case against two lock statements (#2441): a row moves from
/// group 60, which it leaves empty, to group 70 before the build, and its
/// page drains while the build is frozen at `point`. Both groups are in the
/// build's one insert-or-lock statement, sorted, so the page either runs
/// before it, locking nothing the build holds, or queues behind it. No
/// deadlock, either way.
async fn a_page_moving_a_groups_only_row_meets_a_frozen_build(point: PausePoint) {
    let mut d = Driver::start_unbuilt(
        &[],
        &format!("{AGG_DDL} insert into public.t values (9000, 70, 7), (9100, 60, 3);"),
        &[
            ("id", drain_driver::int4()),
            ("g", ValueType::Numeric),
            ("v", ValueType::Numeric),
        ],
        &[AGG_DEF],
        &["public.t"],
    )
    .await;
    d.write("update public.t set g = 70 where id = 9100").await;
    let moved = d.seal().await;
    let (mut building, pid) = aggregate_build_at(&d, point).await;
    if point == PausePoint::AfterRebuildLock {
        let page = d.drain_frozen(moved, "page", &[]).await;
        d.wait_blocked_behind(pid).await;
        assert!(!page.is_finished(), "the page waits on the build's locks");
        d.release(&mut building, point).await;
        page.finish().await;
    } else {
        tokio::time::timeout(std::time::Duration::from_secs(60), d.drain(moved, "page"))
            .await
            .expect("the page waits on no lock of the frozen build");
        d.release(&mut building, point).await;
    }
    building.finish().await;
    assert_eq!(d.deadlocks_logged(), Vec::<String>::new());
    assert_eq!(
        d.rows("select status from transform_definitions where target_table = 'public.t_sum'")
            .await,
        ["(live)"],
        "the build committed on its first attempt"
    );
    assert_aggregate_exact(&mut d).await;
}

#[tokio::test]
async fn a_page_moving_a_groups_only_row_runs_before_the_ring_read() {
    a_page_moving_a_groups_only_row_meets_a_frozen_build(PausePoint::BeforeBuildRingRead).await;
}

#[tokio::test]
async fn a_page_moving_a_groups_only_row_runs_before_the_insert_or_lock() {
    a_page_moving_a_groups_only_row_meets_a_frozen_build(PausePoint::AfterBuildRingRead).await;
}

#[tokio::test]
async fn a_page_moving_a_groups_only_row_queues_behind_the_insert_or_lock() {
    a_page_moving_a_groups_only_row_meets_a_frozen_build(PausePoint::AfterRebuildLock).await;
}

/// A delete of group 70's only row, committed after the ring statement:
/// the read counted the row, and the ring statement didn't see the delete.
/// Its page applies before the insert-or-lock statement, leaving a hidden
/// row with no basis, so that statement only locks the group, and the
/// stragglers' rewrite takes it to zero from a snapshot that sees the
/// delete. Inserting it from the read would count the row twice over:
/// once in the values, and the page's `-1` gone.
#[tokio::test]
async fn a_delete_applied_between_the_ring_read_and_the_insert_or_lock_is_rewritten() {
    let mut d = unbuilt_aggregate().await;
    let (mut building, _) = aggregate_build_at(&d, PausePoint::AfterBuildRingRead).await;
    d.write("delete from public.t where id = 9000").await;
    let deleted = d.seal().await;
    d.drain(deleted, "delete").await;
    d.release(&mut building, PausePoint::AfterBuildRingRead)
        .await;
    building.finish().await;
    assert_eq!(
        d.rows("select g, total from public.t_sum where g = 70")
            .await,
        Vec::<String>::new(),
        "group 70 rewritten to zero"
    );
    assert_aggregate_exact(&mut d).await;
}

/// A fresh build over a source with no group: group 70's only row is
/// deleted before the build and drained after it. The read names no group,
/// but its snapshot still reaches the insert-or-lock statement, which writes
/// group 70 (named by the ring) at zero with that basis, so the delete's
/// page skips it. With no basis the group would go unwritten and the page's
/// `-1` would stand.
#[tokio::test]
async fn a_fresh_build_over_a_source_with_no_group_keeps_its_basis() {
    let mut d = Driver::start_unbuilt(
        &[],
        "create table public.t (id integer primary key, g integer, v numeric); \
         insert into public.t values (9000, 70, 7);",
        &[
            ("id", drain_driver::int4()),
            ("g", ValueType::Numeric),
            ("v", ValueType::Numeric),
        ],
        &[AGG_DEF],
        &["public.t"],
    )
    .await;
    d.write("delete from public.t where id = 9000").await;
    d.run_frozen(&[], |pool| async move {
        claim_and_run(pool, KIND_PLAN).await;
        Ok(())
    })
    .await
    .finish()
    .await;
    assert_aggregate_exact(&mut d).await;
}

const JOIN_DDL: &str = "create table public.a (id integer primary key, k integer, x integer); \
     create table public.b (id integer primary key, k integer, y integer); \
     create index on public.a (k); create index on public.b (k); \
     insert into public.a select i, i % 10, i from generate_series(1, 200) i; \
     insert into public.b select i, i % 10, i from generate_series(1, 50) i; \
     insert into public.a values (500, 70, 1); insert into public.b values (500, 70, 1);";
const JOIN_DEF: &str = "TRANSFORM j FROM public.a JOIN public.b ON a.k = b.k GROUP BY a.k \
     WITHOUT SOURCE INDEX SELECT a.k AS k, COUNT(*) AS n, SUM(a.x) AS sx";

fn join_columns() -> Vec<(&'static str, ValueType)> {
    let i = drain_driver::int4();
    let big = ValueType::Integer(trellis::integer::IntWidth::Int8);
    vec![
        ("id", i),
        ("k", i),
        ("x", i),
        ("y", i),
        ("n", big),
        ("sx", big),
    ]
}

/// [`JOIN_DEF`] over `a` and `b` seeded before capture, its fresh build
/// registered and not run. Key 70 has one row on each side, `a` 500 and `b`
/// 500, and no other.
async fn unbuilt_join() -> Driver {
    Driver::start_unbuilt(
        &[],
        JOIN_DDL,
        &join_columns(),
        &[JOIN_DEF],
        &["public.a", "public.b"],
    )
    .await
}

/// `j` matches the join of `a` and `b`, settled, after a new row on key 70
/// (which a wrong partial of that key's cell would miscount).
async fn assert_join_exact(d: &mut Driver) {
    d.settle().await;
    d.step_settle("insert into public.a values (501, 70, 5)")
        .await;
    assert_eq!(
        d.rows("select k, n, sx from public.j where n <> 0 order by k")
            .await,
        d.rows(
            "select a.k, count(*), sum(a.x) from public.a join public.b on a.k = b.k \
             group by a.k order by a.k",
        )
        .await,
        "j (left) differs from the join (right)"
    );
}

/// A `JOIN`'s fresh build (the plan job) holds no slot at any pause point
/// before its commit, and at its commit at most the active one, which its
/// seam flush appends to.
#[tokio::test]
async fn a_join_fresh_build_holds_no_slot() {
    let mut d = unbuilt_join().await;
    d.write("update public.a set x = x + 1 where id = 1").await;
    let blocked = blocked_at_each(
        &d,
        KIND_PLAN,
        "public.j",
        &[
            PausePoint::BeforeJoinBuild,
            PausePoint::BeforeBuildRingRead,
            PausePoint::BeforeJoinLock,
            PausePoint::BetweenJoinSideWrites,
            PausePoint::BeforeRebuildCommit,
        ],
    )
    .await;
    let (last, before) = blocked.split_last().expect("points");
    assert!(before.iter().all(|(_, b)| b.is_empty()), "{blocked:?}");
    assert!(last.1.len() <= 1, "{blocked:?}");
    assert_join_exact(&mut d).await;
}

/// A `JOIN`'s rebuild in place (the sweep job), likewise.
#[tokio::test]
async fn a_join_rebuild_in_place_holds_no_slot() {
    let mut d = unbuilt_join().await;
    trellis::staging::build::settle_builds(d.pool()).await;
    d.settle().await;
    d.write("update public.a set x = x + 1 where id = 1").await;
    pipeline::definer(d.db.dsn())
        .await
        .request_backfill("a")
        .await
        .expect("request a rebuild");
    let blocked = blocked_at_each(
        &d,
        "sweep",
        "public.j",
        &[
            PausePoint::BeforeJoinBuild,
            PausePoint::BeforeBuildRingRead,
            PausePoint::BeforeJoinLock,
            PausePoint::BetweenJoinSideWrites,
            PausePoint::BeforeRebuildCommit,
        ],
    )
    .await;
    let (last, before) = blocked.split_last().expect("points");
    assert!(before.iter().all(|(_, b)| b.is_empty()), "{blocked:?}");
    assert!(last.1.len() <= 1, "{blocked:?}");
    assert_join_exact(&mut d).await;
}

/// Starts the fresh `JOIN` build and freezes it between its first side's
/// two enumeration statements.
async fn join_build_between_statements(d: &Driver) -> (drain_driver::Running<()>, i32) {
    let mut building = d
        .run_frozen(
            &[(PausePoint::BeforeBuildRingRead, "public.j")],
            |pool| async move {
                claim_and_run(pool, KIND_PLAN).await;
                Ok(())
            },
        )
        .await;
    let reached = building.reached(PausePoint::BeforeBuildRingRead).await;
    (building, reached.backend_pid)
}

/// A delete committed before the build's first statement, of key 70's only
/// `a` row, is applied by its page between the two statements, and its slot
/// is retired before the ring statement. The ring statement no longer finds
/// the delete; it finds the cell's hidden row the page left with no basis,
/// so the build locks and rewrites the cell. Without that branch the page's
/// `-1` would stand as the cell's count.
#[tokio::test]
async fn a_change_applied_and_retired_between_the_statements_is_enumerated() {
    let mut d = unbuilt_join().await;
    d.write("delete from public.a where id = 500").await;
    // The slot the delete landed in: the pointer's, until the seal's
    // rotation moves it.
    let deleted_slot: i16 = d
        .ctl
        .query_one(
            &format!(
                "select ring_slot from {}.segment_pointer",
                trellis::config::DEFAULT_SCHEMA
            ),
            &[],
        )
        .await
        .expect("the delete's slot")
        .get(0);
    let deleted = d.seal().await;
    // A sealed successor, so retire can take the delete's slot once both
    // drain. Sealed before the build: the seal ends the delete's segment's
    // second phase, and retire waits out every transaction older than that.
    d.write("update public.b set y = y where id = 1").await;
    let successor = d.seal().await;
    let (mut building, _) = join_build_between_statements(&d).await;
    d.drain(deleted, "delete").await;
    d.drain(successor, "successor").await;
    let retired = trellis::staging::retire_drained_segments(&mut d.ctl)
        .await
        .expect("retire");
    assert!(
        retired.contains(&deleted_slot),
        "the delete's slot is retired under the build: {retired:?}"
    );
    d.release(&mut building, PausePoint::BeforeBuildRingRead)
        .await;
    building.finish().await;
    assert_join_exact(&mut d).await;
}

/// A delete of key 70's only `a` row committed between the two statements:
/// the first saw the row, the ring statement sees the delete. Had the ring
/// been read first, neither would name the cell, and the delete's page
/// would drive a cell the build never wrote below zero.
#[tokio::test]
async fn a_delete_committed_between_the_statements_is_enumerated() {
    let mut d = unbuilt_join().await;
    let (mut building, _) = join_build_between_statements(&d).await;
    d.write("delete from public.a where id = 500").await;
    d.release(&mut building, PausePoint::BeforeBuildRingRead)
        .await;
    building.finish().await;
    assert_join_exact(&mut d).await;
}

/// A same-type `USING` rewrite of a side between the two statements waits
/// for the build's commit: the first statement took the side's lock, and
/// the savepoint's rollback releases only what the ring statement took.
#[tokio::test]
async fn a_rewrite_between_the_statements_waits_for_the_build() {
    let d = unbuilt_join().await;
    let (mut building, pid) = join_build_between_statements(&d).await;
    let user = d.user().await;
    let rewrite = tokio::spawn(async move {
        user.batch_execute("alter table public.a alter column x type integer using x + 0")
            .await
            .expect("rewrite");
    });
    d.wait_blocked_behind(pid).await;
    assert!(!rewrite.is_finished(), "the rewrite waits for the build");
    d.release(&mut building, PausePoint::BeforeBuildRingRead)
        .await;
    building.finish().await;
    rewrite.await.expect("the rewrite's task");
    assert_eq!(
        d.rows("select status from transform_definitions where target_table = 'public.j'")
            .await,
        ["(live)"],
        "the build committed before the rewrite"
    );
}

/// The Postgres behaviour the ring read rests on: `ROLLBACK TO SAVEPOINT`
/// releases a relation lock taken after the savepoint, and it is gone from
/// `pg_locks` while the transaction goes on. If this ever fails, read the
/// ring in a transaction of its own after the source statement's instead
/// (#2423's fallback), checking the order of the reads again.
#[tokio::test]
async fn a_savepoint_rollback_releases_a_relation_lock() {
    let cluster = testkit::TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let client = pipeline::connect(db.dsn()).await;
    client
        .batch_execute("create table public.r (id integer primary key)")
        .await
        .expect("create");
    let held = async || -> Vec<String> {
        client
            .query(
                "select mode from pg_locks \
                 where pid = pg_backend_pid() and relation = 'public.r'::regclass \
                 order by mode",
                &[],
            )
            .await
            .expect("pg_locks")
            .into_iter()
            .map(|row| row.get(0))
            .collect()
    };
    client
        .batch_execute("begin; savepoint s; select count(*) from public.r")
        .await
        .expect("read inside the savepoint");
    assert_eq!(
        held().await,
        ["AccessShareLock"],
        "held inside the savepoint"
    );
    client
        .batch_execute("rollback to savepoint s; release savepoint s")
        .await
        .expect("roll back");
    assert_eq!(
        held().await,
        Vec::<String>::new(),
        "released by the rollback"
    );
    let other = pipeline::connect(db.dsn()).await;
    other
        .batch_execute("begin; lock table public.r in access exclusive mode nowait; rollback")
        .await
        .expect("another session takes the table while the transaction goes on");
    client.batch_execute("rollback").await.expect("end");
}
