//! A fresh build of a group-basis aggregate over a source that already has
//! rows (ADR-0002 "An aggregate's build is one absolute
//! write per structure"): the plan job, after its seam fence,
//! writes every group the enumeration union names (R8) once, in key order:
//! one statement inserts each group with no hidden row from its own
//! snapshot and locks the rest, which a later statement rewrites from a new
//! one, while pages apply from the build's first moment. An unpartitioned
//! source.
//!
//! The source is seeded and captured by an unrelated 1-1 definition, then
//! the aggregate is defined over it, so its build starts over rows. Every
//! test runs the plan job by hand through `support/drain_driver.rs`, frozen at its
//! pause points where the scenario needs it. None sleeps or polls for
//! convergence: the one wait is for a page to queue on a lock the
//! frozen build holds, which the test has forced.

use crate::support::drain_driver;

use std::time::Duration;

use drain_driver::{Driver, Running, int4};
use trellis::config::{Config, DEFAULT_SCHEMA};
use trellis::defs::ValueType;
use trellis::defs::chunk_queue;
use trellis::staging::build::{self, WorkerOptions};
use trellis::staging::interleave::PausePoint;
use trellis::{Trellis, TrellisOptions};

const SRC: &str = "public.src";
const TARGET: &str = "public.agg";
const ONE: &str = "TRANSFORM one FROM public.src SELECT g AS g, v AS w";
const AGG: &str = "TRANSFORM agg FROM public.src GROUP BY g WITHOUT SOURCE INDEX SELECT SUM(v) AS total, COUNT(*) AS n";
const ACTUAL: &str = "select g, total, n from public.agg order by g";
const EXPECTED: &str = "select g, sum(v), count(*) from public.src group by g order by g";
const STATUS: &str = "select status from transform_definitions where target_table = 'public.agg'";

const OPTIONS: WorkerOptions = WorkerOptions {
    chunk_rows: 1_000,
    drain_batch_cap: usize::MAX,
    heartbeat_interval: Duration::from_secs(5),
    reclaim_ttl: Duration::from_secs(60),
};

fn columns() -> Vec<(&'static str, ValueType)> {
    vec![("id", int4()), ("g", int4()), ("v", int4())]
}

/// `public.src (id, g, v)` captured, with an unrelated 1-1 definition live
/// over it, and `rows` (an `insert ... values` tail) drained into it.
async fn seeded(rows: &str) -> Driver {
    let mut d = Driver::start(
        "create table public.src (id integer primary key, g integer, v integer); \
         create index on public.src (g)",
        &columns(),
        &[ONE],
        &[SRC],
    )
    .await;
    d.step(&format!("insert into public.src values {rows}"))
        .await;
    d
}

/// Defines [`AGG`] over the source and starts its build: it applies from here
/// and has one plan job and nothing else.
async fn define(d: &Driver) {
    define_as(d, AGG).await;
    assert_eq!(d.rows(STATUS).await, ["(backfilling)"], "the build started");
    assert_eq!(
        d.rows("select kind from backfill_chunks where not done")
            .await,
        ["(plan)"],
        "a group-basis build is one plan job"
    );
}

async fn define_as(d: &Driver, definition: &str) {
    let columns = [("id", int4()), ("g", int4()), ("v", int4())]
        .into_iter()
        .map(|(n, t)| (n.to_string(), t))
        .collect();
    trellis::defs::install_definition(d.pool(), definition, &columns, "public")
        .await
        .expect("define the aggregate");
    trellis::intake::harness::start_registered_builds(d.pool())
        .await
        .expect("start the build");
}

async fn assert_oracle(d: &mut Driver) {
    d.settle().await;
    assert_eq!(
        d.rows(ACTUAL).await,
        d.rows(EXPECTED).await,
        "the target (left) differs from the oracle (right)"
    );
}

/// The hidden table of the aggregate, qualified.
async fn hidden(d: &Driver) -> String {
    let id = d
        .rows("select id from transform_definitions where target_table = 'public.agg'")
        .await[0]
        .trim_matches(|c| c == '(' || c == ')')
        .to_string();
    format!("{DEFAULT_SCHEMA}.agg_{id}")
}

/// The hidden partials of group `g`: `(n, count, sum, has basis)`.
async fn partials(d: &Driver, g: i32) -> Vec<String> {
    d.rows(&format!(
        "select __n, __count_1, __sum_1, __basis is not null from {} where g = {g}",
        hidden(d).await
    ))
    .await
}

/// Claims the build's plan job and runs it in its own task, frozen at each
/// of `points` on the target once reached.
///
/// The build runs on a pool of its own: a test that kills it and ends its
/// session (`pg_terminate_backend`) leaves a dead connection in the pool it
/// used, which the pool's fast recycle check hands out again until its
/// driver notices the close. The next build, on the shared pool, must never
/// meet that connection.
async fn build_frozen(d: &Driver, points: &[PausePoint]) -> Running<()> {
    let points: Vec<(PausePoint, &str)> = points.iter().map(|p| (*p, TARGET)).collect();
    let dsn = d.db.dsn().to_string();
    d.run_frozen(&points, |_shared| async move {
        let pool = trellis::pool::Pool::new(&Config::from_dsn(dsn).expect("valid dsn"))
            .expect("the build's own pool");
        let claimed = chunk_queue::claim_chunks_of(
            &**pool.get().await.expect("pool"),
            "build",
            1,
            &[chunk_queue::KIND_PLAN],
        )
        .await
        .expect("claim the plan job");
        assert_eq!(claimed.len(), 1, "one plan job to claim");
        build::run_claimed(&pool, &claimed[0], "build", &OPTIONS).await;
        Ok(())
    })
    .await
}

/// Runs the build to its commit and checks it left the definition `live`
/// with no job behind.
async fn run_build(d: &Driver) {
    build_frozen(d, &[]).await.finish().await;
    assert_finished(d).await;
}

async fn assert_finished(d: &Driver) {
    assert_eq!(
        d.rows(
            "select status, (select count(*) from backfill_chunks \
                             where definition_id = d.id), \
                    (select string_agg(last_error, '; ') from backfill_chunks) \
             from transform_definitions d where target_table = 'public.agg'"
        )
        .await,
        ["(live,0,)"],
        "the build committed and flipped the definition live"
    );
}

/// The build over a seeded source writes every group with a basis and a
/// stamp, one past the newest segment (R5), leaves no job behind, and
/// agrees with a from-scratch `GROUP BY`, the `NULL` group included.
#[tokio::test]
async fn a_build_over_a_seeded_source_writes_every_group() {
    let mut d = seeded("(1, 1, 10), (2, 1, 5), (3, 2, 7), (4, null, 3), (5, null, 4)").await;
    define(&d).await;
    assert_eq!(d.rows(ACTUAL).await, Vec::<String>::new(), "nothing yet");
    let newest = d
        .rows(&format!(
            "select max(seg_seq) from {DEFAULT_SCHEMA}.segments"
        ))
        .await;
    run_build(&d).await;
    assert_eq!(
        d.rows(&format!(
            "select distinct __stamp - 1 from {}",
            hidden(&d).await
        ))
        .await,
        newest,
        "every group is stamped one past the newest segment"
    );
    assert_eq!(
        d.rows(ACTUAL).await,
        ["(1,15,2)", "(2,7,1)", "(,7,2)"],
        "the groups, the NULL one last"
    );
    assert_eq!(partials(&d, 1).await, ["(2,2,15,t)"]);
    assert_eq!(
        d.rows(&format!(
            "select __n, __count_1, __sum_1, __basis is not null, __stamp is not null \
             from {} where g is null",
            hidden(&d).await
        ))
        .await,
        ["(2,2,7,t,t)"],
        "the NULL-key group is a group like any other"
    );
    assert_oracle(&mut d).await;
}

/// Changes from before the build, during it and after it. One committed
/// before the definition was defined and drained after the build is refused
/// by its group's basis (the build's snapshot saw it); a page of a group the
/// build has written, drained while the build holds it, waits for the
/// commit and applies its change once (the snapshot didn't see it); a
/// change after the build applies as a delta.
#[tokio::test]
async fn changes_before_during_and_after_a_build() {
    let mut d = seeded("(1, 1, 10), (2, 2, 5)").await;
    d.write("insert into public.src values (3, 1, 1)").await;
    let before = d.seal().await;
    define(&d).await;

    let mut building = build_frozen(&d, &[PausePoint::AfterRebuildLock]).await;
    let locked = building.reached(PausePoint::AfterRebuildLock).await;
    d.write("update public.src set v = 100 where id = 2").await;
    let during = d.seal().await;
    let page = d.drain_frozen(during, "during", &[]).await;
    d.wait_blocked_behind(locked.backend_pid).await;
    assert!(!page.is_finished(), "the page waits for the build's lock");
    d.release(&mut building, PausePoint::AfterRebuildLock).await;
    building.finish().await;
    assert_finished(&d).await;
    page.finish().await;
    assert_eq!(
        partials(&d, 2).await,
        ["(1,1,100,t)"],
        "the waiting page's change applies once, on the build's basis"
    );

    d.drain(before, "before").await;
    assert_eq!(
        partials(&d, 1).await,
        ["(2,2,11,t)"],
        "the change from before the build was in its snapshot, and refused"
    );

    d.step("insert into public.src values (4, 1, 2)").await;
    assert_eq!(
        partials(&d, 1).await,
        ["(3,3,13,t)"],
        "a later change applies"
    );
    assert_oracle(&mut d).await;
}

/// The window before the build's first statement, its read of the source:
/// nothing is locked, so pages apply, and each change must count once.
/// Frozen there:
///
/// - changes whose pages drain, to a group of the source, to the `NULL`
///   group and to a group they create (each creates the group's hidden row,
///   on a `NULL` basis): the insert-or-lock statement finds the rows, locks
///   them, and the straggler rewrite overwrites them from a snapshot that
///   saw the changes;
/// - a change whose page waits until after the build (refused: its basis is
///   the build's snapshot).
///
/// A build that rewrote them from a snapshot taken before its locks fails
/// this: it loses the drained changes.
#[tokio::test]
async fn pages_between_the_enumeration_and_the_lock() {
    let mut d = seeded("(1, 1, 10), (2, 2, 5), (3, 3, 1), (7, null, 5)").await;
    define(&d).await;

    let mut building = build_frozen(&d, &[PausePoint::AfterRebuildEnumerate]).await;
    building.reached(PausePoint::AfterRebuildEnumerate).await;
    d.step("insert into public.src values (4, 1, 1), (5, 9, 4), (6, null, 2)")
        .await;
    assert_eq!(null_partials(&d).await, ["(1,1,2,f)"]);
    assert_eq!(
        partials(&d, 1).await,
        ["(1,1,1,f)"],
        "the page made the group's hidden row, on no basis"
    );
    assert_eq!(partials(&d, 9).await, ["(1,1,4,f)"]);
    // Left in the active segment: the build's open transaction holds the
    // seal of a later one, which the ring's four slots then can't spare.
    d.write("update public.src set v = v + 1 where id = 2")
        .await;
    d.release(&mut building, PausePoint::AfterRebuildEnumerate)
        .await;
    building.finish().await;
    assert_finished(&d).await;
    assert_eq!(
        partials(&d, 1).await,
        ["(2,2,11,t)"],
        "the build's absolute write replaced the page's delta"
    );
    assert_eq!(
        partials(&d, 9).await,
        ["(1,1,4,t)"],
        "named by its hidden row, locked and rewritten"
    );
    assert_eq!(
        null_partials(&d).await,
        ["(2,2,7,t)"],
        "a source group and a hidden row, matched as one"
    );

    let undrained = d.seal().await;
    d.drain(undrained, "undrained").await;
    assert_eq!(
        partials(&d, 2).await,
        ["(1,1,6,t)"],
        "a change the build's snapshot saw is refused"
    );
    assert_oracle(&mut d).await;
}

/// A group a page made after the build's start (a straggler) is locked by
/// the build's insert-or-lock statement, not written: a page of it drained
/// before the straggler rewrite waits for the build's commit, then applies
/// only the change the rewrite's snapshot missed. An insert-or-lock that
/// left the row unlocked would let the page apply between the two.
#[tokio::test]
async fn a_page_waits_on_a_straggler_the_first_statement_locked() {
    let mut d = seeded("(1, 1, 10)").await;
    define(&d).await;
    d.step("insert into public.src values (2, 9, 4)").await;
    assert_eq!(partials(&d, 9).await, ["(1,1,4,f)"]);
    let mut building = build_frozen(&d, &[PausePoint::AfterRebuildLock]).await;
    let locked = building.reached(PausePoint::AfterRebuildLock).await;
    d.write("insert into public.src values (3, 9, 6)").await;
    let during = d.seal().await;
    let page = d.drain_frozen(during, "during", &[]).await;
    d.wait_blocked_behind(locked.backend_pid).await;
    assert!(
        !page.is_finished(),
        "the page waits on the straggler's lock"
    );
    d.release(&mut building, PausePoint::AfterRebuildLock).await;
    building.finish().await;
    assert_finished(&d).await;
    page.finish().await;
    assert_eq!(
        partials(&d, 9).await,
        ["(2,2,10,t)"],
        "rewritten from the second snapshot, which saw the change: refused"
    );
    assert_oracle(&mut d).await;
}

/// The groups the build's insert-or-lock statement inserted, the `NULL` one
/// included, are written once: none goes on to the straggler rewrite, which
/// would rewrite it from a later snapshot. Here no group is a straggler,
/// so every group keeps the read's basis though a transaction commits
/// between the two.
#[tokio::test]
async fn an_inserted_group_is_not_rewritten_by_the_second_statement() {
    let mut d = seeded("(1, 1, 10), (2, null, 5)").await;
    define(&d).await;
    let mut building = build_frozen(&d, &[PausePoint::AfterRebuildLock]).await;
    building.reached(PausePoint::AfterRebuildLock).await;
    d.rows("select pg_current_xact_id()").await;
    d.release(&mut building, PausePoint::AfterRebuildLock).await;
    building.finish().await;
    assert_finished(&d).await;
    assert_eq!(
        d.rows(&format!(
            "select count(distinct __basis::text), count(*) from {}",
            hidden(&d).await
        ))
        .await,
        ["(1,2)"],
        "one basis, the read's"
    );
    assert_oracle(&mut d).await;
}

/// A page that creates a group after the locks, while the build holds the
/// rest: the build's snapshot sees the group's row, but the build never
/// locked the group and leaves it to its pages.
#[tokio::test]
async fn a_page_that_creates_a_group_after_the_locks() {
    let mut d = seeded("(1, 1, 10)").await;
    define(&d).await;

    let mut building = build_frozen(&d, &[PausePoint::AfterRebuildLock]).await;
    building.reached(PausePoint::AfterRebuildLock).await;
    d.step("insert into public.src values (2, 9, 4)").await;
    assert_eq!(partials(&d, 9).await, ["(1,1,4,f)"]);
    // Left in the active segment: the build's open transaction holds the
    // seal of a later one, which the ring's four slots then can't spare.
    d.write("insert into public.src values (3, 9, 6)").await;
    d.release(&mut building, PausePoint::AfterRebuildLock).await;
    building.finish().await;
    assert_finished(&d).await;
    assert_eq!(partials(&d, 9).await, ["(1,1,4,f)"]);
    let adds = d.seal().await;
    d.drain(adds, "adds").await;
    assert_eq!(partials(&d, 9).await, ["(2,2,10,f)"]);
    assert_eq!(partials(&d, 1).await, ["(1,1,10,t)"]);
    assert_oracle(&mut d).await;
}

/// `NULL`-key groups through every step: seeded, changed by a page the
/// build holds back, changed again after it.
#[tokio::test]
async fn a_null_key_group_through_the_build() {
    let mut d = seeded("(1, null, 10), (2, null, 5), (3, 1, 7)").await;
    d.write("insert into public.src values (4, null, 1)").await;
    let before = d.seal().await;
    define(&d).await;

    let mut building = build_frozen(&d, &[PausePoint::AfterRebuildLock]).await;
    let locked = building.reached(PausePoint::AfterRebuildLock).await;
    d.write("update public.src set v = 20 where id = 1").await;
    let during = d.seal().await;
    let page = d.drain_frozen(during, "during", &[]).await;
    d.wait_blocked_behind(locked.backend_pid).await;
    d.release(&mut building, PausePoint::AfterRebuildLock).await;
    building.finish().await;
    page.finish().await;
    assert_finished(&d).await;
    d.drain(before, "before").await;
    assert_eq!(
        d.rows(&format!(
            "select __n, __count_1, __sum_1, __basis is not null from {} where g is null",
            hidden(&d).await
        ))
        .await,
        ["(3,3,26,t)"]
    );
    d.step("insert into public.src values (5, null, 2)").await;
    assert_oracle(&mut d).await;
}

/// A group whose source rows moved out before the build, with the move
/// undrained, is named only by the old image in the ring (R8): it ends as a
/// zero group with a basis, and the page's later change is refused.
#[tokio::test]
async fn a_group_only_an_old_image_names() {
    let mut d = seeded("(1, 5, 3), (2, 1, 1)").await;
    d.write("update public.src set g = 6 where id = 1").await;
    let undrained = d.seal().await;
    define(&d).await;
    run_build(&d).await;
    assert_eq!(partials(&d, 5).await, ["(0,0,0,t)"]);
    assert_eq!(partials(&d, 6).await, ["(1,1,3,t)"]);
    d.drain(undrained, "undrained").await;
    assert_eq!(partials(&d, 5).await, ["(0,0,0,t)"]);
    assert_eq!(partials(&d, 6).await, ["(1,1,3,t)"]);
    assert_oracle(&mut d).await;
}

/// A reader sees nothing of the build, then all of it: the target is empty
/// and the definition `backfilling` until the commit.
#[tokio::test]
async fn a_reader_sees_the_build_only_at_its_commit() {
    let mut d = seeded("(1, 1, 10), (2, 2, 5)").await;
    define(&d).await;
    let mut building = build_frozen(
        &d,
        &[
            PausePoint::AfterRebuildLock,
            PausePoint::BeforeRebuildCommit,
        ],
    )
    .await;
    building.reached(PausePoint::AfterRebuildLock).await;
    assert!(d.rows(ACTUAL).await.is_empty(), "a reader while locked");
    d.release(&mut building, PausePoint::AfterRebuildLock).await;
    building.reached(PausePoint::BeforeRebuildCommit).await;
    assert!(
        d.rows(ACTUAL).await.is_empty(),
        "a reader before the commit"
    );
    assert_eq!(d.rows(STATUS).await, ["(backfilling)"]);
    d.release(&mut building, PausePoint::BeforeRebuildCommit)
        .await;
    building.finish().await;
    assert_finished(&d).await;
    assert_eq!(d.rows(ACTUAL).await, ["(1,10,1)", "(2,5,1)"]);
    assert_oracle(&mut d).await;
}

/// A `TRUNCATE` of the source while the build runs queues behind the build,
/// which holds the source from its first read to its commit (a truncate can't
/// commit under the build's `GROUP BY`). Once the build commits, the
/// truncate's page wipes the build's groups, and the insert after the
/// truncate applies again on empty groups.
#[tokio::test]
async fn a_truncate_during_the_build() {
    let mut d = seeded("(1, 1, 10), (2, 2, 5)").await;
    define(&d).await;
    let mut building = build_frozen(&d, &[PausePoint::AfterRebuildLock]).await;
    let locked = building.reached(PausePoint::AfterRebuildLock).await;
    let user = d.user().await;
    let truncate = tokio::spawn(async move {
        user.batch_execute("truncate public.src; insert into public.src values (3, 1, 2)")
            .await
            .expect("truncate and insert");
    });
    d.wait_blocked_behind(locked.backend_pid).await;
    assert!(!truncate.is_finished(), "the truncate waits for the build");
    d.release(&mut building, PausePoint::AfterRebuildLock).await;
    building.finish().await;
    truncate.await.expect("the truncate's task");
    assert_finished(&d).await;
    assert_eq!(
        d.rows(ACTUAL).await,
        ["(1,10,1)", "(2,5,1)"],
        "the build saw the rows from before the truncate"
    );
    let page = d.seal().await;
    d.drain(page, "truncate").await;
    assert_oracle(&mut d).await;
    assert_eq!(d.rows(ACTUAL).await, ["(1,2,1)"]);
}

/// A `TRUNCATE` and an insert committed before the build, drained after it:
/// the build counted the insert, the truncate's page wipes the groups
/// (bases included) and raises the floor, and the insert's page, ordered
/// after it, applies again.
#[tokio::test]
async fn a_truncate_before_the_build_drains_after_it() {
    let mut d = seeded("(1, 1, 10), (2, 2, 5)").await;
    d.write("truncate public.src; insert into public.src values (3, 1, 2), (4, 3, 8)")
        .await;
    let page = d.seal().await;
    define(&d).await;
    run_build(&d).await;
    assert_eq!(d.rows(ACTUAL).await, ["(1,2,1)", "(3,8,1)"]);
    d.drain(page, "truncate").await;
    assert_oracle(&mut d).await;
    assert_eq!(d.rows(ACTUAL).await, ["(1,2,1)", "(3,8,1)"]);
}

/// [`a_truncate_before_the_build_drains_after_it`] with the truncate's page
/// applied between the build's ring statement and its insert-or-lock
/// statement, where the build holds no lock on the hidden table: the page
/// empties it, the insert after the truncate applies on empty groups, and
/// the insert-or-lock then locks those and inserts the rest from the read,
/// which saw both.
#[tokio::test]
async fn a_truncate_before_the_build_drains_before_its_insert_or_lock() {
    let mut d = seeded("(1, 1, 10), (2, 2, 5)").await;
    d.write("truncate public.src; insert into public.src values (3, 1, 2), (4, 3, 8)")
        .await;
    let page = d.seal().await;
    define(&d).await;
    let mut building = build_frozen(&d, &[PausePoint::AfterBuildRingRead]).await;
    building.reached(PausePoint::AfterBuildRingRead).await;
    tokio::time::timeout(Duration::from_secs(60), d.drain(page, "truncate"))
        .await
        .expect("the truncate's page waits on no lock of the frozen build");
    d.release(&mut building, PausePoint::AfterBuildRingRead)
        .await;
    building.finish().await;
    assert_finished(&d).await;
    assert_eq!(d.rows(ACTUAL).await, ["(1,2,1)", "(3,8,1)"]);
    assert_oracle(&mut d).await;
    assert_eq!(d.deadlocks_logged(), Vec::<String>::new());
}

/// A `TRUNCATE` after the build is the ordinary truncate of a live definition.
#[tokio::test]
async fn a_truncate_after_the_build() {
    let mut d = seeded("(1, 1, 10), (2, 2, 5)").await;
    define(&d).await;
    run_build(&d).await;
    d.step("truncate public.src; insert into public.src values (3, 1, 2)")
        .await;
    assert_oracle(&mut d).await;
    assert_eq!(d.rows(ACTUAL).await, ["(1,2,1)"]);
}

/// The build holds the definition row `for key share` before the job row,
/// the order a resume or a drop (which lock the definition row, then the job
/// row) is ordered against: one that wants the definition row `for update`
/// can't take it while the build runs.
#[tokio::test]
async fn the_build_holds_the_definition_row() {
    let mut d = seeded("(1, 1, 10)").await;
    define(&d).await;
    let mut building = build_frozen(&d, &[PausePoint::AfterRebuildLock]).await;
    building.reached(PausePoint::AfterRebuildLock).await;
    let error = d
        .ctl
        .batch_execute(
            "select 1 from transform_definitions where target_table = 'public.agg' \
             for update nowait",
        )
        .await
        .expect_err("the build holds the definition row");
    assert_eq!(
        error.code().map(|c| c.code()),
        Some("55P03"),
        "a lock failure: {error}"
    );
    d.release(&mut building, PausePoint::AfterRebuildLock).await;
    building.finish().await;
    assert_oracle(&mut d).await;
}

/// `AVG`, a `SUM` over `numeric` and a composed field build from the
/// absolute partials, so a build writes the same values the pages do.
#[tokio::test]
async fn a_build_writes_averages_numeric_sums_and_composed_fields() {
    let mut d = Driver::start(
        "create table public.src (id integer primary key, g integer, v integer, \
         m numeric(12, 2)); create index on public.src (g)",
        &[
            ("id", int4()),
            ("g", int4()),
            ("v", int4()),
            ("m", ValueType::Numeric),
        ],
        &[ONE],
        &[SRC],
    )
    .await;
    d.step("insert into public.src values (1, 1, 1, 1.25), (2, 1, 2, null), (3, 2, 5, 2.50)")
        .await;
    let columns = [
        ("id", int4()),
        ("g", int4()),
        ("v", int4()),
        ("m", ValueType::Numeric),
    ]
    .into_iter()
    .map(|(n, t)| (n.to_string(), t))
    .collect();
    trellis::defs::install_definition(
        d.pool(),
        "TRANSFORM agg FROM public.src GROUP BY g \
        WITHOUT SOURCE INDEX SELECT AVG(v) AS a, SUM(m) AS sm, SUM(v) + COUNT(m) AS c",
        &columns,
        "public",
    )
    .await
    .expect("define");
    trellis::intake::harness::start_registered_builds(d.pool())
        .await
        .expect("start the build");
    d.write("update public.src set m = 3.75 where id = 2").await;
    let undrained = d.seal().await;
    run_build(&d).await;
    const ACTUAL: &str = "select g, a, sm, c from public.agg order by g";
    const EXPECTED: &str = "select g, avg(v), sum(m), sum(v) + count(m) from public.src \
                            group by g order by g";
    assert_eq!(d.rows(ACTUAL).await, d.rows(EXPECTED).await);
    d.drain(undrained, "undrained").await;
    d.settle().await;
    assert_eq!(d.rows(ACTUAL).await, d.rows(EXPECTED).await);
}

/// A group only the hidden table names: a change committed before the
/// definition (a row moving from group 5 to 6) drained after its build
/// started and before the build ran, so its page took group 5 below zero,
/// and its segment retired, so no old image in the ring names group 5 any
/// more. The source has no row in it either. The build still writes it, at
/// zero with a basis, and a later insert into it counts from there.
#[tokio::test]
async fn a_group_only_the_hidden_table_names_goes_to_zero() {
    let mut d = seeded("(1, 5, 3), (2, 1, 1)").await;
    d.write("update public.src set g = 6 where id = 1").await;
    let moved = d.seal().await;
    define(&d).await;
    d.drain(moved, "moved").await;
    d.settle().await;
    assert_eq!(partials(&d, 5).await, ["(-1,-1,-3,f)"]);
    let images = d
        .rows(
            "select count(*) from (select old_image from seg_0 union all \
               select old_image from seg_1 union all \
               select old_image from seg_2 union all \
               select old_image from seg_3) s \
               where old_image ->> 'g' = '5'",
        )
        .await;
    assert_eq!(images, ["(0)"], "no old image names group 5");
    run_build(&d).await;
    assert_eq!(partials(&d, 5).await, ["(0,0,0,t)"]);
    d.step("insert into public.src values (3, 5, 10)").await;
    assert_eq!(partials(&d, 5).await, ["(1,1,10,t)"]);
    assert_oracle(&mut d).await;
}

/// The hidden partials of the `NULL` group: `(n, count, sum, has basis)`.
async fn null_partials(d: &Driver) -> Vec<String> {
    d.rows(&format!(
        "select __n, __count_1, __sum_1, __basis is not null from {} where g is null",
        hidden(d).await
    ))
    .await
}

/// Freezes the build inside its first statement, its read of the source,
/// once its snapshot is taken: no group is locked.
async fn build_inside_its_write(d: &Driver) -> Running<()> {
    let mut building = build_frozen(d, &[PausePoint::InsideBuildWrite]).await;
    building.reached(PausePoint::InsideBuildWrite).await;
    d.wait_blocked(1).await;
    building
}

/// A page creates a group's hidden row after the first statement's
/// snapshot and before the insert-or-lock statement, applying a change the
/// snapshot didn't see. The insert finds the row and only locks it, and the
/// straggler rewrite rewrites the group from a snapshot that sees the
/// change. Writing the group from the first snapshot would lose it. Over
/// 300 other groups, so the one straggler is read by an index probe when
/// the source has an index on `g` (`indexed`), and by one `GROUP BY`
/// otherwise.
async fn a_page_creates_a_group_inside_the_first_statement(g: Option<i32>, indexed: bool) {
    let lit = g.map_or("null".to_string(), |g| g.to_string());
    let mut d = seeded(&format!("(1, {lit}, 1)")).await;
    d.step("insert into public.src select i, i, 1 from generate_series(100, 399) i")
        .await;
    if !indexed {
        d.write("drop index public.src_g_idx").await;
    }
    define(&d).await;
    let building = build_inside_its_write(&d).await;
    d.write(&format!("insert into public.src values (2, {lit}, 100)"))
        .await;
    let after = d.seal().await;
    d.drain(after, "after").await;
    let group = async |d: &Driver| match g {
        Some(g) => partials(d, g).await,
        None => null_partials(d).await,
    };
    assert_eq!(group(&d).await, ["(1,1,100,f)"], "the page made the row");
    let mut building = building;
    d.release(&mut building, PausePoint::InsideBuildWrite).await;
    building.finish().await;
    assert_finished(&d).await;
    assert_eq!(
        group(&d).await,
        ["(2,2,101,t)"],
        "locked, and rewritten from the second snapshot"
    );
    assert_eq!(partials(&d, 100).await, ["(1,1,1,t)"]);
    assert_oracle(&mut d).await;
    assert_eq!(d.deadlocks_logged(), Vec::<String>::new());
}

#[tokio::test]
async fn a_page_creates_a_group_inside_the_first_statement_read_by_probe() {
    a_page_creates_a_group_inside_the_first_statement(Some(9), true).await;
}

#[tokio::test]
async fn a_page_creates_a_group_inside_the_first_statement_read_by_group_by() {
    a_page_creates_a_group_inside_the_first_statement(Some(9), false).await;
}

#[tokio::test]
async fn a_page_creates_the_null_group_inside_the_first_statement() {
    a_page_creates_a_group_inside_the_first_statement(None, true).await;
}

/// A page blocked on a row the insert-or-lock statement inserted
/// (uncommitted):
/// after the build's commit it reads the build's basis, applies the change
/// committed after the build's snapshot once, and a change the snapshot saw,
/// drained after the build, is refused.
#[tokio::test]
async fn a_page_blocked_on_an_inserted_row_applies_only_what_the_snapshot_missed() {
    let mut d = seeded("(1, 1, 10), (2, 2, 5)").await;
    d.write("insert into public.src values (3, 1, 1)").await;
    let before = d.seal().await;
    define(&d).await;
    let mut building = build_frozen(&d, &[PausePoint::AfterRebuildLock]).await;
    let written = building.reached(PausePoint::AfterRebuildLock).await;
    assert_eq!(partials(&d, 1).await, Vec::<String>::new(), "uncommitted");
    d.write("insert into public.src values (4, 1, 7)").await;
    let during = d.seal().await;
    let page = d.drain_frozen(during, "during", &[]).await;
    d.wait_blocked_behind(written.backend_pid).await;
    assert!(!page.is_finished(), "the page waits on the inserted row");
    d.release(&mut building, PausePoint::AfterRebuildLock).await;
    building.finish().await;
    assert_finished(&d).await;
    page.finish().await;
    assert_eq!(partials(&d, 1).await, ["(3,3,18,t)"]);
    d.drain(before, "before").await;
    assert_eq!(partials(&d, 1).await, ["(3,3,18,t)"], "refused");
    assert_oracle(&mut d).await;
}

/// The counterexample the zero-group GC's skip under a build exists for: a
/// change before the build's snapshot and one after it, both drained by a
/// page while the first statement waits, leave group 9 a zero row on no
/// basis. The GC leaves it, the insert only locks it, and the second
/// statement rewrites it to zero. Had a GC collected it (here by the delete
/// a GC with no skip runs), the insert would write group 9 from the first
/// snapshot, with the earlier change, and nothing would retract it.
#[tokio::test]
async fn a_zero_group_made_inside_the_first_statement_needs_the_gc_skip() {
    for collected_by_hand in [false, true] {
        let mut d = seeded("(1, 5, 10)").await;
        define(&d).await;
        d.write("insert into public.src values (2, 9, 3)").await;
        let mut building = build_inside_its_write(&d).await;
        d.write("delete from public.src where id = 2").await;
        let both = d.seal().await;
        d.drain(both, "both").await;
        assert_eq!(partials(&d, 9).await, ["(0,0,0,f)"], "a zero row, no basis");
        d.collect_tombstones().await;
        assert_eq!(partials(&d, 9).await, ["(0,0,0,f)"], "the GC skipped it");
        if collected_by_hand {
            d.write(&format!("delete from {} where g = 9", hidden(&d).await))
                .await;
        }
        d.release(&mut building, PausePoint::InsideBuildWrite).await;
        building.finish().await;
        assert_finished(&d).await;
        if collected_by_hand {
            assert_eq!(partials(&d, 9).await, ["(1,1,3,t)"], "the first snapshot's");
            d.settle().await;
            assert_eq!(d.rows(ACTUAL).await, ["(5,10,1)", "(9,3,1)"], "wrong");
        } else {
            assert_eq!(partials(&d, 9).await, ["(0,0,0,t)"], "rewritten to zero");
            assert_oracle(&mut d).await;
        }
    }
}

/// The zero-group GC collects nothing of a definition under a fresh build,
/// from the build's start to its commit, and collects again after it: the
/// build inserts each group that has no hidden row from its own snapshot.
#[tokio::test]
async fn the_zero_group_gc_skips_a_definition_under_a_fresh_build() {
    let mut d = seeded("(1, 1, 10)").await;
    define(&d).await;
    d.step("insert into public.src values (2, 9, 3)").await;
    d.step("delete from public.src where id = 2").await;
    assert_eq!(partials(&d, 9).await, ["(0,0,0,f)"], "a zero row, no basis");
    d.collect_tombstones().await;
    assert_eq!(
        partials(&d, 9).await,
        ["(0,0,0,f)"],
        "skipped under the build"
    );
    run_build(&d).await;
    // The build stamps one past the newest segment (R5): two settles drain
    // the active segment and that one.
    d.settle().await;
    d.settle().await;
    d.collect_tombstones().await;
    assert_eq!(
        partials(&d, 9).await,
        Vec::<String>::new(),
        "collected once live"
    );
    assert_oracle(&mut d).await;
}

/// A plan job whose session dies frozen before its commit leaves nothing:
/// its claim is released, it runs again whole, and the rerun is exact, a
/// change committed while the first attempt held its locks included.
#[tokio::test]
async fn a_build_killed_before_its_commit_runs_again_whole() {
    let mut d = seeded("(1, 1, 10), (2, 2, 5), (3, null, 1)").await;
    define(&d).await;
    let mut building = build_frozen(&d, &[PausePoint::BeforeRebuildCommit]).await;
    let reached = building.reached(PausePoint::BeforeRebuildCommit).await;
    d.write("insert into public.src values (4, 1, 1), (5, 7, 2)")
        .await;
    let during = d.seal().await;
    building.kill().await;
    d.ctl
        .execute("select pg_terminate_backend($1)", &[&reached.backend_pid])
        .await
        .expect("end the build's session");
    assert_eq!(d.rows(STATUS).await, ["(backfilling)"]);
    assert_eq!(
        d.rows(&format!(
            "select count(*) from {} where __basis is not null",
            hidden(&d).await
        ))
        .await,
        ["(0)"],
        "nothing of the first attempt committed"
    );
    d.ctl
        .batch_execute("update backfill_chunks set claimed_by = null, claimed_at = null, next_attempt_at = null")
        .await
        .expect("release the dead claim");
    run_build(&d).await;
    d.drain(during, "during").await;
    assert_oracle(&mut d).await;
    assert_eq!(
        d.rows(ACTUAL).await,
        ["(1,11,2)", "(2,5,1)", "(7,2,1)", "(,1,1)"]
    );
    assert_eq!(d.deadlocks_logged(), Vec::<String>::new());
}

async fn trellis(d: &Driver) -> Trellis {
    Trellis::connect(
        Config::from_dsn(d.db.dsn().to_string()).expect("valid dsn"),
        TrellisOptions::default(),
    )
    .await
    .expect("connect a Trellis")
}

/// A `PAUSE` and a `RESUME` after a logical restore, issued while a
/// resumed definition's build is frozen between its enumeration and its
/// lock. The resume waits on the build's job row, then drops and recreates
/// the hidden table the build holds rows of. The build holds the definition
/// row from before its job row, so the `PAUSE` waits for the build to commit
/// and the resume runs after it: no deadlock, and the build that follows the
/// resume is exact.
#[tokio::test]
async fn a_pause_and_resume_wait_for_a_build_in_flight() {
    let mut d = seeded("(1, 1, 10), (2, 2, 5)").await;
    define(&d).await;
    run_build(&d).await;
    let id: i64 = d
        .ctl
        .query_one(
            "select id from transform_definitions where target_table = 'public.agg'",
            &[],
        )
        .await
        .expect("the id")
        .get(0);
    let t = trellis(&d).await;
    t.apply("PAUSE TRANSFORM agg").await.expect("pause");
    d.write("insert into public.src values (3, 1, 1), (4, 3, 4)")
        .await;
    trellis::staging::quarantine::resume_transform(d.pool(), "agg")
        .await
        .expect("resume");
    let pool = d.pool().clone();
    build::start_ready_builds(&mut d.ctl, &pool, &[id])
        .await
        .expect("start the resumed build");

    let mut building = build_frozen(&d, &[PausePoint::AfterRebuildEnumerate]).await;
    let reached = building.reached(PausePoint::AfterRebuildEnumerate).await;
    let ctl = drain_driver::connect(d.db.dsn()).await;
    let pool = d.pool().clone();
    let operator = tokio::spawn(async move {
        t.apply("PAUSE TRANSFORM agg").await.expect("pause again");
        ctl.execute(
            "insert into capture_failures (transform_id, source_table, columns, error, kind, restored) \
             values ($1, 'public.src', '{}', 'restored', 'capture', true) \
             on conflict (transform_id) do update set restored = true",
            &[&id],
        )
        .await
        .expect("mark it restored");
        trellis::staging::quarantine::resume_transform(&pool, "agg")
            .await
            .expect("resume after the restore");
    });
    d.wait_blocked_behind(reached.backend_pid).await;
    d.release(&mut building, PausePoint::AfterRebuildEnumerate)
        .await;
    building.finish().await;
    operator.await.expect("the operator's task");
    assert_eq!(d.deadlocks_logged(), Vec::<String>::new());
    assert_eq!(d.rows(STATUS).await, ["(waiting_to_backfill)"]);
    let pool = d.pool().clone();
    build::start_ready_builds(&mut d.ctl, &pool, &[id])
        .await
        .expect("start the build after the restore");
    run_build(&d).await;
    assert_oracle(&mut d).await;
}

/// A `DROP` of a definition paused after its plan job was claimed waits for
/// the build in flight, then removes the definition, its job and its tables.
#[tokio::test]
async fn a_drop_waits_for_a_build_in_flight() {
    let d = seeded("(1, 1, 10), (2, 2, 5)").await;
    define(&d).await;
    let claimed = chunk_queue::claim_chunks_of(
        &**d.pool().get().await.expect("pool"),
        "build",
        1,
        &[chunk_queue::KIND_PLAN],
    )
    .await
    .expect("claim the plan job");
    assert_eq!(claimed.len(), 1);
    let t = trellis(&d).await;
    t.apply("PAUSE TRANSFORM agg").await.expect("pause");
    let chunk = claimed.into_iter().next().expect("the job");
    let mut building = d
        .run_frozen(
            &[(PausePoint::AfterRebuildLock, TARGET)],
            |pool| async move {
                build::run_claimed(&pool, &chunk, "build", &OPTIONS).await;
                Ok(())
            },
        )
        .await;
    let reached = building.reached(PausePoint::AfterRebuildLock).await;
    let dropping = tokio::spawn(async move {
        t.apply("DROP TRANSFORM agg").await.expect("drop");
    });
    d.wait_blocked_behind(reached.backend_pid).await;
    d.release(&mut building, PausePoint::AfterRebuildLock).await;
    building.finish().await;
    dropping.await.expect("the drop's task");
    assert_eq!(d.deadlocks_logged(), Vec::<String>::new());
    assert_eq!(
        d.rows(
            "select (select count(*) from transform_definitions where target_table = 'public.agg'), \
                    (select count(*) from backfill_chunks), \
                    to_regclass('public.agg') is null"
        )
        .await,
        ["(0,0,t)"]
    );
}

/// A plain aggregate over a partitioned source with rows whose capture has
/// not recorded the tree yet fails its build and pauses, naming the
/// partitioned source: its per-leaf build needs the record. (Over an empty
/// one it builds, and over a recorded tree it builds per leaf:
/// `partition_group_basis.rs`.)
#[tokio::test]
async fn a_partitioned_source_with_rows_is_refused() {
    let d = Driver::start(
        "create table public.src (id integer, g integer, v integer, primary key (id, g)) \
             partition by range (g); \
         create table public.src_a partition of public.src for values from (0) to (10); \
         create table public.src_b partition of public.src for values from (10) to (20); \
         create index on public.src (g); \
         insert into public.src values (1, 1, 10), (2, 12, 5)",
        &columns(),
        &[],
        &[SRC],
    )
    .await;
    let columns = columns()
        .into_iter()
        .map(|(n, t)| (n.to_string(), t))
        .collect();
    trellis::defs::install_definition(d.pool(), AGG, &columns, "public")
        .await
        .expect("define the aggregate");
    trellis::intake::harness::settle_builds(d.pool()).await;
    assert_eq!(d.rows(STATUS).await, ["(paused)"], "the build fails");
    let error = d
        .rows("select string_agg(last_error, ' | ') from backfill_chunks")
        .await;
    assert!(
        error.len() == 1 && error[0].contains("a partitioned source that has rows"),
        "{error:?}"
    );
}

/// A build writes the hidden rows in the order they are stored (ADR-0028
/// W2): the lock statement inserts them in key order, and the replace's
/// update, which is not HOT, appends each new version in the order it
/// reaches the rows. So the built table, read in `ctid` order, is in key
/// order. Over a source stored out of key order, with a `work_mem` small
/// enough that a hash join of the replace spills into batches and hands the
/// update its rows batch by batch.
#[tokio::test]
async fn a_build_updates_the_hidden_rows_in_their_stored_order() {
    let mut d = Driver::start_with_database_defaults(
        &[("work_mem", "64kB")],
        "create table public.src (id integer primary key, g integer, v integer); \
         create index on public.src (g)",
        &columns(),
        &[ONE],
        &[SRC],
    )
    .await;
    d.step(
        "insert into public.src select i, ((i::bigint * 7919) % 20000)::int, i \
         from generate_series(1, 20000) i",
    )
    .await;
    define(&d).await;
    run_build(&d).await;
    assert_eq!(
        d.rows(&format!(
            "select count(*) filter (where g < before), count(*) from ( \
             select g, lag(g) over (order by ctid) as before from {}) as x",
            hidden(&d).await
        ))
        .await,
        ["(0,20000)"],
        "a hidden row stored after one of a greater key"
    );
    assert_oracle(&mut d).await;
}

/// The statements that read the whole source by one `GROUP BY` (a `JOIN`
/// side's node-form recompute, a plain aggregate's rebuild and its fresh
/// build's insert-or-lock statement over the read) match its groups to
/// others by a hash or merge
/// join, never by a nested loop
/// that rescans the `GROUP BY`'s result once per group: on a two-column
/// group with hundreds of thousands of cells that loop is quadratic.
/// Planned with nested loops disabled, so a nested-loop match (a `Join
/// Filter` tested on every pair) shows only where its condition can't be
/// hashed or merged, whatever the table sizes; the lateral index probes of
/// the hidden and visible rows stay nested loops with no filter. The
/// rebuild runs with hash joins off, so its match is a merge join. The match
/// still pairs `NULL` with `NULL`: the build writes every `NULL` group.
#[tokio::test]
async fn the_whole_source_reads_match_groups_by_hash_or_merge() {
    let mut d = seeded("(1, 1, 10), (2, null, 5), (3, 2, null), (4, null, null)").await;
    d.write("create index on public.src (g, v)").await;
    define_as(
        &d,
        "TRANSFORM agg FROM public.src GROUP BY g, v WITHOUT SOURCE INDEX SELECT COUNT(*) AS n",
    )
    .await;
    run_build(&d).await;
    d.settle().await;
    assert_eq!(
        d.rows("select g, v, n from public.agg order by g, v").await,
        d.rows("select g, v, count(*) from public.src group by g, v order by g, v")
            .await,
        "every group, `NULL`s included, built"
    );
    let plans = trellis::dev::staging::explain_whole_source_reads(d.pool(), "agg")
        .await
        .expect("explain");
    for (plan, joins) in plans.iter().zip([
        &["Hash Cond", "Merge Cond"][..],
        &["Merge Cond"],
        &["Hash Cond", "Merge Cond"],
    ]) {
        assert!(
            !plan.contains("Join Filter"),
            "a join is a nested loop that tests every pair:\n{plan}"
        );
        assert!(
            plan.lines()
                .any(|line| joins.iter().any(|j| line.contains(j)) && line.contains("ARRAY[")),
            "the groups are matched by {joins:?}:\n{plan}"
        );
    }
}

/// A build that fails on its data (`SUM(v + v)` overflows `integer` on one
/// row) has no chunk to narrow to the key, as the ledger's Re-derive build
/// had: its one plan job fails whole, is charged and retried, and its
/// `MAX_CHARGED_ATTEMPTS`th charge pauses the definition, keeping the job row
/// with the error as the record. It never goes `live` with a partial target.
#[tokio::test]
async fn a_build_that_keeps_failing_on_its_data_pauses_its_definition() {
    let d = seeded("(1, 1, 2000000000), (2, 2, 1)").await;
    define_as(
        &d,
        "TRANSFORM agg FROM public.src GROUP BY g WITHOUT SOURCE INDEX \
         SELECT SUM(v + v) AS total, COUNT(*) AS n",
    )
    .await;
    for _ in 0..5 {
        assert_eq!(d.rows(STATUS).await, ["(backfilling)"]);
        // Each failure backs the job off; run the next attempt now.
        d.write("update backfill_chunks set next_attempt_at = null where kind = 'plan'")
            .await;
        build_frozen(&d, &[]).await.finish().await;
    }
    assert_eq!(
        d.rows(STATUS).await,
        ["(paused)"],
        "the fifth charge pauses"
    );
    let job = d
        .rows("select done, charged, last_error like '%integer out of range%' from backfill_chunks")
        .await;
    assert_eq!(job, ["(f,5,t)"], "the job row is kept with the error");
    assert_eq!(
        d.rows(ACTUAL).await,
        Vec::<String>::new(),
        "no group was written"
    );
}

/// ADR-0011's same-named decoy, on the group basis: an aggregate
/// that names `custom.order_items` and a `custom` target reads and writes
/// those, never the `public` tables of the same names on the engine's pinned
/// `search_path`. Its build, a page, an image-less recompute (which reads
/// the source live) and a group's extinction all agree with a `GROUP BY` of
/// `custom.order_items`; the decoy's sums are far off any of them.
#[tokio::test]
async fn a_qualified_source_and_target_are_read_and_written_not_a_same_named_decoy() {
    const DECOY: &str = "TRANSFORM custom.order_summary FROM custom.order_items GROUP BY g \
        WITHOUT SOURCE INDEX SELECT SUM(v) AS total, COUNT(*) AS n";
    const ACTUAL: &str = "select g, total, n from custom.order_summary order by g";
    const EXPECTED: &str =
        "select g, sum(v), count(*) from custom.order_items group by g order by g";
    let mut d = Driver::start(
        "create table public.order_items (id integer primary key, g integer, v integer); \
         insert into public.order_items values (1, 1, 1000), (2, 1, 1000), (3, 2, 1000), \
           (4, 2, 1000); \
         create table public.order_summary (g integer, total bigint, n bigint); \
         create schema custom; \
         create table custom.order_items (id integer primary key, g integer, v integer); \
         insert into custom.order_items values (1, 1, 5), (2, 2, 7)",
        &columns(),
        &[DECOY],
        &["custom.order_items"],
    )
    .await;
    async fn check(d: &Driver, why: &str) {
        assert_eq!(d.rows(ACTUAL).await, d.rows(EXPECTED).await, "{why}");
    }
    check(&d, "the build").await;
    assert_eq!(d.rows(ACTUAL).await, ["(1,5,1)", "(2,7,1)"]);

    // Group 1's partials and row made wrong by hand, then an image-less
    // recompute of one of its keys, which rewrites the group from a read of
    // the source.
    d.step("insert into custom.order_items values (3, 1, 3)")
        .await;
    check(&d, "a page").await;
    let id = d
        .rows("select id from transform_definitions where target_table = 'custom.order_summary'")
        .await[0]
        .trim_matches(|c| c == '(' || c == ')')
        .to_string();
    d.write(&format!(
        "update {DEFAULT_SCHEMA}.agg_{id} set __n = 9, __count_1 = 9, __sum_1 = 99 \
             where g = 1; \
             update custom.order_summary set total = 99, n = 9 where g = 1"
    ))
    .await;
    assert_eq!(d.rows(ACTUAL).await, ["(1,99,9)", "(2,7,1)"], "made wrong");
    d.stage_recomputes("custom.order_items", &["3"]).await;
    d.settle().await;
    check(&d, "an image-less recompute reads the qualified source").await;
    assert_eq!(d.rows(ACTUAL).await, ["(1,8,2)", "(2,7,1)"]);

    // A group's extinction deletes the qualified target's row.
    d.step("delete from custom.order_items where g = 2").await;
    d.settle().await;
    check(&d, "a group's extinction").await;
    assert_eq!(
        d.rows("select count(*) from public.order_summary").await,
        ["(0)"],
        "the same-named public table is never written"
    );
}

/// A source group column of another collation than the hidden table's
/// (`POSIX`, bytewise, against the database's ICU default): the build's
/// insert-or-lock statement still inserts the groups in the hidden index's
/// order,
/// the order pages lock them in (R7).
#[tokio::test]
async fn a_build_over_a_re_collated_group_column_inserts_in_the_index_order() {
    let columns = [("id", int4()), ("g", ValueType::Text), ("v", int4())];
    let mut d = Driver::start(
        "create table public.src (id integer primary key, g text collate \"POSIX\", v integer)",
        &columns,
        &[ONE],
        &[SRC],
    )
    .await;
    d.step(
        "insert into public.src select i, case when i % 2 = 0 then upper(md5(i::text)) \
         else md5(i::text) end, i from generate_series(1, 2000) i",
    )
    .await;
    trellis::defs::install_definition(
        d.pool(),
        AGG,
        &columns
            .into_iter()
            .map(|(n, t)| (n.to_string(), t))
            .collect(),
        "public",
    )
    .await
    .expect("define the aggregate");
    trellis::intake::harness::start_registered_builds(d.pool())
        .await
        .expect("start the build");
    run_build(&d).await;
    assert_eq!(
        d.rows(&format!(
            "select count(*) filter (where g < before), count(*) from ( \
             select g, lag(g) over (order by ctid) as before from {}) as x",
            hidden(&d).await
        ))
        .await,
        ["(0,2000)"],
        "a hidden row stored after one of a greater key"
    );
    d.settle().await;
    assert_eq!(
        d.rows("select g, total, n from public.agg order by g collate \"C\"")
            .await,
        d.rows("select g, sum(v), count(*) from public.src group by g order by g collate \"C\"")
            .await
    );
}

/// A reader defined before its upstream was built (`waiting_to_backfill`)
/// starts its build in the same pass as the upstream's, and can read the
/// upstream's target before the upstream's build commits: here the reader's
/// build read the empty upstream and is frozen before its commit while the
/// upstream's build runs to its end. The reader applies from its start, so
/// the upstream's build stages its writes for it through the seam, and the
/// reader ends exact.
#[tokio::test]
async fn a_reader_building_while_its_upstream_builds_is_rebuilt_after_it() {
    const DOWN: &str = "TRANSFORM down FROM public.agg GROUP BY n WITHOUT SOURCE INDEX \
                        SELECT n AS n, SUM(total) AS total";
    let mut d = seeded("(1, 1, 10), (2, 2, 5), (3, 2, 7)").await;
    let definer = Trellis::connect(
        Config::from_dsn(d.db.dsn().to_string()).expect("valid dsn"),
        TrellisOptions::default(),
    )
    .await
    .expect("a define-only handle");
    definer.apply(AGG).await.expect("define agg");
    definer
        .apply(DOWN)
        .await
        .expect("define down over unbuilt agg");
    definer.shutdown().await.expect("shut the definer down");
    trellis::intake::harness::start_registered_builds(d.pool())
        .await
        .expect("start both builds");
    // agg's plan job waits; down's runs first, reads agg empty and freezes
    // before its commit.
    d.ctl
        .execute(
            "update backfill_chunks set next_attempt_at = now() + interval '1 hour' \
             where definition_id = (select id from transform_definitions \
                                    where target_table = 'public.agg')",
            &[],
        )
        .await
        .expect("hold agg's plan job back");
    let dsn = d.db.dsn().to_string();
    let mut down = d
        .run_frozen(
            &[(PausePoint::BeforeRebuildCommit, "public.down")],
            |_shared| async move {
                let pool = trellis::pool::Pool::new(&Config::from_dsn(dsn).expect("valid dsn"))
                    .expect("the build's own pool");
                let claimed = chunk_queue::claim_chunks_of(
                    &**pool.get().await.expect("pool"),
                    "down-build",
                    1,
                    &[chunk_queue::KIND_PLAN],
                )
                .await
                .expect("claim down's plan job");
                assert_eq!(claimed.len(), 1, "down's plan job");
                build::run_claimed(&pool, &claimed[0], "down-build", &OPTIONS).await;
                Ok(())
            },
        )
        .await;
    let frozen = down.reached(PausePoint::BeforeRebuildCommit).await;

    // agg's build runs meanwhile. It may queue behind down's build (a lock
    // down holds) or finish first; either way down is released after.
    d.ctl
        .execute(
            "update backfill_chunks set next_attempt_at = null \
             where definition_id = (select id from transform_definitions \
                                    where target_table = 'public.agg')",
            &[],
        )
        .await
        .expect("release agg's plan job");
    let agg = build_frozen(&d, &[]).await;
    testkit::wait_blocked_behind(&d.ctl, frozen.backend_pid, Duration::from_secs(60), || {
        agg.is_finished()
    })
    .await;
    d.release(&mut down, PausePoint::BeforeRebuildCommit).await;
    down.finish().await;
    agg.finish().await;
    trellis::staging::build::settle_builds(d.pool()).await;
    d.settle().await;
    assert_eq!(
        d.rows("select n, total from public.down order by n").await,
        d.rows(
            "select n, sum(total) from (select count(*) n, sum(v) total from public.src \
             group by g) x group by n order by n"
        )
        .await,
        "down (left) differs from the oracle (right)"
    );
    assert_oracle(&mut d).await;
}
