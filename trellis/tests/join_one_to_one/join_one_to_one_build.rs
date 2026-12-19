//! A 1-1 `JOIN`'s chunked build, its rebuild sweep and its `RESUME`
//! (ADR-0021, #1400): deterministic interleavings of a build step against the
//! drain's pages, each family pinned by the plant that removes its rule.
//!
//! The two sides are keyed differently (`a` by `text`, `b` by `bigint`) and
//! name columns like the aliases the build's statements use (`r`, `s`,
//! `img`, `k0`), so a statement that reads a generated name bare, or keys
//! the target by the wrong side, fails here. Every test ends with the oracle:
//! the target equals the live join, `R` equals `a` and `M` equals `b`,
//! self_check clean.
//!
//! - `c…`: #1375's build-chunk families (C1–C10): a chunk against a page on
//!   one of its keys, and C10, a row or entry that moves after the chunk's
//!   unlocked read, one test for each of the chunk's three checks (its
//!   insert-from-read, its held keys, its Re-derive read).
//! - `h…`: #1481's `RESUME` families: H1, the rows of `a` rows deleted while
//!   paused (with the `tail` and `emptied` cases), and H3, a row re-inserted
//!   between the orphan pass's read and its re-derive. Also a `RESUME` after
//!   changes of both sides, and a sweep killed in its orphan pass.
//! - The `M` pass over `b` ∪ `M` on a rebuild in place, a row re-inserted
//!   between its walk of `M`'s unlocked probe and its locks, and the plan
//!   job resuming from its stored cursor after a failure in the walk of `b`
//!   or of `M`, and after a kill between the `M` pass and the walk of `a`
//!   (#1503). The build start under the lock row (#1400), for one definition
//!   and for two whose lock rows a page takes in another order than their
//!   ids.
//! - `s…`: the sweep's bound (#2027): an `R` entry written after the build's
//!   start and before its `M` pass, whose `a` row is gone at its chunk, by a
//!   page and by an earlier build's chunk, and in a fresh build.
//! - A row the build read past its undrained change (#2032): `self_check`
//!   can't vouch for its key until the change drains.

use crate::support::drain_driver;

use drain_driver::Driver;
use trellis::config::{Config, DEFAULT_SCHEMA};
use trellis::defs::ValueType;
use trellis::integer::IntWidth;
use trellis::staging::build::{self, Step, WorkerOptions};
use trellis::staging::interleave::PausePoint;
use trellis::{Trellis, TrellisOptions};

const DDL: &str = "create table public.a (id text primary key, k integer, r integer, s text); \
                   create table public.b (bid bigint primary key, k integer, img integer, \
                       k0 text); \
                   create unique index on public.b (k); \
                   create index on public.a (k)";

/// Twenty `a` rows on keys 0 to 60 (every fifth on `NULL`), six `b` rows on
/// keys 10 to 60: some `a` rows have no match.
const SEED: &str = "insert into public.a \
                        select 'a' || lpad(i::text, 2, '0'), \
                               case when i % 5 = 0 then null else (i % 7) * 10 end, \
                               i, 's' || i \
                        from generate_series(1, 20) i; \
                    insert into public.b select i, i * 10, i * 100, 'k' || i \
                        from generate_series(1, 6) i";

#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    Left,
    Inner,
}

const KINDS: [Kind; 2] = [Kind::Left, Kind::Inner];

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Kind::Left => "jl",
            Kind::Inner => "ji",
        }
    }

    fn target(self) -> String {
        format!("public.{}", self.name())
    }

    fn word(self) -> &'static str {
        match self {
            Kind::Left => "LEFT",
            Kind::Inner => "INNER",
        }
    }

    fn definition(self) -> String {
        format!(
            "TRANSFORM {} FROM public.a {} JOIN public.b ON a.k = b.k \
             SELECT a.r + COALESCE(b.img, 0) AS total, b.k0 AS k0, a.s AS s",
            self.name(),
            self.word()
        )
    }
}

fn columns() -> Vec<(&'static str, ValueType)> {
    vec![
        ("id", ValueType::Text),
        ("k", ValueType::Integer(IntWidth::Int4)),
        ("r", ValueType::Integer(IntWidth::Int4)),
        ("s", ValueType::Text),
    ]
}

/// `kinds` defined over the seeded tables, both captured; built and `live`
/// when `built`, or with their builds started and left for the test to run.
async fn start(kinds: &[Kind], built: bool) -> Driver {
    let ddl = format!("{DDL}; {SEED}");
    let definitions: Vec<String> = kinds.iter().map(|k| k.definition()).collect();
    let definitions: Vec<&str> = definitions.iter().map(String::as_str).collect();
    let columns = columns();
    if built {
        Driver::start(&ddl, &columns, &definitions, &["public.a", "public.b"]).await
    } else {
        Driver::start_unbuilt(&[], &ddl, &columns, &definitions, &["public.a", "public.b"]).await
    }
}

async fn write(d: &Driver, sql: &str) {
    d.user().await.batch_execute(sql).await.expect(sql);
}

/// Writes `sql` and drains it as one sealed batch.
async fn step(d: &mut Driver, sql: &str) {
    write(d, sql).await;
    let batch = d.seal().await;
    d.drain(batch, "step").await;
}

/// Runs `sql` on `table` with its capture triggers disabled: a change no
/// entry hears about. (They are `ENABLE ALWAYS`.)
async fn write_uncaptured(d: &Driver, table: &str, sql: &str) {
    let toggle = |action: &str| {
        format!(
            "do $$ declare t text; begin \
                 for t in select tgname from pg_trigger \
                          where tgrelid = '{table}'::regclass and not tgisinternal loop \
                     execute format('alter table {table} {action} trigger %I', t); \
                 end loop; \
             end $$;"
        )
    };
    d.ctl
        .batch_execute(&format!(
            "begin; {} {sql}; {} commit;",
            toggle("disable"),
            toggle("enable always")
        ))
        .await
        .expect("write past capture");
}

async fn definition_id(d: &Driver, kind: Kind) -> i64 {
    d.ctl
        .query_one(
            "select id from transform_definitions where target_table = $1",
            &[&kind.target()],
        )
        .await
        .expect("the definition")
        .get(0)
}

/// Asserts `kind`'s target equals the live join, `R` holds `a`'s live rows
/// and `M` `b`'s. (`Driver::rows` reads its rows as `r`, so no checked
/// column is named `r`.)
async fn assert_kind(d: &Driver, kind: Kind, step: &str) {
    assert_target(d, kind, step).await;
    let diverging = trellis::staging::one_to_one_join_diverging_keys(d.pool(), &kind.target())
        .await
        .expect("self_check");
    assert!(diverging.is_empty(), "{kind:?} after {step}: {diverging:?}");
    let id = definition_id(d, kind).await;
    let held = d
        .rows(&format!(
            "select __from_key, k, r as c_r, s from {DEFAULT_SCHEMA}.join1_{id}_r \
             where not __tombstone order by 1"
        ))
        .await;
    let live = d
        .rows("select id, k, r as c_r, s from public.a order by 1")
        .await;
    assert_eq!(held, live, "{kind:?} R (left) differs from a after {step}");
    assert_m(d, kind, step).await;
}

/// Asserts `kind`'s target equals the live join.
async fn assert_target(d: &Driver, kind: Kind, step: &str) {
    let actual = d
        .rows(&format!(
            "select id, total, k0, s from {} order by id",
            kind.target()
        ))
        .await;
    let expected = d
        .rows(&format!(
            "select a.id, a.r + coalesce(b.img, 0) as total, b.k0, a.s \
             from public.a a {} join public.b b on a.k = b.k order by a.id",
            kind.word()
        ))
        .await;
    assert_eq!(
        actual, expected,
        "{kind:?} target (left) differs from the live join (right) after {step}"
    );
}

/// Asserts `kind`'s `M` holds `b`'s live rows, and nothing else live.
async fn assert_m(d: &Driver, kind: Kind, step: &str) {
    let id = definition_id(d, kind).await;
    let held = d
        .rows(&format!(
            "select __from_key, k, img, k0 from {DEFAULT_SCHEMA}.join1_{id}_m \
             where not __tombstone order by 1"
        ))
        .await;
    let live = d
        .rows("select bid::text, k, img, k0 from public.b order by 1")
        .await;
    assert_eq!(held, live, "{kind:?} M (left) differs from b after {step}");
}

/// Settles the pipeline and every build, then asserts each of `kinds`.
async fn assert_oracle(d: &mut Driver, kinds: &[Kind], step: &str) {
    build::settle_builds_with(d.pool(), 3).await;
    d.settle().await;
    for kind in kinds {
        assert_kind(d, *kind, step).await;
    }
    let deadlocks = d.deadlocks_logged();
    assert!(deadlocks.is_empty(), "{deadlocks:?}");
}

fn options(chunk_rows: i64) -> WorkerOptions {
    WorkerOptions {
        chunk_rows,
        drain_batch_cap: 10_000,
        heartbeat_interval: std::time::Duration::from_secs(1),
        reclaim_ttl: std::time::Duration::from_secs(60),
    }
}

/// One drain worker's build step, as `work_once` takes it.
async fn build_step(pool: &trellis::pool::Pool, worker: &str, chunk_rows: i64) -> Step {
    build::work_once(pool, worker, &options(chunk_rows))
        .await
        .expect("a build step")
}

/// Runs one build step that gives up on a lock of `page`, a page of an `a`
/// change frozen at its commit (`reached`), and returns it once the page has
/// committed. The page holds its definition's row `FOR KEY SHARE`, as every
/// page that may hold a row of `a` in quarantine takes it before its lock
/// row, so the step's record of its failure, which takes the row `FOR
/// UPDATE`, queues behind the page: the step runs in its own task, and the
/// page is released once that record has queued. The step gives up under
/// `CHUNK_LOCK_TIMEOUT`, so its record queues well before the session's
/// `LOCK_TIMEOUT` could have run out.
async fn step_behind_frozen_page(
    d: &Driver,
    page: &mut drain_driver::RunningDrain,
    reached: &trellis::staging::interleave::Reached,
    worker: &'static str,
    chunk_rows: i64,
) -> Step {
    let pool = d.pool().clone();
    let started = std::time::Instant::now();
    let step = tokio::spawn(async move { build_step(&pool, worker, chunk_rows).await });
    let deadline = started + std::time::Duration::from_secs(60);
    let gave_up = loop {
        let queued: bool = d
            .ctl
            .query_one(
                "select exists (select 1 from pg_stat_activity \
                 where $1 = any(pg_blocking_pids(pid)) \
                   and query like '%transform_definitions%for update%')",
                &[&reached.backend_pid],
            )
            .await
            .expect("read pg_stat_activity")
            .get(0);
        if queued {
            break started.elapsed();
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the step's failure never queued on the definition's row"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    };
    d.release(page, PausePoint::BeforeCommit).await;
    let step = step.await.expect("the build step's task");
    assert!(
        gave_up < trellis::locks::LOCK_TIMEOUT,
        "the step gave up on the page's lock under its short lock timeout, \
         not the session's: it took {gave_up:?}"
    );
    step
}

/// How many of the definitions' plan and chunk rows are still to run.
async fn pending(d: &Driver, kinds: &[&str]) -> i64 {
    let kinds: Vec<String> = kinds.iter().map(|k| k.to_string()).collect();
    d.ctl
        .query_one(
            "select count(*) from backfill_chunks where not done and kind = any($1)",
            &[&kinds],
        )
        .await
        .expect("count the build's jobs")
        .get(0)
}

/// Runs build steps until no plan job or chunk is left, so the next step
/// claims the sweep.
async fn run_until_the_sweep(d: &Driver) {
    for _ in 0..100 {
        if pending(d, &["plan", "rederive"]).await == 0 {
            return;
        }
        build_step(d.pool(), "builder", 3).await;
    }
    panic!("the plan and its chunks never finished");
}

async fn trellis(d: &Driver) -> Trellis {
    Trellis::connect(
        Config::from_dsn(d.db.dsn().to_string()).expect("valid dsn"),
        TrellisOptions::default(),
    )
    .await
    .expect("connect a Trellis")
}

// --------------------------------------------------------- the chunked build

/// A fresh build of a 20-row `a` in chunks of 3: the plan job re-derives every
/// `b` row, then enqueues 7 chunks, and the target, `R` and `M` come out as
/// the live join. A fresh build over an empty target gets a sweep too (the
/// `s…` tests).
#[tokio::test]
async fn a_build_of_several_chunks_fills_the_target_r_and_m() {
    let mut d = start(&KINDS, false).await;
    assert_eq!(
        pending(&d, &["sweep"]).await,
        2,
        "every 1-1 JOIN build gets a sweep"
    );
    assert_eq!(build_step(d.pool(), "planner", 3).await, Step::Planned);
    // The first plan job walked `a` in ranges of 3 rows, after its `M` pass.
    assert_eq!(pending(&d, &["rederive"]).await, 7);
    let id = d
        .ctl
        .query_one(
            "select definition_id from backfill_chunks where kind = 'rederive' limit 1",
            &[],
        )
        .await
        .expect("a chunk")
        .get::<_, i64>(0);
    let m: i64 = d
        .ctl
        .query_one(
            &format!(
                "select count(*) from {DEFAULT_SCHEMA}.join1_{id}_m where __basis is not null"
            ),
            &[],
        )
        .await
        .expect("count M")
        .get(0);
    assert_eq!(m, 6, "M is built before any chunk");
    // Pages apply between the chunks.
    write(
        &d,
        "update public.a set r = 100 where id = 'a01'; \
               update public.b set img = 999 where bid = 2",
    )
    .await;
    let batch = d.seal().await;
    build_step(d.pool(), "builder", 3).await;
    d.drain(batch, "page").await;
    assert_oracle(&mut d, &KINDS, "the build").await;
}

/// A chunk frozen with everything written holds its `J` rows, so a `b` page
/// on one of its keys queues behind it, and reads `R` and the target only
/// once the chunk commits (#1375's C families: a chunk first).
#[tokio::test]
async fn c_a_page_on_a_chunks_key_queues_behind_the_chunk() {
    for kind in KINDS {
        let mut d = start(&[kind], false).await;
        assert_eq!(build_step(d.pool(), "planner", 100).await, Step::Planned);
        let mut chunk = d
            .run_frozen(
                &[(PausePoint::BeforeRebuildCommit, &kind.target())],
                |pool| async move { Ok(build_step(&pool, "chunk", 100).await) },
            )
            .await;
        let reached = chunk.reached(PausePoint::BeforeRebuildCommit).await;
        write(&d, "update public.b set img = 777 where bid = 1").await;
        let batch = d.seal().await;
        let page = d.drain_frozen(batch, "page", &[]).await;
        d.wait_blocked_behind(reached.backend_pid).await;
        assert!(!page.is_finished(), "the page queued on the chunk's J row");
        d.release(&mut chunk, PausePoint::BeforeRebuildCommit).await;
        chunk.finish().await;
        page.finish().await;
        assert_oracle(&mut d, &[kind], "a page behind a chunk").await;
    }
}

/// A page frozen at its commit holds its `J` row; a chunk over the page's row
/// waits for it at most its short lock timeout, gives up and retries, so it
/// never holds up the drain behind it (#1375's C families: a page first).
#[tokio::test]
async fn c_a_chunk_on_a_pages_key_gives_up_and_retries() {
    for kind in KINDS {
        let mut d = start(&[kind], false).await;
        assert_eq!(build_step(d.pool(), "planner", 100).await, Step::Planned);
        write(&d, "update public.a set r = 55, k = 20 where id = 'a01'").await;
        let batch = d.seal().await;
        let mut page = d
            .drain_frozen(batch, "page", &[(PausePoint::BeforeCommit, &kind.target())])
            .await;
        let reached = page.reached(PausePoint::BeforeCommit).await;
        assert_eq!(
            step_behind_frozen_page(&d, &mut page, &reached, "chunk", 100).await,
            Step::Chunk
        );
        page.finish().await;
        let failed: Option<String> = d
            .ctl
            .query_one(
                "select last_error from backfill_chunks where kind = 'rederive'",
                &[],
            )
            .await
            .expect("the chunk")
            .get(0);
        assert!(
            failed.as_deref().is_some_and(|e| e.contains("lock")),
            "the chunk gave up on the page's lock: {failed:?}"
        );
        assert_oracle(&mut d, &[kind], "a chunk behind a page").await;
    }
}

/// A job's update of its own `backfill_chunks` row waits out the job's own
/// heartbeat (#1594). The heartbeat's refresh is an autocommit update that
/// holds the row until its commit has flushed, over a second under slow WAL
/// flush, and the job's claim (`FOR KEY SHARE`) lets it through. The job's
/// done mark or cursor then waits on it, under the session's lock timeout,
/// not the chunk's short one, which bounds the job's waits on the rows it
/// writes (`c_a_chunk_on_a_pages_key_gives_up_and_retries`). A connection of
/// the test's plays the refresh: it holds the row `FOR NO KEY UPDATE`, the
/// refresh's lock, from a pause inside the job's transaction until the job's
/// update has waited past `CHUNK_LOCK_TIMEOUT`. The job then commits with no
/// failure recorded: a chunk, an `M` pass batch and a sweep batch.
#[tokio::test]
async fn a_jobs_update_of_its_own_row_waits_out_its_heartbeat() {
    for kind in KINDS {
        let target = kind.target();

        let d = start(&[kind], false).await;
        let mut planner = d
            .run_frozen(
                &[(PausePoint::BeforeJoin1Lock, &target)],
                |pool| async move { Ok(build_step(&pool, "planner", 2).await) },
            )
            .await;
        hold_the_jobs_row(&d, &mut planner, PausePoint::BeforeJoin1Lock, "plan").await;
        assert_eq!(planner.finish().await, Step::Planned);
        assert_no_failure(&d, "plan", "an M pass batch").await;

        let mut d = start(&[kind], false).await;
        assert_eq!(build_step(d.pool(), "planner", 100).await, Step::Planned);
        let mut chunk = d
            .run_frozen(
                &[(PausePoint::BeforeRebuildCommit, &target)],
                |pool| async move { Ok(build_step(&pool, "chunk", 100).await) },
            )
            .await;
        hold_the_jobs_row(&d, &mut chunk, PausePoint::BeforeRebuildCommit, "rederive").await;
        assert_eq!(chunk.finish().await, Step::Chunk);
        assert_no_failure(&d, "rederive", "a chunk").await;
        assert_oracle(&mut d, &[kind], "a chunk behind its heartbeat").await;

        let mut d = start(&[kind], true).await;
        change_while_paused(&mut d, &[kind], "delete from public.a where id = 'a03'").await;
        run_until_the_sweep(&d).await;
        let mut sweep = d
            .run_frozen(
                &[(PausePoint::AfterJoin1OrphanRead, &target)],
                |pool| async move { Ok(build_step(&pool, "sweep", 3).await) },
            )
            .await;
        hold_the_jobs_row(&d, &mut sweep, PausePoint::AfterJoin1OrphanRead, "sweep").await;
        sweep.finish().await;
        assert_no_failure(&d, "sweep", "a sweep batch").await;
        assert_oracle(&mut d, &[kind], "a sweep batch behind its heartbeat").await;
    }
}

/// Holds the `kind` job's `backfill_chunks` row `FOR NO KEY UPDATE`, as its
/// heartbeat's refresh does until its commit flushes, from the job's `point`
/// until the job's own update of the row has queued on it (or on the
/// heartbeat queued behind it) for longer than `CHUNK_LOCK_TIMEOUT`, then
/// commits. The wait is a lower bound, not a wait
/// for convergence: a job under the short timeout has given up by then.
async fn hold_the_jobs_row<T>(
    d: &Driver,
    job: &mut drain_driver::Running<T>,
    point: PausePoint,
    kind: &str,
) {
    let reached = job.reached(point).await;
    let mut holder = drain_driver::connect(d.db.dsn()).await;
    let txn = holder.transaction().await.expect("begin the holder");
    txn.query_one(
        "select id from backfill_chunks where kind = $1 and not done for no key update",
        &[&kind],
    )
    .await
    .expect("hold the job's row");
    d.release(job, point).await;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let queued: bool = d
            .ctl
            .query_one(
                "select exists (select 1 from pg_stat_activity \
                 where pid = $1 and cardinality(pg_blocking_pids(pid)) > 0 \
                   and query like 'update backfill_chunks%')",
                &[&reached.backend_pid],
            )
            .await
            .expect("read pg_stat_activity")
            .get(0);
        if queued {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the {kind} job's update of its row never queued on the holder"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    tokio::time::sleep(build::CHUNK_LOCK_TIMEOUT + std::time::Duration::from_millis(500)).await;
    txn.commit().await.expect("release the job's row");
}

/// The `kind` job recorded no failure.
async fn assert_no_failure(d: &Driver, kind: &str, step: &str) {
    let failed: Vec<Option<String>> = d
        .ctl
        .query(
            "select last_error from backfill_chunks \
             where kind = $1 and last_error is not null",
            &[&kind],
        )
        .await
        .expect("read the job's failures")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert!(
        failed.is_empty(),
        "{step}: its update of its own row waited out the holder: {failed:?}"
    );
}

/// A `TRUNCATE b` in the middle of a build (#1399): the chunks that ran
/// before it wrote their rows from the `b` side it removed, and the chunks
/// still to run read the `M` it emptied. The page starts a rebuild of its
/// own, which re-derives every row, so the target ends as the live join
/// whichever chunks had run.
#[tokio::test]
async fn a_truncate_of_b_in_the_middle_of_a_build_is_rebuilt() {
    for kind in KINDS {
        let mut d = start(&[kind], false).await;
        assert_eq!(build_step(d.pool(), "planner", 3).await, Step::Planned);
        assert_eq!(build_step(d.pool(), "chunk", 3).await, Step::Chunk);
        assert_eq!(build_step(d.pool(), "chunk", 3).await, Step::Chunk);
        write(
            &d,
            "truncate public.b; \
             insert into public.b values (7, 30, 700, 'after')",
        )
        .await;
        let batch = d.seal().await;
        d.drain(batch, "truncate").await;
        // The unfinished build and the rebuild's two jobs are all queued.
        assert!(pending(&d, &["plan", "rederive", "sweep"]).await > 5);
        assert_oracle(&mut d, &[kind], "a truncate of b mid-build").await;
    }
}

/// A `TRUNCATE b` page queues behind a chunk in flight, on the pair's lock
/// row (the chunk holds it `FOR SHARE` and the page wants it `FOR UPDATE`),
/// so a chunk never writes rows from the `M` a truncate is emptying; the
/// chunk's rows are rebuilt after.
#[tokio::test]
async fn a_truncate_of_b_queues_behind_a_chunk_in_flight() {
    for kind in KINDS {
        let mut d = start(&[kind], false).await;
        assert_eq!(build_step(d.pool(), "planner", 100).await, Step::Planned);
        let mut chunk = d
            .run_frozen(
                &[(PausePoint::BeforeRebuildCommit, &kind.target())],
                |pool| async move { Ok(build_step(&pool, "chunk", 100).await) },
            )
            .await;
        let reached = chunk.reached(PausePoint::BeforeRebuildCommit).await;
        write(&d, "truncate public.b").await;
        let batch = d.seal().await;
        let page = d.drain_frozen(batch, "page", &[]).await;
        d.wait_blocked_behind(reached.backend_pid).await;
        assert!(
            !page.is_finished(),
            "the page queued on the chunk's lock row"
        );
        d.release(&mut chunk, PausePoint::BeforeRebuildCommit).await;
        chunk.finish().await;
        page.finish().await;
        assert_oracle(&mut d, &[kind], "a truncate of b behind a chunk").await;
    }
}

/// A `TRUNCATE b` page starts its rebuild, whose segment stamp takes the
/// segment pointer `FOR SHARE`, before it locks its segment's row to mark it
/// drained. Seal phase 1 locks the pointer and then the predecessor's row
/// (the page's segment), so a page that held that row while it queued on the
/// pointer would deadlock with it. The seal is played by hand: it holds the
/// pointer until the page queues on it, then takes the page's segment row.
#[tokio::test]
async fn a_truncate_of_b_page_and_a_seal_never_deadlock() {
    let kind = Kind::Left;
    let mut d = start(&[kind], true).await;
    write(&d, "truncate public.b").await;
    let batch = d.seal().await;
    let seal = d.user().await;
    seal.batch_execute(&format!(
        "begin; select 1 from {DEFAULT_SCHEMA}.segment_pointer for update"
    ))
    .await
    .expect("the seal's pointer lock");
    let seal_pid: i32 = seal
        .query_one("select pg_backend_pid()", &[])
        .await
        .expect("pid")
        .get(0);
    let page = d.drain_frozen(batch, "page", &[]).await;
    d.wait_blocked_behind(seal_pid).await;
    let predecessor = seal
        .execute(
            &format!(
                "select 1 from {DEFAULT_SCHEMA}.segments where seg_seq = $1 for no key update"
            ),
            &[&batch],
        )
        .await;
    seal.batch_execute("rollback").await.expect("rollback");
    let page_result = page.finish_result().await;
    let deadlocks = d.deadlocks_logged();
    assert!(deadlocks.is_empty(), "{deadlocks:?}");
    assert_eq!(predecessor.expect("the seal's predecessor row"), 1);
    page_result.expect("the page");
    assert_oracle(&mut d, &[kind], "a truncate of b beside a seal").await;
}

/// C10 (`chunk_nokey`): row `a01` moves from key 10 onto key 70 after the
/// chunk's unlocked read of its range, so its insert-from-read finds key 70,
/// which it holds no `J` row for. It rolls back and its retry locks 70.
/// Planted `join1_chunk_no_key` writes the row's entry and target row on 70
/// unlocked; a `b` insert's page on 70 then commits around the uncommitted entry,
/// its fan-out doesn't see it, and the chunk's row keeps no match.
#[tokio::test]
async fn c10_a_chunk_whose_row_moved_onto_a_key_it_did_not_lock_retries() {
    for kind in KINDS {
        let mut d = start(&[kind], false).await;
        // No `b` row on 70 yet: the build's `M` pass reads none.
        assert_eq!(build_step(d.pool(), "planner", 100).await, Step::Planned);
        // The `b` insert on 70, sealed before the chunk opens (the seal gate
        // refuses while the chunk's transaction is open); its page drains
        // while the chunk is frozen.
        write(&d, "insert into public.b values (7, 70, 700, 'k7')").await;
        let insert = d.seal().await;
        let target = kind.target();
        let moves = d.join_key_moves();
        let mut chunk = d
            .run_frozen(
                &[
                    (PausePoint::BeforeJoin1Lock, &target),
                    (PausePoint::BeforeRebuildCommit, &target),
                ],
                |pool| async move { Ok(build_step(&pool, "chunk", 100).await) },
            )
            .await;
        chunk.reached(PausePoint::BeforeJoin1Lock).await;
        write(&d, "update public.a set k = 70 where id = 'a01'").await;
        d.release(&mut chunk, PausePoint::BeforeJoin1Lock).await;
        // Frozen with its rows written (planted), or rolled back.
        let frozen = chunk
            .reached_or_finished(PausePoint::BeforeRebuildCommit)
            .await;
        d.drain(insert, "b insert").await;
        d.release(&mut chunk, PausePoint::BeforeRebuildCommit).await;
        chunk.finish_result().await.expect("the chunk's build step");
        if frozen.is_none() {
            assert!(
                d.join_key_moves() > moves,
                "the chunk rolled back on the moved key"
            );
        }
        let moved = d.seal().await;
        d.drain(moved, "the move").await;
        assert_oracle(&mut d, &[kind], "C10").await;
    }
}

/// Waits until some backend queues on a lock `pid` holds (`true`), or until
/// `page` finishes without one having queued (`false`), so a planted run
/// fails on what it wrote rather than on a timeout.
async fn queued_or_finished<T>(d: &Driver, pid: i32, page: &drain_driver::Running<T>) -> bool {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let blocked: bool = d
            .ctl
            .query_one(
                "select exists (select 1 from pg_stat_activity \
                 where $1 = any(pg_blocking_pids(pid)))",
                &[&pid],
            )
            .await
            .expect("read pg_stat_activity")
            .get(0);
        if blocked {
            return true;
        }
        if page.is_finished() {
            return false;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no backend queued behind pid {pid}, and the page didn't finish, within 60 s"
        );
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

/// Starts a rebuild in place of a live join and runs its plan job, so `R`
/// holds every row on the key it had and the chunks are enqueued.
async fn rebuild_planned(d: &mut Driver) {
    // No segment retires while a build runs, so the drained ones go first.
    d.retire().await;
    trellis(d)
        .await
        .request_backfill("public.a")
        .await
        .expect("request a rebuild");
    assert_eq!(build_step(d.pool(), "planner", 100).await, Step::Planned);
}

/// C10 on the chunk's Re-derive read: on a rebuild, `a01` has its `R` entry
/// on key 10, so the chunk re-derives it rather than inserting it. `a01`
/// moves onto 70 after the chunk's unlocked read; its entry still holds 10,
/// but the chunk's read of `a` finds 70, which it holds no `J` row for, so
/// it rolls back and its retry locks 70. Planted `join1_rd_no_key` moves the
/// entry onto 70 unlocked: the `b` insert's page on 70 fans out around it,
/// and the move's own Apply is refused (the chunk's read covers it), so the
/// row keeps no match.
#[tokio::test]
async fn c10_a_chunk_whose_rederived_row_moved_onto_a_key_it_did_not_lock_retries() {
    for kind in KINDS {
        let mut d = start(&[kind], true).await;
        rebuild_planned(&mut d).await;
        // Sealed before the chunk opens (the seal gate refuses while the
        // chunk's transaction is open).
        write(&d, "insert into public.b values (7, 70, 700, 'k7')").await;
        let insert = d.seal().await;
        let target = kind.target();
        let moves = d.join_key_moves();
        let mut chunk = d
            .run_frozen(
                &[
                    (PausePoint::BeforeJoin1Lock, &target),
                    (PausePoint::BeforeRebuildCommit, &target),
                ],
                |pool| async move { Ok(build_step(&pool, "chunk", 100).await) },
            )
            .await;
        chunk.reached(PausePoint::BeforeJoin1Lock).await;
        write(&d, "update public.a set k = 70 where id = 'a01'").await;
        d.release(&mut chunk, PausePoint::BeforeJoin1Lock).await;
        let frozen = chunk
            .reached_or_finished(PausePoint::BeforeRebuildCommit)
            .await;
        d.drain(insert, "b insert").await;
        d.release(&mut chunk, PausePoint::BeforeRebuildCommit).await;
        chunk.finish_result().await.expect("the chunk's build step");
        if frozen.is_none() {
            assert!(
                d.join_key_moves() > moves,
                "the chunk rolled back on the moved key"
            );
        }
        let moved = d.seal().await;
        d.drain(moved, "the move").await;
        assert_oracle(&mut d, &[kind], "C10 on the Re-derive read").await;
    }
}

/// C10 on the chunk's held keys: on a rebuild, `a01` moves onto 70 and back
/// onto 10, neither drained, so the chunk reads `a01` on 10 and its `R`
/// entry on 10, unlocked. While it waits before its `J` lock,
/// the first move's page moves the entry onto 70. The chunk's read of `a`
/// finds 10, in its key set, but the entry it locks holds 70, which it holds
/// no `J` row for, so it rolls back and its retry locks 70. Planted
/// `join1_no_recheck` moves the entry off 70 unlocked, but the `b` insert's
/// page on 70 locks the `R` entries on it (the R-entry rule), queues on
/// `a01`'s and finds it moved, so the target stays exact: this pins the
/// retry's outcome, not the plant.
#[tokio::test]
async fn c10_a_chunk_whose_entry_moved_off_its_key_set_retries() {
    for kind in KINDS {
        let mut d = start(&[kind], true).await;
        rebuild_planned(&mut d).await;
        // The build's segment, sealed and drained, so the moves below are
        // in later segments: their pages apply them rather than re-derive.
        step(&mut d, "update public.a set s = s where id = 'a20'").await;
        // Each sealed apart, so each drains alone; the move back is sealed
        // once the chunk is done (the seal gate refuses while the chunk is
        // open).
        write(&d, "update public.a set k = 70 where id = 'a01'").await;
        let forth = d.seal().await;
        write(&d, "insert into public.b values (7, 70, 700, 'k7')").await;
        let insert = d.seal().await;
        write(&d, "update public.a set k = 10 where id = 'a01'").await;
        let target = kind.target();
        let moves = d.join_key_moves();
        let mut chunk = d
            .run_frozen(
                &[
                    (PausePoint::BeforeJoin1Lock, &target),
                    (PausePoint::BeforeRebuildCommit, &target),
                ],
                |pool| async move {
                    // Claimed by hand: with two batches sealed and not
                    // drained, a worker's build step wouldn't claim it.
                    let claimed = {
                        let client = pool.get().await.expect("pool");
                        trellis::defs::chunk_queue::claim_chunks_of(
                            &**client,
                            "chunk",
                            1,
                            &[trellis::defs::chunk_queue::KIND_REDERIVE],
                        )
                        .await
                        .expect("claim the chunk")
                    };
                    let chunk = claimed.into_iter().next().expect("a chunk");
                    build::run_claimed(&pool, &chunk, "chunk", &options(100)).await;
                    Ok(())
                },
            )
            .await;
        let reached = chunk.reached(PausePoint::BeforeJoin1Lock).await;
        // The chunk holds only the lock row `FOR SHARE` here, so the page
        // runs through.
        d.drain(forth, "the move onto 70").await;
        d.release(&mut chunk, PausePoint::BeforeJoin1Lock).await;
        let frozen = chunk
            .reached_or_finished(PausePoint::BeforeRebuildCommit)
            .await;
        // Planted, the `b` page's fan-out reaches `a01`'s target row, which
        // the frozen chunk holds.
        let page = d.drain_frozen(insert, "b insert", &[]).await;
        if frozen.is_some() {
            queued_or_finished(&d, reached.backend_pid, &page).await;
        }
        d.release(&mut chunk, PausePoint::BeforeRebuildCommit).await;
        chunk.finish_result().await.expect("the chunk's build step");
        page.finish().await;
        if frozen.is_none() {
            assert!(
                d.join_key_moves() > moves,
                "the chunk rolled back on the moved entry"
            );
        }
        let back = d.seal().await;
        d.drain(back, "the move back").await;
        assert_oracle(&mut d, &[kind], "C10 on the held keys").await;
    }
}

/// A row whose field fails on its data fails its chunk, which the chunk
/// queue narrows to that key (`fail_chunk`: split, then quarantine), as for
/// a plain 1-1 target. The build then goes on without the key, and every
/// other row is built.
#[tokio::test]
async fn a_row_whose_field_fails_is_quarantined_and_the_build_goes_on() {
    for kind in KINDS {
        let d = start(&[kind], false).await;
        // `a02` is on key 20, whose `b` row adds 200: past `integer`.
        write_uncaptured(
            &d,
            "public.a",
            "update public.a set r = 2147483600 where id = 'a02'",
        )
        .await;
        build::settle_builds_with(d.pool(), 3).await;
        assert_eq!(
            d.rows(&format!(
                "select status from transform_definitions where target_table = '{}'",
                kind.target()
            ))
            .await,
            ["(live)"]
        );
        assert_eq!(
            d.rows("select src_table, key from poison").await,
            ["(public.a,a02)"]
        );
        let actual = d
            .rows(&format!(
                "select id, total, k0, s from {} where id <> 'a02' order by id",
                kind.target()
            ))
            .await;
        let expected = d
            .rows(&format!(
                "select a.id, a.r + coalesce(b.img, 0) as total, b.k0, a.s \
                 from public.a a {} join public.b b on a.k = b.k \
                 where a.id <> 'a02' order by a.id",
                kind.word()
            ))
            .await;
        assert_eq!(actual, expected, "{kind:?}: every other row is built");
    }
}

// ------------------------------------------------------ RESUME and the sweep

/// Pauses `kinds`, runs `sql` on `a` and drains it while they're paused (so
/// no page will ever apply it to them), then resumes them.
async fn change_while_paused(d: &mut Driver, kinds: &[Kind], sql: &str) {
    let trellis = trellis(d).await;
    for kind in kinds {
        trellis
            .apply(&format!("PAUSE TRANSFORM {}", kind.name()))
            .await
            .expect("pause");
    }
    step(d, sql).await;
    for kind in kinds {
        trellis
            .apply(&format!("RESUME TRANSFORM {}", kind.name()))
            .await
            .expect("resume");
    }
    trellis::intake::harness::start_registered_builds(d.pool())
        .await
        .expect("start the resumed builds");
}

/// H1: a `RESUME` recreates `R` empty and keeps the target, so the target
/// rows of `a` rows deleted while paused are backed by nothing. The sweep's
/// orphan pass, which a start over a non-empty target always enqueues,
/// re-derives them as gone. Rows deleted from the middle, the `tail` (rows
/// above every key the chunks reach) and `emptied` (all of `a`, no chunk at
/// all). Planted `join1_no_orphan_pass` leaves them in the target.
#[tokio::test]
async fn h1_a_resume_removes_the_rows_of_a_rows_deleted_while_paused() {
    for (case, sql) in [
        (
            "mixed",
            "delete from public.a where id in ('a02', 'a07', 'a11'); \
             update public.a set r = 1000 where id = 'a03'",
        ),
        ("tail", "delete from public.a where id > 'a17'"),
        ("emptied", "delete from public.a"),
    ] {
        let mut d = start(&KINDS, true).await;
        change_while_paused(&mut d, &KINDS, sql).await;
        assert!(
            pending(&d, &["sweep"]).await >= 2,
            "{case}: each start over a non-empty target enqueues the sweep"
        );
        assert_oracle(&mut d, &KINDS, case).await;
    }
}

/// H3: the orphan pass reads `a03`'s target row as an orphan (`a03` was
/// deleted while paused), then `a03` is inserted again and its page applies
/// before the pass re-derives it. The re-derive locks the entry the page
/// wrote and re-reads `a`, so the row stays. Planted `join1_orphan_delete`
/// deletes the orphans' rows by statement, and the re-inserted row is lost.
#[tokio::test]
async fn h3_a_row_reinserted_after_the_orphan_read_is_kept() {
    for kind in KINDS {
        let mut d = start(&[kind], true).await;
        change_while_paused(&mut d, &[kind], "delete from public.a where id = 'a03'").await;
        run_until_the_sweep(&d).await;
        let target = kind.target();
        let mut sweep = d
            .run_frozen(
                &[(PausePoint::AfterJoin1OrphanRead, &target)],
                |pool| async move { Ok(build_step(&pool, "sweep", 3).await) },
            )
            .await;
        sweep.reached(PausePoint::AfterJoin1OrphanRead).await;
        assert_eq!(
            d.rows(&format!("select id from {target} where id = 'a03'"))
                .await,
            ["(a03)"],
            "the orphan is still in the target"
        );
        step(&mut d, "insert into public.a values ('a03', 30, 3, 's3')").await;
        d.release(&mut sweep, PausePoint::AfterJoin1OrphanRead)
            .await;
        sweep.finish().await;
        assert_oracle(&mut d, &[kind], "H3").await;
    }
}

/// A `TRUNCATE a` whose page meets the rebuild sweep between its orphan read
/// and its re-derive. The sweep has read `R` and the target unlocked and
/// takes the lock row next. The page, holding the lock row `FOR UPDATE`,
/// empties `R` with a `DELETE`, which waits on nothing the sweep holds, so it
/// commits and the sweep then re-derives against the emptied `R`. A
/// `TRUNCATE` of `R` waits for the sweep's read to commit, while the sweep
/// waits for the lock row: a deadlock.
#[tokio::test]
async fn a_truncate_of_a_runs_past_the_sweeps_orphan_read() {
    for kind in KINDS {
        let mut d = start(&[kind], true).await;
        change_while_paused(&mut d, &[kind], "delete from public.a where id = 'a03'").await;
        run_until_the_sweep(&d).await;
        write(&d, "truncate public.a").await;
        let truncate = d.seal().await;
        let target = kind.target();
        let mut sweep = d
            .run_frozen(
                &[(PausePoint::AfterJoin1OrphanRead, &target)],
                |pool| async move { Ok(build_step(&pool, "sweep", 3).await) },
            )
            .await;
        let reached = sweep.reached(PausePoint::AfterJoin1OrphanRead).await;
        let page = d.drain_frozen(truncate, "truncate", &[]).await;
        assert!(
            !queued_or_finished(&d, reached.backend_pid, &page).await,
            "the truncate's page queued behind the sweep's read of R"
        );
        page.finish().await;
        d.release(&mut sweep, PausePoint::AfterJoin1OrphanRead)
            .await;
        sweep.finish().await;
        assert_oracle(&mut d, &[kind], "a truncate of a past the orphan read").await;
    }
}

/// The `M` pass over `b` ∪ `M` on a rebuild in place of a live join whose
/// `b` row 2 (key 20) was deleted, row 1 changed and row 8 inserted (on key
/// 0), and whose `a01` moved onto 40, all past capture, so `R` and `M` hold
/// each row as it was. The plan job's `M` pass re-derives `b`'s rows, then
/// walks `M`'s entries in batches and tombstones row 2's, whose row is gone.
/// So `M` equals `b` before any chunk runs, and once the chunks are done the
/// target is the live join with the sweep still to run: no chunk joined an
/// `a` row to the gone row. Planted `join1_m_pass_b_only` skips the walk of
/// `M`, and row 2's entry stays live.
#[tokio::test]
async fn the_m_pass_tombstones_the_m_entries_of_b_rows_gone_before_a_rebuild() {
    for kind in KINDS {
        let mut d = start(&[kind], true).await;
        write_uncaptured(
            &d,
            "public.b",
            "delete from public.b where bid = 2; update public.b set img = 150 where bid = 1; \
             insert into public.b values (8, 0, 800, 'k8')",
        )
        .await;
        write_uncaptured(
            &d,
            "public.a",
            "update public.a set k = 40 where id = 'a01'",
        )
        .await;
        trellis(&d)
            .await
            .request_backfill("public.b")
            .await
            .expect("request a rebuild");
        assert_eq!(
            d.rows("select kind from backfill_chunks where not done order by kind")
                .await,
            ["(plan)", "(sweep)"],
            "a 1-1 JOIN's rebuild gets a plan job and a sweep"
        );
        assert_eq!(build_step(d.pool(), "planner", 3).await, Step::Planned);
        assert_m(&d, kind, "the M pass").await;
        run_until_the_sweep(&d).await;
        assert_eq!(
            pending(&d, &["sweep"]).await,
            1,
            "the sweep is still to run"
        );
        assert_target(&d, kind, "the chunks").await;
        assert_oracle(&mut d, &[kind], "the rebuild").await;
    }
}

/// Asserts `kind`'s hidden state at a commit (ADR-0021): every target row
/// is its live `R` entry joined to the live `M` entry on its key, and no
/// other row is.
async fn assert_target_joins_r_and_m(d: &Driver, kind: Kind, step: &str) {
    let id = definition_id(d, kind).await;
    let actual = d
        .rows(&format!(
            "select id, total, k0, s from {} order by id",
            kind.target()
        ))
        .await;
    let expected = d
        .rows(&format!(
            "select e.__from_key, e.c_r + coalesce(m.img, 0) as total, m.k0, e.s \
             from (select __from_key, k, r as c_r, s from {DEFAULT_SCHEMA}.join1_{id}_r \
                   where not __tombstone) e \
             {} join (select k, img, k0 from {DEFAULT_SCHEMA}.join1_{id}_m \
                      where not __tombstone) m on e.k = m.k \
             order by 1",
            kind.word()
        ))
        .await;
    assert_eq!(
        actual, expected,
        "{kind:?} target (left) is not R joined to M (right) after {step}"
    );
}

/// Runs build steps until `kind`'s definition is `live`.
async fn run_until_live(d: &Driver, kind: Kind) {
    for _ in 0..100 {
        let status: String = d
            .ctl
            .query_one(
                "select status from transform_definitions where target_table = $1",
                &[&kind.target()],
            )
            .await
            .expect("read the status")
            .get(0);
        if status == "live" {
            return;
        }
        build_step(d.pool(), "builder", 3).await;
    }
    panic!("{kind:?} never went live");
}

/// The hidden state at the build's `live` flip, before the changes still in
/// the ring drain: `R` equals `a`, `M` equals `b`, the target is the live
/// join, and every target row is its `R` entry joined to `M`.
async fn assert_flip(d: &Driver, kind: Kind, step: &str) {
    run_until_live(d, kind).await;
    assert_target_joins_r_and_m(d, kind, step).await;
    assert_target(d, kind, step).await;
    assert_m(d, kind, step).await;
    let id = definition_id(d, kind).await;
    let held = d
        .rows(&format!(
            "select __from_key, k, r as c_r, s from {DEFAULT_SCHEMA}.join1_{id}_r \
             where not __tombstone order by 1"
        ))
        .await;
    let live = d
        .rows("select id, k, r as c_r, s from public.a order by 1")
        .await;
    assert_eq!(held, live, "{kind:?} R (left) differs from a after {step}");
}

/// The sweep's bound is past the `M` pass, not the build's start (#2027). On
/// a rebuild in place, a page whose batch predates the build re-derives
/// `a07`'s `R` entry (key 0) after the start and before the `M` pass: `M`
/// has no entry on 0, so it writes no `INNER` row and a `LEFT` row with no
/// `b` side. Then the `M` pass inserts the entry of row 7, inserted on key 0
/// past capture, without a fan-out, and `a07` is
/// deleted, its delete not yet drained, so no chunk visits it. The sweep
/// re-derives the entry, whose basis predates the end of the `M` pass: at
/// the flip it is a tombstone and its row is gone. Planted
/// `join1_sweep_start_bound` keeps the start as the bound: the entry reads as
/// fresh, and the build goes `live` with the row joined to the `M` the pass
/// replaced.
#[tokio::test]
async fn s1_an_entry_a_page_rederived_before_the_m_pass_is_swept() {
    for kind in KINDS {
        let mut d = start(&[kind], true).await;
        write(&d, "update public.a set r = 77 where id = 'a07'").await;
        let page = d.seal().await;
        // Past capture, so only the `M` pass enters it: a page of its insert
        // would re-derive its `M` entry with the fan-out.
        write_uncaptured(
            &d,
            "public.b",
            "insert into public.b values (7, 0, 700, 'k7')",
        )
        .await;
        d.retire().await;
        trellis(&d)
            .await
            .request_backfill("public.b")
            .await
            .expect("request a rebuild");
        d.drain(page, "page").await;
        assert_eq!(build_step(d.pool(), "planner", 3).await, Step::Planned);
        write(&d, "delete from public.a where id = 'a07'").await;
        let delete = d.seal().await;
        assert_flip(&d, kind, "the flip").await;
        d.drain(delete, "page").await;
        assert_oracle(&mut d, &[kind], "the rebuild").await;
    }
}

/// The burst-3 face of #2027: an earlier build's chunk writes `a01`'s row
/// after a second build has started and before that build's `M` pass. Row
/// 1 moved off key 10 past capture, so only the second `M` pass moves its
/// entry, without a fan-out, leaving `a01`'s row joined to it on 10. `a01`
/// is then deleted, its delete not yet drained, so no chunk of the second
/// build visits it. The entry's basis is past the second build's start but
/// predates its `M` pass, so its sweep re-derives it: at the flip the entry
/// is a tombstone and the row is gone. Planted `join1_sweep_start_bound`
/// keeps it, joined to the `M` the pass replaced.
#[tokio::test]
async fn s2_an_entry_an_earlier_build_wrote_before_the_m_pass_is_swept() {
    for kind in KINDS {
        let target = kind.target();
        let mut d = start(&[kind], true).await;
        d.retire().await;
        let t = trellis(&d).await;
        t.request_backfill("public.b")
            .await
            .expect("request the first rebuild");
        assert_eq!(build_step(d.pool(), "planner", 3).await, Step::Planned);
        write_uncaptured(&d, "public.b", "update public.b set k = 70 where bid = 1").await;
        t.request_backfill("public.b")
            .await
            .expect("request the second rebuild");
        // The second plan job's `M` pass is held before its first batch's
        // locks while the first build's chunks run.
        let mut planner = d
            .run_frozen(
                &[(PausePoint::BeforeJoin1Lock, &target)],
                |pool| async move { Ok(build_step(&pool, "planner", 3).await) },
            )
            .await;
        planner.reached(PausePoint::BeforeJoin1Lock).await;
        for _ in 0..100 {
            if pending(&d, &["rederive"]).await == 0 {
                break;
            }
            assert_eq!(build_step(d.pool(), "builder", 3).await, Step::Chunk);
        }
        assert_eq!(
            pending(&d, &["rederive"]).await,
            0,
            "the first build's chunks ran"
        );
        d.release(&mut planner, PausePoint::BeforeJoin1Lock).await;
        assert_eq!(planner.finish().await, Step::Planned);
        write(&d, "delete from public.a where id = 'a01'").await;
        let delete = d.seal().await;
        assert_flip(&d, kind, "the flip").await;
        d.drain(delete, "page").await;
        assert_oracle(&mut d, &[kind], "the rebuild").await;
    }
}

/// The fresh-build face of #2027: every 1-1 `JOIN` build gets the sweep, an
/// empty target's too. After the start and before the plan job, `a21` is
/// inserted on key 0 and its page writes its entry: `M` is still empty, so
/// it joins nothing. Row 7 is inserted on key 0 past capture, so only the
/// `M` pass enters it, without a fan-out, and `a21` is deleted, its delete
/// not yet drained, so no chunk visits it. Only the sweep re-derives the
/// entry, whose basis predates the end of the `M` pass: at the flip it is a
/// tombstone and its row is gone. Planted `join1_sweep_start_bound` keeps
/// it, as in `s1`.
#[tokio::test]
async fn s3_a_fresh_build_sweeps_an_entry_its_chunks_did_not_visit() {
    for kind in KINDS {
        let mut d = start(&[kind], false).await;
        step(&mut d, "insert into public.a values ('a21', 0, 21, 's21')").await;
        write_uncaptured(
            &d,
            "public.b",
            "insert into public.b values (7, 0, 700, 'k7')",
        )
        .await;
        assert_eq!(build_step(d.pool(), "planner", 3).await, Step::Planned);
        write(&d, "delete from public.a where id = 'a21'").await;
        let delete = d.seal().await;
        assert_flip(&d, kind, "the flip").await;
        d.drain(delete, "page").await;
        assert_oracle(&mut d, &[kind], "the build").await;
    }
}

/// The `M` pass resumes from its stored cursor. A fresh build's plan job, in
/// batches of 2, re-derives `b` rows 1 and 2, then its second batch (rows 3
/// and 4) meets `J[30]`, which a page of an `a03` change frozen at its
/// commit holds. The batch gives up after the chunk lock timeout and the job
/// fails, its cursor after row 2 stored and no chunk enqueued. Then `b`
/// changes between the two batches, each change applied by its page: row 2
/// deleted (behind the cursor), row 5 changed and row 7 inserted (ahead of
/// it), row 0 inserted on key 0 (behind it). Claimed again, the job resumes
/// from the cursor: row 1's entry, which nothing has touched since, keeps its
/// version, and the build ends as the live join.
#[tokio::test]
async fn a_plan_job_that_fails_in_its_m_pass_resumes_from_its_cursor() {
    for kind in KINDS {
        let mut d = start(&[kind], false).await;
        write(&d, "update public.a set r = 55 where id = 'a03'").await;
        let batch = d.seal().await;
        let mut page = d
            .drain_frozen(batch, "page", &[(PausePoint::BeforeCommit, &kind.target())])
            .await;
        let reached = page.reached(PausePoint::BeforeCommit).await;
        assert_eq!(
            step_behind_frozen_page(&d, &mut page, &reached, "planner", 2).await,
            Step::Planned
        );
        page.finish().await;
        let job = d
            .ctl
            .query_one(
                "select lo, last_error from backfill_chunks where kind = 'plan'",
                &[],
            )
            .await
            .expect("the plan job");
        let (lo, failed): (Option<String>, Option<String>) = (job.get(0), job.get(1));
        assert_eq!(
            lo.as_deref(),
            Some("\u{1}b:2"),
            "the first batch committed its cursor"
        );
        assert!(
            failed.as_deref().is_some_and(|e| e.contains("lock")),
            "the second batch gave up on the page's lock: {failed:?}"
        );
        assert_eq!(
            pending(&d, &["rederive"]).await,
            0,
            "no chunk before the M pass is done"
        );
        let id = definition_id(&d, kind).await;
        let version =
            format!("select xmin::text from {DEFAULT_SCHEMA}.join1_{id}_m where __from_key = '1'");
        let before = d.rows(&version).await;
        step(
            &mut d,
            "delete from public.b where bid = 2; update public.b set img = 555 where bid = 5; \
             insert into public.b values (7, 70, 700, 'k7'), (0, 0, 5, 'k0')",
        )
        .await;
        d.ctl
            .batch_execute("update backfill_chunks set next_attempt_at = null where kind = 'plan'")
            .await
            .expect("retry the plan job now");
        assert_eq!(build_step(d.pool(), "planner", 2).await, Step::Planned);
        assert!(
            pending(&d, &["rederive"]).await > 0,
            "the job finished its M pass and walked a"
        );
        assert_eq!(
            d.rows(&version).await,
            before,
            "the M pass resumed after row 2, so row 1's entry wasn't re-derived again"
        );
        assert_oracle(&mut d, &[kind], "a resumed M pass").await;
    }
}

/// The plan job's stored cursor, its last error, and whether it records no
/// key collations.
async fn plan_job(d: &Driver) -> (Option<String>, Option<String>, bool) {
    let job = d
        .ctl
        .query_one(
            "select lo, last_error, key_collations is null from backfill_chunks \
             where kind = 'plan'",
            &[],
        )
        .await
        .expect("the plan job");
    (job.get(0), job.get(1), job.get(2))
}

/// Ends a killed job's session and waits until it has exited.
/// `pg_terminate_backend` alone only signals the backend, and until it has
/// rolled back, its fenced transaction still holds the job's claim row `FOR
/// KEY SHARE` (`ClaimFence::hold`): a claim's `FOR UPDATE SKIP LOCKED` then
/// skips the row the test freed, and finds nothing to run.
/// A backend that has already exited is not one `pg_terminate_backend` can
/// signal, and it returns false at once (#1898); one gone from
/// `pg_stat_activity` has rolled back, so that counts as exited.
async fn end_session(d: &Driver, pid: i32) {
    let ended: bool = d
        .ctl
        .query_one(
            "select pg_terminate_backend($1, 60000) \
             or not exists (select 1 from pg_stat_activity where pid = $1)",
            &[&pid],
        )
        .await
        .expect("end the job's session")
        .get(0);
    assert!(ended, "the job's session {pid} did not exit within 60 s");
}

/// `kind`'s `M` entries' row versions, by key.
async fn m_versions(d: &Driver, kind: Kind) -> Vec<String> {
    let id = definition_id(d, kind).await;
    d.rows(&format!(
        "select __from_key, xmin::text from {DEFAULT_SCHEMA}.join1_{id}_m order by 1"
    ))
    .await
}

/// The walk of `M` resumes from its stored cursor. A rebuild in place of a
/// live join whose `b` row 3 (key 30) was deleted past capture: the plan job,
/// in batches of 2, walks `b`, then `M`'s entries 1 and 2 (rows present), then
/// meets `J[30]` re-deriving entry 3, which a page of an `a03` change frozen
/// at its commit holds. The batch gives up after the chunk lock timeout, its
/// cursor after entry 2 stored with no collations (they are `b`'s only
/// during the walk of `b`). Then `b` changes, each change applied by its
/// page: row 1 deleted and row 2 moved onto 70 (behind the cursor), row 4
/// deleted and row 7 inserted (ahead of it). Claimed again, the job resumes
/// at entry 3 and tombstones it: row 5's entry, which nothing has touched
/// since the walk of `b`, keeps its version, and the build ends as the live
/// join.
#[tokio::test]
async fn a_plan_job_that_fails_in_its_walk_of_m_resumes_from_its_cursor() {
    for kind in KINDS {
        let mut d = start(&[kind], true).await;
        write_uncaptured(&d, "public.b", "delete from public.b where bid = 3").await;
        trellis(&d)
            .await
            .request_backfill("public.b")
            .await
            .expect("request a rebuild");
        write(&d, "update public.a set r = 55 where id = 'a03'").await;
        let batch = d.seal().await;
        let mut page = d
            .drain_frozen(batch, "page", &[(PausePoint::BeforeCommit, &kind.target())])
            .await;
        let reached = page.reached(PausePoint::BeforeCommit).await;
        assert_eq!(
            step_behind_frozen_page(&d, &mut page, &reached, "planner", 2).await,
            Step::Planned
        );
        page.finish().await;
        let (lo, failed, no_collations) = plan_job(&d).await;
        assert_eq!(
            lo.as_deref(),
            Some("\u{1}g:2"),
            "the walk of b and M's first batch committed"
        );
        assert!(
            failed.as_deref().is_some_and(|e| e.contains("lock")),
            "the batch gave up on the page's lock: {failed:?}"
        );
        assert!(no_collations, "the walk of M records no collations");
        assert_eq!(pending(&d, &["rederive"]).await, 0, "no chunk yet");
        let untouched = |versions: Vec<String>| -> Vec<String> {
            versions
                .into_iter()
                .filter(|v| v.starts_with("(5,"))
                .collect()
        };
        let before = untouched(m_versions(&d, kind).await);
        assert_eq!(before.len(), 1, "{before:?}");
        step(
            &mut d,
            "delete from public.b where bid in (1, 4); update public.b set k = 70 where bid = 2; \
             insert into public.b values (7, 80, 700, 'k7')",
        )
        .await;
        d.ctl
            .batch_execute("update backfill_chunks set next_attempt_at = null where kind = 'plan'")
            .await
            .expect("retry the plan job now");
        assert_eq!(build_step(d.pool(), "planner", 2).await, Step::Planned);
        assert_m(&d, kind, "the resumed M pass").await;
        assert_eq!(
            untouched(m_versions(&d, kind).await),
            before,
            "the M pass resumed in its walk of M, so row 5's entry wasn't re-derived again"
        );
        assert_oracle(&mut d, &[kind], "a resumed walk of M").await;
    }
}

/// A plan job killed between its `M` pass and its walk of `a` resumes at the
/// walk. Frozen in the walk's first batch, the job has stored the start of
/// the walk with no collations (the walk records `a`'s own). Killed there
/// and claimed again, it walks `a` without running the `M` pass again:
/// every `M` entry keeps its version, and the build ends as the live join.
#[tokio::test]
async fn a_plan_job_killed_after_its_m_pass_resumes_at_the_walk_of_a() {
    for kind in KINDS {
        let mut d = start(&[kind], false).await;
        let target = kind.target();
        let own =
            trellis::pool::Pool::new(&Config::from_dsn(d.db.dsn().to_string()).expect("valid dsn"))
                .expect("a pool for the plan job");
        let mut planner = d
            .run_frozen(&[(PausePoint::AfterPlanHold, &target)], |_| async move {
                Ok(build_step(&own, "planner", 3).await)
            })
            .await;
        let reached = planner.reached(PausePoint::AfterPlanHold).await;
        let (lo, _, no_collations) = plan_job(&d).await;
        assert_eq!(lo.as_deref(), Some("\u{1}a"), "the M pass committed");
        assert!(no_collations, "the M pass leaves no collations to the walk");
        let before = m_versions(&d, kind).await;
        assert_eq!(before.len(), 6, "{before:?}");
        planner.kill().await;
        end_session(&d, reached.backend_pid).await;
        d.ctl
            .batch_execute(
                "update backfill_chunks \
                 set claimed_by = null, claimed_at = null, next_attempt_at = null \
                 where kind = 'plan'",
            )
            .await
            .expect("free the dead worker's claim");
        assert_eq!(build_step(d.pool(), "planner", 3).await, Step::Planned);
        assert!(pending(&d, &["rederive"]).await > 0, "the job walked a");
        assert_eq!(
            m_versions(&d, kind).await,
            before,
            "the resumed job didn't run the M pass again"
        );
        assert_oracle(&mut d, &[kind], "a plan job killed after its M pass").await;
    }
}

/// A row re-inserted between the walk of `M`'s unlocked probe and its locks.
/// A rebuild in place of a live join whose `b` rows were all deleted past
/// capture: the walk of `b` re-derives nothing, and the walk of `M` probes
/// entries 1 and 2, finds no row for either, and is frozen before it locks
/// their `J` rows. Then a page applies a re-insert of one of them, and the
/// batch's Re-derive reads the rows live under its locks:
///
/// - `same key`: row 1 on its old key 10, which the batch locked. Its entry
///   stays live and the walk goes on.
/// - `moved key`: row 2 on 70, which it didn't. The read of a key outside
///   the batch's set rolls it back (`JoinKeyMoved`), and the retry, from the
///   batch's cursor, finds the row and leaves it be.
///
/// `M` equals `b` after the plan job, and the build ends as the live join. A
/// walk that tombstoned what its probe found gone, without the locked
/// re-read, loses row 1.
#[tokio::test]
async fn a_b_row_reinserted_after_the_walk_of_ms_probe_stays_live() {
    for (case, row, rolled_back) in [
        ("same key", "(1, 10, 100, 'k1')", false),
        ("moved key", "(2, 70, 200, 'k2')", true),
    ] {
        for kind in KINDS {
            let mut d = start(&[kind], true).await;
            write_uncaptured(&d, "public.b", "delete from public.b").await;
            trellis(&d)
                .await
                .request_backfill("public.b")
                .await
                .expect("request a rebuild");
            let target = kind.target();
            let mut planner = d
                .run_frozen(
                    &[(PausePoint::BeforeJoin1Lock, &target)],
                    |pool| async move { Ok(build_step(&pool, "planner", 2).await) },
                )
                .await;
            planner.reached(PausePoint::BeforeJoin1Lock).await;
            let (lo, _, _) = plan_job(&d).await;
            assert_eq!(
                lo.as_deref(),
                Some("\u{1}g"),
                "{case}: frozen in the walk of M's first batch"
            );
            step(&mut d, &format!("insert into public.b values {row}")).await;
            d.release(&mut planner, PausePoint::BeforeJoin1Lock).await;
            assert_eq!(planner.finish().await, Step::Planned);
            let (lo, failed, _) = plan_job(&d).await;
            if rolled_back {
                assert_eq!(
                    lo.as_deref(),
                    Some("\u{1}g"),
                    "{case}: the batch rolled back"
                );
                assert!(
                    failed.as_deref().is_some_and(|e| e.contains("moved")),
                    "{case}: the read of a key outside the set rolled the batch back: {failed:?}"
                );
                d.ctl
                    .batch_execute(
                        "update backfill_chunks set next_attempt_at = null where kind = 'plan'",
                    )
                    .await
                    .expect("retry the plan job now");
                assert_eq!(build_step(d.pool(), "planner", 2).await, Step::Planned);
            } else {
                assert_eq!(failed, None, "{case}: the batch committed");
            }
            assert_eq!(
                pending(&d, &["plan"]).await,
                0,
                "{case}: the plan job is done"
            );
            assert_m(&d, kind, case).await;
            assert_oracle(&mut d, &[kind], case).await;
        }
    }
}

/// The build start under the lock row: a rebuild start of a live join takes
/// the pair's lock row `FOR UPDATE` before it stamps the build's segment, so
/// it waits for a page in flight on the definition, which holds the row
/// `FOR SHARE` to its commit. (Whether the rule is needed is untested, as
/// in the #1375 model; this pins that the start queues.)
#[tokio::test]
async fn a_rebuild_start_waits_for_the_page_in_flight_on_its_lock_row() {
    for kind in KINDS {
        let mut d = start(&[kind], true).await;
        write(&d, "update public.a set r = 77 where id = 'a04'").await;
        let batch = d.seal().await;
        let mut page = d
            .drain_frozen(batch, "page", &[(PausePoint::BeforeCommit, &kind.target())])
            .await;
        let reached = page.reached(PausePoint::BeforeCommit).await;
        let trellis = trellis(&d).await;
        let rebuild = tokio::spawn(async move { trellis.request_backfill("public.a").await });
        d.wait_blocked_behind(reached.backend_pid).await;
        assert!(!rebuild.is_finished(), "the start queued on the lock row");
        d.release(&mut page, PausePoint::BeforeCommit).await;
        page.finish().await;
        rebuild
            .await
            .expect("the rebuild task")
            .expect("request a rebuild");
        assert_oracle(&mut d, &[kind], "a rebuild behind a page").await;
    }
}

/// A rebuild of two 1-1 `JOIN`s over one table takes their lock rows in the
/// order a page takes them, target name order, not definition id order.
/// `jl` is defined first (the lower id) but `ji` sorts first: a page of an
/// `a` change frozen with `ji`'s lock row held `FOR SHARE` makes the rebuild
/// queue on that row before it holds `jl`'s, so the page then takes `jl`'s
/// and commits. Taken in id order, the rebuild holds `jl`'s `FOR UPDATE`
/// while it queues on `ji`'s, the page queues on `jl`'s, and the server
/// breaks the deadlock by failing one of them.
#[tokio::test]
async fn a_rebuild_of_two_joins_takes_their_lock_rows_in_a_pages_order() {
    let mut d = start(&KINDS, true).await;
    write(&d, "update public.a set r = 77 where id = 'a04'").await;
    let batch = d.seal().await;
    let inner = Kind::Inner.target();
    let mut page = d
        .drain_frozen(batch, "page", &[(PausePoint::BeforeJoin1Lock, &inner)])
        .await;
    let reached = page.reached(PausePoint::BeforeJoin1Lock).await;
    let trellis = trellis(&d).await;
    let rebuild = tokio::spawn(async move { trellis.request_backfill("public.a").await });
    d.wait_blocked_behind(reached.backend_pid).await;
    d.release(&mut page, PausePoint::BeforeJoin1Lock).await;
    page.finish_result().await.expect("the page");
    rebuild
        .await
        .expect("the rebuild task")
        .expect("request a rebuild");
    assert_oracle(&mut d, &KINDS, "a rebuild of two joins behind a page").await;
}

/// A `RESUME` after changes of every kind while paused, on both sides: an
/// `a` row inserted, one inserted on a `NULL` key, one moved onto a `NULL`
/// key (its `INNER` row must go, its `LEFT` row lose its match), one moved
/// onto another key, one deleted; a `b` row deleted, one changed and one
/// inserted on a key some `a` rows have. `R` and `M` come back empty, so the
/// chunks rebuild every row from the `M` the plan job made, and the sweep's
/// orphan pass removes the deleted row's.
#[tokio::test]
async fn a_resume_after_changes_of_both_sides_while_paused_rebuilds_the_join() {
    let mut d = start(&KINDS, true).await;
    change_while_paused(
        &mut d,
        &KINDS,
        "insert into public.a values ('a21', 20, 21, 's21'), ('a22', null, 22, 's22'); \
         update public.a set k = null where id = 'a01'; \
         update public.a set k = 70 where id = 'a03'; \
         delete from public.a where id = 'a04'; \
         delete from public.b where bid = 2; \
         update public.b set img = 150 where bid = 1; \
         insert into public.b values (7, 70, 700, 'k7')",
    )
    .await;
    assert_oracle(&mut d, &KINDS, "a resume after changes of both sides").await;
}

/// A sweep killed in its orphan pass, after `R`'s stale pass committed its
/// cursor, is claimed again and resumes from its stored
/// cursor: every orphan of the `a` rows deleted while paused goes, and no
/// other row does.
#[tokio::test]
async fn a_sweep_killed_in_its_orphan_pass_resumes_from_its_cursor() {
    for kind in KINDS {
        let mut d = start(&[kind], true).await;
        change_while_paused(
            &mut d,
            &[kind],
            "delete from public.a where id in ('a02', 'a05', 'a08', 'a11', 'a14', 'a17')",
        )
        .await;
        run_until_the_sweep(&d).await;
        let target = kind.target();
        // Its own pool, so the session ended below is no connection the
        // test's pool hands out again.
        let own =
            trellis::pool::Pool::new(&Config::from_dsn(d.db.dsn().to_string()).expect("valid dsn"))
                .expect("a pool for the sweep");
        let mut sweep = d
            .run_frozen(
                &[(PausePoint::AfterJoin1OrphanRead, &target)],
                |_| async move { Ok(build_step(&own, "sweep", 3).await) },
            )
            .await;
        let reached = sweep.reached(PausePoint::AfterJoin1OrphanRead).await;
        let stored: Option<String> = d
            .ctl
            .query_one(
                "select lo from backfill_chunks where kind = 'sweep' and not done",
                &[],
            )
            .await
            .expect("the sweep")
            .get(0);
        assert_eq!(
            stored.as_deref(),
            Some("\u{1}o"),
            "the stale pass is done and committed"
        );
        sweep.kill().await;
        end_session(&d, reached.backend_pid).await;
        d.ctl
            .batch_execute(
                "update backfill_chunks \
                 set claimed_by = null, claimed_at = null, next_attempt_at = null \
                 where kind = 'sweep'",
            )
            .await
            .expect("free the dead worker's claim");
        assert_oracle(&mut d, &[kind], "a killed sweep").await;
    }
}

/// One comparison of `kind`'s target, every part and page, with no wait and
/// no re-check: the divergences and whether each falls on a key the pass
/// couldn't vouch for (what makes `Standard` re-check it).
async fn compare_all(
    d: &Driver,
    kind: Kind,
) -> (
    Vec<trellis::staging::self_check::Divergence>,
    Vec<String>,
    bool,
) {
    use trellis::staging::self_check::{SelfCheckScope, compare_page};
    let (mut found, mut uncertain, mut all) = (Vec::new(), Vec::new(), false);
    let mut after = None;
    loop {
        let page = compare_page(
            d.pool(),
            &kind.target(),
            SelfCheckScope { after, limit: 100 },
        )
        .await
        .expect("a comparison");
        found.extend(page.divergences);
        uncertain.extend(page.uncertain_keys);
        all |= page.uncertain_all;
        after = page.next_after;
        if after.is_none() {
            uncertain.sort();
            uncertain.dedup();
            return (found, uncertain, all);
        }
    }
}

fn divergence_key(d: &trellis::staging::self_check::Divergence) -> Option<&str> {
    use trellis::staging::self_check::Divergence;
    match d {
        Divergence::Cell { key, .. }
        | Divergence::MissingRow { key }
        | Divergence::ExtraRow { key } => Some(key),
        _ => None,
    }
}

/// A build reads `a` and `b` as they are now (#2032, #2028). After `RESUME`
/// empties `R` and `M`, a row inserted and drained while the definition
/// waits for its build, then updated and deleted with those changes still in
/// the ring, gets no entry from the build: the "as applied" view rebuilds it
/// from the update's old image. Until those changes drain, the comparison
/// can't vouch for the key (ADR-0013), on `R` and on `M`, so `Standard`
/// re-checks it rather than reporting it from one pass. Once they drain, the
/// key has its tombstone and every part is exact again. A genuinely lost
/// entry with nothing pending is still reported from one pass.
#[tokio::test]
async fn a_key_the_build_read_past_its_undrained_change_is_uncertain_until_it_drains() {
    use trellis::dev::staging::one_to_one_join_snapshot::hidden_snapshot;
    for kind in KINDS {
        let mut d = start(&[kind], true).await;
        let t = trellis(&d).await;
        t.apply(&format!("PAUSE TRANSFORM {}", kind.name()))
            .await
            .expect("pause");
        t.apply(&format!("RESUME TRANSFORM {}", kind.name()))
            .await
            .expect("resume");
        step(
            &mut d,
            "insert into public.a values ('a99', 99, 1, 's99'); \
             insert into public.b values (9, 90, 900, 'k9')",
        )
        .await;
        write(
            &d,
            "update public.a set r = 2 where id = 'a99'; update public.b set img = 901 where bid = 9",
        )
        .await;
        write(
            &d,
            "delete from public.a where id = 'a99'; delete from public.b where bid = 9",
        )
        .await;
        let pending = d.seal().await;
        trellis::intake::harness::start_registered_builds(d.pool())
            .await
            .expect("start the resumed build");
        run_until_live(&d, kind).await;

        let s = hidden_snapshot(d.pool(), &kind.target())
            .await
            .expect("a snapshot")
            .expect("not skipped");
        assert!(s.status == "live" && !s.building, "{kind:?}: {}", s.status);
        assert!(
            !s.from_entries.iter().any(|e| e.key == "a99"),
            "{kind:?}: the build wrote no R entry for a99"
        );
        assert!(
            !s.joined_entries.iter().any(|e| e.key == "9"),
            "{kind:?}: the build wrote no M entry for 9"
        );
        assert!(
            s.from_applied.rows.iter().any(|(k, _)| k == "a99"),
            "{kind:?}: a as applied rebuilds a99 from the update's old image"
        );
        assert!(
            s.from_applied.uncertain.contains("a99"),
            "{kind:?}: a99 is uncertain on R at the flip: {:?}",
            s.from_applied.uncertain
        );
        assert!(
            s.joined_applied.uncertain.contains("9"),
            "{kind:?}: 9 is uncertain on M at the flip: {:?}",
            s.joined_applied.uncertain
        );
        let (found, uncertain, all) = compare_all(&d, kind).await;
        assert!(
            !found.is_empty(),
            "{kind:?}: a99's R part differs at the flip"
        );
        for divergence in &found {
            let covered =
                all || divergence_key(divergence).is_some_and(|k| uncertain.iter().any(|u| u == k));
            assert!(
                covered,
                "{kind:?}: {divergence:?} at the flip is on a key the pass vouched for \
                 (uncertain {uncertain:?}, all {all})"
            );
        }

        d.drain(pending, "page").await;
        let s = hidden_snapshot(d.pool(), &kind.target())
            .await
            .expect("a snapshot")
            .expect("not skipped");
        assert!(
            s.from_entries.iter().any(|e| e.key == "a99" && e.tombstone),
            "{kind:?}: the drained delete tombstones a99"
        );
        assert!(
            s.from_applied.uncertain.is_empty() && s.joined_applied.uncertain.is_empty(),
            "{kind:?}: nothing is uncertain once drained"
        );
        assert_eq!(
            compare_all(&d, kind).await,
            (vec![], vec![], false),
            "{kind:?} after the drain"
        );
        assert_oracle(&mut d, &[kind], "the drained build").await;

        // A lost `R` entry with nothing pending is reported, exactly.
        let id = definition_id(&d, kind).await;
        write(
            &d,
            &format!("delete from {DEFAULT_SCHEMA}.join1_{id}_r where __from_key = 'a01'"),
        )
        .await;
        let (found, uncertain, all) = compare_all(&d, kind).await;
        assert!(
            found.iter().any(|f| divergence_key(f) == Some("a01")),
            "{kind:?}: the lost entry is reported: {found:?}"
        );
        assert_eq!((uncertain, all), (vec![], false), "{kind:?}");
    }
}
