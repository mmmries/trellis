//! A source whose readers are all paused or quarantined loses its capture
//! at the next pass: each resume rebuilds from the source, so nothing staged
//! meanwhile would ever be applied. A resume makes the table served again,
//! and the pass that installs its capture is the one that readies the
//! rebuild.
//!
//! The capture pass is called directly. Nothing polls for convergence.

use std::time::Duration;

use testkit::TestCluster;
use tokio_postgres::Client;
use trellis::Trellis;
use trellis::defs::TransformStatus;
use trellis::staging::self_check::CheckPageExt;

use crate::support::pipeline;

use pipeline::{bring_live_all, capture_pass, connect, definer, statuses};

/// How many Trellis capture triggers `table` carries.
async fn capture_triggers_on(raw: &Client, table: &str) -> i64 {
    raw.query_one(
        &format!(
            "select count(*) from pg_trigger t \
             where t.tgname like 'trellis_capture_%' and not t.tgisinternal \
               and t.tgrelid = '{table}'::regclass"
        ),
        &[],
    )
    .await
    .expect("count triggers")
    .get(0)
}

/// How many Trellis capture functions are installed for `table`.
async fn capture_functions_for(raw: &Client, table: &str) -> i64 {
    raw.query_one(
        "select count(*) from pg_proc p \
         join pg_description d on d.objoid = p.oid and d.classoid = 'pg_proc'::regclass \
         where d.description like '{\"trellis_capture\":1,%' \
           and d.description::jsonb ->> 'table' = $1",
        &[&table],
    )
    .await
    .expect("count functions")
    .get(0)
}

async fn id_of(raw: &Client, target: &str) -> i64 {
    raw.query_one(
        "select id from transform_definitions where split_part(target_table, '.', 2) = $1",
        &[&target],
    )
    .await
    .expect(target)
    .get(0)
}

async fn apply(trellis: &Trellis, text: &str) {
    trellis
        .apply(text)
        .await
        .unwrap_or_else(|e| panic!("{text}: {e}"));
}

async fn assert_converged(trellis: &Trellis, target: &str) {
    let report = trellis
        .self_check_to_end(
            target,
            trellis::SelfCheckMode::Strict,
            Duration::from_secs(30),
        )
        .await
        .expect("self_check");
    assert!(
        matches!(report.outcome, trellis::SelfCheckOutcome::Converged),
        "{target}: {:?}",
        report.outcome
    );
}

/// `public.t` with a 1-1 reader `r` and an aggregate `s`, both live.
async fn two_readers(raw: &mut Client, db: &testkit::TestDatabase) -> Trellis {
    raw.batch_execute(
        "create table public.t (id int primary key, g int not null, b int); \
         insert into public.t select i, i % 3, i from generate_series(1, 30) i;",
    )
    .await
    .expect("create the source");
    let trellis = definer(db.dsn()).await;
    apply(&trellis, "TRANSFORM r FROM public.t SELECT b AS b").await;
    apply(
        &trellis,
        "TRANSFORM s FROM public.t GROUP BY g WITHOUT SOURCE INDEX \
         SELECT g AS g, SUM(b) AS total",
    )
    .await;
    bring_live_all(raw, &db.pool).await;
    trellis
}

/// One reader still live keeps the table's capture, and a field pause
/// leaves its definition reading. Once every reader is paused, the next
/// pass removes the triggers and the functions, and the application's
/// writes go on. `RESUME` reinstalls capture in the pass that readies the
/// rebuilds, which pick up the rows written while capture was off.
#[tokio::test]
async fn a_source_whose_readers_are_all_paused_loses_its_capture_until_a_resume() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut raw = connect(db.dsn()).await;
    let trellis = two_readers(&mut raw, &db).await;
    let app = connect(db.dsn()).await;
    assert_eq!(capture_triggers_on(&raw, "public.t").await, 5);

    apply(&trellis, "PAUSE TRANSFORM r").await;
    apply(&trellis, "PAUSE TRANSFORM s.total").await;
    let outcome = capture_pass(&mut raw, &db.pool).await;
    assert!(outcome.waiting.is_empty(), "{outcome:?}");
    assert_eq!(
        capture_triggers_on(&raw, "public.t").await,
        5,
        "s still reads the table"
    );
    apply(&trellis, "RESUME TRANSFORM s.total").await;

    apply(&trellis, "PAUSE TRANSFORM s").await;
    let outcome = capture_pass(&mut raw, &db.pool).await;
    assert!(outcome.waiting.is_empty(), "{outcome:?}");
    assert_eq!(capture_triggers_on(&raw, "public.t").await, 0);
    assert_eq!(capture_functions_for(&raw, "public.t").await, 0);
    app.batch_execute(
        "insert into public.t values (100, 1, 100); \
         update public.t set b = b + 7 where id between 5 and 12; \
         delete from public.t where id = 3",
    )
    .await
    .expect("writes with no capture");
    // Nothing to do on the passes after.
    let outcome = capture_pass(&mut raw, &db.pool).await;
    assert!(outcome.waiting.is_empty(), "{outcome:?}");
    assert_eq!(capture_triggers_on(&raw, "public.t").await, 0);

    apply(&trellis, "RESUME TRANSFORM r").await;
    apply(&trellis, "RESUME TRANSFORM s").await;
    let outcome = capture_pass(&mut raw, &db.pool).await;
    assert_eq!(capture_triggers_on(&raw, "public.t").await, 5);
    let mut ready = outcome.ready.clone();
    ready.sort_unstable();
    assert_eq!(
        ready,
        vec![id_of(&raw, "r").await, id_of(&raw, "s").await],
        "the pass that reinstalls readies the rebuilds"
    );
    bring_live_all(&mut raw, &db.pool).await;
    for target in ["r", "s"] {
        assert_converged(&trellis, target).await;
    }
}

/// A quarantined reader counts as paused: its resume rebuilds too.
#[tokio::test]
async fn a_quarantined_reader_counts_as_paused() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut raw = connect(db.dsn()).await;
    let trellis = two_readers(&mut raw, &db).await;
    let app = connect(db.dsn()).await;

    apply(&trellis, "PAUSE TRANSFORM r").await;
    // As the poison fuse leaves it.
    raw.execute(
        "update transform_definitions set status = 'quarantined' \
         where target_table = 'public.s'",
        &[],
    )
    .await
    .expect("quarantine s");
    capture_pass(&mut raw, &db.pool).await;
    assert_eq!(capture_triggers_on(&raw, "public.t").await, 0);
    app.batch_execute("update public.t set b = b + 1 where id < 10")
        .await
        .expect("a write with no capture");

    apply(&trellis, "RESUME TRANSFORM s").await;
    capture_pass(&mut raw, &db.pool).await;
    assert_eq!(capture_triggers_on(&raw, "public.t").await, 5);
    bring_live_all_but(&mut raw, &db.pool, "r").await;
    assert_converged(&trellis, "s").await;
}

/// Brings every definition but `paused` live.
async fn bring_live_all_but(raw: &mut Client, pool: &trellis::pool::Pool, paused: &str) {
    for _ in 0..10 {
        pipeline::reconcile_pass(raw, pool).await;
        trellis::staging::build::settle_builds(pool).await;
        pipeline::settle(pool, raw).await;
        if statuses(raw)
            .await
            .iter()
            .all(|(t, s)| t == paused || *s == TransformStatus::Live)
        {
            return;
        }
    }
    panic!("not every definition went live: {:?}", statuses(raw).await);
}

/// A `JOIN` reads both its tables. A live `JOIN` keeps the capture of its
/// joined table when that table's own reader pauses; once the `JOIN`
/// pauses too, both tables lose their capture.
#[tokio::test]
async fn a_join_counts_as_a_reader_of_each_table() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut raw = connect(db.dsn()).await;
    raw.batch_execute(
        "create table public.p (id int primary key, name text); \
         create table public.c (id int primary key, pid int, amount int); \
         insert into public.p select g, 'p' || g from generate_series(1, 10) g; \
         insert into public.c select g, 1 + g % 10, g from generate_series(1, 100) g; \
         create index on public.c (pid);",
    )
    .await
    .expect("seed");
    let trellis = definer(db.dsn()).await;
    apply(
        &trellis,
        "TRANSFORM c_named FROM public.c JOIN public.p ON c.pid = p.id GROUP BY p.name \
         WITHOUT SOURCE INDEX SELECT p.name AS name, COUNT(*) AS n, SUM(c.amount) AS total",
    )
    .await;
    apply(
        &trellis,
        "TRANSFORM p_copy FROM public.p SELECT name AS name",
    )
    .await;
    bring_live_all(&mut raw, &db.pool).await;
    assert_eq!(capture_triggers_on(&raw, "public.p").await, 5);

    apply(&trellis, "PAUSE TRANSFORM p_copy").await;
    capture_pass(&mut raw, &db.pool).await;
    assert_eq!(
        capture_triggers_on(&raw, "public.p").await,
        5,
        "the live JOIN reads public.p"
    );
    assert_eq!(capture_triggers_on(&raw, "public.c").await, 5);

    apply(&trellis, "PAUSE TRANSFORM c_named").await;
    capture_pass(&mut raw, &db.pool).await;
    assert_eq!(capture_triggers_on(&raw, "public.p").await, 0);
    assert_eq!(capture_triggers_on(&raw, "public.c").await, 0);

    raw.batch_execute("update public.p set name = 'renamed' where id = 2")
        .await
        .expect("a write with no capture");
    apply(&trellis, "RESUME TRANSFORM c_named").await;
    capture_pass(&mut raw, &db.pool).await;
    assert_eq!(capture_triggers_on(&raw, "public.p").await, 5);
    assert_eq!(capture_triggers_on(&raw, "public.c").await, 5);
    bring_live_all_but(&mut raw, &db.pool, "p_copy").await;
    assert_converged(&trellis, "c_named").await;
}

/// A table whose reader is paused because it was attached under a captured
/// root carries the root's triggers, which the root's live reader needs:
/// the pass leaves them, and the root's reader stays live and sees the
/// writes routed to that leaf.
#[tokio::test]
async fn a_leaf_whose_own_reader_is_paused_keeps_its_roots_capture() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut raw = connect(db.dsn()).await;
    raw.batch_execute(
        "create table public.pr (id int primary key, b int) partition by range (id); \
         create table public.pr_1 partition of public.pr for values from (0) to (100); \
         insert into public.pr select i, i from generate_series(1, 20) i; \
         create table public.x (id int primary key, b int); \
         insert into public.x select i, i from generate_series(100, 120) i;",
    )
    .await
    .expect("seed");
    let trellis = definer(db.dsn()).await;
    apply(
        &trellis,
        "TRANSFORM pr_sums FROM public.pr GROUP BY id WITHOUT SOURCE INDEX \
         SELECT id AS id, SUM(b) AS total",
    )
    .await;
    apply(&trellis, "TRANSFORM x_copy FROM public.x SELECT b AS b").await;
    bring_live_all(&mut raw, &db.pool).await;

    raw.batch_execute(
        "alter table public.pr attach partition public.x for values from (100) to (200)",
    )
    .await
    .expect("attach x under the captured root");
    for pass in 0..3 {
        let outcome = capture_pass(&mut raw, &db.pool).await;
        assert!(outcome.failed.is_empty(), "{outcome:?}");
        assert_eq!(
            capture_triggers_on(&raw, "public.x").await,
            5,
            "pass {pass}: the root's triggers stay on the leaf"
        );
        let statuses = statuses(&raw).await;
        assert_eq!(statuses["x_copy"], TransformStatus::Paused, "{statuses:?}");
        assert_eq!(statuses["pr_sums"], TransformStatus::Live, "{statuses:?}");
        if pass == 1 {
            raw.batch_execute(
                "insert into public.pr values (150, 150); \
                 update public.pr set b = b + 1000 where id = 105; \
                 delete from public.pr where id = 106",
            )
            .await
            .expect("writes routed to the leaf");
        }
    }
    bring_live_all_but(&mut raw, &db.pool, "x_copy").await;
    assert_converged(&trellis, "pr_sums").await;
}
