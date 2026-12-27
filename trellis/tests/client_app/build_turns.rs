//! A drain thread that keeps winning segments still gives build work a turn,
//! and each turn serves fan-out and Re-derive both
//! (docs/staging-and-claiming/builds.md#build-turns).
//!
//! - An aggregate's plan job (not gated by the ring's backlog bound) runs
//!   while the thread drains a ring of one-row segments, one per pass
//!   (`drain_batch_cap: 1`).
//! - A 1-1 `JOIN`'s Re-derive chunks (gated by the bound) run while the
//!   thread drains a ring of truncating segments, one per pass, with the
//!   backlog under the bound.
//! - A fan-out backlog doesn't hold back a Re-derive build.
//!
//! No staging worker runs alongside, so nothing seals more and the backlog
//! only shrinks: each wait ends when the definition is live or the backlog
//! is gone, whichever comes first, not on a timeout. A loop that took build
//! work only on a pass that drained nothing, or ran Re-derive only once the
//! fan-out ran out, would go live only after that.

use crate::support::pipeline;

use std::time::Duration;

use testkit::TestCluster;
use trellis::{Config, TransformStatus};

/// Sealed one-row segments loaded before the drain thread starts. Draining
/// them takes well over a build turn's period on any runner.
const SEGMENTS: usize = 300;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_build_goes_live_while_the_drain_thread_keeps_draining() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut raw = pipeline::connect(db.dsn()).await;
    raw.batch_execute(
        "create table public.noise (id serial primary key, v integer); \
         create table public.items (id integer primary key, grp integer, v integer); \
         create index on public.items (grp); \
         insert into public.items select i, i % 10, i from generate_series(1, 200) i",
    )
    .await
    .expect("sources");

    let definer = pipeline::definer(db.dsn()).await;
    let pool = trellis::pool::Pool::new(&Config::from_dsn(db.dsn().to_string()).expect("dsn"))
        .expect("pool");
    definer
        .apply("TRANSFORM noise_copy FROM noise SELECT v AS v")
        .await
        .expect("define noise_copy");
    pipeline::bring_live(&mut raw, &pool, &["noise_copy"]).await;
    definer
        .apply("TRANSFORM item_totals FROM items GROUP BY grp SELECT grp AS grp, SUM(v) AS total")
        .await
        .expect("define item_totals");
    // Capture for `items` and the build's start, with its plan job queued.
    pipeline::reconcile_pass(&mut raw, &pool).await;
    assert_eq!(
        pipeline::status(&raw, "item_totals").await,
        TransformStatus::Backfilling
    );
    definer.shutdown().await.expect("shut the definer down");

    for i in 0..SEGMENTS {
        raw.execute("insert into public.noise (v) values ($1)", &[&(i as i32)])
            .await
            .expect("write noise");
        pipeline::seal(&mut raw).await;
    }

    let options = trellis::ClientOptions {
        staging_worker: false,
        application_threads: 1,
        drain_batch_cap: 1,
        ..Default::default()
    };
    let dsn = db.dsn().to_string();
    let client = tokio::task::spawn_blocking(move || {
        trellis::Client::start(dsn, options).expect("start the drain thread")
    })
    .await
    .expect("join");

    // One snapshot for both answers, so "live" is read against the ring as
    // it was at that instant.
    let (live, undrained) = loop {
        let row = raw
            .query_one(
                "select (select status from transform_definitions \
                         where split_part(target_table, '.', 2) = 'item_totals') = 'live', \
                        (select count(*) from segments \
                         where state in ('sealed', 'draining') \
                           and drained_mask <> ((1::bigint << bucket_count) - 1))",
                &[],
            )
            .await
            .expect("read status and ring");
        let (live, undrained): (bool, i64) = (row.get(0), row.get(1));
        if live || undrained == 0 {
            break (live, undrained);
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    client.shutdown().await.expect("shutdown");

    assert!(
        live && undrained > 0,
        "item_totals must go live while the drain thread still has segments to drain \
         (live: {live}, undrained segments: {undrained})"
    );
}

/// `a` rows on the one join key whose `b` row changes: with a one-row
/// fan-out chunk, that many chunks to run.
const FAN_OUT_ROWS: i32 = 300;

/// A turn serves both kinds of build work: a 1-1 `JOIN`'s fan-out backlog
/// doesn't hold back a Re-derive build until the backlog runs out. The ring
/// is empty and nothing writes, so the markers only shrink: the wait ends
/// when the aggregate is live or the last marker is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fan_out_backlog_does_not_hold_back_a_build() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut raw = pipeline::connect(db.dsn()).await;
    raw.batch_execute(&format!(
        "create table public.a (id integer primary key, k integer, x integer); \
         create table public.b (id integer primary key, k integer, w integer); \
         create unique index on public.b (k); \
         create index on public.a (k); \
         insert into public.a select i, 10, i from generate_series(1, {FAN_OUT_ROWS}) i; \
         insert into public.b values (1, 10, 100); \
         create table public.items (id integer primary key, grp integer, v integer); \
         create index on public.items (grp); \
         insert into public.items select i, i % 10, i from generate_series(1, 200) i"
    ))
    .await
    .expect("sources");

    let definer = pipeline::definer(db.dsn()).await;
    let pool = trellis::pool::Pool::new(&Config::from_dsn(db.dsn().to_string()).expect("dsn"))
        .expect("pool");
    definer
        .apply(
            "TRANSFORM ab FROM public.a LEFT JOIN public.b ON a.k = b.k \
             SELECT a.x + COALESCE(b.w, 0) AS total",
        )
        .await
        .expect("define ab");
    pipeline::bring_live(&mut raw, &pool, &["ab"]).await;
    trellis::dev::defs::set_one_to_one_join_fan_out_chunk_rows_in(db.name(), 1);
    raw.batch_execute("update public.b set w = 900 where id = 1")
        .await
        .expect("change b");
    let batch = pipeline::seal(&mut raw).await;
    pipeline::drain(&pool, batch, "test").await;
    let markers = "select count(*) from join1_fan_out";
    let pending: i64 = raw.query_one(markers, &[]).await.expect("markers").get(0);
    assert_eq!(pending, 1, "the b change leaves its key to fan-out chunks");

    definer
        .apply("TRANSFORM item_totals FROM items GROUP BY grp SELECT grp AS grp, SUM(v) AS total")
        .await
        .expect("define item_totals");
    pipeline::reconcile_pass(&mut raw, &pool).await;
    assert_eq!(
        pipeline::status(&raw, "item_totals").await,
        TransformStatus::Backfilling
    );
    definer.shutdown().await.expect("shut the definer down");

    let options = trellis::ClientOptions {
        staging_worker: false,
        application_threads: 1,
        ..Default::default()
    };
    let dsn = db.dsn().to_string();
    let client = tokio::task::spawn_blocking(move || {
        trellis::Client::start(dsn, options).expect("start the drain thread")
    })
    .await
    .expect("join");

    let (live, pending) = loop {
        let row = raw
            .query_one(
                "select (select status from transform_definitions \
                         where split_part(target_table, '.', 2) = 'item_totals') = 'live', \
                        (select count(*) from join1_fan_out)",
                &[],
            )
            .await
            .expect("read status and markers");
        let (live, pending): (bool, i64) = (row.get(0), row.get(1));
        if live || pending == 0 {
            break (live, pending);
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    client.shutdown().await.expect("shutdown");

    assert!(
        live && pending > 0,
        "item_totals must go live while the fan-out still has chunks to run \
         (live: {live}, markers: {pending})"
    );
}

/// Sealed segments of one `TRUNCATE` each: a truncating segment drains alone,
/// so each takes a pass of its own while the ring's row backlog stays far
/// under its bound.
const TRUNCATES: usize = 600;

/// A 1-1 `JOIN`'s Re-derive build runs its chunks, which the ring's backlog
/// bound gates, in the turns of a drain thread that keeps draining. The ring
/// holds only truncating segments, each drained in a pass of its own, so
/// every pass drains while the backlog stays under the bound. As above, the
/// wait ends when the join is live or the ring is empty. Live means every
/// chunk ran: the flip finds them all done.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_join_builds_its_chunks_while_the_drain_thread_keeps_draining() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut raw = pipeline::connect(db.dsn()).await;
    raw.batch_execute(
        "create table public.noise (id serial primary key, v integer); \
         create table public.a (id integer primary key, k integer, x integer); \
         create table public.b (id integer primary key, k integer, w integer); \
         create unique index on public.b (k); \
         create index on public.a (k); \
         insert into public.a select i, i % 20, i from generate_series(1, 200) i; \
         insert into public.b select i, i, i * 100 from generate_series(0, 19) i",
    )
    .await
    .expect("sources");

    let definer = pipeline::definer(db.dsn()).await;
    let pool = trellis::pool::Pool::new(&Config::from_dsn(db.dsn().to_string()).expect("dsn"))
        .expect("pool");
    definer
        .apply("TRANSFORM noise_copy FROM noise SELECT v AS v")
        .await
        .expect("define noise_copy");
    pipeline::bring_live(&mut raw, &pool, &["noise_copy"]).await;
    definer
        .apply(
            "TRANSFORM ab FROM public.a LEFT JOIN public.b ON a.k = b.k \
             SELECT a.x + COALESCE(b.w, 0) AS total",
        )
        .await
        .expect("define ab");
    pipeline::reconcile_pass(&mut raw, &pool).await;
    assert_eq!(
        pipeline::status(&raw, "ab").await,
        TransformStatus::Backfilling
    );
    definer.shutdown().await.expect("shut the definer down");

    for _ in 0..TRUNCATES {
        raw.batch_execute("truncate public.noise")
            .await
            .expect("truncate noise");
        pipeline::seal(&mut raw).await;
    }

    let options = trellis::ClientOptions {
        staging_worker: false,
        application_threads: 1,
        // Several chunks over `a`'s 200 rows.
        build_chunk_rows: 50,
        ..Default::default()
    };
    let dsn = db.dsn().to_string();
    let client = tokio::task::spawn_blocking(move || {
        trellis::Client::start(dsn, options).expect("start the drain thread")
    })
    .await
    .expect("join");

    let (live, undrained) = loop {
        let row = raw
            .query_one(
                "select (select status from transform_definitions \
                         where split_part(target_table, '.', 2) = 'ab') = 'live', \
                        (select count(*) from segments \
                         where state in ('sealed', 'draining') \
                           and drained_mask <> ((1::bigint << bucket_count) - 1))",
                &[],
            )
            .await
            .expect("read status and ring");
        let (live, undrained): (bool, i64) = (row.get(0), row.get(1));
        if live || undrained == 0 {
            break (live, undrained);
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    client.shutdown().await.expect("shutdown");

    assert!(
        live && undrained > 0,
        "ab must go live while the drain thread still has segments to drain \
         (live: {live}, undrained segments: {undrained})"
    );
}
