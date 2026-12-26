//! A drain thread that keeps winning segments still gives build work a turn
//! (docs/staging-and-claiming/builds.md#build-turns).
//!
//! The ring is loaded with a few hundred sealed one-row segments before the
//! one drain thread starts, and `drain_batch_cap: 1` makes each pass drain
//! one of them, so every pass until the ring is empty drains something. An
//! aggregate's build is waiting meanwhile: its plan job is its whole build,
//! and plan jobs aren't held back by the ring's backlog bound. It must go
//! live while segments are still undrained. A loop that took build work only
//! on a pass that drained nothing would build it only after the last one.
//!
//! No staging worker runs alongside, so nothing seals more and the backlog
//! only shrinks: the wait below ends when the definition is live or the ring
//! is empty, whichever comes first, not on a timeout.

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
