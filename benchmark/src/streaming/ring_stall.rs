//! A ring-slot lock under load: what a `pg_dump` costs the drain.
//!
//! A single-hop 1-1 chain takes paced load. After `pre` seconds a session
//! takes `ACCESS SHARE` on every ring slot for `stall` seconds, as a logical
//! dump of Trellis's schema does. Retire can't truncate, so rotation defers
//! and the active slot grows; seals and claims go on. With `long_tx`, a write
//! transaction on the source (a ring writer) stays open across the middle half
//! of the stall.
//!
//! A sampler records, every 500 ms: backlog (committed source rows minus rows
//! applied at the terminal), ring bytes, and the engine's
//! `trellis_ring_oldest_undrained_age_seconds` and
//! `trellis_ring_reclaim_age_seconds` gauges. The result line reports
//! `backlog_recovered_secs` (release until the backlog first falls to its
//! pre-stall peak), `release_to_converged_secs` (release until every issued
//! row is applied, so never less than `post`, the load that runs on after
//! release), the peak backlog and gauges during the stall, and a trace.
//!
//! The engine sets the undrained-age gauge in the pass that has just sealed,
//! so it reads near 0 whenever the drain keeps up within a pass.
//!
//! What a held slot stops: `docs/staging-and-claiming/06-cleanup-and-reclaim.md#retiring-a-batch`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use testkit::TestCluster;
use trellis::dev::config::DEFAULT_SCHEMA;

use crate::scenario::connect_raw;
use crate::streaming::chain::{
    check_chain_oracle, create_chain_source_table, install_chain_hops, wait_for_chain_live, warm_up,
};
use crate::streaming::load::{Pace, ParallelLoad, run_parallel_load};
use crate::streaming::scrape::{CHANGES_APPLIED_METRIC, counter_value, scrape};
use crate::streaming::tuning::EngineTuning;
use crate::streaming::write_tax::ring_tables;

const UNDRAINED_AGE_METRIC: &str = "trellis_ring_oldest_undrained_age_seconds";
const RECLAIM_AGE_METRIC: &str = "trellis_ring_reclaim_age_seconds";

#[derive(Debug, Clone, Copy)]
pub struct RingStall {
    pub rate: f64,
    pub rows_per_commit: usize,
    pub connections: usize,
    pub pre: Duration,
    pub stall: Duration,
    pub post: Duration,
    pub grace: Duration,
    pub long_tx: bool,
}

/// The largest sample of an unlabelled-by-transform gauge, `0` if absent.
fn gauge_max(rendered: &str, metric: &str) -> f64 {
    rendered
        .lines()
        .filter(|l| {
            l.strip_prefix(metric)
                .is_some_and(|rest| rest.starts_with('{') || rest.starts_with(' '))
        })
        .filter_map(|l| l.rsplit(' ').next()?.parse::<f64>().ok())
        .fold(0.0, f64::max)
}

struct Sample {
    t: f64,
    backlog: i64,
    ring_mb: i64,
    undrained_age: f64,
    reclaim_age: f64,
}

pub async fn run(cfg: RingStall, tuning: &EngineTuning) -> String {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = connect_raw(db.dsn()).await;
    let source = create_chain_source_table(&raw, "rst").await;
    let client = trellis::Client::start(db.dsn(), tuning.client_options()).expect("client start");
    let chain = install_chain_hops(&db.pool, &source, 1).await;
    wait_for_chain_live(&raw, &chain, Duration::from_secs(60)).await;
    warm_up(&raw, &chain, Duration::from_secs(60)).await;
    let tables = ring_tables(&raw).await;
    let terminal = chain.terminal().to_string();
    let base = counter_value(&scrape(), CHANGES_APPLIED_METRIC, &terminal);
    let load_cfg = ParallelLoad {
        connections: cfg.connections,
        rows_per_commit: cfg.rows_per_commit,
        duration: cfg.pre + cfg.stall + cfg.post,
        groups: None,
        pace: Pace::RowsPerSec(cfg.rate),
    };
    let start = Instant::now();
    let dsn = db.dsn().to_string();
    let src = chain.source.clone();
    let load = tokio::spawn(async move { run_parallel_load(&dsn, &src, 1, &load_cfg).await });

    let done = Arc::new(AtomicBool::new(false));
    let sampler = {
        let dsn = db.dsn().to_string();
        let src = chain.source.clone();
        let terminal = terminal.clone();
        let sizes = tables
            .iter()
            .map(|t| format!("pg_total_relation_size('{DEFAULT_SCHEMA}.{t}')"))
            .collect::<Vec<_>>()
            .join(" + ");
        let done = done.clone();
        tokio::spawn(async move {
            let raw = connect_raw(&dsn).await;
            let mut samples = Vec::new();
            while !done.load(Ordering::Relaxed) {
                let row = raw
                    .query_one(
                        &format!(
                            "select coalesce((select max(id) from public.{src}), 0), ({sizes})::bigint"
                        ),
                        &[],
                    )
                    .await
                    .expect("sample");
                let committed: i64 = row.get(0);
                let ring: i64 = row.get(1);
                let rendered = scrape();
                let applied = counter_value(&rendered, CHANGES_APPLIED_METRIC, &terminal)
                    .saturating_sub(base);
                samples.push(Sample {
                    t: start.elapsed().as_secs_f64(),
                    backlog: committed - applied as i64,
                    ring_mb: ring >> 20,
                    undrained_age: gauge_max(&rendered, UNDRAINED_AGE_METRIC),
                    reclaim_age: gauge_max(&rendered, RECLAIM_AGE_METRIC),
                });
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            samples
        })
    };

    tokio::time::sleep(cfg.pre).await;
    let holder = connect_raw(db.dsn()).await;
    let list = tables
        .iter()
        .map(|t| format!("{DEFAULT_SCHEMA}.{t}"))
        .collect::<Vec<_>>()
        .join(", ");
    holder
        .batch_execute(&format!("begin; lock table {list} in access share mode"))
        .await
        .expect("hold the ring");
    let stall_at = start.elapsed().as_secs_f64();
    // Negative ids stay clear of the load's ids; the oracle compares whole tables.
    let long_rows: i64 = 200;
    if cfg.long_tx {
        let long_tx = connect_raw(db.dsn()).await;
        tokio::time::sleep(cfg.stall / 4).await;
        long_tx
            .batch_execute(&format!(
                "begin; insert into public.{} (id, val) select -1000 - g, g from generate_series(1, {}) g",
                chain.source,
                long_rows / 2
            ))
            .await
            .expect("long tx first write");
        tokio::time::sleep(cfg.stall / 2).await;
        long_tx
            .batch_execute(&format!(
                "insert into public.{} (id, val) select -2000 - g, g from generate_series(1, {}) g; commit",
                chain.source,
                long_rows / 2
            ))
            .await
            .expect("long tx second write");
        tokio::time::sleep(cfg.stall / 4).await;
    } else {
        tokio::time::sleep(cfg.stall).await;
    }
    holder.batch_execute("commit").await.unwrap();
    let release = start.elapsed().as_secs_f64();

    let load = load.await.expect("load");
    let expected = load.rows_issued as i64 + if cfg.long_tx { long_rows } else { 0 };
    let deadline = Instant::now() + cfg.grace;
    let converged = loop {
        let applied =
            counter_value(&scrape(), CHANGES_APPLIED_METRIC, &terminal).saturating_sub(base) as i64;
        if applied >= expected {
            break true;
        }
        if Instant::now() > deadline {
            break false;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    };
    let converged_at = start.elapsed().as_secs_f64();
    done.store(true, Ordering::Relaxed);
    let samples = sampler.await.expect("sampler");
    let oracle = check_chain_oracle(&raw, &chain).await;
    client.shutdown().await.expect("client shutdown");

    let during = || {
        samples
            .iter()
            .filter(|s| s.t >= stall_at + 5.0 && s.t <= release)
    };
    let peak = |f: fn(&Sample) -> f64| during().map(f).fold(0.0, f64::max);
    let steady_backlog = samples
        .iter()
        .filter(|s| s.t >= 5.0 && s.t < stall_at)
        .map(|s| s.backlog)
        .max()
        .unwrap_or(0);
    let recovered = samples
        .iter()
        .find(|s| s.t >= release && s.backlog <= steady_backlog)
        .map_or("null".to_string(), |s| format!("{:.1}", s.t - release));
    let trace: Vec<String> = samples
        .iter()
        .step_by(20)
        .map(|s| {
            format!(
                "[{:.0}, {}, {}, {:.1}, {:.1}]",
                s.t, s.backlog, s.ring_mb, s.undrained_age, s.reclaim_age
            )
        })
        .collect();
    format!(
        "{{\"scenario\": \"ring-stall\", \"long_tx\": {}, \"rate\": {}, \"rows_per_commit\": {}, \
         \"connections\": {}, \"pre_secs\": {}, \"stall_secs\": {}, \"post_secs\": {}, \
         \"rows_issued\": {}, \"achieved_rows_per_sec\": {:.0}, \"stall_at_secs\": {:.1}, \
         \"release_at_secs\": {:.1}, \"backlog_recovered_secs\": {}, \
         \"release_to_converged_secs\": {:.1}, \"converged\": {}, \
         \"stall_peak_backlog_rows\": {:.0}, \"stall_peak_undrained_age_secs\": {:.1}, \
         \"stall_peak_reclaim_age_secs\": {:.1}, \"peak_ring_mb\": {}, \"oracle_ok\": {}, \
         \"terminal_rows\": {}, \"source_rows\": {}, \
         \"trace_t_backlog_ringmb_undrainedage_reclaimage\": [{}]}}",
        cfg.long_tx,
        cfg.rate,
        cfg.rows_per_commit,
        cfg.connections,
        cfg.pre.as_secs(),
        cfg.stall.as_secs(),
        cfg.post.as_secs(),
        load.rows_issued,
        load.achieved_rows_per_sec(),
        stall_at,
        release,
        recovered,
        converged_at - release,
        converged,
        peak(|s| s.backlog as f64),
        peak(|s| s.undrained_age),
        peak(|s| s.reclaim_age),
        samples.iter().map(|s| s.ring_mb).max().unwrap_or(0),
        oracle.ok(),
        oracle.terminal_rows,
        oracle.source_rows,
        trace.join(", "),
    )
}
