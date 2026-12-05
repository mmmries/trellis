//! Concurrent defines that would close a table cycle between them never
//! all commit: each locks its tables' `schema_nodes` rows before its cycle
//! check, so two defines sharing a table run one after the other or
//! deadlock, and a target another definition already reads is refused.
//!
//! The defines race freely. Whichever way the race goes, at least one is
//! refused and the stored graph has no cycle, so nothing here waits or
//! polls.

use testkit::TestCluster;
use tokio_postgres::Client;
use trellis::{Config, Trellis, TrellisOptions};

async fn raw(dsn: &str) -> Client {
    let (client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
        .await
        .expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
        .batch_execute(&format!(
            "set search_path to {}, public",
            trellis::config::DEFAULT_SCHEMA
        ))
        .await
        .expect("search_path");
    client
}

async fn handle(db: &testkit::TestDatabase) -> Trellis {
    Trellis::connect(
        Config::from_dsn(db.dsn().to_string()).expect("config"),
        TrellisOptions::default(),
    )
    .await
    .expect("connect")
}

/// Defines `t1 -> t2 -> ... -> tn -> t1` with one concurrent define per
/// edge, each adopting its (empty, existing) target.
async fn define_ring(n: usize) {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let ctl = raw(db.dsn()).await;
    for i in 0..n {
        ctl.batch_execute(&format!(
            "create table public.t{i} (id bigint, v numeric, primary key (id))"
        ))
        .await
        .expect("a ring table");
    }
    let mut defines = Vec::new();
    for i in 0..n {
        let trellis = handle(&db).await;
        let statement = format!(
            "TRANSFORM t{} ADOPT EXISTING TABLE FROM t{i} SELECT v AS v",
            (i + 1) % n
        );
        defines.push(tokio::spawn(async move {
            trellis.apply(&statement).await.map(|_| ())
        }));
    }
    let mut defined = 0;
    for define in defines {
        match define.await.expect("the define's task") {
            Ok(()) => defined += 1,
            Err(err) => eprintln!("refused: {}", err.to_string().lines().next().unwrap_or("")),
        }
    }
    eprintln!("defined {defined} of {n}");
    assert!(defined < n, "every define of the ring committed");
    let edges: i64 = ctl
        .query_one("select count(*) from schema_edges", &[])
        .await
        .expect("count the edges")
        .get(0);
    assert_eq!(edges, defined as i64, "one edge per committed define");
    assert!(edges < n as i64, "the stored graph holds the whole ring");
}

#[tokio::test]
async fn two_concurrent_defines_never_close_a_cycle() {
    define_ring(2).await;
}

#[tokio::test]
async fn three_concurrent_defines_never_close_a_cycle() {
    define_ring(3).await;
}
