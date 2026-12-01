//! `trellis rollback` and `trellis uninstall`, spawned against a database on
//! a [`TestCluster`]: without `--yes` and without a terminal they print the
//! plan and change nothing; with it they run, and `migrate` restores what
//! `rollback` queued.

use std::process::{Command, Output, Stdio};

use testkit::TestCluster;

fn trellis(args: &[&str], dsn: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_trellis"))
        .args(args)
        .args(["--database-url", dsn])
        .stdin(Stdio::null())
        .output()
        .expect("spawn trellis")
}

fn ok(output: &Output) -> String {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

#[tokio::test]
async fn rollback_asks_then_queues_and_migrate_restores() {
    let cluster = TestCluster::start();
    let db = cluster.create_empty_database().await;
    let (client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
        .await
        .expect("connect");
    tokio::spawn(connection);
    client
        .batch_execute("create table public.orders (id bigint primary key, g bigint)")
        .await
        .expect("source");
    ok(&trellis(&["migrate"], db.dsn()));
    ok(&trellis(
        &[
            "apply",
            "TRANSFORM tot FROM orders GROUP BY g WITHOUT SOURCE INDEX SELECT g AS g, COUNT(*) AS n",
        ],
        db.dsn(),
    ));
    let queued = "select to_regclass('trellis.restore_queue') is not null";

    let refused = trellis(&["rollback", "--to", "0.2.0"], db.dsn());
    assert!(!refused.status.success());
    let plan = String::from_utf8_lossy(&refused.stdout);
    assert!(plan.contains("Empties the targets"), "{plan}");
    assert!(plan.contains("public.tot"), "{plan}");
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(stderr.contains("--yes"), "{stderr}");
    let row = client.query_one(queued, &[]).await.expect("query");
    assert!(!row.get::<_, bool>(0), "nothing changed");

    let out = ok(&trellis(&["rollback", "--yes"], db.dsn()));
    assert!(out.contains("rolled back: 1 definitions queued"), "{out}");
    let row = client.query_one(queued, &[]).await.expect("query");
    assert!(row.get::<_, bool>(0));

    ok(&trellis(&["migrate"], db.dsn()));
    let restored: i64 = client
        .query_one("select count(*) from trellis.transform_definitions", &[])
        .await
        .expect("query")
        .get(0);
    assert_eq!(restored, 1);

    let out = ok(&trellis(&["uninstall", "--yes"], db.dsn()));
    assert!(out.ends_with("uninstalled\n"), "{out}");
    let gone: bool = client
        .query_one(
            "select to_regnamespace('trellis') is null and to_regclass('public.tot') is null",
            &[],
        )
        .await
        .expect("query")
        .get(0);
    assert!(gone);
}
