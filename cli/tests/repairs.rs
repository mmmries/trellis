//! `trellis self-check`, `backfill` and `detect-disruptions`, spawned against
//! a database on a [`TestCluster`] while a `trellis run` process stages and
//! drains it: the repairs an operator with only the CLI runs.

use std::process::{Child, Command, Output, Stdio};
use std::time::Duration;

use testkit::{TestCluster, wait_until};

fn trellis(args: &[&str], dsn: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_trellis"))
        .args(args)
        .args(["--database-url", dsn])
        .stdin(Stdio::null())
        .output()
        .expect("spawn trellis")
}

fn out(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn ok(output: &Output) -> String {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    out(output)
}

/// Kills and reaps the child on drop.
struct KillOnDrop(Child);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn the_repairs_run_from_the_cli() {
    let cluster = TestCluster::start();
    let db = cluster.create_empty_database().await;
    let (client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
        .await
        .expect("connect");
    tokio::spawn(connection);
    client
        .batch_execute(
            "create table public.orders (id bigint primary key, g bigint); \
             insert into public.orders select i, i % 3 from generate_series(1, 30) i",
        )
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
    // With no Trellis process running, `status` reads the ring from the
    // database: a line before the quarantined rows, and a warning under a
    // bound below its size.
    let idle = ok(&trellis(&["status", "--ring-warn-bytes", "1"], db.dsn()));
    let ring = idle.find("\nRing: ").expect(&idle);
    assert!(
        ring < idle.find("Quarantined source rows").expect(&idle),
        "{idle}"
    );
    assert!(
        idle.contains("(ring_warn_bytes 1 bytes): no change has waited 5 minutes"),
        "{idle}"
    );
    let _run = KillOnDrop(
        Command::new(env!("CARGO_BIN_EXE_trellis"))
            .args(["run", "--drain-threads", "1", "--database-url", db.dsn()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .expect("spawn trellis run"),
    );
    let dsn = db.dsn().to_string();
    wait_until("tot is live", Duration::from_secs(60), async || {
        out(&trellis(&["status"], &dsn)).contains("status=live")
    })
    .await;

    // With a worker running: the same line, no warning at the default bound.
    let running = ok(&trellis(&["status"], db.dsn()));
    assert!(running.contains("\nRing: "), "{running}");
    assert!(!running.contains("warning: ring"), "{running}");

    // A converged target exits 0 and says so; the ring's warning follows
    // the report.
    let converged = ok(&trellis(
        &["self-check", "--strict", "--ring-warn-bytes", "1"],
        db.dsn(),
    ));
    assert!(converged.contains("tot: converged"), "{converged}");
    assert!(converged.contains("  warning: ring is "), "{converged}");

    // A tampered row is a divergence: exit 2, and the row is named.
    client
        .batch_execute("update public.tot set n = 99 where g = 0")
        .await
        .expect("tamper");
    let diverged = trellis(&["self-check", "--strict", "public.tot"], db.dsn());
    assert_eq!(diverged.status.code(), Some(2), "{}", out(&diverged));
    assert!(
        out(&diverged).contains("tot: diverged"),
        "{}",
        out(&diverged)
    );
    assert!(
        out(&diverged).contains("persisted=\"99\""),
        "{}",
        out(&diverged)
    );

    // `backfill` repairs it: rebuild, then the check converges again.
    let queued = ok(&trellis(&["backfill", "public.orders"], db.dsn()));
    assert!(queued.contains("public.orders"), "{queued}");
    wait_until("tot is rebuilt", Duration::from_secs(60), async || {
        let status = out(&trellis(&["status"], &dsn));
        status.contains("status=live")
            && client
                .query_one("select n from public.tot where g = 0", &[])
                .await
                .map(|row| row.get::<_, i64>(0) == 10)
                .unwrap_or(false)
    })
    .await;
    let repaired = ok(&trellis(&["self-check", "--strict"], db.dsn()));
    assert!(repaired.contains("tot: converged"), "{repaired}");

    // A table no definition reads, and an unknown target, are errors.
    assert!(
        !trellis(&["backfill", "public.nothing"], db.dsn())
            .status
            .success()
    );
    assert_eq!(
        trellis(&["self-check", "nosuch"], db.dsn()).status.code(),
        Some(1)
    );
    // The first error stops the rest and names what was already queued.
    let partial = trellis(&["backfill", "public.orders", "public.nothing"], db.dsn());
    let stderr = String::from_utf8_lossy(&partial.stderr);
    assert!(!partial.status.success());
    assert!(
        stderr.contains("public.nothing") && stderr.contains("already queued: public.orders"),
        "{stderr}"
    );

    // `detect-disruptions` finds nothing, then a disabled trigger.
    let none = ok(&trellis(&["detect-disruptions"], db.dsn()));
    assert!(none.contains("no capture disruption found"), "{none}");
    client
        .batch_execute("alter table public.orders disable trigger all")
        .await
        .expect("disrupt");
    let found = ok(&trellis(&["detect-disruptions"], db.dsn()));
    assert!(found.contains("public.orders"), "{found}");
}
