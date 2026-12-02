//! A source gone from its recorded name (renamed away, moved to another
//! schema, or a partitioned root swapped out) loses its capture triggers
//! wherever they now sit, once the pass has paused its readers: those rows
//! would never be read, and a capture that re-reads the live row by the
//! recorded name refuses the application's write. `RESUME` reinstalls once
//! the table is back.
//!
//! The capture pass is called directly. Nothing polls for convergence.

use std::time::Duration;

use testkit::TestCluster;
use tokio_postgres::Client;
use trellis::Trellis;
use trellis::capture::install::LockingOperation;
use trellis::defs::TransformStatus;
use trellis::staging::self_check::CheckPageExt;

use crate::support::pipeline;

use pipeline::{bring_live_all, capture_pass, capture_pass_within, connect, definer, statuses};

async fn count(raw: &Client, sql: &str) -> i64 {
    raw.query_one(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .get(0)
}

/// How many Trellis capture triggers `rel` and every table under it carry.
async fn capture_triggers_on(raw: &Client, rel: &str) -> i64 {
    count(
        raw,
        &format!(
            "select count(*) from pg_trigger t \
             where t.tgname like 'trellis_capture_%' and not t.tgisinternal \
               and (t.tgrelid = '{rel}'::regclass \
                    or t.tgrelid in (select relid from pg_partition_tree('{rel}'::regclass)))"
        ),
    )
    .await
}

/// A plain source with an application trigger: an update of row 10 updates
/// row 11 too, in a nested statement, whose capture re-reads the live row
/// by the table's recorded name.
async fn plain_source(raw: &Client, trellis: &Trellis, id: &str) {
    let t = format!("t_{id}");
    raw.batch_execute(&format!(
        "create table public.{t} (id int primary key, g int not null, b int); \
         insert into public.{t} select i, i % 3, i from generate_series(1, 30) i; \
         create function public.nested_{id}() returns trigger language plpgsql as $f$ \
             begin execute format('update %s set b = b + 1 where id = $1', tg_relid::regclass) \
                 using new.id + 1; return null; end $f$; \
         create trigger app_nested after update on public.{t} for each row \
             when (pg_trigger_depth() < 1 and new.id = 10) execute function public.nested_{id}();"
    ))
    .await
    .expect("create the source");
    for text in [
        format!("TRANSFORM r_{id} FROM public.{t} SELECT b AS b"),
        format!(
            "TRANSFORM s_{id} FROM public.{t} GROUP BY g WITHOUT SOURCE INDEX SELECT g AS g, SUM(b) AS total"
        ),
    ] {
        trellis.apply(&text).await.expect(&text);
    }
}

async fn assert_paused_gone(trellis: &Trellis, id: &str) {
    for reader in ["r", "s"] {
        let target = format!("{reader}_{id}");
        let status = trellis.status(&target).await.unwrap().expect(&target);
        assert_eq!(status.status, TransformStatus::Paused, "{target}");
        let failure = status.capture_failure.expect("a reason");
        assert!(
            failure.error.contains("no longer exists")
                || failure.error.contains("not the one Trellis captured"),
            "{target}: {failure:?}"
        );
    }
}

async fn resume_and_check(
    raw: &mut Client,
    pool: &trellis::pool::Pool,
    trellis: &Trellis,
    id: &str,
) {
    for reader in ["r", "s"] {
        trellis
            .apply(&format!("RESUME TRANSFORM {reader}_{id}"))
            .await
            .unwrap_or_else(|e| panic!("resume {reader}_{id}: {e}"));
    }
    bring_live_all(raw, pool).await;
    for reader in ["r", "s"] {
        let target = format!("{reader}_{id}");
        let report = trellis
            .self_check_to_end(
                &target,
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
}

/// A plain source renamed away, or moved to another schema: one pass pauses
/// both readers and removes capture from the table under its new name, so a
/// cascading delete there succeeds. Back under its name, `RESUME` reinstalls
/// capture and rebuilds both readers.
#[tokio::test]
async fn a_plain_source_gone_from_its_name_loses_its_capture() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut raw = connect(db.dsn()).await;
    let trellis = definer(db.dsn()).await;
    let cases = [
        (
            "rn",
            "alter table public.t_rn rename to t_rn_away",
            "public.t_rn_away",
            "alter table public.t_rn_away rename to t_rn",
        ),
        (
            "ss",
            "create schema elsewhere; alter table public.t_ss set schema elsewhere",
            "elsewhere.t_ss",
            "alter table elsewhere.t_ss set schema public",
        ),
    ];
    for (id, ..) in &cases {
        plain_source(&raw, &trellis, id).await;
    }
    bring_live_all(&mut raw, &db.pool).await;
    let app = connect(db.dsn()).await;

    for (id, away, carrier, back) in &cases {
        assert_eq!(
            capture_triggers_on(&raw, &format!("public.t_{id}")).await,
            5
        );
        app.batch_execute(away).await.unwrap();
        capture_pass(&mut raw, &db.pool).await;
        assert_paused_gone(&trellis, id).await;
        assert_eq!(
            capture_triggers_on(&raw, carrier).await,
            0,
            "{id}: capture removed from {carrier}"
        );
        app.batch_execute(&format!("update {carrier} set b = b + 100 where id = 10"))
            .await
            .unwrap_or_else(|e| panic!("{id}: a write to {carrier} is refused: {e}"));
        // A second pass finds nothing left to remove.
        let outcome = capture_pass(&mut raw, &db.pool).await;
        assert!(outcome.waiting.is_empty(), "{outcome:?}");

        app.batch_execute(back).await.unwrap();
        resume_and_check(&mut raw, &db.pool, &trellis, id).await;
        assert_eq!(
            capture_triggers_on(&raw, &format!("public.t_{id}")).await,
            5
        );
    }
    for (t, s) in statuses(&raw).await {
        assert_eq!(s, TransformStatus::Live, "{t}");
    }
}

/// A two-level tree rooted at `public.<t>`.
fn tree_ddl(t: &str, rows: i32) -> String {
    format!(
        "create table public.{t} (id int not null, g int not null, b int, \
             primary key (g, id)) partition by list (g); \
         create table public.{t}_l1 partition of public.{t} for values in (0); \
         create table public.{t}_l2 partition of public.{t} for values in (1) \
             partition by hash (g); \
         create table public.{t}_l2h0 partition of public.{t}_l2 \
             for values with (modulus 2, remainder 0); \
         create table public.{t}_l2h1 partition of public.{t}_l2 \
             for values with (modulus 2, remainder 1); \
         create table public.{t}_l3 partition of public.{t} for values in (2); \
         insert into public.{t} select i, i % 3, i from generate_series(1, {rows}) i;"
    )
}

/// A partitioned root renamed away loses capture on the root and every table
/// under it. One swapped out by renames does too, and the root swapped in
/// gets none until `RESUME`.
#[tokio::test]
async fn a_partitioned_root_gone_from_its_name_loses_its_capture() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut raw = connect(db.dsn()).await;
    let trellis = definer(db.dsn()).await;
    for id in ["pr", "ps"] {
        raw.batch_execute(&tree_ddl(&format!("t_{id}"), 30))
            .await
            .expect("create the tree");
        for text in [
            format!(
                "TRANSFORM r_{id} FROM public.t_{id} GROUP BY g, b WITHOUT SOURCE INDEX SELECT g AS g, b AS b, COUNT(*) AS n"
            ),
            format!(
                "TRANSFORM s_{id} FROM public.t_{id} GROUP BY g WITHOUT SOURCE INDEX SELECT g AS g, SUM(b) AS total"
            ),
        ] {
            trellis.apply(&text).await.expect(&text);
        }
    }
    bring_live_all(&mut raw, &db.pool).await;
    let app = connect(db.dsn()).await;
    assert_eq!(capture_triggers_on(&raw, "public.t_pr").await, 6 * 5);

    // Renamed away, then back.
    app.batch_execute("alter table public.t_pr rename to t_pr_away")
        .await
        .unwrap();
    capture_pass(&mut raw, &db.pool).await;
    assert_paused_gone(&trellis, "pr").await;
    assert_eq!(capture_triggers_on(&raw, "public.t_pr_away").await, 0);
    app.batch_execute("alter table public.t_pr_away rename to t_pr")
        .await
        .unwrap();
    resume_and_check(&mut raw, &db.pool, &trellis, "pr").await;
    assert_eq!(capture_triggers_on(&raw, "public.t_pr").await, 6 * 5);

    // Swapped out by renames: neither tree carries capture until `RESUME`.
    app.batch_execute(&format!(
        "{} alter table public.t_ps rename to t_ps_old; \
         alter table public.t_ps_n rename to t_ps",
        tree_ddl("t_ps_n", 12)
    ))
    .await
    .unwrap();
    capture_pass(&mut raw, &db.pool).await;
    capture_pass(&mut raw, &db.pool).await;
    assert_paused_gone(&trellis, "ps").await;
    assert_eq!(capture_triggers_on(&raw, "public.t_ps_old").await, 0);
    assert_eq!(capture_triggers_on(&raw, "public.t_ps").await, 0);
    resume_and_check(&mut raw, &db.pool, &trellis, "ps").await;
    assert_eq!(capture_triggers_on(&raw, "public.t_ps").await, 6 * 5);
    assert_eq!(capture_triggers_on(&raw, "public.t_ps_old").await, 0);
}

/// An application transaction holding the table under its new name keeps the
/// removal waiting: the pass reports the wait, naming the holder, rather than
/// queueing behind it, and the next pass after it ends removes capture.
#[tokio::test]
async fn removing_a_gone_source_s_capture_waits_for_a_held_lock() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut raw = connect(db.dsn()).await;
    let trellis = definer(db.dsn()).await;
    plain_source(&raw, &trellis, "lk").await;
    bring_live_all(&mut raw, &db.pool).await;
    let app = connect(db.dsn()).await;

    app.batch_execute("alter table public.t_lk rename to t_lk_away")
        .await
        .unwrap();
    let holder = connect(db.dsn()).await;
    holder
        .batch_execute("begin; lock table public.t_lk_away in row exclusive mode")
        .await
        .unwrap();
    let holder_pid: i32 = holder
        .query_one("select pg_backend_pid()", &[])
        .await
        .unwrap()
        .get(0);

    let started = std::time::Instant::now();
    let outcome = capture_pass_within(&mut raw, &db.pool, Duration::from_millis(300)).await;
    // The drop waits 50 ms per attempt, never the session's lock timeout.
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "the pass queued behind the holder for {:?}",
        started.elapsed()
    );
    assert!(outcome.failed.is_empty(), "{outcome:?}");
    assert_paused_gone(&trellis, "lk").await;
    assert_eq!(outcome.waiting.len(), 1, "{outcome:?}");
    let wait = &outcome.waiting[0];
    assert_eq!(wait.table, "public.t_lk");
    assert_eq!(wait.operation, LockingOperation::Uninstall);
    assert!(
        wait.blockers
            .iter()
            .any(|b| b.pid == Some(holder_pid) && b.granted),
        "the report names the transaction holding the table: {wait}"
    );
    assert_eq!(capture_triggers_on(&raw, "public.t_lk_away").await, 5);

    holder.batch_execute("commit").await.unwrap();
    let outcome = capture_pass(&mut raw, &db.pool).await;
    assert!(outcome.waiting.is_empty(), "{outcome:?}");
    assert_eq!(capture_triggers_on(&raw, "public.t_lk_away").await, 0);
}

/// The last reader of a source renamed away is dropped: the pass uninstalls
/// it as a table nothing reads, from the table under its new name, and an
/// application transaction holding that table keeps it waiting rather than
/// queueing the pass behind it.
#[tokio::test]
async fn dropping_the_last_reader_of_a_gone_source_waits_for_a_held_lock() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut raw = connect(db.dsn()).await;
    let trellis = definer(db.dsn()).await;
    plain_source(&raw, &trellis, "dt").await;
    bring_live_all(&mut raw, &db.pool).await;
    let app = connect(db.dsn()).await;

    app.batch_execute("alter table public.t_dt rename to t_dt_away")
        .await
        .unwrap();
    for reader in ["r", "s"] {
        trellis
            .apply(&format!("PAUSE TRANSFORM {reader}_dt"))
            .await
            .unwrap_or_else(|e| panic!("pause {reader}_dt: {e}"));
        trellis
            .apply(&format!("DROP TRANSFORM {reader}_dt"))
            .await
            .unwrap_or_else(|e| panic!("drop {reader}_dt: {e}"));
    }
    let holder = connect(db.dsn()).await;
    holder
        .batch_execute("begin; lock table public.t_dt_away in row exclusive mode")
        .await
        .unwrap();

    let started = std::time::Instant::now();
    let outcome = capture_pass_within(&mut raw, &db.pool, Duration::from_millis(300)).await;
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "the pass queued behind the holder for {:?}",
        started.elapsed()
    );
    assert!(outcome.failed.is_empty(), "{outcome:?}");
    assert_eq!(outcome.waiting.len(), 1, "{outcome:?}");
    assert_eq!(outcome.waiting[0].operation, LockingOperation::Uninstall);
    assert_eq!(capture_triggers_on(&raw, "public.t_dt_away").await, 5);

    holder.batch_execute("commit").await.unwrap();
    let outcome = capture_pass(&mut raw, &db.pool).await;
    assert!(outcome.waiting.is_empty(), "{outcome:?}");
    assert_eq!(capture_triggers_on(&raw, "public.t_dt_away").await, 0);
}

/// A table renamed back while its readers are paused, before `RESUME`:
/// with nothing recorded under the name any more, the passes in between and
/// `RESUME` reinstall capture once, and the readers rebuild to the source.
#[tokio::test]
async fn a_source_renamed_back_before_resume_is_captured_again() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut raw = connect(db.dsn()).await;
    let trellis = definer(db.dsn()).await;
    plain_source(&raw, &trellis, "bk").await;
    bring_live_all(&mut raw, &db.pool).await;
    let app = connect(db.dsn()).await;

    app.batch_execute("alter table public.t_bk rename to t_bk_away")
        .await
        .unwrap();
    capture_pass(&mut raw, &db.pool).await;
    assert_eq!(capture_triggers_on(&raw, "public.t_bk_away").await, 0);
    app.batch_execute("alter table public.t_bk_away rename to t_bk")
        .await
        .unwrap();
    for _ in 0..2 {
        let outcome = capture_pass(&mut raw, &db.pool).await;
        assert!(
            outcome.waiting.is_empty() && outcome.failed.is_empty(),
            "{outcome:?}"
        );
    }
    app.batch_execute(
        "update public.t_bk set b = b + 7 where id between 5 and 12; \
         delete from public.t_bk where id = 3",
    )
    .await
    .unwrap();
    resume_and_check(&mut raw, &db.pool, &trellis, "bk").await;
    assert_eq!(capture_triggers_on(&raw, "public.t_bk").await, 5);
}

/// A plain source swapped out by renames: the table at the name pauses its
/// readers (its triggers are gone), the old table under its new name loses
/// its capture in the same pass, and the new one gets none until `RESUME`.
#[tokio::test]
async fn a_plain_source_swapped_out_by_renames_loses_its_capture() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut raw = connect(db.dsn()).await;
    let trellis = definer(db.dsn()).await;
    plain_source(&raw, &trellis, "sw").await;
    bring_live_all(&mut raw, &db.pool).await;
    let app = connect(db.dsn()).await;

    app.batch_execute(
        "create table public.t_sw_n (id int primary key, g int not null, b int); \
         insert into public.t_sw_n select id, g, b + 1 from public.t_sw; \
         alter table public.t_sw rename to t_sw_old; \
         alter table public.t_sw_n rename to t_sw",
    )
    .await
    .unwrap();
    capture_pass(&mut raw, &db.pool).await;
    for reader in ["r", "s"] {
        let status = trellis
            .status(&format!("{reader}_sw"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(status.status, TransformStatus::Paused, "{reader}_sw");
    }
    assert_eq!(capture_triggers_on(&raw, "public.t_sw_old").await, 0);
    assert_eq!(capture_triggers_on(&raw, "public.t_sw").await, 0);
    app.batch_execute("update public.t_sw_old set b = b + 1 where id = 10")
        .await
        .expect("a write to the old table");

    resume_and_check(&mut raw, &db.pool, &trellis, "sw").await;
    assert_eq!(capture_triggers_on(&raw, "public.t_sw").await, 5);
    assert_eq!(capture_triggers_on(&raw, "public.t_sw_old").await, 0);
}
