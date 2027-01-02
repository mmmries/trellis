//! Installs on a partition tree of more than [`SINGLE_TRANSACTION_TABLES`]
//! tables, which lock the root first and then one table per transaction,
//! beside a transaction that wrote straight to a leaf and is still open. One
//! that changes functions already in use waits for it, or the new reader
//! would go live without the write
//! (`docs/staging-and-claiming/01-capture-by-triggers.md#installing-widening-narrowing-and-uninstalling`).

use std::time::Duration;

use testkit::{TestCluster, TestDatabase};
use tokio::task::JoinHandle;
use tokio_postgres::Client;
use trellis::capture::install::SINGLE_TRANSACTION_TABLES;
use trellis::capture::reconcile::PassOutcome;
use trellis::staging::build::settle_builds;
use trellis::staging::interleave::{PausePoint, PauseScope, with_scope};
use trellis::{CaptureWait, TransformStatus, Trellis};

use crate::support::pipeline;

use pipeline::{bring_live_all, capture_pass_within, connect, definer, reconcile_pass, settle};

const LOCK: i64 = 1_202_576;
const LARGE: usize = SINGLE_TRANSACTION_TABLES;
/// A new leaf that a large tree's install reaches last: it goes by name.
const LAST_LEAF: usize = 999;
const SUM_B: &str = "TRANSFORM s FROM public.t GROUP BY g WITHOUT SOURCE INDEX \
     SELECT g AS g, SUM(b) AS total";
/// Reads a column `SUM_B` doesn't, so it changes the capture functions.
const SUM_C: &str = "TRANSFORM later FROM public.t GROUP BY g WITHOUT SOURCE INDEX \
     SELECT g AS g, SUM(c) AS total";
/// A write the old functions image without `c`. It names a leaf, so it takes
/// no lock on the root that an install waits for.
const WRITE_LEAF: &str = "update public.t_l1 set b = b + 1, c = c + 100";

struct Lab {
    db: TestDatabase,
    raw: Client,
    app: Client,
    trellis: Trellis,
}

impl Lab {
    /// `public.t`, partitioned by list on `g` into `leaves` leaves `t_l<g>`,
    /// with 60 rows over `g` 0 to 2, and `s` defined on it.
    async fn new(cluster: &TestCluster, leaves: usize) -> Lab {
        let db = cluster.create_isolated_database().await;
        let lab = Lab {
            raw: connect(db.dsn()).await,
            app: connect(db.dsn()).await,
            trellis: definer(db.dsn()).await,
            db,
        };
        let root = "create table public.t (id integer not null, g integer not null, \
                    b integer not null, c integer not null, primary key (g, id)) \
                    partition by list (g);"
            .to_string();
        let ddl = (0..leaves).fold(root, |ddl, leaf| ddl + &new_leaf(leaf));
        run(&lab.app, &ddl).await;
        run(
            &lab.app,
            "insert into public.t select i, i % 3, i, i from generate_series(1, 60) i",
        )
        .await;
        lab.apply(SUM_B).await;
        lab
    }

    /// [`Lab::new`] with `s` live.
    async fn live(cluster: &TestCluster, leaves: usize) -> Lab {
        let mut lab = Lab::new(cluster, leaves).await;
        bring_live_all(&mut lab.raw, &lab.db.pool).await;
        lab
    }

    async fn apply(&self, text: &str) {
        self.trellis
            .apply(text)
            .await
            .unwrap_or_else(|e| panic!("{text}: {e}"));
    }

    /// One capture pass that gives up on a lock after a few attempts.
    async fn short_pass(&mut self) -> PassOutcome {
        let outcome =
            capture_pass_within(&mut self.raw, &self.db.pool, Duration::from_millis(300)).await;
        assert!(outcome.failed.is_empty(), "{:?}", outcome.failed);
        outcome
    }

    /// A capture pass frozen between the transaction before `node`'s and
    /// `node`'s own, and the session whose lock holds it there.
    async fn pass_frozen_before(&self, node: &str) -> (Client, JoinHandle<PassOutcome>) {
        let gate = connect(self.db.dsn()).await;
        gate.execute("select pg_advisory_lock($1)", &[&LOCK])
            .await
            .expect("hold the pause");
        let scope = PauseScope::new();
        let reached = scope.arm(PausePoint::BeforeInstallLock, node, LOCK);
        let (dsn, pool) = (self.db.dsn().to_string(), self.db.pool.clone());
        let pass = tokio::spawn(with_scope(scope, async move {
            let mut client = connect(&dsn).await;
            capture_pass_within(&mut client, &pool, Duration::from_secs(20)).await
        }));
        reached
            .await
            .unwrap_or_else(|_| panic!("the pass never reached {node}"));
        (gate, pass)
    }

    /// A capture pass that dies between the transaction before `node`'s and
    /// `node`'s own.
    async fn pass_killed_before(&self, node: &str) {
        let (_gate, pass) = self.pass_frozen_before(node).await;
        pass.abort();
        assert!(pass.await.expect_err("killed").is_cancelled());
    }

    /// Whole worker passes, with the builds they start run to their end.
    async fn passes(&mut self, count: usize) {
        for _ in 0..count {
            reconcile_pass(&mut self.raw, &self.db.pool).await;
            settle(&self.db.pool, &mut self.raw).await;
            settle_builds(&self.db.pool).await;
        }
    }

    async fn text(&self, sql: &str) -> String {
        self.raw
            .query_one(sql, &[])
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e:?}"))
            .get(0)
    }

    async fn statuses(&self) -> String {
        self.text(
            "select string_agg(split_part(target_table, '.', 2) || ':' || status, ' ' \
                               order by id) from transform_definitions",
        )
        .await
    }

    /// The lock wait the status of `s`, which is live, reports.
    async fn live_wait(&self) -> Option<CaptureWait> {
        let status = self.trellis.status("s").await.expect("status");
        let status = status.expect("s is registered");
        assert_eq!(status.status, TransformStatus::Live);
        status.capture_wait
    }

    async fn assert_later_waits(&self, what: &str) {
        let statuses = self.statuses().await;
        assert!(
            statuses.ends_with("later:waiting_to_backfill"),
            "{what}: {statuses}"
        );
    }

    /// The tables that carry all five capture triggers.
    async fn captured(&self) -> i64 {
        self.raw
            .query_one(
                "select count(*) from (select tgrelid from pg_trigger \
                 where tgname like 'trellis_capture_%' group by tgrelid having count(*) = 5) n",
                &[],
            )
            .await
            .expect("count the captured tables")
            .get(0)
    }

    async fn gated(&self) -> bool {
        self.text("select count(*)::text from capture_gates where table_name = 'public.t'")
            .await
            == "1"
    }

    /// Everything an install of `t` changes, as versions: equal before and
    /// after only if it changed nothing.
    async fn capture_state(&self) -> String {
        self.text(
            "select concat_ws(' ', \
                 (select string_agg(oid || ':' || xmin, ',' order by oid) from pg_proc \
                  where proname ~ '^cap_.*_t_[0-9a-f]+$'), \
                 (select string_agg(oid || ':' || xmin, ',' order by oid) from pg_trigger \
                  where tgname like 'trellis_capture_%'), \
                 (select string_agg(r::text, ',' order by r::text) from capture_triggers r), \
                 (select string_agg(r::text, ',' order by r::text) from capture_baselines r), \
                 (select string_agg(r::text, ',') from capture_gates r))",
        )
        .await
    }

    /// Every reader live, and each target equal to its source.
    async fn assert_exact(&self, what: &str) {
        let statuses = self.statuses().await;
        assert!(
            statuses.split(' ').all(|reader| reader.ends_with(":live")),
            "{what}: {statuses}"
        );
        for (target, column) in [("s", "b"), ("later", "c")] {
            if !statuses.contains(&format!("{target}:")) {
                continue;
            }
            let wrong = self
                .text(&format!(
                    "select coalesce(string_agg(format('%s: %s, not %s', g, h.total, w.total), \
                                                '; '), '') \
                     from (select g, sum({column}) as total from public.t group by g) w \
                     full join public.{target} h using (g) \
                     where w.total is distinct from h.total"
                ))
                .await;
            assert_eq!(wrong, "", "{what}: {target}'s groups");
        }
    }

    /// `SUM_C`'s install beside `writer`'s open write on a captured leaf: it
    /// waits and changes nothing, `later` doesn't build, and once the write
    /// commits both readers get it.
    async fn later_waits_for(&mut self, writer: &Client, what: &str) {
        let pid: i32 = writer
            .query_one("select pg_backend_pid()", &[])
            .await
            .expect("the writer's pid")
            .get(0);
        let before = self.capture_state().await;
        let pass = self.short_pass().await;
        assert_eq!(pass.waiting.len(), 1, "{what}: {pass:?}");
        let blockers: Vec<Option<i32>> = pass.waiting[0].blockers.iter().map(|b| b.pid).collect();
        assert_eq!(blockers, [Some(pid)], "{what}");
        assert_eq!(self.capture_state().await, before, "{what}");

        self.passes(2).await;
        self.assert_later_waits(what).await;
        run(writer, "commit").await;
        self.passes(3).await;
        self.assert_exact(what).await;
    }
}

fn new_leaf(value: usize) -> String {
    format!("create table public.t_l{value} partition of public.t for values in ({value});")
}

async fn run(client: &Client, sql: &str) {
    client
        .batch_execute(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
}

/// A pass that adds a leaf and a new reader's column waits for a transaction
/// that wrote straight to another leaf, in a tree of any size. The live
/// reader lacks the rows written straight to the new leaf until then, and its
/// status names the transaction once the wait has lasted.
#[tokio::test]
async fn a_new_leaf_and_column_wait_for_an_open_leaf_write() {
    let cluster = TestCluster::start();
    for leaves in [3, LARGE] {
        let mut lab = Lab::live(&cluster, leaves).await;
        // Before the write: `PARTITION OF` needs the root to itself, and a
        // write to a leaf locks the root too.
        run(&lab.app, &new_leaf(leaves)).await;
        let writer = connect(lab.db.dsn()).await;
        run(&writer, &format!("begin; {WRITE_LEAF}")).await;
        lab.apply(SUM_C).await;
        let what = format!("{leaves} leaves");
        run(
            &lab.app,
            &format!("insert into public.t_l{leaves} values (900, {leaves}, 7, 7)"),
        )
        .await;
        lab.passes(1).await;
        assert_eq!(lab.live_wait().await, None, "{what}");
        run(
            &lab.raw,
            "update capture_holdups set since = since - interval '61 seconds'",
        )
        .await;
        lab.passes(1).await;
        let wait = lab.live_wait().await.expect("the live reader reports it");
        assert!(wait.blockers[0].contains(WRITE_LEAF), "{what}: {wait:?}");
        let missed = lab
            .text(&format!(
                "select count(*)::text from public.s where g = {leaves}"
            ))
            .await;
        assert_eq!(missed, "0", "{what}");
        lab.later_waits_for(&writer, &what).await;
        assert_eq!(lab.live_wait().await, None, "{what}");
    }
}

/// The same for a first install that stopped partway: the leaves it finished
/// call the functions the next pass changes for a reader defined since.
#[tokio::test]
async fn a_half_installed_tree_waits_for_an_open_leaf_write() {
    let cluster = TestCluster::start();
    let mut lab = Lab::new(&cluster, LARGE).await;
    // By name, so after the root, `t_l0`, `t_l1` and `t_l10` to `t_l19`.
    lab.pass_killed_before("public.t_l2").await;
    assert_eq!(lab.captured().await, 13);

    let writer = connect(lab.db.dsn()).await;
    run(&writer, &format!("begin; {WRITE_LEAF}")).await;
    lab.apply(SUM_C).await;
    lab.later_waits_for(&writer, "half installed").await;
}

/// A pass that stops with only a new leaf left has recorded the gate. The
/// next one only adds the leaf, which records none, and the new reader's
/// build still waits for the rows the old functions staged: whether the first
/// pass replaced those or installed capture afresh after an uninstall.
#[tokio::test]
async fn a_pass_that_stops_before_a_new_leaf_has_recorded_the_gate() {
    let cluster = TestCluster::start();
    for reinstalls in [false, true] {
        let what = format!("reinstalls {reinstalls}");
        let mut lab = Lab::live(&cluster, LARGE).await;
        run(&lab.app, WRITE_LEAF).await;
        if reinstalls {
            lab.apply("PAUSE TRANSFORM s").await;
            lab.short_pass().await;
            assert_eq!(lab.captured().await, 0);
            lab.apply("RESUME TRANSFORM s").await;
        }
        run(&lab.app, &new_leaf(LAST_LEAF)).await;
        lab.apply(SUM_C).await;
        lab.pass_killed_before(&format!("public.t_l{LAST_LEAF}"))
            .await;
        assert_eq!(lab.captured().await, LARGE as i64 + 1, "{what}");
        assert!(lab.gated().await, "{what}");

        let pass = lab.short_pass().await;
        assert!(pass.captured.contains("public.t"), "{what}: {pass:?}");
        assert_eq!(lab.captured().await, LARGE as i64 + 2, "{what}");
        // Capture is complete, and the gate holds the build: the write
        // hasn't drained.
        reconcile_pass(&mut lab.raw, &lab.db.pool).await;
        lab.assert_later_waits(&what).await;

        settle(&lab.db.pool, &mut lab.raw).await;
        lab.passes(3).await;
        lab.assert_exact(&what).await;
    }
}

/// The only leaf a stopped install had left is dropped, so capture is
/// complete with no last transaction. An in-place rewrite of the new reader's
/// column is still noticed.
#[tokio::test]
async fn a_rewrite_is_noticed_after_an_installs_last_leaf_is_dropped() {
    let cluster = TestCluster::start();
    let mut lab = Lab::live(&cluster, LARGE).await;
    run(&lab.app, &new_leaf(LAST_LEAF)).await;
    lab.apply(SUM_C).await;
    lab.pass_killed_before(&format!("public.t_l{LAST_LEAF}"))
        .await;
    run(&lab.app, &format!("drop table public.t_l{LAST_LEAF}")).await;
    lab.passes(3).await;
    lab.assert_exact("the leaf dropped").await;
    run(
        &lab.app,
        "alter table public.t alter column c type integer using c + 1",
    )
    .await;
    lab.passes(3).await;
    lab.assert_exact("the column rewritten").await;
}

/// The functions replaced by hand between the pass's read of them and the
/// root's lock, when the `RESUME` after another change has just forgotten the
/// record that would pause for it. The lock doesn't wait for a write that ran
/// them, so they aren't put back under it: the next pass locks the whole tree.
#[tokio::test]
async fn functions_replaced_before_the_roots_lock_wait_for_an_open_leaf_write() {
    let cluster = TestCluster::start();
    let mut lab = Lab::live(&cluster, LARGE).await;
    run(
        &lab.app,
        "do $$ declare r record; begin \
           for r in select tgname from pg_trigger \
                    where tgrelid = 'public.t_l2'::regclass and tgname like 'trellis_capture_%' \
           loop execute format('drop trigger %I on public.t_l2', r.tgname); end loop; end $$",
    )
    .await;
    lab.short_pass().await;
    assert_eq!(lab.statuses().await, "s:paused");
    lab.apply("RESUME TRANSFORM s").await;
    let (gate, pass) = lab.pass_frozen_before("public.t").await;
    run(
        &lab.app,
        "do $$ declare f text; begin \
           for f in select p.oid::regprocedure::text from pg_proc p \
                    where p.proname ~ '^cap_(insert|update|delete)_t_[0-9a-f]+$' \
           loop execute format('create or replace function %s returns trigger \
                language plpgsql security definer as $f$ begin return null; end $f$', f); \
           end loop; end $$",
    )
    .await;
    let writer = connect(lab.db.dsn()).await;
    run(&writer, &format!("begin; {WRITE_LEAF}")).await;
    drop(gate);
    let pass = pass.await.expect("the pass");
    assert!(!pass.captured.contains("public.t"), "{pass:?}");

    let pass = lab.short_pass().await;
    assert_eq!(pass.waiting.len(), 1, "{pass:?}");
    lab.passes(2).await;
    assert_eq!(lab.statuses().await, "s:waiting_to_backfill");
    run(&writer, "commit").await;
    lab.passes(3).await;
    lab.assert_exact("functions replaced").await;
}

/// An install that changes no function locks the root alone and then each
/// missing leaf, so it lands beside an open write on a captured leaf: one
/// that adds a leaf, and the next pass of a first install that stopped
/// partway.
#[tokio::test]
async fn an_install_that_changes_no_function_locks_only_the_root() {
    let cluster = TestCluster::start();
    for half_installed in [false, true] {
        let mut lab = if half_installed {
            let lab = Lab::new(&cluster, LARGE).await;
            lab.pass_killed_before("public.t_l2").await;
            lab
        } else {
            let lab = Lab::live(&cluster, LARGE).await;
            run(&lab.app, &new_leaf(LARGE)).await;
            lab
        };
        let writer = connect(lab.db.dsn()).await;
        run(&writer, &format!("begin; {WRITE_LEAF}")).await;
        let pass = lab.short_pass().await;
        assert!(pass.waiting.is_empty(), "{pass:?}");
        assert!(pass.captured.contains("public.t"), "{pass:?}");

        lab.passes(2).await;
        run(&writer, "commit").await;
        lab.passes(2).await;
        lab.assert_exact(&format!("half installed {half_installed}"))
            .await;
    }
}
