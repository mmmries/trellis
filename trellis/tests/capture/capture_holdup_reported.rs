//! What holds up the capture of a table, seen from the definitions that read
//! it. A pass that fails or waits for the table's lock pauses nobody, but it
//! picks up no new partition either, so a `live` target can be wrong until one
//! succeeds: `status()` says so on every reader that isn't frozen.

use std::time::{Duration, SystemTime};

use testkit::{TestCluster, TestDatabase};
use tokio_postgres::Client;
use trellis::config::DEFAULT_SCHEMA;
use trellis::staging::build::settle_builds;
use trellis::{CaptureFailureKind, DefinitionStatus, TransformStatus, Trellis};

use crate::support::pipeline::{self, bring_live_all, connect, settle};

/// `SUM(column)` per `g` of `public.t`, into `target`.
fn sum(target: &str, column: &str) -> String {
    format!(
        "TRANSFORM {target} FROM public.t GROUP BY g WITHOUT SOURCE INDEX \
         SELECT g AS g, SUM({column}) AS total"
    )
}

/// What `public.t`, keyed by `(g, id)`, is.
enum Source {
    Plain,
    /// Partitioned by list on `g`, with the leaves `t_0` and `t_1`.
    Partitioned,
}

struct Lab {
    /// A superuser: another owner, and the application's migrations.
    admin: Client,
    /// The role Trellis runs as, which owns `t` and its first leaves.
    raw: Client,
    pool: trellis::pool::Pool,
    trellis: Trellis,
    db: TestDatabase,
    _cluster: TestCluster,
}

impl Lab {
    /// `definitions` live over `public.t`, which holds 20 rows.
    async fn live(source: Source, definitions: &[String]) -> Lab {
        let cluster = TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let admin = connect(db.dsn()).await;
        let columns = "id integer not null, g integer not null, b integer not null, \
             c integer not null, constraint t_key primary key (g, id)";
        let table = match source {
            Source::Plain => format!("create table public.t ({columns});"),
            Source::Partitioned => format!(
                "create table public.t ({columns}) partition by list (g); \
                 create table public.t_0 partition of public.t for values in (0); \
                 create table public.t_1 partition of public.t for values in (1); \
                 alter table public.t_0 owner to trellis; alter table public.t_1 owner to trellis;"
            ),
        };
        run(
            &admin,
            &format!(
                "drop schema if exists trellis cascade; create role trellis login; \
                 grant create on database \"{}\" to trellis; \
                 grant create, usage on schema public to trellis; \
                 {table} alter table public.t owner to trellis; \
                 insert into public.t select i, i % 2, i, i from generate_series(1, 20) i",
                db.name()
            ),
        )
        .await;
        let dsn = db.dsn().replace("user=postgres", "user=trellis");
        let config = trellis::Config::from_dsn(dsn.clone()).expect("a dsn");
        let pool = trellis::pool::Pool::new(&config).expect("pool");
        trellis::migrate::migrate_with_pool(&pool, &config)
            .await
            .expect("migrate");
        let mut lab = Lab {
            admin,
            raw: connect(&dsn).await,
            pool,
            trellis: pipeline::definer(&dsn).await,
            db,
            _cluster: cluster,
        };
        for definition in definitions {
            lab.apply(definition).await;
        }
        bring_live_all(&mut lab.raw, &lab.pool).await;
        lab
    }

    async fn apply(&self, statement: &str) {
        self.trellis
            .apply(statement)
            .await
            .unwrap_or_else(|e| panic!("{statement}: {e:?}"));
    }

    /// `n` whole passes, each with the builds it starts and a drain.
    async fn passes(&mut self, n: usize) {
        for _ in 0..n {
            pipeline::capture_pass_within(&mut self.raw, &self.pool, Duration::from_millis(200))
                .await;
            pipeline::reconcile_pass(&mut self.raw, &self.pool).await;
            settle(&self.pool, &mut self.raw).await;
            settle_builds(&self.pool).await;
        }
    }

    async fn status(&self, target: &str) -> DefinitionStatus {
        self.trellis
            .status(target)
            .await
            .expect("status")
            .expect("registered")
    }

    /// `target`'s status word, and how many of its groups differ from what
    /// `t` holds: `SUM(b)` per `g`.
    async fn live_and_wrong(&self, target: &str) -> (TransformStatus, i64) {
        let wrong = self
            .admin
            .query_one(
                &format!(
                    "select count(*) from (select g, sum(b) t from public.t group by g) w \
                     full join public.{target} h using (g) where w.t is distinct from h.total"
                ),
                &[],
            )
            .await
            .expect("compare")
            .get(0);
        (self.status(target).await.status, wrong)
    }

    /// The groups `target` holds.
    async fn groups(&self, target: &str) -> Vec<i32> {
        self.raw
            .query(&format!("select g from public.{target} order by g"), &[])
            .await
            .expect("read the target")
            .iter()
            .map(|row| row.get(0))
            .collect()
    }

    /// Makes the next pass read the partition trees, as a worker's first does.
    fn forget_checks(&self) {
        trellis::capture::partitions::forget_checked(self.db.name(), DEFAULT_SCHEMA);
    }

    /// The tables some pass found held up.
    async fn held_up(&self) -> Vec<String> {
        self.raw
            .query(
                "select table_name from capture_holdups order by table_name",
                &[],
            )
            .await
            .expect("read the holdups")
            .iter()
            .map(|row| row.get(0))
            .collect()
    }

    /// When the trouble recorded for `table` began.
    async fn held_up_since(&self, table: &str) -> SystemTime {
        self.raw
            .query_one(
                "select since from capture_holdups where table_name = $1",
                &[&table],
            )
            .await
            .expect("a recorded holdup")
            .get(0)
    }

    /// Makes the wait recorded for `table` one that began `seconds` ago.
    async fn waiting_for(&self, table: &str, seconds: f64) {
        let aged = self
            .raw
            .execute(
                "update capture_holdups set since = now() - make_interval(secs => $2) \
                 where table_name = $1 and operation is not null",
                &[&table, &seconds],
            )
            .await
            .expect("age the wait");
        assert_eq!(aged, 1, "a wait is recorded for {table}");
    }
}

async fn run(client: &Client, sql: &str) {
    client
        .batch_execute(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
}

/// Another role attaches a leaf of its own, so every pass fails and the
/// leaf's rows never reach the target. The live reader says why until the
/// leaf is handed over. Readers that are frozen keep to their own reason.
#[tokio::test]
async fn a_leaf_trellis_may_not_touch_shows_on_every_reader_that_isn_t_frozen() {
    let mut lab = Lab::live(
        Source::Partitioned,
        &[
            sum("s", "b"),
            sum("by_operator", "b"),
            sum("quarantined", "b"),
            sum("renamed", "c"),
        ],
    )
    .await;
    run(
        &lab.admin,
        "alter table public.t rename column c to d; \
         update trellis.transform_definitions set status = 'quarantined' \
         where target_table = 'public.quarantined'",
    )
    .await;
    lab.apply("PAUSE TRANSFORM by_operator").await;
    lab.passes(1).await;
    assert_eq!(lab.status("s").await.capture_failure, None);

    run(
        &lab.admin,
        "create table public.t_2 (like public.t including all); \
         insert into public.t_2 values (50, 2, 50, 50), (51, 2, 51, 51); \
         alter table public.t attach partition public.t_2 for values in (2)",
    )
    .await;
    lab.passes(2).await;
    assert_eq!(lab.live_and_wrong("s").await, (TransformStatus::Live, 1));
    let failure = lab
        .status("s")
        .await
        .capture_failure
        .expect("the live reader reports the failure");
    assert_eq!(failure.kind, CaptureFailureKind::Capture);
    assert_eq!(failure.source_table, "public.t");
    assert!(
        failure.error.starts_with("T0198: ")
            && failure.error.contains("permission denied for table t_2"),
        "{}",
        failure.error
    );

    let by_operator = lab.status("by_operator").await;
    assert_eq!(by_operator.status, TransformStatus::Paused);
    assert_eq!(by_operator.capture_failure, None);
    let quarantined = lab.status("quarantined").await;
    assert_eq!(quarantined.status, TransformStatus::Quarantined);
    assert_eq!(quarantined.capture_failure, None);
    let renamed = lab.status("renamed").await;
    assert_eq!(renamed.status, TransformStatus::Paused);
    let own = renamed.capture_failure.expect("its own reason");
    assert_eq!(own.columns, ["c"], "{}", own.error);

    // The same failure, not a new one per pass.
    lab.passes(1).await;
    let again = lab.status("s").await.capture_failure;
    assert_eq!(again.map(|f| f.detected_at), Some(failure.detected_at));

    run(&lab.admin, "alter table public.t_2 owner to trellis").await;
    lab.passes(2).await;
    assert_eq!(lab.status("s").await.capture_failure, None);
    assert_eq!(lab.live_and_wrong("s").await, (TransformStatus::Live, 0));
}

/// Without a primary key capture can't be planned. The rows of the leaves it
/// covers still arrive, so the target is right until a leaf is added. The
/// failure clears with the key back, and with the last reader that isn't
/// frozen gone.
#[tokio::test]
async fn a_dropped_primary_key_shows_on_a_live_reader() {
    let mut lab = Lab::live(Source::Partitioned, &[sum("s", "b")]).await;
    let drop_key = "create unique index t_unique on public.t (g, id); \
         alter table public.t drop constraint t_key";
    run(&lab.admin, drop_key).await;
    run(&lab.admin, "insert into public.t values (40, 0, 40, 40)").await;
    lab.passes(1).await;
    let failure = lab
        .status("s")
        .await
        .capture_failure
        .expect("the live reader reports the failure");
    assert!(
        failure.error.starts_with("T0113: ") && failure.error.contains("no primary key"),
        "{}",
        failure.error
    );
    assert_eq!(lab.live_and_wrong("s").await, (TransformStatus::Live, 0));

    run(
        &lab.raw,
        "create table public.t_2 partition of public.t for values in (2); \
         insert into public.t_2 values (50, 2, 50, 50)",
    )
    .await;
    lab.passes(2).await;
    assert_eq!(lab.live_and_wrong("s").await, (TransformStatus::Live, 1));
    assert!(lab.status("s").await.capture_failure.is_some());

    run(
        &lab.raw,
        "drop index public.t_unique; \
         alter table public.t add constraint t_key primary key (g, id)",
    )
    .await;
    lab.passes(2).await;
    assert_eq!(lab.status("s").await.capture_failure, None);
    assert_eq!(lab.live_and_wrong("s").await, (TransformStatus::Live, 0));

    run(&lab.admin, drop_key).await;
    lab.passes(1).await;
    assert_eq!(lab.held_up().await, ["public.t"]);
    lab.apply("PAUSE TRANSFORM s").await;
    lab.passes(1).await;
    assert_eq!(lab.held_up().await, Vec::<String>::new());
}

/// A widen only another definition needs fails: the live reader's target is
/// right, and it reports its table's failure like the one that waits for it,
/// until that one is dropped.
#[tokio::test]
async fn a_failure_another_reader_causes_shows_on_a_live_one() {
    let mut lab = Lab::live(Source::Plain, &[sum("s", "b")]).await;
    run(
        &lab.admin,
        "alter table public.t owner to postgres; grant select on public.t to trellis",
    )
    .await;
    lab.passes(1).await;
    assert_eq!(lab.status("s").await.capture_failure, None);

    lab.apply(&sum("later", "c")).await;
    run(&lab.admin, "insert into public.t values (60, 1, 60, 60)").await;
    lab.passes(2).await;
    assert_eq!(lab.live_and_wrong("s").await, (TransformStatus::Live, 0));
    let later = lab.status("later").await;
    assert_eq!(later.status, TransformStatus::WaitingToBackfill);
    assert!(later.capture_failure.is_some());
    assert_eq!(lab.status("s").await.capture_failure, later.capture_failure);

    lab.apply("PAUSE TRANSFORM later").await;
    lab.apply("DROP TRANSFORM later").await;
    lab.passes(1).await;
    assert_eq!(lab.status("s").await.capture_failure, None);
}

/// A new leaf's install waits for a transaction open on it. A definition
/// waiting to build says so at once, a live one only once the wait has lasted
/// 60 seconds, and a paused one never.
#[tokio::test]
async fn a_wait_for_a_lock_shows_on_a_live_reader_once_it_has_lasted() {
    let mut lab = Lab::live(Source::Partitioned, &[sum("s", "b"), sum("frozen", "b")]).await;
    lab.apply("PAUSE TRANSFORM frozen").await;
    lab.apply(&sum("waiting", "b")).await;
    run(
        &lab.raw,
        "create table public.t_2 partition of public.t for values in (2)",
    )
    .await;
    run(
        &lab.admin,
        "begin; insert into public.t_2 values (50, 2, 50, 50)",
    )
    .await;
    lab.passes(1).await;
    let wait = lab
        .status("waiting")
        .await
        .capture_wait
        .expect("what waits for capture reports the wait at once");
    assert_eq!(
        (wait.table.as_str(), wait.operation.as_str()),
        ("public.t", "install")
    );
    lab.waiting_for("public.t", 30.0).await;
    assert!(lab.status("waiting").await.capture_wait.is_some());
    assert_eq!(lab.status("s").await.capture_wait, None);

    // The next pass keeps when the wait began.
    lab.waiting_for("public.t", 61.0).await;
    lab.passes(1).await;
    let status = lab.status("s").await;
    assert_eq!(status.status, TransformStatus::Live);
    assert_eq!(status.capture_failure, None);
    let long = status.capture_wait.expect("the live reader reports it");
    assert_eq!(
        (long.table.as_str(), long.operation.as_str()),
        ("public.t", "install")
    );
    assert!(!long.blockers.is_empty());
    assert_eq!(lab.status("frozen").await.capture_wait, None);

    run(&lab.admin, "commit").await;
    lab.passes(2).await;
    for target in ["s", "waiting"] {
        assert_eq!(lab.status(target).await.capture_wait, None, "{target}");
        assert_eq!(
            lab.live_and_wrong(target).await,
            (TransformStatus::Live, 0),
            "{target}"
        );
    }
}

/// Passes that wait for one writer and then fail on another role's leaf, by
/// turns, never leave the table captured: the wait is as long as all of it.
#[tokio::test]
async fn a_wait_that_alternates_with_a_failure_lasts_from_the_first_of_them() {
    let mut lab = Lab::live(Source::Partitioned, &[sum("s", "b")]).await;
    run(
        &lab.admin,
        "create table public.t_2 partition of public.t for values in (2); \
         insert into public.t_2 values (50, 2, 50, 50)",
    )
    .await;
    let write = "begin; insert into public.t_0 values (40, 0, 40, 40)";
    run(&lab.admin, write).await;
    lab.passes(1).await;
    lab.waiting_for("public.t", 61.0).await;
    let began = lab.held_up_since("public.t").await;

    run(&lab.admin, "rollback").await;
    lab.passes(1).await;
    let failure = lab.status("s").await.capture_failure;
    assert_eq!(failure.map(|f| f.detected_at), Some(began));

    run(&lab.admin, write).await;
    lab.passes(1).await;
    let status = lab.status("s").await;
    assert_eq!(status.capture_failure, None);
    let wait = status.capture_wait.expect("a minute without capture");
    assert_eq!(wait.waiting_since, began);
}

/// A wait to uninstall capture nothing read isn't trouble of the reader that
/// comes next, whose own wait is counted from its first attempt.
#[tokio::test]
async fn a_new_reader_s_wait_doesn_t_count_the_uninstall_s() {
    let mut lab = Lab::live(Source::Plain, &[sum("s", "b")]).await;
    lab.apply("PAUSE TRANSFORM s").await;
    run(
        &lab.admin,
        "begin; insert into public.t values (60, 1, 60, 60)",
    )
    .await;
    lab.passes(1).await;
    lab.waiting_for("public.t", 300.0).await;
    let uninstall = lab.held_up_since("public.t").await;

    lab.apply(&sum("later", "c")).await;
    lab.passes(1).await;
    let wait = lab.status("later").await.capture_wait.expect("a wait");
    assert_eq!(wait.operation, "widen");
    assert!(wait.waiting_since > uninstall + Duration::from_secs(200));
}

/// Nothing retries a lock while no staging worker runs, so a wait its last
/// pass had just met doesn't grow into a long one.
#[tokio::test]
async fn a_wait_is_as_long_as_passes_saw_it() {
    let mut lab = Lab::live(Source::Partitioned, &[sum("s", "b")]).await;
    run(
        &lab.raw,
        "create table public.t_2 partition of public.t for values in (2)",
    )
    .await;
    run(
        &lab.admin,
        "begin; insert into public.t_2 values (50, 2, 50, 50)",
    )
    .await;
    lab.passes(1).await;
    run(
        &lab.raw,
        "update capture_holdups set since = since - interval '1 hour', \
             observed_at = observed_at - interval '1 hour'",
    )
    .await;
    assert_eq!(lab.status("s").await.capture_wait, None);
    lab.passes(1).await;
    assert!(lab.status("s").await.capture_wait.is_some());
}

/// A leaf locked for long by a rewrite or a `VACUUM FULL` keeps a pass from
/// reading the tree, so a partition detached meanwhile leaves its rows in the
/// target. The same lock with nothing changed is nobody's trouble.
#[tokio::test]
async fn a_locked_leaf_that_hides_a_detach_shows_on_a_live_reader() {
    let mut lab = Lab::live(Source::Partitioned, &[sum("s", "b")]).await;
    let lock = "begin; lock table public.t_0 in access exclusive mode";
    run(&lab.admin, lock).await;
    lab.forget_checks();
    lab.passes(1).await;
    assert_eq!(lab.held_up().await, Vec::<String>::new());

    let detach = "alter table public.t detach partition public.t_1";
    run(&lab.raw, detach).await;
    lab.passes(1).await;
    lab.waiting_for("public.t", 61.0).await;
    lab.passes(1).await;
    let status = lab.status("s").await;
    assert_eq!(status.status, TransformStatus::Live);
    let wait = status.capture_wait.expect("the live reader reports it");
    assert_eq!(wait.table, "public.t");
    assert!(
        wait.blockers.len() == 1 && wait.blockers[0].contains("AccessExclusiveLock"),
        "{:?}",
        wait.blockers
    );
    assert_eq!(lab.groups("s").await, [0, 1]);

    run(&lab.admin, "commit").await;
    lab.passes(2).await;
    assert_eq!(lab.status("s").await.capture_wait, None);
    assert_eq!(lab.groups("s").await, [0]);
}

/// A `JOIN` reads two tables. Its status has the longest wait on either, so
/// a short one can't hide it, and a failure beside it.
#[tokio::test]
async fn a_join_shows_the_longest_wait_on_the_tables_it_reads() {
    let lab = Lab::live(Source::Plain, &[]).await;
    run(
        &lab.raw,
        "create table public.u (k integer primary key, r integer not null)",
    )
    .await;
    lab.apply(
        "TRANSFORM j FROM public.t JOIN public.u ON t.g = u.k GROUP BY u.r \
         WITHOUT SOURCE INDEX SELECT u.r AS r, SUM(t.b) AS total",
    )
    .await;
    let hold_up = |table: &str, seconds: i32| {
        format!(
            "insert into capture_holdups \
                 (table_name, since, operation, lock_mode, observed_at, blockers) \
             values ('{table}', now() - interval '{seconds} seconds', 'install', \
                     'ShareRowExclusiveLock', now(), '{{}}');"
        )
    };
    run(
        &lab.raw,
        &format!(
            "update transform_definitions set status = 'live'; {} {}",
            hold_up("public.t", 5),
            hold_up("public.u", 300)
        ),
    )
    .await;
    let status = lab.status("j").await;
    assert_eq!(status.capture_failure, None);
    assert_eq!(
        status.capture_wait.map(|w| w.table).as_deref(),
        Some("public.u")
    );

    run(
        &lab.raw,
        "update capture_holdups set operation = null, lock_mode = null, observed_at = null, \
             blockers = null, error = 'no', columns = '{}' where table_name = 'public.t'",
    )
    .await;
    let status = lab.status("j").await;
    assert_eq!(
        status.capture_failure.map(|f| f.source_table).as_deref(),
        Some("public.t")
    );
    assert_eq!(
        status.capture_wait.map(|w| w.table).as_deref(),
        Some("public.u")
    );
}
