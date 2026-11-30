//! `rollback` and `uninstall` (`trellis::leave`; ADR-0024, "Rolling back
//! below the catalog floor"; ADR-0023, rule 4), driven by hand: builds and
//! drains run through the engine functions the workers call, and background
//! processes are stepped with `client::handover_pass_as`.
//!
//! - `rollback` leaves the targets, emptied, with their indexes and grants,
//!   a restore queue and the version hold, and nothing else; the same
//!   binary's `migrate` clears the hold, restores every definition and
//!   rebuilds every target exactly, writes made in between included
//!   (`rollback_then_migrate_restores_and_rebuilds_every_definition`)
//! - `uninstall` leaves nothing of Trellis (`uninstall_leaves_nothing`)
//! - the hold stops a worker's create, migrate and claim at or above the
//!   version that ran `rollback`, the grace-period claim included; an older
//!   worker claims past it; an explicit `migrate` clears it
//!   (`the_hold_stops_every_claim_by_itself_until_an_explicit_migrate`)
//! - a version that doesn't own the instance, and a `--to` that isn't an
//!   earlier release, refuse and change nothing
//!   (`a_non_owner_and_a_bad_to_refuse_and_change_nothing`)
//! - the plan reports the floors above `to`, and which are 1-1
//!   (`the_plan_reports_the_floors_above_to`)
//! - names that need quoting, in a non-default instance schema and target
//!   schema (`quoted_names_in_non_default_schemas_round_trip`)
//! - the wipe under application writes, a two-table transaction and a long
//!   open one among them: no application transaction fails
//!   (`the_wipe_fails_no_application_transaction`)
//! - `rollback` beside a live background process of this release, which
//!   creates nothing again (`rollback_beside_a_live_worker_of_this_release`)

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use crate::support::pipeline::{self, connect};
use testkit::TestCluster;
use tokio_postgres::Client;
use trellis::client::{HandoverPass, handover_pass_as};
use trellis::dev::clock::EngineClock;
use trellis::pool::Pool;
use trellis::{Config, ErrorCode, Trellis, TrellisOptions};

const OLD: &str = "0.4.0";
const NEW: &str = "9.9.9-leave-test";
const NEWER: &str = "9.9.10-leave-test";
const GRACE: Duration = Duration::from_secs(600);

fn config(db: &testkit::TestDatabase) -> Config {
    Config::from_dsn(db.dsn().to_string()).expect("config")
}

fn at(db: &testkit::TestDatabase, version: &str) -> Config {
    config(db).with_binary_version(version)
}

async fn handle(config: Config) -> Trellis {
    Trellis::connect(config, TrellisOptions::default())
        .await
        .expect("connect a define-only handle")
}

async fn migrate_as(db: &testkit::TestDatabase, version: &str) {
    let t = handle(at(db, version)).await;
    t.migrate().await.expect("migrate");
    t.shutdown().await.expect("shutdown");
}

async fn pass(db: &testkit::TestDatabase, version: &str, worker: &str) -> HandoverPass {
    let cfg = at(db, version);
    let pool = Pool::new(&cfg).expect("pool");
    handover_pass_as(&pool, &cfg, worker, GRACE, async || {})
        .await
        .expect("pass")
}

fn stands_by(pass: &HandoverPass) -> bool {
    !pass.works && pass.claimed.is_none() && pass.standing_by.is_some()
}

async fn count(raw: &Client, sql: &str) -> i64 {
    raw.query_one(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .get(0)
}

async fn hold(raw: &Client, schema: &str) -> Option<String> {
    raw.query_one(
        "select obj_description(oid, 'pg_namespace') from pg_namespace where nspname = $1",
        &[&schema],
    )
    .await
    .expect("read the schema's comment")
    .get(0)
}

/// The relations in `schema`, by name.
async fn relations(raw: &Client, schema: &str) -> Vec<String> {
    raw.query(
        "select c.relname::text from pg_class c join pg_namespace n on n.oid = c.relnamespace \
         where n.nspname = $1 order by 1",
        &[&schema],
    )
    .await
    .expect("read the schema's relations")
    .iter()
    .map(|row| row.get(0))
    .collect()
}

/// Functions in `schema`, and triggers anywhere that run one.
async fn functions_and_triggers(raw: &Client, schema: &str) -> (i64, i64) {
    let row = raw
        .query_one(
            "select (select count(*) from pg_proc p join pg_namespace n on n.oid = p.pronamespace \
                     where n.nspname = $1), \
                    (select count(*) from pg_trigger t join pg_proc p on p.oid = t.tgfoid \
                       join pg_namespace n on n.oid = p.pronamespace where n.nspname = $1)",
            &[&schema],
        )
        .await
        .expect("read functions and triggers");
    (row.get(0), row.get(1))
}

const SOURCES: &str = "\
    create table public.orders (id bigint primary key, g bigint, a bigint, cat_id bigint, \
                                dog_id bigint); \
    create table public.cats (id bigint primary key, name text); \
    create table public.dogs (id bigint primary key, name text); \
    create table public.r (id int, region int, v bigint, primary key (id, region)) \
        partition by list (region); \
    create table public.r1 partition of public.r for values in (1); \
    create table public.r2 partition of public.r for values in (2)";

fn rows(from: i64) -> String {
    format!(
        "insert into public.cats values ({from}, 'tom{from}'), ({}, 'kit{from}'); \
         insert into public.dogs values ({from}, 'rex{from}'); \
         insert into public.orders values ({from}, 1, 10, {from}, {from}), \
                                          ({}, 2, 20, {}, {from}), \
                                          ({}, 1, 30, {from}, null); \
         insert into public.r values ({from}, 1, 5), ({}, 2, 7)",
        from + 1,
        from + 1,
        from + 1,
        from + 2,
        from + 1,
    )
}

/// Every shape: 1-1 (altered after its build, [`define_everything`]), a GROUP BY chained off it,
/// a JOIN aggregate, a 1-1 JOIN, a multi-join and an aggregate over a
/// partitioned source.
const DEFINITIONS: &[&str] = &[
    "TRANSFORM o1 FROM orders SELECT g AS g, a + 1 AS b",
    "TRANSFORM tot FROM o1 GROUP BY g WITHOUT SOURCE INDEX SELECT g AS g, SUM(b) AS total",
    "TRANSFORM oc FROM orders JOIN cats ON orders.cat_id = cats.id GROUP BY cats.name \
     WITHOUT SOURCE INDEX SELECT cats.name AS name, COUNT(*) AS n",
    "TRANSFORM ov FROM orders JOIN cats ON orders.cat_id = cats.id \
     SELECT cats.name AS who, orders.a * 2 AS twice",
    "TRANSFORM ost FROM orders JOIN cats ON orders.cat_id = cats.id \
     JOIN dogs ON orders.dog_id = dogs.id SELECT cats.name AS cat, dogs.name AS dog",
    "TRANSFORM rt FROM r GROUP BY region WITHOUT SOURCE INDEX \
     SELECT region AS region, SUM(v) AS total",
];

const TARGETS: &[&str] = &["o1", "tot", "oc", "ov", "ost", "rt"];

/// Defines [`DEFINITIONS`] on `t`, `ALTER`s `o1` once it is live, and brings
/// everything live.
async fn define_everything(t: &Trellis, raw: &mut Client) {
    for statement in DEFINITIONS {
        t.apply(statement).await.expect(statement);
    }
    pipeline::bring_live_all(raw, t.pool()).await;
    t.apply("ALTER TRANSFORM o1 ADD a * 2 AS twice")
        .await
        .expect("alter o1");
    pipeline::bring_live_all(raw, t.pool()).await;
}

/// Whether `target` holds exactly what its definition computes from the
/// sources now (`trellis::target_select_sql`), on `raw`, whose
/// `search_path` resolves the definitions' bare names.
async fn assert_exact(raw: &Client, target: &str) {
    let row = raw
        .query_one(
            "select definition_text, grammar_version from trellis.transform_definitions \
             where target_table = 'public.' || $1",
            &[&target],
        )
        .await
        .expect("read the definition");
    let columns: Vec<String> = raw
        .query(
            "select attname::text from pg_attribute where attrelid = to_regclass($1) \
             and attnum > 0 and not attisdropped order by attnum",
            &[&format!("public.{target}")],
        )
        .await
        .expect("read the target's columns")
        .iter()
        .map(|r| r.get(0))
        .collect();
    let select = trellis::target_select_sql(row.get(0), row.get(1), &columns).expect("renders");
    let list = columns
        .iter()
        .map(|c| format!("\"{c}\""))
        .collect::<Vec<_>>()
        .join(", ");
    let differences = count(
        raw,
        &format!(
            "select (select count(*) from (select {list} from public.{target} except all \
                     {select}) l) \
                  + (select count(*) from ({select} except all \
                     select {list} from public.{target}) r)"
        ),
    )
    .await;
    assert_eq!(differences, 0, "{target} differs from its definition");
    assert!(
        count(raw, &format!("select count(*) from public.{target}")).await > 0,
        "{target} is empty, so the comparison proves nothing"
    );
}

#[tokio::test]
async fn rollback_then_migrate_restores_and_rebuilds_every_definition() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut raw = connect(db.dsn()).await;
    raw.batch_execute(SOURCES).await.expect("sources");
    raw.batch_execute(&rows(1)).await.expect("rows");
    let t = handle(config(&db)).await;
    t.migrate().await.expect("migrate");
    define_everything(&t, &mut raw).await;
    raw.batch_execute(
        "create index o1_by_b on public.o1 (b); grant select on public.o1 to public; \
         create unique index tot_by_g on public.tot (g)",
    )
    .await
    .expect("a user's indexes and grant on targets");
    pipeline::bring_live_all(&mut raw, t.pool()).await;
    let definitions = count(&raw, "select count(*) from trellis.transform_definitions").await;
    assert_eq!(definitions, TARGETS.len() as i64);

    let plan = t.rollback_plan(None).await.expect("plan");
    assert_eq!(plan.targets.len(), TARGETS.len(), "{plan:?}");
    for table in [
        "public.orders",
        "public.cats",
        "public.dogs",
        "public.r1",
        "public.r2",
    ] {
        assert!(
            plan.captured_tables.iter().any(|t| t == table),
            "{table}: {plan:?}"
        );
    }
    assert!(plan.ledgers.contains(&"public.o1__ledger".to_string()));
    assert_eq!(plan.above_to().len(), TARGETS.len(), "every floor, no --to");
    let o1_at = plan
        .definitions
        .iter()
        .position(|d| d.target == "public.o1");
    let tot_at = plan
        .definitions
        .iter()
        .position(|d| d.target == "public.tot");
    assert!(o1_at < tot_at, "a chain's upstream is queued first");
    assert!(
        plan.definitions
            .iter()
            .find(|d| d.target == "public.o1")
            .expect("o1")
            .one_to_one
    );

    let left = t.rollback(None).await.expect("rollback");
    assert_eq!(left, plan);

    // Nothing but the queue in the schema, and the hold on it.
    assert_eq!(
        relations(&raw, "trellis").await,
        ["restore_queue", "restore_queue_pkey"]
    );
    assert_eq!(functions_and_triggers(&raw, "trellis").await, (0, 0));
    assert_eq!(
        hold(&raw, "trellis").await.as_deref(),
        Some(&*format!(
            "trellis rollback hold: {}",
            env!("CARGO_PKG_VERSION")
        ))
    );
    assert_eq!(
        count(&raw, "select count(*) from trellis.restore_queue").await,
        definitions
    );
    assert_eq!(
        count(
            &raw,
            "select count(*) from pg_class where relname like '%\\_\\_ledger'"
        )
        .await,
        0,
        "no ledger is left"
    );
    for target in TARGETS {
        assert_eq!(
            count(&raw, &format!("select count(*) from public.{target}")).await,
            0,
            "{target} is emptied"
        );
    }
    assert_eq!(
        count(
            &raw,
            "select count(*) from pg_indexes where indexname in ('o1_by_b', 'tot_by_g')"
        )
        .await,
        2,
        "the user's indexes stay"
    );
    assert_eq!(
        count(
            &raw,
            "select count(*) from information_schema.role_table_grants \
             where table_schema = 'public' and table_name = 'o1' and grantee = 'PUBLIC'"
        )
        .await,
        1,
        "the user's grant stays"
    );

    // This release's worker stands by rather than taking the database again.
    let own = env!("CARGO_PKG_VERSION");
    assert!(stands_by(&pass(&db, own, "own-1").await));
    assert_eq!(
        relations(&raw, "trellis").await,
        ["restore_queue", "restore_queue_pkey"],
        "it created nothing"
    );

    // Writes between the wipe and the restore are picked up by the rebuild.
    raw.batch_execute(&rows(100)).await.expect("rows meanwhile");

    t.migrate().await.expect("migrate restores the queue");
    assert_eq!(hold(&raw, "trellis").await, None, "migrate clears the hold");
    assert_eq!(
        count(
            &raw,
            "select (to_regclass('trellis.restore_queue') is null)::int::bigint"
        )
        .await,
        1
    );
    pipeline::bring_live_all(&mut raw, t.pool()).await;
    raw.batch_execute(&rows(200)).await.expect("rows after");
    pipeline::bring_live_all(&mut raw, t.pool()).await;
    for target in TARGETS {
        assert_exact(&raw, target).await;
    }
    t.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn uninstall_leaves_nothing() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut raw = connect(db.dsn()).await;
    raw.batch_execute(SOURCES).await.expect("sources");
    raw.batch_execute(&rows(1)).await.expect("rows");
    let t = handle(config(&db)).await;
    t.migrate().await.expect("migrate");
    define_everything(&t, &mut raw).await;

    let plan = t.uninstall_plan().await.expect("plan");
    assert!(plan.definitions.is_empty());
    let left = t.uninstall().await.expect("uninstall");
    assert_eq!(left, plan);

    assert!(relations(&raw, "trellis").await.is_empty());
    assert_eq!(
        count(
            &raw,
            "select count(*) from pg_namespace where nspname = 'trellis'"
        )
        .await,
        0,
        "the schema is gone, its hold with it"
    );
    assert_eq!(
        count(
            &raw,
            "select count(*) from pg_trigger t join pg_class c on c.oid = t.tgrelid \
             where not t.tgisinternal and c.relnamespace = 'public'::regnamespace"
        )
        .await,
        0,
        "no trigger is left on a source"
    );
    assert_eq!(
        count(
            &raw,
            "select count(*) from pg_proc where proname like 'cap\\_%' or proname like 'trellis%'"
        )
        .await,
        0
    );
    let public = relations(&raw, "public").await;
    for target in TARGETS {
        assert!(
            !public.contains(&target.to_string()),
            "{target}: {public:?}"
        );
        assert!(
            !public.contains(&format!("{target}__ledger")),
            "{target}: {public:?}"
        );
    }
    assert!(public.contains(&"orders".to_string()), "sources stay");
    assert_eq!(
        count(&raw, "select count(*) from public.orders").await,
        3,
        "and their rows"
    );
    t.shutdown().await.expect("shutdown");
}

/// ADR-0023 rule 4: after `rollback` by `NEW`, no background process of
/// `NEW` or later creates, migrates or claims the instance by itself, by
/// any rule; an older one claims and the hold stays; an explicit `migrate`
/// takes the instance and clears it.
#[tokio::test]
async fn the_hold_stops_every_claim_by_itself_until_an_explicit_migrate() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = connect(db.dsn()).await;
    migrate_as(&db, NEW).await;
    assert!(pass(&db, NEW, "new-1").await.works);

    let t = handle(at(&db, NEW)).await;
    t.rollback(Some(OLD)).await.expect("rollback");
    t.shutdown().await.expect("shutdown");
    let held = Some(format!("trellis rollback hold: {NEW}"));
    assert_eq!(hold(&raw, "trellis").await, held);

    // On the wiped schema: no create (rule "unclaimed").
    for (version, worker) in [(NEW, "new-1"), (NEW, "new-2"), (NEWER, "newer-1")] {
        let seen = pass(&db, version, worker).await;
        assert!(stands_by(&seen), "{version}: {seen:?}");
        let why = seen.log.expect("the stand-by is logged");
        assert!(why.contains("ran `rollback`"), "{why}");
    }
    assert_eq!(
        relations(&raw, "trellis").await,
        ["restore_queue", "restore_queue_pkey"]
    );

    // An older claim-era process claims by itself; the hold stays.
    let old = pass(&db, OLD, "old-1").await;
    assert!(old.works, "{old:?}");
    assert_eq!(old.claimed.as_deref(), Some("Unclaimed"));
    assert_eq!(hold(&raw, "trellis").await, held);

    // Over the older catalog: no migrate or claim, newer (rule 5) or after
    // the grace period (rule 6).
    assert!(stands_by(&pass(&db, NEW, "new-1").await));
    raw.batch_execute("delete from trellis.worker_registry")
        .await
        .expect("the older worker ends");
    let clock = EngineClock::new();
    let _entered = clock.enter();
    clock.step(GRACE.as_secs() as i64 + 3600);
    for (version, worker) in [(NEW, "new-1"), (NEWER, "newer-1")] {
        let seen = pass(&db, version, worker).await;
        assert!(
            stands_by(&seen),
            "{version} past the grace period: {seen:?}"
        );
    }
    let owner: Option<String> = raw
        .query_one("select attached_version from trellis.trellis_instance", &[])
        .await
        .expect("owner")
        .get(0);
    assert_eq!(owner.as_deref(), Some(OLD));

    // Any explicit migrate takes the instance and clears the hold.
    migrate_as(&db, NEW).await;
    assert_eq!(hold(&raw, "trellis").await, None);
    assert!(pass(&db, NEW, "new-1").await.works);
}

#[tokio::test]
async fn a_non_owner_and_a_bad_to_refuse_and_change_nothing() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = connect(db.dsn()).await;
    migrate_as(&db, NEW).await;
    let before = relations(&raw, "trellis").await;

    let old = handle(at(&db, OLD)).await;
    for result in [
        old.rollback(None).await,
        old.rollback_plan(None).await,
        old.uninstall().await,
    ] {
        let err = result.expect_err("a non-owner refuses");
        assert_eq!(err.code(), ErrorCode::VersionHandover, "{err}");
        assert!(err.to_string().starts_with("T0220"), "{err}");
    }
    old.shutdown().await.expect("shutdown");

    let new = handle(at(&db, NEW)).await;
    for to in ["9.9.9-leave-test", "10.0.0", "0.1.0", "soon"] {
        let err = new.rollback(Some(to)).await.expect_err(to);
        assert_eq!(err.code(), ErrorCode::Validation, "{err}");
        assert!(err.to_string().starts_with("T0257"), "{err}");
    }
    new.shutdown().await.expect("shutdown");
    assert_eq!(relations(&raw, "trellis").await, before);
    assert_eq!(hold(&raw, "trellis").await, None);
}

#[tokio::test]
async fn the_plan_reports_the_floors_above_to() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = connect(db.dsn()).await;
    raw.batch_execute(SOURCES).await.expect("sources");
    let t = handle(at(&db, NEW)).await;
    t.migrate().await.expect("migrate");
    for statement in [
        "TRANSFORM o1 FROM orders SELECT g AS g",
        "TRANSFORM tot FROM orders GROUP BY g WITHOUT SOURCE INDEX SELECT g AS g, COUNT(*) AS n",
        "TRANSFORM late FROM orders GROUP BY a WITHOUT SOURCE INDEX SELECT a AS a, COUNT(*) AS n",
    ] {
        t.apply(statement).await.expect(statement);
    }
    // Stand-ins for definitions a newer release stamped: o1 is 1-1 (its
    // ledger is made at its build, so the test makes one).
    raw.batch_execute(
        "update trellis.transform_definitions set floor_version = '0.4.0' \
          where target_table = 'public.o1'; \
         update trellis.transform_definitions set floor_version = '0.5.0' \
          where target_table = 'public.late'; \
         update trellis.transform_definitions set floor_version = '0.2.0' \
          where target_table = 'public.tot'; \
         create table if not exists public.o1__ledger (k text)",
    )
    .await
    .expect("floors");
    let reported = |plan: &trellis::LeavePlan| -> Vec<(String, String, bool)> {
        plan.above_to()
            .iter()
            .map(|d| (d.target.clone(), d.floor.clone(), d.one_to_one))
            .collect()
    };
    let to = t.rollback_plan(Some("0.3.1")).await.expect("plan");
    assert_eq!(
        reported(&to),
        [
            ("public.o1".to_string(), "0.4.0".to_string(), true),
            ("public.late".to_string(), "0.5.0".to_string(), false),
        ]
    );
    let to = t.rollback_plan(Some("0.4.0")).await.expect("plan");
    assert_eq!(
        reported(&to),
        [("public.late".to_string(), "0.5.0".to_string(), false)]
    );
    assert_eq!(
        reported(&t.rollback_plan(None).await.expect("plan")).len(),
        3
    );
    t.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn quoted_names_in_non_default_schemas_round_trip() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = connect(db.dsn()).await;
    raw.batch_execute(
        "create schema \"App Data\"; \
         create table \"App Data\".\"Order Lines\" (id bigint primary key, \"Qty\" bigint); \
         insert into \"App Data\".\"Order Lines\" values (1, 2), (2, 3)",
    )
    .await
    .expect("sources");
    let cfg = Config::with_schema(db.dsn().to_string(), "Trellis Inst")
        .expect("config")
        .with_target_schema("App Data")
        .expect("target schema");
    let t = handle(cfg.clone()).await;
    t.migrate().await.expect("migrate");
    t.apply(
        "TRANSFORM \"Totals\" FROM \"App Data\".\"Order Lines\" GROUP BY \"Qty\" \
         WITHOUT SOURCE INDEX SELECT \"Qty\" AS \"Qty\", COUNT(*) AS n",
    )
    .await
    .expect("define");
    t.apply("TRANSFORM \"Copy\" FROM \"App Data\".\"Order Lines\" SELECT \"Qty\" AS \"Qty\"")
        .await
        .expect("define 1-1");
    raw.batch_execute("insert into \"App Data\".\"Totals\" values (2, 1)")
        .await
        .expect("a row in the target");

    t.rollback(None).await.expect("rollback");
    assert_eq!(
        relations(&raw, "Trellis Inst").await,
        ["restore_queue", "restore_queue_pkey"]
    );
    assert!(hold(&raw, "Trellis Inst").await.is_some());
    assert_eq!(
        count(&raw, "select count(*) from \"App Data\".\"Totals\"").await,
        0
    );
    let queued: Vec<String> = raw
        .query(
            "select target_table from \"Trellis Inst\".restore_queue order by ordinal",
            &[],
        )
        .await
        .expect("queue")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(queued.len(), 2, "{queued:?}");

    t.migrate().await.expect("migrate restores");
    assert_eq!(hold(&raw, "Trellis Inst").await, None);
    assert_eq!(
        count(
            &raw,
            "select count(*) from \"Trellis Inst\".transform_definitions"
        )
        .await,
        2
    );
    t.uninstall().await.expect("uninstall");
    assert!(relations(&raw, "Trellis Inst").await.is_empty());
    assert_eq!(
        relations(&raw, "App Data").await,
        ["Order Lines", "Order Lines_pkey"]
    );
    t.shutdown().await.expect("shutdown");
}

/// The wipe beside application writers: single-table writes on every
/// source, a transaction writing two source tables, and one left open for a
/// while. Every application transaction commits.
#[tokio::test]
async fn the_wipe_fails_no_application_transaction() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut raw = connect(db.dsn()).await;
    raw.batch_execute(SOURCES).await.expect("sources");
    raw.batch_execute(&rows(1)).await.expect("rows");
    let t = handle(config(&db)).await;
    t.migrate().await.expect("migrate");
    define_everything(&t, &mut raw).await;

    let stop = Arc::new(AtomicBool::new(false));
    let committed = Arc::new(AtomicU64::new(0));
    let mut writers = Vec::new();
    for writer in 0..4i64 {
        let (dsn, stop, committed) = (db.dsn().to_string(), stop.clone(), committed.clone());
        writers.push(tokio::spawn(async move {
            let client = connect(&dsn).await;
            let mut id = 1_000_000 * (writer + 1);
            let mut failures = Vec::new();
            while !stop.load(Ordering::SeqCst) {
                id += 1;
                let sql = match writer {
                    0 => format!(
                        "begin; insert into public.orders values ({id}, 1, 1, 1, 1); \
                         insert into public.cats values ({id}, 'c'); commit"
                    ),
                    1 => format!("insert into public.cats values ({id}, 'c')"),
                    2 => format!("insert into public.r values ({id}, 1 + {id} % 2, 1)"),
                    _ => format!(
                        "update public.orders set a = a + 1 where id = 1; \
                                  insert into public.dogs values ({id}, 'd')"
                    ),
                };
                match client.batch_execute(&sql).await {
                    Ok(()) => {
                        committed.fetch_add(1, Ordering::SeqCst);
                    }
                    Err(err) => {
                        let _ = client.batch_execute("rollback").await;
                        failures.push(err.to_string());
                    }
                }
            }
            failures
        }));
    }
    // A long-open application transaction on a source.
    let long = connect(db.dsn()).await;
    long.batch_execute("begin; insert into public.dogs values (-1, 'long')")
        .await
        .expect("open a long transaction");
    let closer = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        long.batch_execute("commit").await
    });
    tokio::time::sleep(Duration::from_millis(300)).await;

    t.rollback(None).await.expect("rollback beside the writers");
    tokio::time::sleep(Duration::from_millis(300)).await;
    stop.store(true, Ordering::SeqCst);
    closer
        .await
        .expect("join")
        .expect("the long transaction commits");
    let mut failures = Vec::new();
    for writer in writers {
        failures.extend(writer.await.expect("join"));
    }
    assert_eq!(
        failures,
        Vec::<String>::new(),
        "no application transaction fails"
    );
    assert!(committed.load(Ordering::SeqCst) > 0);
    assert_eq!(functions_and_triggers(&raw, "trellis").await, (0, 0));
    t.shutdown().await.expect("shutdown");
}

/// `rollback` beside this release's own live background process (a staging
/// worker and a drain thread): the wipe waits out its fenced writes and
/// completes, and the process creates nothing again before it shuts down.
#[tokio::test]
async fn rollback_beside_a_live_worker_of_this_release() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut raw = connect(db.dsn()).await;
    raw.batch_execute(SOURCES).await.expect("sources");
    raw.batch_execute(&rows(1)).await.expect("rows");
    let t = handle(config(&db)).await;
    t.migrate().await.expect("migrate");
    define_everything(&t, &mut raw).await;
    let worker = Trellis::connect(
        config(&db),
        TrellisOptions {
            staging: true,
            drain_threads: 1,
            ..Default::default()
        },
    )
    .await
    .expect("a live worker");
    raw.batch_execute(&rows(100)).await.expect("rows for it");

    t.rollback(None)
        .await
        .expect("rollback beside the live worker");
    raw.batch_execute(&rows(200)).await.expect("writes after");
    worker.shutdown().await.expect("the worker shuts down");
    assert_eq!(
        relations(&raw, "trellis").await,
        ["restore_queue", "restore_queue_pkey"]
    );
    assert_eq!(functions_and_triggers(&raw, "trellis").await, (0, 0));
    t.shutdown().await.expect("shutdown");
}
