//! The owner record and the write fence across a claim (#2300; ADR-0023),
//! two versions in one process (`Config::with_binary_version`). The old
//! version owns the instance and runs a worker; a raw session parks one of
//! its writes after its fence by holding a lock the write needs (a drain's
//! target, the ring a seal writes, a rebuild's target). A claim (a raw
//! session standing in for `migrate`, so the test can record what had
//! committed under its exclusive lock) waits for the parked write; once the
//! write commits or its backend is killed, the claim changes the owner while
//! the old version's next write waits in its fence, then commits. That
//! write refuses, and nothing the old version writes commits after the
//! claim: a statement trigger logs the transaction of every write the old
//! version's sessions make, and the claim records, under its exclusive
//! lock, which of them had committed. Every wait is on a lock state Postgres
//! reports; nothing sleeps or polls for convergence.
//!
//! A multi-transaction call overtaken between two of its transactions is
//! `call_fence::a_column_pause_overtaken_between_its_transactions_refuses_on_the_next`
//! (a floor raise) and `call_fence::another_version_taking_over_after_the_pre_check_refuses_the_write`
//! (a claim).

use std::time::Duration;

use testkit::wait::wait_until;
use testkit::{TestCluster, TestDatabase};
use tokio_postgres::Client;
use trellis::staging::HeartbeatDaemonConfig;
use trellis::{Config, Trellis, TrellisOptions};

use crate::support::pipeline::connect;

const SCHEMA: &str = trellis::config::DEFAULT_SCHEMA;
const OLD: &str = env!("CARGO_PKG_VERSION");
const NEW: &str = "99.0.0-owner-fence";
const BUDGET: Duration = Duration::from_secs(60);

fn key() -> i64 {
    trellis::handover::handover_lock_key(SCHEMA)
}

/// The old version's sessions are marked, so the write log sees only them.
fn old_config(db: &TestDatabase) -> Config {
    Config::from_dsn(format!("{} options='-c trellis.write_log=on'", db.dsn()))
        .expect("config")
        .with_binary_version(OLD)
}

fn worker() -> TrellisOptions {
    TrellisOptions {
        staging: true,
        drain_threads: 2,
        ..Default::default()
    }
}

/// A statement trigger on every table of the instance but the registry
/// (which a process standing by keeps writing) and on the targets, logging
/// the transaction of each write a marked session makes. The log row
/// commits with the write, or not at all.
async fn log_writes(raw: &Client) {
    raw.batch_execute(
        "create table if not exists public.write_log (xid xid8, tbl text); \
         create or replace function public.log_write() returns trigger language plpgsql as $$ \
         begin \
           if current_setting('trellis.write_log', true) = 'on' then \
             insert into public.write_log \
               values (pg_catalog.pg_current_xact_id(), tg_table_schema || '.' || tg_table_name); \
           end if; \
           return null; \
         end $$",
    )
    .await
    .expect("the write log");
    let block = format!(
        "do $$ declare t regclass; begin \
           for t in select c.oid from pg_catalog.pg_class c \
                    join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
                    where c.relkind in ('r', 'p') \
                      and (n.nspname = '{SCHEMA}' and c.relname <> 'worker_registry' \
                           or n.nspname = 'public' and c.relname in ('m_agg', 'b_agg')) \
                      and not exists (select 1 from pg_catalog.pg_trigger g \
                                      where g.tgrelid = c.oid and g.tgname = 'log_write') \
           loop \
             execute format('create trigger log_write after insert or update or delete \
                             or truncate on %s for each statement \
                             execute function public.log_write()', t); \
           end loop; \
         end $$"
    );
    crate::support::pipeline::install_triggers(raw, &block).await;
}

async fn logged(raw: &Client, tbl: &str) -> i64 {
    raw.query_one(
        "select count(*) from public.write_log where tbl = $1",
        &[&tbl],
    )
    .await
    .expect("read the write log")
    .get(0)
}

async fn insert(raw: &Client, table: &str, from: i64, n: i64) {
    raw.execute(
        &format!(
            "insert into public.{table} select i, i % 7 from generate_series($1::bigint, $2::bigint) i"
        ),
        &[&from, &(from + n - 1)],
    )
    .await
    .expect("insert");
}

async fn converge(handle: &Trellis) {
    let token = handle.watermark_token().await.expect("token");
    handle
        .await_converged(token, BUDGET)
        .await
        .expect("converged");
}

async fn exact(raw: &Client, source: &str, target: &str) -> i64 {
    raw.query_one(
        &format!(
            "select count(*) from ( \
               (select g, count(*)::bigint as n from public.{source} group by g \
                except select g, n from public.{target}) \
               union all \
               (select g, n from public.{target} \
                except select g, count(*)::bigint from public.{source} group by g)) d"
        ),
        &[],
    )
    .await
    .expect("compare")
    .get(0)
}

/// The backend that waits on `relation` while holding the handover lock
/// shared: a write parked after its fence.
async fn parked_on(raw: &Client, relation: &str) -> i32 {
    let mut pid = None;
    wait_until(
        format_args!("a fenced write waits on {relation}"),
        BUDGET,
        async || {
            pid = raw
                .query_opt(
                    "select w.pid from pg_catalog.pg_locks w \
                     where w.locktype = 'relation' and not w.granted \
                       and w.relation = $1::text::regclass \
                       and exists (select 1 from pg_catalog.pg_locks f \
                                   where f.pid = w.pid and f.locktype = 'advisory' \
                                     and f.granted and f.mode = 'ShareLock' and f.objsubid = 1 \
                                     and ((f.classid::int8 << 32) | f.objid::int8) = $2) \
                     limit 1",
                    &[&relation, &key()],
                )
                .await
                .expect("locks")
                .map(|row| row.get(0));
            pid.is_some()
        },
    )
    .await;
    pid.expect("parked")
}

/// Whether `pid` waits on the handover lock.
async fn waits_on_handover(raw: &Client, pid: i32) -> bool {
    raw.query_one(
        "select exists (select 1 from pg_catalog.pg_locks \
         where pid = $1 and locktype = 'advisory' and not granted and objsubid = 1 \
           and ((classid::int8 << 32) | objid::int8) = $2)",
        &[&pid, &key()],
    )
    .await
    .expect("locks")
    .get(0)
}

/// Whether some other backend than `except` holds or waits for the handover
/// lock shared and waits on it: a fenced write queued behind the claim.
async fn a_write_waits_in_its_fence(raw: &Client, except: i32) -> bool {
    raw.query_one(
        "select exists (select 1 from pg_catalog.pg_locks \
         where pid <> $1 and locktype = 'advisory' and not granted and mode = 'ShareLock' \
           and objsubid = 1 and ((classid::int8 << 32) | objid::int8) = $2)",
        &[&except, &key()],
    )
    .await
    .expect("locks")
    .get(0)
}

async fn pid_of(client: &Client) -> i32 {
    client
        .query_one("select pg_backend_pid()", &[])
        .await
        .expect("pid")
        .get(0)
}

/// How the parked write ends.
#[derive(Clone, Copy, PartialEq)]
enum End {
    /// The holder commits: the write goes on and commits before the claim.
    Released,
    /// The write's backend is killed: it never commits.
    Killed,
}

/// An old-version worker owning the instance, `m_agg` live and exact, every
/// write of it logged.
async fn old_owner(db: &TestDatabase, raw: &Client) -> Trellis {
    raw.batch_execute(
        "create table public.m (id bigint primary key, g bigint not null); \
         create index on public.m (g)",
    )
    .await
    .expect("source");
    let old = Trellis::connect(old_config(db), worker())
        .await
        .expect("the old version connects");
    old.apply("TRANSFORM m_agg FROM m GROUP BY g SELECT g AS g, COUNT(*) AS n")
        .await
        .expect("define");
    crate::support::wait_live::wait_for_live(&old, "m_agg").await;
    insert(raw, "m", 1, 100).await;
    converge(&old).await;
    assert_eq!(exact(raw, "m", "m_agg").await, 0, "exact before the claim");
    let owner: String = raw
        .query_one("select attached_version from trellis.trellis_instance", &[])
        .await
        .expect("owner")
        .get(0);
    assert_eq!(owner, OLD);
    old
}

/// The claim over a write `holder` parked on `relation`, ended as `end`, and
/// everything after it (the module doc). `logged_tbl` is the table the
/// parked write writes, to tell whether it committed before the claim.
async fn claim_over(
    db: &TestDatabase,
    raw: &Client,
    old: Trellis,
    holder: Client,
    relation: &str,
    logged_tbl: &str,
    end: End,
) {
    let parked = parked_on(raw, relation).await;
    let before = logged(raw, logged_tbl).await;

    // The claim queues behind the parked write's fence.
    let claimant = connect(db.dsn()).await;
    let claimant_pid = pid_of(&claimant).await;
    claimant
        .batch_execute("begin")
        .await
        .expect("begin the claim");
    let lock = tokio::spawn(async move {
        claimant
            .execute("select pg_advisory_xact_lock($1)", &[&key()])
            .await
            .expect("the claim's lock");
        claimant
    });
    wait_until("the claim waits for the parked write", BUDGET, async || {
        waits_on_handover(raw, claimant_pid).await
    })
    .await;
    assert!(!lock.is_finished(), "the claim waits for the parked write");

    let killer = connect(db.dsn()).await;
    match end {
        End::Released => holder.batch_execute("commit").await.expect("release"),
        End::Killed => {
            killer
                .execute("select pg_terminate_backend($1)", &[&parked])
                .await
                .expect("kill the parked write");
        }
    }
    let claimant = lock.await.expect("the claim holds the lock");
    let landed = logged(raw, logged_tbl).await > before;
    match end {
        End::Released => assert!(landed, "the released write committed before the claim"),
        End::Killed => assert!(!landed, "the killed write never committed"),
    }

    // The owner changes while the old version's next write waits in its
    // fence.
    claimant
        .batch_execute(&format!(
            "update {SCHEMA}.trellis_instance set attached_version = '{NEW}'; \
             create table public.committed_at_claim as select xid from public.write_log"
        ))
        .await
        .expect("claim");
    insert(raw, "m", 10_000, 50).await;
    wait_until(
        "the old version's next write waits in its fence",
        BUDGET,
        async || a_write_waits_in_its_fence(raw, claimant_pid).await,
    )
    .await;
    claimant
        .batch_execute("commit")
        .await
        .expect("commit the claim");
    if end == End::Killed {
        holder.batch_execute("commit").await.expect("release");
    }

    old.shutdown().await.expect("the old version shuts down");
    let after: Vec<(String, i64)> = raw
        .query(
            "select tbl, count(*) from public.write_log \
             where xid not in (select xid from public.committed_at_claim) group by tbl",
            &[],
        )
        .await
        .expect("read the write log")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert!(
        after.is_empty(),
        "the old version committed writes after the claim: {after:?}"
    );

    // The owner's worker makes every target exact, once it has reclaimed
    // what the old version held when its releases were refused.
    let config = Config::from_dsn(db.dsn().to_string())
        .expect("config")
        .with_binary_version(NEW);
    let options = trellis::ClientOptions {
        staging_worker: true,
        application_threads: 2,
        reclaim_ttl: Duration::from_secs(2),
        heartbeat: HeartbeatDaemonConfig {
            interval: Duration::from_millis(500),
            ..Default::default()
        },
        ..Default::default()
    };
    let client = tokio::task::spawn_blocking({
        let config = config.clone();
        move || trellis::Client::start_with_config(config, options).expect("the owner's worker")
    })
    .await
    .expect("join");
    let new = Trellis::connect(config, TrellisOptions::default())
        .await
        .expect("the owner connects");
    converge(&new).await;
    assert_eq!(exact(raw, "m", "m_agg").await, 0, "exact under the owner");
    new.shutdown().await.expect("shutdown the handle");
    client.shutdown().await.expect("shutdown the worker");
}

async fn parked_drain(end: End) {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = connect(db.dsn()).await;
    let old = old_owner(&db, &raw).await;
    log_writes(&raw).await;
    let holder = connect(db.dsn()).await;
    holder
        .batch_execute("begin; lock table public.m_agg in exclusive mode")
        .await
        .expect("hold the target");
    insert(&raw, "m", 1000, 100).await;
    claim_over(&db, &raw, old, holder, "public.m_agg", "public.m_agg", end).await;
}

/// A drain parked mid-apply that then commits: the claim waits for it.
#[tokio::test]
async fn a_claim_waits_for_a_drain_parked_mid_apply() {
    parked_drain(End::Released).await;
}

/// A drain parked mid-apply whose backend is killed: the claim goes on,
/// and the drain's retry refuses.
#[tokio::test]
async fn a_claim_over_a_drain_killed_mid_apply() {
    parked_drain(End::Killed).await;
}

/// A seal parked writing the ring.
#[tokio::test]
async fn a_claim_waits_for_a_seal_parked_mid_transaction() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = connect(db.dsn()).await;
    let old = old_owner(&db, &raw).await;
    log_writes(&raw).await;
    let holder = connect(db.dsn()).await;
    holder
        .batch_execute(&format!(
            "begin; lock table {SCHEMA}.segments in exclusive mode"
        ))
        .await
        .expect("hold the ring");
    insert(&raw, "m", 1000, 100).await;
    let segments = format!("{SCHEMA}.segments");
    claim_over(&db, &raw, old, holder, &segments, &segments, End::Released).await;
}

/// A rebuild's chunk parked writing its target.
#[tokio::test]
async fn a_claim_waits_for_a_build_parked_mid_chunk() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = connect(db.dsn()).await;
    let old = old_owner(&db, &raw).await;
    raw.batch_execute(
        "create table public.b (id bigint primary key, g bigint not null); \
         create index on public.b (g); \
         insert into public.b select i, i % 7 from generate_series(1, 1000) i",
    )
    .await
    .expect("a second source");
    old.apply("TRANSFORM b_agg FROM b GROUP BY g SELECT g AS g, COUNT(*) AS n")
        .await
        .expect("define");
    crate::support::wait_live::wait_for_live(&old, "b_agg").await;
    log_writes(&raw).await;
    let holder = connect(db.dsn()).await;
    holder
        .batch_execute("begin; lock table public.b_agg in exclusive mode")
        .await
        .expect("hold the target");
    old.request_backfill("public.b").await.expect("rebuild");
    claim_over(
        &db,
        &raw,
        old,
        holder,
        "public.b_agg",
        "public.b_agg",
        End::Released,
    )
    .await;
    assert_eq!(
        exact(&raw, "b", "b_agg").await,
        0,
        "the rebuild finished exact"
    );
}

/// Whether some backend waits to take the handover lock exclusive: a
/// `migrate` queued behind the writes in flight.
async fn a_claim_waits(raw: &Client) -> bool {
    raw.query_one(
        "select exists (select 1 from pg_catalog.pg_locks \
         where locktype = 'advisory' and not granted and mode = 'ExclusiveLock' \
           and objsubid = 1 and ((classid::int8 << 32) | objid::int8) = $1)",
        &[&key()],
    )
    .await
    .expect("locks")
    .get(0)
}

/// #2324: a `migrate` of the new version catches a drain mid-apply, whose
/// backend dies. The drain's own release would be fenced out after the
/// claim, so the claim frees its claims and drainer rows itself, and the new
/// owner's worker drains those buckets at once: its reclaim TTL (an hour)
/// could not free them.
#[tokio::test]
async fn a_claim_frees_the_claims_of_a_drain_it_fences_out() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = connect(db.dsn()).await;
    let old = old_owner(&db, &raw).await;
    let holder = connect(db.dsn()).await;
    holder
        .batch_execute("begin; lock table public.m_agg in exclusive mode")
        .await
        .expect("hold the target");
    insert(&raw, "m", 1000, 100).await;
    let parked = parked_on(&raw, "public.m_agg").await;
    let held: i64 = raw
        .query_one(&format!("select count(*) from {SCHEMA}.seg_claims"), &[])
        .await
        .expect("claims")
        .get(0);
    assert!(held > 0, "the parked drain holds claims");

    let config = Config::from_dsn(db.dsn().to_string())
        .expect("config")
        .with_binary_version(NEW);
    let new = Trellis::connect(config.clone(), TrellisOptions::default())
        .await
        .expect("the new version connects");
    let claim = tokio::spawn(async move {
        new.migrate().await.expect("migrate claims");
        new
    });
    wait_until("the claim waits for the parked drain", BUDGET, async || {
        a_claim_waits(&raw).await
    })
    .await;
    raw.execute("select pg_terminate_backend($1)", &[&parked])
        .await
        .expect("kill the parked drain");
    let new = claim.await.expect("join the claim");

    let left: Vec<(String, i64)> = raw
        .query(
            &format!(
                "select 'seg_claims', count(*) from {SCHEMA}.seg_claims \
                 union all select 'drainers', count(*) from {SCHEMA}.drainers"
            ),
            &[],
        )
        .await
        .expect("leases")
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    assert_eq!(
        left,
        [("seg_claims".to_string(), 0), ("drainers".to_string(), 0)],
        "the claim freed what the old version held"
    );
    holder
        .batch_execute("commit")
        .await
        .expect("release the target");

    let options = trellis::ClientOptions {
        staging_worker: true,
        application_threads: 2,
        reclaim_ttl: Duration::from_secs(3600),
        ..Default::default()
    };
    let client = tokio::task::spawn_blocking({
        let config = config.clone();
        move || trellis::Client::start_with_config(config, options).expect("the owner's worker")
    })
    .await
    .expect("join");
    converge(&new).await;
    assert_eq!(exact(&raw, "m", "m_agg").await, 0, "exact under the owner");
    new.shutdown().await.expect("shutdown the handle");
    client.shutdown().await.expect("shutdown the worker");
    old.shutdown().await.expect("the old version shuts down");
}
