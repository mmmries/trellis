//! The write fence (#2300; ADR-0023): every write a background process
//! commits to the instance holds the handover lock, which only the fence
//! (`trellis::fence`) takes in it, so a claim waits for it. The registry is
//! the exception (rule 9 of #2300): a process standing by keeps its row fresh.
//!
//! The lint in `clippy.toml` sees every transaction; this sees what it
//! can't, an autocommit write. A statement trigger on every table of the
//! instance and on the targets logs each write from a session marked
//! `trellis.fence_probe = on` that doesn't hold the handover lock; the
//! background client runs on marked sessions, the test's own setup on
//! unmarked ones. It sees only the paths the run takes.

use std::time::Duration;

use testkit::{TestCluster, TestDatabase};
use tokio_postgres::Client;
use trellis::{Config, Trellis, TrellisOptions};

use crate::support::pipeline::connect;

const SCHEMA: &str = trellis::config::DEFAULT_SCHEMA;

const BUDGET: Duration = Duration::from_secs(60);

/// The tables whose writes are exempt: rule 9's registry.
const EXEMPT: &[&str] = &["worker_registry"];

fn probe_sql() -> String {
    let key = trellis::handover::handover_lock_key(SCHEMA);
    format!(
        "create table public.fence_probe_log (tbl text, query text); \
         create function public.fence_probe() returns trigger language plpgsql as $$ \
         begin \
           if current_setting('trellis.fence_probe', true) = 'on' and not exists ( \
               select 1 from pg_catalog.pg_locks \
               where pid = pg_catalog.pg_backend_pid() and locktype = 'advisory' \
                 and granted and objsubid = 1 \
                 and ((classid::int8 << 32) | objid::int8) = {key}) then \
             insert into public.fence_probe_log \
               values (tg_table_schema || '.' || tg_table_name, current_query()); \
           end if; \
           return null; \
         end $$"
    )
}

/// Puts the probe on every table of the instance and on the public targets
/// that lack it.
async fn probe_every_table(raw: &Client) {
    let exempt = EXEMPT
        .iter()
        .map(|t| format!("'{t}'"))
        .collect::<Vec<_>>()
        .join(", ");
    raw.batch_execute(&format!(
        "do $$ declare t regclass; begin \
           for t in select c.oid from pg_catalog.pg_class c \
                    join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
                    where c.relkind in ('r', 'p') \
                      and (n.nspname = '{SCHEMA}' and c.relname not in ({exempt}) \
                           or n.nspname = 'public' and c.relname in ('m_copy', 'm_agg')) \
                      and not exists (select 1 from pg_catalog.pg_trigger g \
                                      where g.tgrelid = c.oid and g.tgname = 'fence_probe') \
           loop \
             execute format('create trigger fence_probe after insert or update or delete \
                             or truncate on %s for each statement \
                             execute function public.fence_probe()', t); \
           end loop; \
         end $$"
    ))
    .await
    .expect("install the probe");
}

async fn unfenced(raw: &Client) -> Vec<(String, String)> {
    raw.query(
        "select distinct tbl, query from public.fence_probe_log",
        &[],
    )
    .await
    .expect("read the probe log")
    .iter()
    .map(|row| (row.get(0), row.get(1)))
    .collect()
}

fn marked(db: &TestDatabase) -> Config {
    Config::from_dsn(format!("{} options='-c trellis.fence_probe=on'", db.dsn())).expect("config")
}

async fn converge(handle: &Trellis) {
    let token = handle.watermark_token().await.expect("token");
    handle
        .await_converged(token, BUDGET)
        .await
        .expect("converged");
}

/// Every write of a running staging worker and drain thread (capture
/// install, seals, drains of a 1-1 and an aggregate, builds, retirement,
/// tombstone collection, reclaims) and of the calls that define them is
/// fenced.
#[tokio::test]
async fn every_background_write_is_fenced() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = connect(db.dsn()).await;
    raw.batch_execute(
        "create table public.m (id int primary key, g int, v int); create index on public.m (g); \
         insert into public.m select i, i % 5, i from generate_series(1, 200) i",
    )
    .await
    .expect("source");
    raw.batch_execute(&probe_sql())
        .await
        .expect("probe function");
    probe_every_table(&raw).await;

    let options = trellis::ClientOptions {
        staging_worker: true,
        application_threads: 2,
        maintenance_interval: Duration::from_millis(20),
        housekeeping_interval: Duration::from_millis(20),
        reconcile_interval: Duration::from_millis(50),
        ..Default::default()
    };
    let config = marked(&db);
    let client = tokio::task::spawn_blocking(move || {
        trellis::Client::start_with_config(config, options).expect("start the client")
    })
    .await
    .expect("join");
    let handle = Trellis::connect(marked(&db), TrellisOptions::default())
        .await
        .expect("connect");
    handle
        .apply("TRANSFORM m_copy FROM m SELECT g AS g, v AS v")
        .await
        .expect("define a 1-1");
    handle
        .apply("TRANSFORM m_agg FROM m GROUP BY g SELECT g AS g, SUM(v) AS total")
        .await
        .expect("define an aggregate");
    probe_every_table(&raw).await;
    for definition in ["m_copy", "m_agg"] {
        crate::support::wait_live::wait_for_live(&handle, definition).await;
    }
    probe_every_table(&raw).await;

    for round in 0..5 {
        raw.batch_execute(&format!(
            "insert into public.m select i, i % 5, i from generate_series({lo}, {hi}) i; \
             update public.m set v = v + 1 where id % 3 = 0; \
             delete from public.m where id % 7 = {round}",
            lo = 1000 + round * 100,
            hi = 1099 + round * 100,
        ))
        .await
        .expect("writes");
        converge(&handle).await;
    }
    let copied: i64 = raw
        .query_one(
            "select count(*) from public.m full join public.m_copy c using (id) \
             where m.v is distinct from c.v",
            &[],
        )
        .await
        .expect("compare")
        .get(0);
    assert_eq!(copied, 0, "m_copy is exact");

    handle.shutdown().await.expect("shutdown the handle");
    client.shutdown().await.expect("shutdown the client");
    let left = unfenced(&raw).await;
    assert!(left.is_empty(), "unfenced background writes: {left:#?}");
}
