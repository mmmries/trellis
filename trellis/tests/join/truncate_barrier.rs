//! The per-table truncate barrier (R9 in ADR-0002, rule 11 of #2193;
//! `docs/decisions/0019-join-transforms.md#truncate-of-either-side-excludes-writers-of-both-behind-a-two-sided-barrier`):
//! drain orders the real claim query allows end with every target exact.
//!
//! One database holds aggregate `JOIN`s, 1-1 `JOIN`s, stars of 2–5 tables,
//! chains, a partitioned root and a group-basis target. The pins drain the
//! cross-table orders the barrier allows (a batch of other tables before an
//! earlier truncate, a truncate before an earlier batch of other tables) and
//! check floor locality (rule 35). `property_truncate_barrier_reorders_converge`
//! (`#[ignore]`d, run by the GitHub nightly) draws batches and drains them
//! with several concurrent workers, each claiming from
//! `apply::claimable_segments`. Every other case aims at one order of a
//! truncate and a batch of a joined table (`AIMS`, in rotation); the rest
//! rotate through the table groups. Stragglers, batches with no table lists
//! and a peer stalled on a half-drained claim are drawn in both.
//!
//! Run the property with
//! `TRUNCATE_BARRIER_CASES=<n> TRUNCATE_BARRIER_SEED=<s> cargo test -p trellis
//! --test join truncate_barrier::property_ -- --ignored`. Its controls are the
//! `drain_barrier_off`, `join1_truncate_keeps_later_joined` and
//! `join_truncate_raises_from_floor` plants (`TRELLIS_TEST_PLANT`).
//! `TRUNCATE_BARRIER_GROUP=<i>` holds every case to `GROUPS[i]`.
//!
//! The ring has four slots, so at most three batches are undrained at once
//! and most reorders are of two batches.

use crate::support::drain_driver::{self, Driver, int4};
use crate::support::star;
use trellis::staging::apply;

use std::collections::{BTreeSet, HashMap};

use trellis::defs::ValueType;
use trellis::integer::IntWidth;

const DDL: &str = "create table public.a (id integer primary key, ga integer, k integer, x integer); \
     create table public.b (id integer primary key, k integer, gb integer, y integer); \
     create index on public.a (k); create index on public.b (k); \
     create table public.a1 (id integer primary key, k1 integer, k2 integer, k3 integer, \
         k4 integer, x integer); \
     create index on public.a1 (k1); create index on public.a1 (k2); \
     create index on public.a1 (k3); create index on public.a1 (k4); \
     create table public.b1 (id integer primary key, k integer, w integer); \
     create unique index on public.b1 (k); \
     create table public.b2 (id integer primary key, k integer, w integer); \
     create unique index on public.b2 (k); \
     create table public.b3 (id integer primary key, k integer, w integer); \
     create unique index on public.b3 (k); \
     create table public.b4 (id integer primary key, k integer, w integer); \
     create unique index on public.b4 (k); \
     create table public.pa (id integer, ga integer, k integer not null, x integer, \
         primary key (id, k)) partition by hash (k); \
     create table public.pa_0 partition of public.pa for values with (modulus 3, remainder 0); \
     create table public.pa_1 partition of public.pa for values with (modulus 3, remainder 1); \
     create table public.pa_2 partition of public.pa for values with (modulus 3, remainder 2); \
     create index on public.pa (k)";

const CAPTURED: [&str; 8] = [
    "public.a",
    "public.b",
    "public.a1",
    "public.b1",
    "public.b2",
    "public.b3",
    "public.b4",
    "public.pa",
];

const BASE: [&str; 12] = [
    "TRANSFORM l FROM public.a LEFT JOIN public.b ON a.k = b.k GROUP BY a.ga, b.gb \
     WITHOUT SOURCE INDEX SELECT a.ga AS ga, b.gb AS gb, COUNT(*) AS n, COUNT(a.x) AS cx, \
     SUM(a.x) AS sx, COUNT(b.y) AS cy, SUM(b.y) AS sy",
    "TRANSFORM i FROM public.a JOIN public.b ON a.k = b.k GROUP BY a.ga, b.gb \
     WITHOUT SOURCE INDEX SELECT a.ga AS ga, b.gb AS gb, COUNT(*) AS n, COUNT(a.x) AS cx, \
     SUM(a.x) AS sx, COUNT(b.y) AS cy, SUM(b.y) AS sy",
    "TRANSFORM ib FROM public.a JOIN public.b ON a.k = b.k GROUP BY b.gb \
     WITHOUT SOURCE INDEX SELECT b.gb AS gb, COUNT(*) AS n, SUM(a.x) AS sx",
    "TRANSFORM j2 FROM public.a1 LEFT JOIN public.b1 ON a1.k1 = b1.k \
     SELECT a1.x + COALESCE(b1.w, 0) AS total, b1.w AS w1",
    "TRANSFORM ji2 FROM public.a1 INNER JOIN public.b1 ON a1.k1 = b1.k \
     SELECT a1.x + COALESCE(b1.w, 0) AS total, b1.w AS w1",
    "TRANSFORM s_li FROM public.a1 LEFT JOIN public.b1 ON a1.k1 = b1.k \
     INNER JOIN public.b2 ON a1.k2 = b2.k SELECT b1.w AS w1, b2.w AS w2, a1.x AS x",
    "TRANSFORM s_il FROM public.a1 INNER JOIN public.b1 ON a1.k1 = b1.k \
     LEFT JOIN public.b2 ON a1.k2 = b2.k SELECT b1.w AS w1, b2.w AS w2, a1.x AS x",
    "TRANSFORM s4 FROM public.a1 LEFT JOIN public.b1 ON a1.k1 = b1.k \
     INNER JOIN public.b2 ON a1.k2 = b2.k LEFT JOIN public.b3 ON a1.k3 = b3.k \
     SELECT b1.w AS w1, b2.w AS w2, b3.w AS w3, a1.x AS x",
    "TRANSFORM s5 FROM public.a1 INNER JOIN public.b1 ON a1.k1 = b1.k \
     LEFT JOIN public.b2 ON a1.k2 = b2.k LEFT JOIN public.b3 ON a1.k3 = b3.k \
     INNER JOIN public.b4 ON a1.k4 = b4.k \
     SELECT b1.w AS w1, b2.w AS w2, b3.w AS w3, b4.w AS w4, a1.x AS x",
    // Overflows (int4) iff a1.x = 20 and b1.w in (49, 50): a held key, set
    // by either table's change.
    "TRANSFORM jq FROM public.a1 LEFT JOIN public.b1 ON a1.k1 = b1.k \
     SELECT a1.x * COALESCE(b1.w, 0) * 2200000 AS big, b1.w AS w1",
    "TRANSFORM pl FROM public.pa LEFT JOIN public.b ON pa.k = b.k GROUP BY pa.ga, b.gb \
     WITHOUT SOURCE INDEX SELECT pa.ga AS ga, b.gb AS gb, COUNT(*) AS n, SUM(pa.x) AS sx, \
     SUM(b.y) AS sy",
    "TRANSFORM bt FROM public.b GROUP BY k SELECT SUM(y) AS ys, COUNT(*) AS nb",
];

fn chained() -> Vec<(&'static str, Vec<(&'static str, ValueType)>)> {
    let i8 = ValueType::Integer(IntWidth::Int8);
    vec![
        (
            "TRANSFORM jt FROM public.a1 LEFT JOIN public.bt ON a1.k1 = bt.k \
             SELECT a1.x AS x, bt.ys AS ys, bt.nb AS nb",
            vec![
                ("id", int4()),
                ("k1", int4()),
                ("k2", int4()),
                ("x", int4()),
            ],
        ),
        (
            "TRANSFORM chl FROM public.l GROUP BY ga WITHOUT SOURCE INDEX \
             SELECT SUM(n) AS sn, COUNT(*) AS c",
            vec![
                ("ga", int4()),
                ("gb", int4()),
                ("n", i8),
                ("cx", i8),
                ("sx", i8),
                ("cy", i8),
                ("sy", i8),
            ],
        ),
        (
            "TRANSFORM cj FROM public.j2 GROUP BY w1 WITHOUT SOURCE INDEX \
             SELECT COUNT(*) AS c, SUM(total) AS st",
            vec![("id", int4()), ("total", int4()), ("w1", int4())],
        ),
    ]
}

const L_ORACLE: &str = "select a.ga, b.gb, count(*) n, count(a.x), sum(a.x), count(b.y), sum(b.y) \
     from public.a left join public.b on a.k = b.k group by a.ga, b.gb";

fn o(n: usize) -> String {
    (1..=n)
        .map(|i| i.to_string())
        .collect::<Vec<_>>()
        .join(", ")
}

fn oracles(dyns: &[String]) -> Vec<(String, String, String)> {
    let mut v: Vec<(String, String, String)> = vec![
        (
            "l".into(),
            format!(
                "select ga, gb, n, cx, sx, cy, sy from public.l order by {}",
                o(7)
            ),
            format!("{L_ORACLE} order by {}", o(7)),
        ),
        (
            "i".into(),
            format!(
                "select ga, gb, n, cx, sx, cy, sy from public.i order by {}",
                o(7)
            ),
            format!(
                "select a.ga, b.gb, count(*), count(a.x), sum(a.x), count(b.y), sum(b.y) \
                 from public.a join public.b on a.k = b.k group by a.ga, b.gb order by {}",
                o(7)
            ),
        ),
        (
            "ib".into(),
            format!("select gb, n, sx from public.ib order by {}", o(3)),
            format!(
                "select b.gb, count(*), sum(a.x) from public.a join public.b on a.k = b.k \
                 group by b.gb order by {}",
                o(3)
            ),
        ),
        (
            "j2".into(),
            format!("select id, total, w1 from public.j2 order by {}", o(3)),
            format!(
                "select a1.id, a1.x + coalesce(b1.w, 0), b1.w from public.a1 \
                 left join public.b1 on a1.k1 = b1.k order by {}",
                o(3)
            ),
        ),
        (
            "ji2".into(),
            format!("select id, total, w1 from public.ji2 order by {}", o(3)),
            format!(
                "select a1.id, a1.x + coalesce(b1.w, 0), b1.w from public.a1 \
                 join public.b1 on a1.k1 = b1.k order by {}",
                o(3)
            ),
        ),
        (
            "s_li".into(),
            format!("select id, w1, w2, x from public.s_li order by {}", o(4)),
            format!(
                "select a1.id, b1.w, b2.w, a1.x from public.a1 left join public.b1 on a1.k1 = b1.k \
                 join public.b2 on a1.k2 = b2.k order by {}",
                o(4)
            ),
        ),
        (
            "s_il".into(),
            format!("select id, w1, w2, x from public.s_il order by {}", o(4)),
            format!(
                "select a1.id, b1.w, b2.w, a1.x from public.a1 join public.b1 on a1.k1 = b1.k \
                 left join public.b2 on a1.k2 = b2.k order by {}",
                o(4)
            ),
        ),
        (
            "s4".into(),
            format!("select id, w1, w2, w3, x from public.s4 order by {}", o(5)),
            format!(
                "select a1.id, b1.w, b2.w, b3.w, a1.x from public.a1 \
                 left join public.b1 on a1.k1 = b1.k join public.b2 on a1.k2 = b2.k \
                 left join public.b3 on a1.k3 = b3.k order by {}",
                o(5)
            ),
        ),
        (
            "s5".into(),
            format!(
                "select id, w1, w2, w3, w4, x from public.s5 order by {}",
                o(6)
            ),
            format!(
                "select a1.id, b1.w, b2.w, b3.w, b4.w, a1.x from public.a1 \
                 join public.b1 on a1.k1 = b1.k left join public.b2 on a1.k2 = b2.k \
                 left join public.b3 on a1.k3 = b3.k join public.b4 on a1.k4 = b4.k order by {}",
                o(6)
            ),
        ),
        (
            "jq".into(),
            format!("select id, big, w1 from public.jq order by {}", o(3)),
            format!(
                "select a1.id, a1.x * coalesce(b1.w, 0) * 2200000, b1.w from public.a1 \
                 left join public.b1 on a1.k1 = b1.k order by {}",
                o(3)
            ),
        ),
        (
            "pl".into(),
            format!("select ga, gb, n, sx, sy from public.pl order by {}", o(5)),
            format!(
                "select pa.ga, b.gb, count(*), sum(pa.x), sum(b.y) from public.pa \
                 left join public.b on pa.k = b.k group by pa.ga, b.gb order by {}",
                o(5)
            ),
        ),
        (
            "bt".into(),
            format!("select k, ys, nb from public.bt order by {}", o(3)),
            format!(
                "select k, sum(y), count(*) from public.b group by k order by {}",
                o(3)
            ),
        ),
        (
            "jt".into(),
            format!("select id, x, ys, nb from public.jt order by {}", o(4)),
            format!(
                "select a1.id, a1.x, bt.ys, bt.nb from public.a1 left join \
                 (select k, sum(y) ys, count(*) nb from public.b group by k) bt on a1.k1 = bt.k \
                 order by {}",
                o(4)
            ),
        ),
        (
            "chl".into(),
            format!("select ga, sn, c from public.chl order by {}", o(3)),
            format!(
                "select ga, sum(n), count(*) from ({L_ORACLE}) l group by ga order by {}",
                o(3)
            ),
        ),
        (
            "cj".into(),
            format!("select w1, c, st from public.cj order by {}", o(3)),
            format!(
                "select b1.w, count(*), sum(a1.x + coalesce(b1.w, 0)) from public.a1 \
                 left join public.b1 on a1.k1 = b1.k group by b1.w order by {}",
                o(3)
            ),
        ),
    ];
    for name in dyns {
        v.push((
            name.clone(),
            format!("select ga, n, sy, sx from public.{name} order by {}", o(4)),
            format!(
                "select a.ga, count(*), sum(b.y), sum(a.x) from public.a left join public.b \
                 on a.k = b.k group by a.ga order by {}",
                o(4)
            ),
        ));
    }
    v
}

const JOIN_SETS: [&[&str]; 6] = [
    &["public.a", "public.b"],
    &[
        "public.a1",
        "public.b1",
        "public.b2",
        "public.b3",
        "public.b4",
    ],
    &["public.a1", "public.bt"],
    &["public.a1", "public.b"],
    &["public.l", "public.a", "public.b"],
    &["public.pa", "public.b"],
];

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn chance(&mut self, p: f64) -> bool {
        (self.next() % 10_000) as f64 / 10_000.0 < p
    }
    fn v(&mut self, lo: i64, hi: i64, null: f64) -> String {
        if self.chance(null) {
            "null".into()
        } else {
            (lo + self.below((hi - lo + 1) as u64) as i64).to_string()
        }
    }
    /// a1.x: 20 (the overflow value) 6% of the time.
    fn ax(&mut self) -> String {
        if self.chance(0.06) {
            "20".into()
        } else {
            self.v(-5, 19, 0.1)
        }
    }
    /// b1.w: 49/50 (the overflow values) 12% of the time.
    fn bw(&mut self) -> String {
        if self.chance(0.12) {
            self.v(49, 50, 0.0)
        } else {
            self.v(-5, 48, 0.1)
        }
    }
}

fn stmt(r: &mut Rng, table: &str) -> String {
    let id = r.v(1, 40, 0.0);
    match table {
        "a" => match r.below(6) {
            0 | 1 => format!(
                "insert into public.a values ({}, {}, {}, {}) on conflict do nothing",
                r.v(1, 40, 0.0),
                r.v(0, 3, 0.1),
                r.v(1, 6, 0.1),
                r.v(-5, 20, 0.1)
            ),
            2 => format!("update public.a set k = {} where id = {id}", r.v(1, 6, 0.1)),
            3 => format!(
                "update public.a set ga = {}, x = {} where id = {id}",
                r.v(0, 3, 0.1),
                r.v(-5, 20, 0.1)
            ),
            4 => format!("delete from public.a where id = {id}"),
            _ => format!(
                "update public.a set k = coalesce(k, 0) % 6 + 1 where id between {id} and {id} + 5"
            ),
        },
        "pa" => match r.below(5) {
            0 | 1 => format!(
                "insert into public.pa values ({}, {}, {}, {}) on conflict do nothing",
                r.v(1, 40, 0.0),
                r.v(0, 3, 0.1),
                r.v(1, 6, 0.0),
                r.v(-5, 20, 0.1)
            ),
            2 => format!(
                "update public.pa set k = {} where id = {id}",
                r.v(1, 6, 0.0)
            ),
            3 => format!(
                "update public.pa set ga = {}, x = {} where id = {id}",
                r.v(0, 3, 0.1),
                r.v(-5, 20, 0.1)
            ),
            _ => format!("delete from public.pa where id = {id}"),
        },
        "b" => {
            let id = r.v(1, 20, 0.0);
            match r.below(5) {
                0 | 1 => format!(
                    "insert into public.b values ({}, {}, {}, {}) on conflict do nothing",
                    r.v(1, 20, 0.0),
                    r.v(1, 6, 0.1),
                    r.v(0, 3, 0.1),
                    r.v(-5, 20, 0.1)
                ),
                2 => format!("update public.b set k = {} where id = {id}", r.v(1, 6, 0.1)),
                3 => format!(
                    "update public.b set gb = {}, y = {} where id = {id}",
                    r.v(0, 3, 0.1),
                    r.v(-5, 20, 0.1)
                ),
                _ => format!("delete from public.b where id = {id}"),
            }
        }
        "a1" => match r.below(6) {
            0 | 1 => format!(
                "insert into public.a1 values ({}, {}, {}, {}, {}, {}) on conflict do nothing",
                r.v(1, 40, 0.0),
                r.v(1, 10, 0.1),
                r.v(1, 10, 0.1),
                r.v(1, 10, 0.1),
                r.v(1, 10, 0.1),
                r.ax()
            ),
            2 => format!(
                "update public.a1 set k1 = {}, x = {} where id = {id}",
                r.v(1, 10, 0.1),
                r.ax()
            ),
            3 => format!(
                "update public.a1 set k2 = {} where id = {id}",
                r.v(1, 10, 0.1)
            ),
            4 => format!(
                "update public.a1 set k3 = {}, k4 = {} where id = {id}",
                r.v(1, 10, 0.1),
                r.v(1, 10, 0.1)
            ),
            _ => format!("delete from public.a1 where id = {id}"),
        },
        t @ ("b1" | "b2" | "b3" | "b4") => {
            let id = r.v(1, 12, 0.0);
            let w = if t == "b1" { r.bw() } else { r.v(-5, 50, 0.1) };
            match r.below(5) {
                0 | 1 => format!(
                    "insert into public.{t} values ({}, {}, {w}) on conflict do nothing",
                    r.v(1, 12, 0.0),
                    r.v(1, 10, 0.1),
                ),
                2 => format!(
                    "update public.{t} set k = {} where id = {id}",
                    r.v(1, 10, 0.1)
                ),
                3 => format!("update public.{t} set w = {w} where id = {id}"),
                _ => format!("delete from public.{t} where id = {id}"),
            }
        }
        _ => unreachable!("{table}"),
    }
}

/// A fenced, undrained batch and its recorded tables (`None`: every table).
#[derive(Debug, Clone)]
struct Batch {
    seq: i64,
    src: Option<BTreeSet<String>>,
    trunc: Option<BTreeSet<String>>,
}

fn tables(x: &Option<BTreeSet<String>>) -> BTreeSet<String> {
    x.clone().unwrap_or_default()
}

fn in_one_join(t: &BTreeSet<String>, s: &BTreeSet<String>) -> bool {
    JOIN_SETS.iter().any(|set| {
        t.iter().any(|x| set.contains(&x.as_str())) && s.iter().any(|x| set.contains(&x.as_str()))
    })
}

async fn undrained(client: &tokio_postgres::Client) -> Vec<Batch> {
    let rows = client
        .query(
            "select seg_seq, src_tables, truncated_tables from segments \
             where state in ('sealed', 'draining') and fence_snapshot is not null \
               and drained_mask <> ((1::bigint << bucket_count) - 1) order by seg_seq",
            &[],
        )
        .await
        .expect("undrained");
    rows.iter()
        .map(|r| Batch {
            seq: r.get(0),
            src: r
                .get::<_, Option<Vec<String>>>(1)
                .map(|v| v.into_iter().collect()),
            trunc: r
                .get::<_, Option<Vec<String>>>(2)
                .map(|v| v.into_iter().collect()),
        })
        .collect()
}

async fn exec(d: &Driver, sql: &str) {
    let _ = d.user().await.batch_execute(sql).await;
}

async fn count(d: &Driver, sql: &str) -> i64 {
    d.ctl.query_one(sql, &[]).await.expect(sql).get(0)
}

#[derive(Default, Debug)]
struct Tally {
    cases: u64,
    drain_steps: u64,
    concurrent_steps: u64,
    claims: u64,
    production_claims: u64,
    coalesced_claims: u64,
    coalesced_segments: u64,
    coalesced_over_trunc: u64,
    fwd_cross: u64,
    fwd_cross_join: u64,
    rev_cross: u64,
    rev_cross_join: u64,
    builds: u64,
    dyn_join_builds: u64,
    reorder_during_dyn_build: u64,
    gc: u64,
    hop_seals: u64,
    truncates: u64,
    leaf_truncates: u64,
    schema_changes: u64,
    held_drains: u64,
    held_cross_reorders: u64,
    releases: u64,
    planted_holds: u64,
    fuse_resumes: u64,
    max_undrained: u64,
    deep_picks: u64,
    aimed: u64,
    stragglers: u64,
    null_lists: u64,
    stalls: u64,
    reclaims: u64,
    definition_resumes: u64,
}

async fn start() -> Driver {
    let cols = [
        ("id", int4()),
        ("ga", int4()),
        ("gb", int4()),
        ("k", int4()),
        ("k1", int4()),
        ("k2", int4()),
        ("k3", int4()),
        ("k4", int4()),
        ("x", int4()),
        ("y", int4()),
        ("w", int4()),
    ];
    let mut d = Driver::start(DDL, &cols, &BASE, &CAPTURED).await;
    for (def, cols) in chained() {
        let cols: HashMap<String, ValueType> =
            cols.into_iter().map(|(n, t)| (n.to_string(), t)).collect();
        trellis::defs::install_definition(d.pool(), def, &cols, "public")
            .await
            .unwrap_or_else(|e| panic!("{def}: {e:?}"));
    }
    trellis::intake::harness::start_registered_builds(d.pool())
        .await
        .expect("start builds");
    trellis::staging::build::settle_builds(d.pool()).await;
    d.settle().await;
    pass(&mut d).await;
    d.settle().await;
    let not_live = d
        .rows("select target_table, status from transform_definitions where status <> 'live'")
        .await;
    assert!(not_live.is_empty(), "{not_live:?}");
    d
}

async fn pass(d: &mut Driver) {
    let desired = trellis::defs::tables_to_capture(d.pool())
        .await
        .expect("tables to capture");
    let outcome = trellis::capture::reconcile::reconcile(
        &mut d.ctl,
        trellis::config::DEFAULT_SCHEMA,
        &desired,
        std::time::Instant::now() + std::time::Duration::from_secs(5),
    )
    .await
    .expect("pass");
    assert!(outcome.failed.is_empty(), "{:?}", outcome.failed);
}

async fn correct(d: &Driver) {
    trellis::staging::partition_correction::run_pending(
        d.pool(),
        &trellis::staging::partition_correction::Options::default(),
    )
    .await
    .expect("run the pending corrections");
}

/// `Driver::settle` but a held key's parked work isn't "pending" here.
async fn soft_settle(d: &mut Driver, ctx: &str) {
    for _ in 0..24 {
        let b = d.seal().await;
        d.drain(b, "soft").await;
        d.run_fan_outs().await;
        d.retire().await;
        d.collect_tombstones().await;
        let rows = count(
            d,
            &format!(
                "select coalesce((select row_count from segments where seg_seq = {b}), 0)::bigint"
            ),
        )
        .await;
        let fan = count(d, "select count(*) from join1_fan_out").await;
        if rows == 0 && fan == 0 {
            return;
        }
    }
    panic!("{ctx}: soft settle: no quiescence");
}

async fn define_dyn(d: &Driver, name: &str) {
    let cols: HashMap<String, ValueType> =
        [("id", int4()), ("ga", int4()), ("k", int4()), ("x", int4())]
            .into_iter()
            .map(|(n, t)| (n.to_string(), t))
            .collect();
    let def = format!(
        "TRANSFORM {name} FROM public.a LEFT JOIN public.b ON a.k = b.k GROUP BY a.ga \
         WITHOUT SOURCE INDEX SELECT a.ga AS ga, COUNT(*) AS n, SUM(b.y) AS sy, SUM(a.x) AS sx"
    );
    trellis::defs::install_definition(d.pool(), &def, &cols, "public")
        .await
        .unwrap_or_else(|e| panic!("{def}: {e:?}"));
    trellis::intake::harness::start_registered_builds(d.pool())
        .await
        .expect("start the build");
}

/// Repairs the overflow rows, releases every held key, settles, then
/// compares every target with its query, nothing held and every definition
/// live.
async fn check(d: &mut Driver, ctx: &str, walk: bool, dyns: &[String], t: &mut Tally) {
    exec(
        d,
        "update public.a1 set x = 0 where x = 20; update public.b1 set w = 0 where w >= 49",
    )
    .await;
    for _ in 0..4 {
        trellis::staging::build::settle_builds_with(d.pool(), 3).await;
        soft_settle(d, ctx).await;
        correct(d).await;
        soft_settle(d, ctx).await;
        // Only `jq`'s planted overflows may hold keys or trip a fuse: the
        // release, `RESUME` and column resume below each re-derive from the
        // live sources, so any other hold would hide a wrong target.
        let stray = d
            .rows(
                "select d.target_table, p.key, p.sqlstate, p.last_error from poison p \
                 join transform_definitions d on d.id = p.transform_id \
                 where replace(d.target_table, 'public.', '') <> 'jq' \
                 or p.sqlstate is distinct from '22003' \
                 union all select target_table, status, null, null from transform_definitions \
                 where status = 'quarantined' and replace(target_table, 'public.', '') <> 'jq' \
                 union all select transform_table, column_name, null, null from column_status \
                 where local_fuse \
                 and (replace(transform_table, 'public.', ''), column_name) <> ('jq', 'big')",
            )
            .await;
        assert!(
            stray.is_empty(),
            "{ctx}: held or fused beyond jq's overflows: {stray:?}"
        );
        // Enough held keys trip the definition's fuse (`jq`'s overflows);
        // `RESUME` it now that the repair removed them.
        let fused = d
            .rows("select target_table from transform_definitions where status = 'quarantined'")
            .await;
        for target in &fused {
            let target = target.trim_matches(['(', ')']);
            trellis::staging::quarantine::resume_transform(d.pool(), target)
                .await
                .unwrap_or_else(|e| panic!("{ctx}: resume {target}: {e:?}"));
            t.definition_resumes += 1;
        }
        if !fused.is_empty() {
            trellis::intake::harness::start_registered_builds(d.pool())
                .await
                .expect("start the re-derive builds");
            continue;
        }
        let held = d
            .ctl
            .query(
                "select d.target_table, p.src_table, p.key from poison p \
                 join transform_definitions d on d.id = p.transform_id",
                &[],
            )
            .await
            .expect("poison");
        if held.is_empty() {
            break;
        }
        for row in held {
            let target: String = row.get(0);
            let name = target.trim_start_matches("public.").to_string();
            let (src, key): (String, String) = (row.get(1), row.get(2));
            let _ = trellis::staging::quarantine::release_key(d.pool(), &name, &src, &key).await;
            t.releases += 1;
        }
    }
    // A column fuse (5 distinct failing keys) pauses the column; resume it
    // now that the repair removed the overflow, and rebuild the field.
    let fused = d
        .ctl
        .query(
            "select transform_table, column_name from column_status where local_fuse",
            &[],
        )
        .await
        .expect("column_status");
    for row in fused {
        let (target, column): (String, String) = (row.get(0), row.get(1));
        let bare = target.trim_start_matches("public.").to_string();
        // A column resumes only while its definition is live or
        // re-deriving; the rebuild a drained `TRUNCATE` of a joined table
        // starts must end first.
        let mut tries = 0;
        loop {
            let resumed =
                match trellis::staging::quarantine::resume_column(d.pool(), &target, &column).await
                {
                    Ok(_) => Ok(()),
                    Err(_) => trellis::staging::quarantine::resume_column(d.pool(), &bare, &column)
                        .await
                        .map(|_| ()),
                };
            match resumed {
                Ok(()) => break,
                Err(trellis::staging::ApplyError::DefinitionNotLive { .. }) if tries < 3 => {
                    tries += 1;
                    trellis::staging::build::settle_builds_with(d.pool(), 3).await;
                    soft_settle(d, ctx).await;
                }
                Err(e) => {
                    let status = d
                        .rows("select target_table, status, build from transform_definitions")
                        .await;
                    panic!("{ctx}: resume column {target}.{column}: {e:?}; {status:?}");
                }
            }
        }
        t.fuse_resumes += 1;
    }
    trellis::staging::build::settle_builds_with(d.pool(), 3).await;
    soft_settle(d, ctx).await;
    let bad = d
        .rows(
            "select target_table, status from transform_definitions where status <> 'live' \
             union all select 'poison', key from poison union all select 'held', key from poison_held \
             union all select 'column', column_name from column_status",
        )
        .await;
    assert!(bad.is_empty(), "{ctx}: not live or still held: {bad:?}");
    for (name, actual, expected) in oracles(dyns) {
        let (a, e) = (d.rows(&actual).await, d.rows(&expected).await);
        assert_eq!(
            a, e,
            "{ctx}: target {name} (left) differs from its query (right)"
        );
        if walk {
            let div = star::self_check(d, &format!("public.{name}"), 100).await;
            assert!(div.is_empty(), "{ctx}: self_check {name}: {div:?}");
        }
    }
    let dl = d.deadlocks_logged();
    assert!(dl.is_empty(), "{ctx}: {dl:?}");
}

async fn seed(d: &mut Driver, r: &mut Rng) {
    for t in [
        "a", "a", "b", "a1", "a1", "b1", "b2", "b3", "b4", "pa", "pa",
    ] {
        for _ in 0..15 {
            let s = stmt(r, t);
            if s.starts_with("insert") {
                exec(d, &s).await;
            }
        }
    }
}

const GROUPS: [&[&str]; 5] = [
    &["a", "b"],
    &["a1", "b1", "b2"],
    &["a1", "b"],
    &["a1", "b1", "b2", "b3", "b4"],
    &["pa", "b"],
];

/// How a worker picks from the claimable set.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    /// `next_claimable_segments`, as a drain worker does.
    Production,
    /// One truncate-bearing batch, or any plain ones, at random.
    Random,
    /// Plain batches first: a batch drained above an undrained truncate.
    Forward,
    /// A truncate-bearing batch first: a truncate drained above an
    /// undrained batch.
    Reverse,
}

/// An aimed case in `GROUPS[.0]`: a `TRUNCATE .1` batch and a batch of `.2`
/// only, sealed in the order `.3` then reverses (`Forward`: the truncate
/// sealed first, `Reverse`: second), with every table refilled first so
/// the two tables' rows join. Some workers claim in that direction.
/// `[a1][b1]` forward and `[b][a]` reverse come round twice.
#[derive(Debug)]
struct Aim(usize, &'static str, &'static str, Mode);

const AIMS: [Aim; 20] = [
    Aim(1, "a1", "b1", Mode::Forward),
    Aim(0, "b", "a", Mode::Reverse),
    Aim(0, "a", "b", Mode::Forward),
    Aim(1, "b1", "a1", Mode::Reverse),
    Aim(4, "b", "pa", Mode::Reverse),
    Aim(1, "b1", "b1", Mode::Forward),
    Aim(3, "a1", "b3", Mode::Forward),
    Aim(1, "b2", "a1", Mode::Reverse),
    Aim(0, "b", "a", Mode::Forward),
    Aim(2, "b", "a1", Mode::Reverse),
    Aim(1, "a1", "b1", Mode::Forward),
    Aim(0, "b", "b", Mode::Forward),
    Aim(4, "pa", "b", Mode::Forward),
    Aim(0, "a", "b", Mode::Reverse),
    Aim(1, "b1", "a1", Mode::Forward),
    Aim(0, "b", "a", Mode::Reverse),
    Aim(3, "b4", "a1", Mode::Reverse),
    Aim(2, "a1", "b", Mode::Forward),
    Aim(4, "pa", "pa", Mode::Forward),
    Aim(1, "a1", "b2", Mode::Forward),
];

/// What one worker claimed, measured against the undrained batches it read
/// just before.
#[derive(Default, Debug)]
struct Claim {
    segs: Vec<i64>,
    production: bool,
    undrained: u64,
    fwd: u64,
    fwd_join: u64,
    rev: u64,
    rev_join: u64,
    deep: u64,
}

/// One drain worker: reads `apply::claimable_segments`, takes a claim from
/// the claimable set as `mode` says (the production list, one
/// truncate-bearing batch alone, or plain ones), and drains it with
/// `drain_many`. Never decides claimability itself.
async fn worker(pool: trellis::pool::Pool, name: String, seed: u64, mode: Mode) -> Claim {
    let mut r = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let client = pool.get().await.expect("pool");
    let und = undrained(&client).await;
    let ok = apply::claimable_segments(&**client)
        .await
        .expect("claimable segments");
    let plain: Vec<i64> = ok
        .iter()
        .filter(|s| !s.has_truncate)
        .map(|s| s.seg_seq)
        .collect();
    let trunc: Vec<i64> = ok
        .iter()
        .filter(|s| s.has_truncate)
        .map(|s| s.seg_seq)
        .collect();
    let one = |r: &mut Rng, v: &[i64]| vec![v[r.below(v.len() as u64) as usize]];
    let segs: Vec<i64> = match mode {
        Mode::Production => apply::next_claimable_segments(&**client, 1_000)
            .await
            .expect("the claim list"),
        Mode::Forward if !plain.is_empty() => {
            if r.chance(0.5) {
                plain.clone()
            } else {
                vec![plain[plain.len() - 1]]
            }
        }
        Mode::Reverse if !trunc.is_empty() => one(&mut r, &trunc),
        Mode::Forward | Mode::Reverse | Mode::Random => {
            if !trunc.is_empty() && (plain.is_empty() || r.chance(0.4)) {
                one(&mut r, &trunc)
            } else if plain.len() >= 2 && r.chance(0.4) {
                let sub: Vec<i64> = plain.iter().copied().filter(|_| r.chance(0.6)).collect();
                if sub.is_empty() { plain } else { sub }
            } else if plain.is_empty() {
                Vec::new()
            } else if r.chance(0.5) {
                vec![plain[plain.len() - 1]]
            } else {
                one(&mut r, &plain)
            }
        }
    };
    drop(client);
    let mut claim = Claim {
        segs: segs.clone(),
        production: mode == Mode::Production,
        undrained: und.len() as u64,
        ..Claim::default()
    };
    for pick in und.iter().filter(|b| segs.contains(&b.seq)) {
        let lower: Vec<&Batch> = und.iter().filter(|y| y.seq < pick.seq).collect();
        if lower.len() >= 2 {
            claim.deep += 1;
        }
        let (ps, pt) = (tables(&pick.src), tables(&pick.trunc));
        for y in lower {
            let (ys, yt) = (tables(&y.src), tables(&y.trunc));
            if !yt.is_empty() && yt.is_disjoint(&ps) {
                claim.fwd += 1;
                claim.fwd_join += u64::from(in_one_join(&yt, &ps));
            }
            if !pt.is_empty() && pt.is_disjoint(&ys) {
                claim.rev += 1;
                claim.rev_join += u64::from(in_one_join(&pt, &ys));
            }
        }
    }
    if !segs.is_empty() {
        let pool = pool.counting_as_background();
        trellis::pool::count_background_connections_in(trellis::staging::drain_many(
            &pool,
            &segs,
            &name,
            1,
            drain_driver::WAKE,
        ))
        .await
        .unwrap_or_else(|e| panic!("{name}: drain {segs:?}: {e:?}"));
    }
    claim
}

/// Seals one random batch of `group`'s tables, or the one `forced` names
/// (`(table, truncate it)`).
async fn write_batch(
    d: &mut Driver,
    r: &mut Rng,
    group: &[&'static str],
    forced: Option<(&'static str, bool)>,
    zcol: &mut u64,
    t: &mut Tally,
) -> (i64, Vec<String>) {
    let k = if r.chance(0.75) { 1 } else { 2 };
    let mut tables: Vec<&str> = forced.iter().map(|(t0, _)| *t0).collect();
    while forced.is_none() && tables.len() < k {
        let x = group[r.below(group.len() as u64) as usize];
        if !tables.contains(&x) {
            tables.push(x);
        }
    }
    let mut sql = Vec::new();
    for (ti, tb) in tables.iter().enumerate() {
        let trunc = match forced {
            Some((_, f)) => f,
            None => ti == 0 && r.chance(0.4),
        };
        if trunc {
            t.truncates += 1;
            let target = if *tb == "pa" && r.chance(0.4) {
                t.leaf_truncates += 1;
                format!("pa_{}", r.below(3))
            } else {
                tb.to_string()
            };
            let mut txn = format!("begin; truncate public.{target}; ");
            if r.chance(0.5) {
                for _ in 0..1 + r.below(3) {
                    let s = stmt(r, tb);
                    if s.starts_with("insert") {
                        txn.push_str(&s);
                        txn.push_str("; ");
                    }
                }
            }
            txn.push_str("commit");
            sql.push(txn);
        } else if forced.is_some() {
            sql.push(touch(r, tb));
        }
        for _ in 0..1 + r.below(4) {
            sql.push(stmt(r, tb));
        }
    }
    if r.chance(0.06) {
        *zcol += 1;
        t.schema_changes += 1;
        let tb = ["b3", "b4", "b"][r.below(3) as usize];
        sql.push(format!(
            "alter table public.{tb} add column z{zcol} integer"
        ));
    }
    for s in &sql {
        exec(d, s).await;
    }
    // A straggler: a write the seal's fence doesn't see, committed after it,
    // which the next batch claims through its predecessor half. After a
    // truncate it writes the truncated table, so the next batch holds it.
    let late = if r.chance(0.2) {
        let s = stmt(r, tables[0]);
        let c = d.user().await;
        c.batch_execute("begin").await.expect("begin the straggler");
        c.execute(s.as_str(), &[]).await.ok().map(|n| (c, s, n))
    } else {
        None
    };
    let seq = d.seal().await;
    if let Some((c, s, n)) = late {
        c.batch_execute("commit")
            .await
            .expect("commit the straggler");
        sql.push(format!("late ({n} rows): {s}"));
        // Only a write that changed rows is something to claim.
        t.stragglers += u64::from(n > 0);
    }
    // A batch as an older release seals it: no table lists, so it holds and
    // truncates every table.
    if r.chance(0.06) {
        d.ctl
            .execute(
                "update segments set src_tables = null, truncated_tables = null \
                 where seg_seq = $1",
                &[&seq],
            )
            .await
            .expect("forget the tables");
        sql.push("no table lists".into());
        t.null_lists += 1;
    }
    (seq, sql)
}

/// A write that changes a subset of `table`'s rows whatever its state, so a
/// batch of it reaches the rows joined to another table's.
fn touch(r: &mut Rng, table: &str) -> String {
    let (col, modulo) = match table {
        "a" | "pa" => ("x", 20),
        "b" => ("y", 20),
        "a1" => ("x", 19),
        _ => ("w", 45),
    };
    let m = 1 + r.below(3);
    format!(
        "update public.{table} set {col} = coalesce({col}, 0) % {modulo} + 1 \
         where id % {m} = {}",
        r.below(m)
    )
}

async fn run_driver(seed0: u64, cases: u64, chunk_rows: i64, t: &mut Tally) {
    let mut d = start().await;
    let mut r = Rng(seed0.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
    let mut dyns: Vec<String> = Vec::new();
    let mut zcol = 0;
    seed(&mut d, &mut r).await;
    check(&mut d, "seeded", true, &dyns, t).await;
    let held_group = std::env::var("TRUNCATE_BARRIER_GROUP")
        .ok()
        .and_then(|g| g.parse::<usize>().ok());
    let aims: Vec<&Aim> = AIMS
        .iter()
        .filter(|a| held_group.is_none_or(|g| a.0 == g))
        .collect();
    let offset = r.below(1_000);
    for case in 0..cases {
        t.cases += 1;
        // Even cases aim at one cross-table (or same-table) order, odd ones
        // draw freely; both rotate so every aim and group comes round.
        let turn = (case / 2 + offset) as usize;
        let aim = (case % 2 == 0 && !aims.is_empty()).then(|| aims[turn % aims.len()]);
        let ctx = format!("seed {seed0} case {case} aim {aim:?}");
        let group = match (aim, held_group) {
            (Some(a), _) => GROUPS[a.0],
            (None, Some(g)) => GROUPS[g],
            (None, None) => GROUPS[turn % GROUPS.len()],
        };
        if aim.is_some() || r.chance(0.12) {
            seed(&mut d, &mut r).await;
            soft_settle(&mut d, &ctx).await;
        }
        t.aimed += u64::from(aim.is_some());
        // Held keys of `jq` (a1.x = 20 joined to b1.w = 50), so the case's
        // reorders run with keys held.
        if group.contains(&"b1") && r.chance(0.5) {
            exec(
                &d,
                "update public.a1 set x = 20 where id in (select id from public.a1 \
                 where k1 in (select k from public.b1) order by random() limit 2); \
                 update public.b1 set w = 50 where k in (select k1 from public.a1 where x = 20)",
            )
            .await;
            soft_settle(&mut d, &ctx).await;
            if count(&d, "select count(*) from poison").await > 0 {
                t.planted_holds += 1;
            }
        }
        let mut log = Vec::new();
        let total = 2 + r.below(3);
        let mut to_write = total;
        // 0: random; 1: [truncate X][Y only]; 2: [Y only][truncate X].
        let mut pattern = [0, 1, 1, 1, 1, 2, 2, 2, 0, 1][r.below(10) as usize];
        let mut x_t = group[r.below(group.len() as u64) as usize];
        let mut y_t = loop {
            let y = group[r.below(group.len() as u64) as usize];
            if y != x_t {
                break y;
            }
        };
        if let Some(&Aim(_, x, y, dir)) = aim {
            (x_t, y_t) = (x, y);
            pattern = if dir == Mode::Reverse { 2 } else { 1 };
        }
        // The aimed order for some workers' claims (the rest claim as in a
        // free case).
        let aimed_mode = aim.map(|a| a.3);
        let mut stalled = false;
        let mut first_drain = true;
        // An aggregate-JOIN build started mid-case.
        let mut dyn_at = if group.contains(&"b") && dyns.len() < 4 && r.chance(0.3) {
            Some(1 + r.below(3))
        } else {
            None
        };
        let mut dyn_live = false;
        let mut steps = 0;
        loop {
            steps += 1;
            assert!(steps < 800, "{ctx}: no progress\n{}", log.join("\n"));
            let und = undrained(&d.ctl).await;
            if und.is_empty() && to_write == 0 {
                break;
            }
            // The stalled peer's claim goes stale and is reclaimed, so
            // another worker resumes its batch where its cursor stands.
            if stalled && r.chance(0.3) {
                let aged = d
                    .ctl
                    .execute(
                        "update seg_claims set claimed_at = now() - interval '1 hour' \
                         where claimed_by = 'stall'",
                        &[],
                    )
                    .await
                    .expect("age the stalled claim");
                let reclaimed = trellis::staging::liveness::reclaim_stale(
                    &d.ctl,
                    std::time::Duration::from_secs(30),
                )
                .await
                .expect("reclaim the stalled claim");
                assert!(
                    aged > 0 && reclaimed >= aged,
                    "{ctx}: the stalled claim was not held until reclaimed \
                     (aged {aged}, reclaimed {reclaimed})"
                );
                log.push("reclaim".into());
                t.reclaims += 1;
                stalled = false;
            }
            if let Some(at) = dyn_at
                && steps as u64 >= at
            {
                let name = format!("dyn{}", dyns.len());
                define_dyn(&d, &name).await;
                log.push(format!("define {name}"));
                dyns.push(name);
                t.dyn_join_builds += 1;
                dyn_at = None;
                dyn_live = true;
            }
            if dyn_live {
                dyn_live = count(
                    &d,
                    "select count(*) from transform_definitions where status <> 'live'",
                )
                .await
                    > 0;
            }
            d.retire().await;
            let held = count(&d, "select count(*) from segments").await;
            // An aimed case seals its two batches before any drain.
            let aimed_pair = aim.is_some() && total - to_write < 2;
            if to_write > 0 && held < 4 && (und.is_empty() || aimed_pair || r.chance(0.8)) {
                let index = total - to_write;
                to_write -= 1;
                let forced = match (pattern, index) {
                    (1, 0) | (2, 1) => Some((x_t, true)),
                    (1, 1) | (2, 0) => Some((y_t, false)),
                    _ => None,
                };
                let (seq, sql) = write_batch(&mut d, &mut r, group, forced, &mut zcol, t).await;
                log.push(format!("seal {seq}: {sql:?}"));
                continue;
            }
            if und.is_empty() {
                soft_settle(&mut d, &ctx).await;
                continue;
            }
            let roll = r.below(100);
            if roll < 14 {
                let step = star::build_step(d.pool(), "tb", chunk_rows).await;
                if !matches!(step, trellis::staging::build::Step::Idle) {
                    t.builds += 1;
                    log.push(format!("build {step:?}"));
                }
                continue;
            }
            if roll < 20 {
                d.run_fan_outs().await;
                if r.chance(0.5) {
                    correct(&d).await;
                }
                continue;
            }
            if roll < 25 {
                d.retire().await;
                t.gc += d.collect_tombstones().await;
                continue;
            }
            if roll < 32 {
                if held < 4 {
                    d.seal().await;
                    t.hop_seals += 1;
                    log.push("hop seal".into());
                }
                continue;
            }
            // A peer claims a batch, commits one page and stops with its
            // claim held: the batch stays undrained, claimed, half applied.
            if !stalled && r.chance(0.12) {
                let ok = apply::claimable_segments(&d.ctl)
                    .await
                    .expect("claimable segments");
                if !ok.is_empty() {
                    let seg = ok[r.below(ok.len() as u64) as usize].seg_seq;
                    let mut hooks = apply::DrainHooks {
                        stop_after_pages: Some(1),
                        ..apply::DrainHooks::default()
                    };
                    let pool = d.pool().counting_as_background();
                    let cap = 1 + r.below(3) as usize;
                    let out = trellis::pool::count_background_connections_in(
                        apply::drain_many_with_hooks(
                            &pool,
                            &[seg],
                            "stall",
                            1,
                            drain_driver::WAKE,
                            cap,
                            &mut hooks,
                        ),
                    )
                    .await
                    .unwrap_or_else(|e| panic!("stall: drain {seg}: {e:?}"));
                    let left = out.is_some_and(|o| o.segments_drained.iter().any(|&(_, d)| !d));
                    log.push(format!("stall on {seg} (cap {cap}): held {left}"));
                    t.stalls += u64::from(left);
                    stalled = left;
                }
            }
            // Several workers claim and drain at once.
            let held_now = count(&d, "select count(*) from poison").await > 0;
            // An aimed case's first drain is often one worker claiming in
            // the aimed direction alone, so no concurrent claim of the other
            // batch decides the order instead.
            let alone = aimed_mode.is_some() && first_drain && r.chance(0.6);
            first_drain = false;
            let workers = if alone { 1 } else { 1 + r.below(3) };
            let tasks: Vec<_> = (0..workers)
                .map(|w| {
                    let mode = match (aimed_mode, r.below(4)) {
                        (Some(m), _) if alone => m,
                        (Some(m), 0 | 1) => m,
                        (_, 0 | 2) => Mode::Production,
                        _ => Mode::Random,
                    };
                    tokio::spawn(worker(d.pool().clone(), format!("tb{w}"), r.next(), mode))
                })
                .collect();
            let mut claims = Vec::new();
            for task in tasks {
                claims.push(
                    task.await
                        .unwrap_or_else(|e| panic!("{ctx}: worker task: {e:?}")),
                );
            }
            t.drain_steps += 1;
            t.concurrent_steps += u64::from(workers > 1);
            t.held_drains += u64::from(held_now);
            for c in &claims {
                t.claims += 1;
                t.production_claims += u64::from(c.production);
                t.max_undrained = t.max_undrained.max(c.undrained);
                t.deep_picks += c.deep;
                t.fwd_cross += c.fwd;
                t.fwd_cross_join += c.fwd_join;
                t.rev_cross += c.rev;
                t.rev_cross_join += c.rev_join;
                let cross = c.fwd + c.rev > 0;
                t.held_cross_reorders += u64::from(cross && held_now);
                t.reorder_during_dyn_build += u64::from(cross && dyn_live);
                if c.segs.len() > 1 {
                    t.coalesced_claims += 1;
                    t.coalesced_segments += c.segs.len() as u64;
                    t.coalesced_over_trunc += u64::from(c.fwd > 0);
                }
            }
            log.push(format!(
                "drain of {:?} ({:?}): {:?}",
                und.iter().map(|b| b.seq).collect::<Vec<_>>(),
                und.iter()
                    .map(|b| (b.src.clone(), b.trunc.clone()))
                    .collect::<Vec<_>>(),
                claims
                    .iter()
                    .map(|c| (c.production, c.segs.clone()))
                    .collect::<Vec<_>>()
            ));
        }
        let full = format!("{ctx}\n{}", log.join("\n"));
        check(&mut d, &full, case % 10 == 9, &dyns, t).await;
    }
    check(&mut d, &format!("seed {seed0} end"), true, &dyns, t).await;
}

fn env(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// Batches over one table group, drained by 1–3 concurrent workers claiming
/// through the real claim query, with build steps, fan-outs, tombstone GC,
/// hop-row seals, held keys, stragglers, batches with no table lists, a
/// stalled peer, `ADD COLUMN` and aggregate-`JOIN` builds started mid-case
/// interleaved. After each case every target equals
/// its query, and every tenth case `self_check`s each.
#[tokio::test]
#[ignore = "generative: run with TRUNCATE_BARRIER_CASES"]
async fn property_truncate_barrier_reorders_converge() {
    let seed = env("TRUNCATE_BARRIER_SEED", 1);
    let cases = env("TRUNCATE_BARRIER_CASES", 20);
    let per = env("TRUNCATE_BARRIER_PER_DRIVER", 50);
    let mut t = Tally::default();
    let mut s = 0;
    while s * per < cases {
        let n = per.min(cases - s * per);
        run_driver(seed * 1000 + s, n, 1 + (s % 3) as i64, &mut t).await;
        eprintln!("TRUNCATE_BARRIER_PROGRESS seed={seed} {t:?}");
        s += 1;
    }
    eprintln!("TRUNCATE_BARRIER_TALLY seed={seed} {t:?}");
}

// ---------------------------------------------------------------------------
// Deterministic pins.

async fn base_rows(d: &mut Driver) {
    exec(
        d,
        "insert into public.a values (1, 1, 1, 5), (2, 1, 2, 6), (3, 2, 1, 7); \
         insert into public.b values (1, 1, 1, 10), (2, 2, 2, 20); \
         insert into public.a1 values (1, 1, 1, 1, 1, 5), (2, 1, 2, 2, 2, 6), \
             (3, 2, 1, 1, 1, 7); \
         insert into public.b1 values (1, 1, 10), (2, 2, 20); \
         insert into public.b2 values (1, 1, 1), (2, 2, 2); \
         insert into public.b3 values (1, 1, 1); \
         insert into public.b4 values (1, 1, 1), (2, 2, 2); \
         insert into public.pa values (1, 1, 1, 5), (2, 2, 2, 6)",
    )
    .await;
    d.settle().await;
}

async fn claimable_now(d: &Driver) -> Vec<i64> {
    apply::claimable_segments(&d.ctl)
        .await
        .expect("claimable segments")
        .iter()
        .map(|s| s.seg_seq)
        .collect()
}

async fn exact(d: &mut Driver, ctx: &str) {
    check(d, ctx, true, &[], &mut Tally::default()).await;
}

/// Forward order: a batch of the joined tables (`b`, `b1`) is claimable
/// above an undrained truncate of the `FROM` tables (`a`, `a1`), drains
/// first, and every target ends exact. Planted
/// `join1_truncate_keeps_later_joined`, the truncate keeps `j2`'s rows.
#[tokio::test]
async fn forward_a_batch_of_the_joined_tables_drains_before_an_earlier_truncate() {
    let mut d = start().await;
    base_rows(&mut d).await;
    exec(&d, "truncate public.a1, public.a").await;
    let t1 = d.seal().await;
    exec(
        &d,
        "update public.b1 set w = 11 where k = 1; insert into public.b1 values (3, 3, 30); \
         update public.b set y = 11 where id = 1; insert into public.b values (3, 1, 3, 30)",
    )
    .await;
    let t2 = d.seal().await;
    assert_eq!(claimable_now(&d).await, vec![t1, t2]);
    d.drain(t2, "w").await;
    d.drain(t1, "w").await;
    exact(&mut d, "forward").await;
}

/// The same tables in both batches: the batch above the truncate waits.
#[tokio::test]
async fn a_batch_of_the_truncated_table_waits_for_the_truncate() {
    let mut d = start().await;
    base_rows(&mut d).await;
    exec(&d, "truncate public.b1").await;
    let t1 = d.seal().await;
    exec(&d, "insert into public.b1 values (3, 1, 30)").await;
    let t2 = d.seal().await;
    assert_eq!(claimable_now(&d).await, vec![t1]);
    d.drain(t1, "w").await;
    assert_eq!(claimable_now(&d).await, vec![t2]);
    d.drain(t2, "w").await;
    exact(&mut d, "same table").await;
}

/// Reverse order on the aggregate `JOIN`s: [`a` only][`TRUNCATE b`], the
/// truncate drained first. The refill of `T` reads only `P` (rule 36).
/// Planted `join_truncate_raises_from_floor`, the `a` batch is refused.
#[tokio::test]
async fn reverse_a_from_side_batch_drains_after_a_truncate_of_the_joined_side() {
    let mut d = start().await;
    base_rows(&mut d).await;
    exec(
        &d,
        "update public.a set x = 9 where id = 1; insert into public.a values (4, 2, 2, 8); \
         delete from public.a where id = 3",
    )
    .await;
    let t1 = d.seal().await;
    exec(
        &d,
        "truncate public.b; insert into public.b values (3, 2, 1, 30)",
    )
    .await;
    let t2 = d.seal().await;
    assert_eq!(claimable_now(&d).await, vec![t1, t2]);
    d.drain(t2, "w").await;
    d.drain(t1, "w").await;
    exact(&mut d, "reverse aggregate").await;
}

/// Reverse order over the rebuild a `TRUNCATE` of a joined table starts
/// (rule 37): [`a1` only][`TRUNCATE joined`], the truncate drained first,
/// then the `a1` batch, which predates the rebuild and re-derives its keys.
/// With `mid`, it drains after the rebuild's first one-row chunk; otherwise
/// after the rebuild ends.
async fn reverse_over_the_rebuild(joined: &str, mid: bool) {
    let mut d = start().await;
    base_rows(&mut d).await;
    exec(
        &d,
        "update public.a1 set x = 9 where id = 1; \
         insert into public.a1 values (4, 2, 2, 2, 2, 8); \
         update public.a1 set k1 = 2, k2 = 1 where id = 2; \
         delete from public.a1 where id = 3",
    )
    .await;
    let t1 = d.seal().await;
    exec(
        &d,
        &format!("truncate public.{joined}; insert into public.{joined} values (3, 2, 30)"),
    )
    .await;
    let t2 = d.seal().await;
    assert_eq!(claimable_now(&d).await, vec![t1, t2]);
    d.drain(t2, "w").await;
    let rebuilding = count(
        &d,
        "select count(*) from transform_definitions where status <> 'live'",
    )
    .await;
    assert!(rebuilding > 0, "the truncate of {joined} starts rebuilds");
    if mid {
        let step = star::build_step(d.pool(), "w", 1).await;
        assert!(!matches!(step, trellis::staging::build::Step::Idle));
    } else {
        trellis::staging::build::settle_builds(d.pool()).await;
    }
    d.drain(t1, "w").await;
    trellis::staging::build::settle_builds(d.pool()).await;
    exact(
        &mut d,
        &format!("reverse over the rebuild of {joined}, mid {mid}"),
    )
    .await;
}

#[tokio::test]
async fn reverse_a_one_to_one_from_side_batch_drains_after_the_rebuild_a_truncate_starts() {
    reverse_over_the_rebuild("b1", false).await;
}

#[tokio::test]
async fn reverse_a_one_to_one_from_side_batch_drains_while_the_rebuild_runs() {
    reverse_over_the_rebuild("b1", true).await;
}

/// `b2` is position 2 of every star.
#[tokio::test]
async fn reverse_a_star_from_side_batch_drains_while_the_rebuild_runs() {
    reverse_over_the_rebuild("b2", true).await;
}

/// Rule 35: a truncate raises only its own table's floors. Each table's
/// truncate, drained alone, changes a nonempty set of `ledger_truncate_floor`
/// rows, and no two tables' sets meet. Planted
/// `join_truncate_raises_from_floor`, `TRUNCATE b` raises `P`'s floor,
/// which `TRUNCATE a` raises too.
#[tokio::test]
async fn a_truncate_raises_only_its_own_tables_floors() {
    let mut d = start().await;
    base_rows(&mut d).await;
    let floors = async |d: &Driver| -> BTreeSet<String> {
        d.rows("select target_table, floor from ledger_truncate_floor")
            .await
            .into_iter()
            .collect()
    };
    let mut raised: Vec<(&str, BTreeSet<String>)> = Vec::new();
    for table in ["a", "b", "a1", "b1", "b2", "b3", "b4", "pa"] {
        let before = floors(&d).await;
        exec(&d, &format!("truncate public.{table}")).await;
        let seg = d.seal().await;
        d.drain(seg, "w").await;
        let after = floors(&d).await;
        let keys: BTreeSet<String> = after
            .difference(&before)
            .map(|row| row.split(',').next().expect("a key").to_string())
            .collect();
        assert!(!keys.is_empty(), "TRUNCATE {table} raises a floor");
        for (other, theirs) in &raised {
            assert!(
                keys.is_disjoint(theirs),
                "TRUNCATE {table} raised {keys:?}, and TRUNCATE {other} raised {theirs:?}"
            );
        }
        raised.push((table, keys));
        d.settle().await;
        trellis::staging::build::settle_builds(d.pool()).await;
        d.settle().await;
    }
}

/// Rule 34: a batch records the tables it applies, by the name its rows
/// carry: a partitioned source's root for leaf rows, and the upstream target
/// for hop rows.
#[tokio::test]
async fn a_batch_records_the_root_of_a_leaf_write_and_the_table_of_its_hop_rows() {
    let mut d = start().await;
    base_rows(&mut d).await;
    let src_tables = async |d: &Driver, seg: i64| -> Vec<String> {
        d.rows(&format!(
            "select t from segments, unnest(src_tables) t where seg_seq = {seg} order by t"
        ))
        .await
        .into_iter()
        .map(|t| t.trim_matches(['(', ')']).to_string())
        .collect()
    };
    exec(
        &d,
        "insert into public.pa values (7, 1, 3, 1); update public.b set y = 1 where id = 1",
    )
    .await;
    let seg = d.seal().await;
    assert_eq!(src_tables(&d, seg).await, vec!["public.b", "public.pa"]);
    d.drain(seg, "w").await;
    let hop = d.seal().await;
    assert!(
        src_tables(&d, hop).await.contains(&"public.bt".to_string()),
        "the hop rows `bt`'s page staged: {:?}",
        src_tables(&d, hop).await
    );
}
