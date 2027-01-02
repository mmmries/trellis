//! A rebuild made while a `TRUNCATE` of its source is still in the ring
//! (ADR-0002, I2): the truncate's page removes only what was read before the
//! truncate, so what the rebuild read after it stays.
//!
//! Each case brings a definition live, truncates and reloads one of its
//! tables, makes a change the ring doesn't carry ([`unstaged`]), and runs one
//! rebuild to its commit. Only then does the ring drain. A rebuild the clear
//! wiped would lose that change, since no page applies it. Every target is
//! compared with its own `SELECT`.
//!
//! - [`scope`]: every kind of target against every kind of rebuild.
//! - [`partitions`]: partition maintenance after a `TRUNCATE` of the root,
//!   where the ring still carries rows of a partition that is gone.
//! - `both_tables_truncated_in_one_page`,
//!   `a_kept_cells_numeric_sums_stay_whole`, `equal_group_keys_stay`,
//!   `rows_of_a_collated_key_stay`,
//!   `a_build_open_when_the_truncates_page_runs_stays`,
//!   `a_stars_pending_fan_outs_outlive_a_truncate_that_keeps_rows`: what the
//!   clear itself has to get right.
//! - [`random_schedules`]: truncates, missed writes, repairs and half-done
//!   builds in any order, a few pages at a time.
//!
//! Nothing here polls: every pass, build, page and correction is run by hand.

use std::collections::{BTreeSet, VecDeque};

use testkit::{TestCluster, TestDatabase};
use tokio_postgres::Client;
use trellis::Trellis;
use trellis::defs::TransformStatus;
use trellis::staging::apply::{DrainHooks, drain_many_with_hooks};
use trellis::staging::build::{WorkerOptions, settle_builds, settle_builds_with, work_once};
use trellis::staging::interleave::PausePoint;
use trellis::staging::one_to_one_join_fan_out_step;
use trellis::staging::partition_correction::{self, Options};

use crate::support::{drain_driver, pipeline};
use drain_driver::Driver;
use pipeline::{bring_live_all, capture_pass, connect, definer, reconcile_pass, settle, statuses};

/// Definitions over tables whose names start with the case's prefix `{p}`.
struct Kind {
    ddl: &'static str,
    /// Upstream first: `(target, definition, the target's SELECT)`.
    defs: &'static [(&'static str, &'static str, &'static str)],
}

const PLAIN: &str = "create table {p}a (id int primary key, g int, k int, v int); \
     create index on {p}a (g, v); \
     insert into {p}a select i, i % 3, i % 5, i from generate_series(1, 30) i; \
     create table {p}b (id int primary key, h int, k int unique, v int); \
     insert into {p}b select i, i % 2, i, 100 * i from generate_series(0, 5) i; \
     create table {p}c (id int primary key, h int, k int unique, v int); \
     insert into {p}c select i, i % 2, i, 1000 * i from generate_series(0, 5) i;";

/// `a` partitioned by its group, with an empty partition and a `DEFAULT`.
const PARTITIONED_A: &str = "create table {p}a (id int, g int, k int, v int, primary key (g, k, id)) \
         partition by list (g); \
     create table {p}a_0 partition of {p}a for values in (0); \
     create table {p}a_1 partition of {p}a for values in (1); \
     create table {p}a_3 partition of {p}a for values in (3); \
     create table {p}a_d partition of {p}a default; \
     insert into {p}a select i, i % 3, i % 5, i from generate_series(1, 30) i; \
     create table {p}b (id int primary key, h int, k int unique, v int); \
     insert into {p}b select i, i % 2, i, 100 * i from generate_series(0, 5) i;";

/// `b` partitioned by its join column, the same way.
const PARTITIONED_B: &str = "create table {p}a (id int primary key, g int, k int, v int); \
     insert into {p}a select i, i % 3, i % 5, i from generate_series(1, 30) i; \
     create table {p}b (id int, h int, k int, v int, primary key (k, id)) partition by list (k); \
     create table {p}b_0 partition of {p}b for values in (0); \
     create table {p}b_1 partition of {p}b for values in (1); \
     create table {p}b_3 partition of {p}b for values in (3); \
     create table {p}b_d partition of {p}b default; \
     insert into {p}b select i, i % 2, i % 3, 100 * i from generate_series(0, 5) i;";

const AGGREGATE: Kind = Kind {
    ddl: PLAIN,
    defs: &[(
        "agg",
        "FROM {p}a GROUP BY g \
         SELECT SUM(v) AS s, COUNT(*) AS n, MIN(v) AS lo, MAX(v) AS hi",
        "select g, sum(v), count(*), min(v), max(v) from {p}a group by g",
    )],
};
const ONE_TO_ONE: Kind = Kind {
    ddl: PLAIN,
    defs: &[("one", "FROM {p}a SELECT v AS v", "select id, v from {p}a")],
};
const JOIN_INNER: Kind = Kind {
    ddl: PLAIN,
    defs: &[(
        "ji",
        "FROM {p}a JOIN {p}b ON {p}a.k = {p}b.k GROUP BY {p}a.g WITHOUT SOURCE INDEX \
         SELECT {p}a.g AS g, SUM({p}a.v) AS s, SUM({p}b.v) AS w, COUNT(*) AS n",
        "select a.g, sum(a.v), sum(b.v), count(*) from {p}a a join {p}b b on a.k = b.k group by a.g",
    )],
};
const JOIN_LEFT: Kind = Kind {
    ddl: PLAIN,
    defs: &[(
        "jl",
        "FROM {p}a LEFT JOIN {p}b ON {p}a.k = {p}b.k GROUP BY {p}a.g WITHOUT SOURCE INDEX \
         SELECT {p}a.g AS g, SUM({p}a.v) AS s, SUM({p}b.v) AS w, COUNT(*) AS n",
        "select a.g, sum(a.v), sum(b.v), count(*) from {p}a a left join {p}b b on a.k = b.k group by a.g",
    )],
};
const JOIN_ONE_TO_ONE: Kind = Kind {
    ddl: PLAIN,
    defs: &[(
        "j1",
        "FROM {p}a LEFT JOIN {p}b ON {p}a.k = {p}b.k SELECT {p}a.v AS v, {p}b.v AS w",
        "select a.id, a.v, b.v from {p}a a left join {p}b b on a.k = b.k",
    )],
};
const STAR: Kind = Kind {
    ddl: PLAIN,
    defs: &[(
        "star",
        "FROM {p}a LEFT JOIN {p}b ON {p}a.k = {p}b.k INNER JOIN {p}c ON {p}a.g = {p}c.k \
         SELECT {p}a.v AS v, {p}b.v AS w, {p}c.v AS x",
        "select a.id, a.v, b.v, c.v \
         from {p}a a left join {p}b b on a.k = b.k join {p}c c on a.g = c.k",
    )],
};
const PARTITIONED_AGGREGATE: Kind = Kind {
    ddl: PARTITIONED_A,
    defs: &[(
        "pagg",
        "FROM {p}a GROUP BY g WITHOUT SOURCE INDEX SELECT SUM(v) AS s, COUNT(*) AS n",
        "select g, sum(v), count(*) from {p}a group by g",
    )],
};
const PARTITIONED_FROM: Kind = Kind {
    ddl: PARTITIONED_A,
    defs: JOIN_LEFT.defs,
};
const PARTITIONED_JOINED: Kind = Kind {
    ddl: PARTITIONED_B,
    defs: JOIN_LEFT.defs,
};
const OVER_AN_AGGREGATE: Kind = Kind {
    ddl: PLAIN,
    defs: &[
        (
            "up",
            "FROM {p}a GROUP BY g, k WITHOUT SOURCE INDEX SELECT SUM(v) AS s",
            "select g, k, sum(v) from {p}a group by g, k",
        ),
        (
            "down",
            "FROM {p}up GROUP BY g WITHOUT SOURCE INDEX SELECT SUM(s) AS s, COUNT(*) AS n",
            "select g, sum(s), count(*) \
             from (select g, k, sum(v) as s from {p}a group by g, k) u group by g",
        ),
    ],
};
const OVER_A_ONE_TO_ONE: Kind = Kind {
    ddl: PLAIN,
    defs: &[
        (
            "up",
            "FROM {p}a SELECT g AS g, v + 1 AS w",
            "select id, g, v + 1 from {p}a",
        ),
        (
            "down",
            "FROM {p}up GROUP BY g WITHOUT SOURCE INDEX SELECT SUM(w) AS s, COUNT(*) AS n",
            "select g, sum(v + 1), count(*) from {p}a group by g",
        ),
    ],
};

/// What rebuilds the definition between the truncate and its drain.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Rebuild {
    /// The pass's own, after a rewrite of a read column.
    Rewrite,
    RequestBackfill,
    /// `PAUSE` and `RESUME`, with capture left in place.
    Resume,
    /// The definition is new: others kept its tables captured.
    Define,
    /// `PAUSE`, `TRUNCATE`, a load nothing captures (every reader of the
    /// table is paused), `RESUME`.
    PausedLoad,
    /// The corrections partition maintenance queues.
    Corrections,
}

async fn exec(client: &Client, sql: &str) {
    client
        .batch_execute(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
}

/// `sql` as a transaction whose changes never reach the ring, whatever let
/// them past capture: the rows it staged are taken out again.
fn unstaged(sql: &str) -> String {
    let take_out: String = (0..trellis::staging::append::RING_SIZE)
        .map(|slot| {
            format!("; delete from seg_{slot} where row_txid = pg_catalog.pg_current_xact_id()")
        })
        .collect();
    format!("begin; {sql}{take_out}; commit")
}

/// Truncates `table` and puts its rows back, captured, in one transaction.
fn reload(table: &str) -> String {
    format!(
        "begin; create temp table keep on commit drop as select * from {table}; \
         truncate {table}; insert into {table} select * from keep; commit"
    )
}

/// One test's database, its cases' tables told apart by prefix.
struct Lab {
    _cluster: TestCluster,
    db: TestDatabase,
    raw: Client,
    trellis: Trellis,
    cases: usize,
}

impl Lab {
    async fn new() -> Lab {
        let cluster = TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let raw = connect(db.dsn()).await;
        let trellis = definer(db.dsn()).await;
        Lab {
            _cluster: cluster,
            db,
            raw,
            trellis,
            cases: 0,
        }
    }

    /// The next case's table prefix, with `kind`'s tables made and filled.
    async fn tables(&mut self, kind: &Kind) -> String {
        self.cases += 1;
        let p = format!("public.c{}_", self.cases);
        exec(&self.raw, &kind.ddl.replace("{p}", &p)).await;
        p
    }

    async fn apply(&self, statement: &str) {
        self.trellis
            .apply(statement)
            .await
            .unwrap_or_else(|e| panic!("{statement}: {e:?}"));
    }

    async fn define(&self, p: &str, kind: &Kind) {
        for (target, definition, _) in kind.defs {
            // The `ON` and the `SELECT` name a table without its schema.
            let bare = p.trim_start_matches("public.");
            let definition = definition
                .replace("FROM {p}", &format!("FROM {p}"))
                .replace("JOIN {p}", &format!("JOIN {p}"))
                .replace("{p}", bare);
            self.apply(&format!("TRANSFORM {bare}{target} {definition}"))
                .await;
        }
    }

    /// Passes and builds with no drain: what a worker does while its ring
    /// stands still.
    async fn build_only(&mut self) {
        for _ in 0..3 {
            reconcile_pass(&mut self.raw, &self.db.pool).await;
            settle_builds(&self.db.pool).await;
        }
    }

    /// Runs `rebuild` of `kind` after `script`, and then a captured write
    /// `after`, all before the ring drains. The targets are then exact.
    async fn case(
        &mut self,
        what: &str,
        kind: &Kind,
        script: &[String],
        rebuild: Rebuild,
        after: &str,
    ) {
        let p = self.tables(kind).await;
        let bare = p.trim_start_matches("public.").to_string();
        if rebuild == Rebuild::Define {
            self.keep_captured(&p, kind).await;
        } else {
            self.define(&p, kind).await;
        }
        bring_live_all(&mut self.raw, &self.db.pool).await;
        let app = connect(self.db.dsn()).await;
        if rebuild == Rebuild::PausedLoad {
            for (target, _, _) in kind.defs.iter().rev() {
                self.apply(&format!("PAUSE TRANSFORM {bare}{target}")).await;
            }
        }
        for (i, sql) in script.iter().enumerate() {
            exec(&app, &sql.replace("{p}", &p)).await;
            if rebuild == Rebuild::PausedLoad && i == 0 {
                // Drops the triggers: nothing that applies reads the table.
                capture_pass(&mut self.raw, &self.db.pool).await;
            }
        }
        let mut sealed = None;
        match rebuild {
            Rebuild::Rewrite => self.build_only().await,
            Rebuild::RequestBackfill => {
                for t in ["a", "b", "c"] {
                    if script.iter().any(|sql| sql.contains(&format!("{{p}}{t}"))) {
                        self.trellis
                            .request_backfill(&format!("{p}{t}"))
                            .await
                            .expect("request a backfill");
                    }
                }
                settle_builds(&self.db.pool).await;
            }
            Rebuild::Resume => {
                for (target, _, _) in kind.defs.iter().rev() {
                    self.apply(&format!("PAUSE TRANSFORM {bare}{target}")).await;
                }
                for (target, _, _) in kind.defs {
                    self.apply(&format!("RESUME TRANSFORM {bare}{target}"))
                        .await;
                }
                self.build_only().await;
            }
            Rebuild::Define => {
                self.define(&p, kind).await;
                self.build_only().await;
            }
            Rebuild::PausedLoad => {
                for (target, _, _) in kind.defs {
                    self.apply(&format!("RESUME TRANSFORM {bare}{target}"))
                        .await;
                }
                self.build_only().await;
            }
            Rebuild::Corrections => {
                // The seal queues a truncated partition's correction, the
                // pass every other one's.
                sealed = Some(pipeline::seal(&mut self.raw).await);
                capture_pass(&mut self.raw, &self.db.pool).await;
                let ran = partition_correction::run_pending(&self.db.pool, &Options::default())
                    .await
                    .expect("run the corrections");
                assert!(ran.completed > 0, "{what}: no correction ran: {ran:?}");
            }
        }
        exec(&app, &after.replace("{p}", &p)).await;
        if let Some(batch) = sealed {
            pipeline::drain(&self.db.pool, batch, "w").await;
        }
        settle(&self.db.pool, &mut self.raw).await;
        bring_live_all(&mut self.raw, &self.db.pool).await;
        let wrong = self.wrong(&p, kind).await;
        assert!(wrong.is_empty(), "{what}, {rebuild:?}: {wrong:#?}");
    }

    /// Definitions that keep every table of `kind` captured, each column
    /// read.
    async fn keep_captured(&self, p: &str, kind: &Kind) {
        let bare = p.trim_start_matches("public.");
        for t in ["a", "b", "c"] {
            if !kind.ddl.contains(&format!("create table {{p}}{t} ")) {
                continue;
            }
            let (column, partition_column) = if t == "a" { ("g", "g") } else { ("h", "k") };
            let body = if kind.ddl.contains(&format!("partition of {{p}}{t} ")) {
                format!(
                    "GROUP BY {partition_column} WITHOUT SOURCE INDEX \
                     SELECT SUM(id) AS i, SUM(h_or_k) AS x, SUM(v) AS v"
                )
                .replace("h_or_k", if t == "a" { "k" } else { "h" })
            } else {
                format!("SELECT {column} AS c, k AS k, v AS v")
            };
            self.apply(&format!("TRANSFORM {bare}{t}_keep FROM {p}{t} {body}"))
                .await;
        }
    }

    /// The rows each target of `kind` has too many (`+`) and too few (`-`),
    /// and a target that isn't live.
    async fn wrong(&self, p: &str, kind: &Kind) -> Vec<String> {
        let mut out = Vec::new();
        let statuses = statuses(&self.raw).await;
        for (target, _, select) in kind.defs {
            let bare = format!("{}{target}", p.trim_start_matches("public."));
            if statuses.get(&bare) != Some(&TransformStatus::Live) {
                out.push(format!("{bare} is {:?}", statuses.get(&bare)));
            }
            let target = format!("{p}{target}");
            let select = select.replace("{p}", p);
            let rows = pipeline::rows(
                &self.raw,
                &format!(
                    "with t as (select row(t.*)::text as r from {target} t), \
                          o as (select row(o.*)::text as r from ({select}) o) \
                     select '+' || r from (select r from t except all select r from o) x \
                     union all \
                     select '-' || r from (select r from o except all select r from t) x"
                ),
            )
            .await;
            out.extend(rows.into_iter().map(|row| format!("{target} {row}")));
        }
        out
    }
}

/// Every kind of rebuild of `kind` over an undrained `TRUNCATE` of each of
/// `tables`.
async fn scope(kind: &Kind, tables: &[&str]) {
    let mut lab = Lab::new().await;
    for t in tables {
        let table = format!("{{p}}{t}");
        let (insert, load) = if *t == "a" {
            (
                "insert into {p}a (id, g, k, v) values (900, 1, 1, 7), (901, 9, 2, 8)".to_string(),
                "insert into {p}a (id, g, k, v) \
                 select i, i % 3, i % 5, i from generate_series(1, 20) i"
                    .to_string(),
            )
        } else {
            (
                format!("insert into {table} (id, k, v) values (900, 900, 7)"),
                format!(
                    "insert into {table} (id, h, k, v) \
                     select i, i % 2, i, 7 * i from generate_series(0, 4) i"
                ),
            )
        };
        let missed = unstaged(&format!(
            "{insert}; update {table} set v = v + 1 where id = 1; delete from {table} where id = 4"
        ));
        let rewrite = format!("alter table {table} alter column v type int using v * 10");
        // Newer than the rebuild, so it still applies to what the clear keeps.
        let after = format!(
            "update {table} set v = v + 5 where id = 2; delete from {table} where id = 3; \
             insert into {table} (id, {c}, k, v) values (950, 1, {k}, 3)",
            c = if *t == "a" { "g" } else { "h" },
            k = if *t == "a" { 1 } else { 950 },
        );
        for (rebuild, script) in [
            (Rebuild::Rewrite, vec![reload(&table), rewrite]),
            (
                Rebuild::RequestBackfill,
                vec![reload(&table), missed.clone()],
            ),
            (Rebuild::Resume, vec![reload(&table), missed.clone()]),
            (Rebuild::Define, vec![reload(&table), missed]),
            (Rebuild::PausedLoad, vec![format!("truncate {table}"), load]),
        ] {
            lab.case(&format!("TRUNCATE {t}"), kind, &script, rebuild, &after)
                .await;
        }
    }
}

macro_rules! scope {
    ($($name:ident: $kind:ident, $tables:expr;)*) => {
        mod scope {
            use super::*;
            $(#[tokio::test]
            async fn $name() {
                super::scope(&$kind, &$tables).await;
            })*
        }
    };
}

scope! {
    an_aggregate: AGGREGATE, ["a"];
    a_one_to_one: ONE_TO_ONE, ["a"];
    an_inner_join_aggregate: JOIN_INNER, ["a", "b"];
    a_left_join_aggregate: JOIN_LEFT, ["a", "b"];
    a_one_to_one_join: JOIN_ONE_TO_ONE, ["a", "b"];
    a_star: STAR, ["a", "b", "c"];
    a_partitioned_aggregate: PARTITIONED_AGGREGATE, ["a"];
    a_join_aggregate_from_a_partitioned_table: PARTITIONED_FROM, ["a", "b"];
    a_join_aggregate_to_a_partitioned_table: PARTITIONED_JOINED, ["a", "b"];
    an_aggregate_over_an_aggregate: OVER_AN_AGGREGATE, ["a"];
    an_aggregate_over_a_one_to_one: OVER_A_ONE_TO_ONE, ["a"];
}

/// Partition maintenance after a `TRUNCATE` of the root `{r}`, whose
/// partitions are as [`PARTITIONED_A`]'s: `_1` held rows before the truncate,
/// `_3` never did. A removed partition's rows are still in the ring, so its
/// groups must not come back.
async fn partitions(kind: &Kind, root: &str) {
    let mut lab = Lab::new().await;
    let r = format!("{{p}}{root}");
    let (column, other) = if root == "a" { ("g", "k") } else { ("k", "h") };
    let rows = |table: &str, value: i32, from: i32| {
        format!(
            "insert into {table} (id, {column}, {other}, v) \
             select i, {value}, i % 5, i from generate_series({from}, {from} + 9) i"
        )
    };
    // Captured, and for the partitions that go below still undrained.
    let loaded = format!(
        "truncate {r}; {}; {}; {}",
        rows(&r, 0, 100),
        rows(&r, 1, 200),
        rows(&r, 3, 300)
    );
    let attach = format!(
        "create table {r}_2 (like {r} including all); {}; \
         alter table {r} attach partition {r}_2 for values in (2)",
        rows(&format!("{r}_2"), 2, 400)
    );
    let after = format!("update {r} set v = v + 5 where {column} = 0");
    for (what, maintenance) in [
        ("truncate partitions", format!("truncate {r}_1, {r}_3")),
        (
            "detach partitions",
            format!(
                "alter table {r} detach partition {r}_1; alter table {r} detach partition {r}_3"
            ),
        ),
        ("drop partitions", format!("drop table {r}_1, {r}_3")),
        ("attach a filled partition", attach.clone()),
    ] {
        lab.case(
            what,
            kind,
            &[loaded.clone(), maintenance],
            Rebuild::Corrections,
            &after,
        )
        .await;
    }
    for rebuild in [Rebuild::Resume, Rebuild::Define] {
        lab.case(
            "attach a filled partition",
            kind,
            &[loaded.clone(), attach.clone()],
            rebuild,
            &after,
        )
        .await;
    }
}

#[tokio::test]
async fn partitions_of_an_aggregates_source() {
    partitions(&PARTITIONED_AGGREGATE, "a").await;
}

#[tokio::test]
async fn partitions_of_a_joins_from_table() {
    partitions(&PARTITIONED_FROM, "a").await;
}

#[tokio::test]
async fn partitions_of_a_joins_joined_table() {
    partitions(&PARTITIONED_JOINED, "b").await;
}

/// Both tables of a `JOIN` are truncated in one page and reloaded before its
/// rebuild: each kept row counts once, whatever its match.
#[tokio::test]
async fn both_tables_truncated_in_one_page() {
    let mut lab = Lab::new().await;
    for (name, kind) in [
        ("inner", &JOIN_INNER),
        ("left", &JOIN_LEFT),
        ("one-to-one", &JOIN_ONE_TO_ONE),
        ("star", &STAR),
    ] {
        // Matched, unmatched and `NULL` join keys.
        let load = unstaged(
            "insert into {p}a (id, g, k, v) \
             select i, i % 3, nullif(i % 7, 6), i from generate_series(1, 21) i; \
             insert into {p}b (id, h, k, v) select i, 1, i, 7 * i from generate_series(0, 2) i",
        );
        for rebuild in [Rebuild::RequestBackfill, Rebuild::Resume] {
            lab.case(
                &format!("TRUNCATE a, b, {name}"),
                kind,
                &["truncate {p}a, {p}b".to_string(), load.clone()],
                rebuild,
                "update {p}b set v = v + 1 where id = 1; update {p}a set v = v + 1 where id < 4",
            )
            .await;
        }
    }
}

/// A `JOIN`'s kept cell is joined again with its `numeric` sums' counts of
/// values its column's scale doesn't cover (`NaN`), also when no change in
/// the page has such a value.
#[tokio::test]
async fn a_kept_cells_numeric_sums_stay_whole() {
    let kind = Kind {
        ddl: "create table {p}a (id int primary key, g int, k int, v numeric(12, 2)); \
              insert into {p}a select i, i % 3, i % 5, i from generate_series(1, 30) i; \
              create table {p}b (id int primary key, h int, k int unique, v numeric(12, 2)); \
              insert into {p}b select i, i % 2, i, 100 * i from generate_series(0, 5) i;",
        defs: JOIN_LEFT.defs,
    };
    let (load_a, load_b) = (
        "insert into {p}a select i, i % 3, i % 5, case i when 2 then 'NaN' else i::numeric end \
         from generate_series(1, 20) i",
        "insert into {p}b select i, 1, i, case i when 1 then 'NaN' else i::numeric end \
         from generate_series(0, 3) i",
    );
    let mut lab = Lab::new().await;
    for (tables, load) in [
        ("{p}a", load_a.to_string()),
        ("{p}b", load_b.to_string()),
        ("{p}a, {p}b", format!("{load_a}; {load_b}")),
    ] {
        lab.case(
            &format!("TRUNCATE {tables}"),
            &kind,
            &[format!("truncate {tables}"), unstaged(&load)],
            Rebuild::RequestBackfill,
            "insert into {p}a values (900, 1, 1, 5), (901, 1, 7, 6); \
             insert into {p}b values (907, 1, 7, 3)",
        )
        .await;
    }
}

/// A group whose key the reload spells another way is still the group the
/// rebuild wrote. `(the group columns' DDL, their names, the old key, the new
/// key)`.
#[tokio::test]
async fn equal_group_keys_stay() {
    let mut lab = Lab::new().await;
    for (ddl, columns, old, new) in [
        ("g int", "g", "1", "1"),
        ("g numeric", "g", "1.0", "1.00"),
        ("g char(4)", "g", "'a'", "'a '"),
        ("g varchar(4)", "g", "'a'", "'a'"),
        ("g text collate \"C\"", "g", "'a'", "'a'"),
        ("g text collate \"und-x-icu\"", "g", "'a'", "'a'"),
        ("g numeric", "g", "'NaN'", "'NaN'"),
        ("g numeric", "g", "null", "null"),
        ("g numeric, h text", "g, h", "1.0, null", "1.00, null"),
        ("g numeric, h text", "g, h", "1.0, 'x'", "1.00, 'x'"),
    ] {
        let kind = Kind {
            ddl: format!(
                "create table {{p}}a (id int primary key, v int, {ddl}); \
                 insert into {{p}}a (id, v, {columns}) \
                 select i, i, {old} from generate_series(1, 30) i;"
            )
            .leak(),
            defs: &[],
        };
        let p = lab.tables(&kind).await;
        let bare = p.trim_start_matches("public.");
        lab.apply(&format!(
            "TRANSFORM {bare}agg FROM {p}a GROUP BY {columns} WITHOUT SOURCE INDEX \
             SELECT SUM(v) AS s"
        ))
        .await;
        bring_live_all(&mut lab.raw, &lab.db.pool).await;
        exec(&lab.raw, &format!("truncate {p}a")).await;
        exec(
            &lab.raw,
            &unstaged(&format!(
                "insert into {p}a (id, v, {columns}) \
                 select i, 1, {new} from generate_series(1, 7) i"
            )),
        )
        .await;
        // A resume's build writes the group state from nothing, so in the
        // reload's spelling; the target's row keeps the old one.
        for statement in ["PAUSE", "RESUME"] {
            lab.apply(&format!("{statement} TRANSFORM {bare}agg")).await;
        }
        lab.build_only().await;
        settle(&lab.db.pool, &mut lab.raw).await;
        let sums = pipeline::rows(&lab.raw, &format!("select s from {p}agg")).await;
        assert_eq!(sums, ["(7)"], "{ddl}: {old} reloaded as {new}");
    }
}

/// The target rows a 1-1 target or a 1-1 `JOIN` keeps are found by their key's
/// text, whatever the key column's collation: the ledger's key has its own.
#[tokio::test]
async fn rows_of_a_collated_key_stay() {
    let mut lab = Lab::new().await;
    for (columns, key) in [
        ("id text collate \"POSIX\"", "id"),
        ("id text collate \"und-x-icu\"", "id"),
        ("id varchar(9) collate \"C\"", "id"),
        (
            "id text collate \"und-x-icu\", n text collate \"POSIX\"",
            "id, n",
        ),
    ] {
        let values = if key == "id" {
            "'k' || i"
        } else {
            "'k' || i, 'n'"
        };
        let insert = format!(
            "insert into {{p}}a ({key}, g, k, v) \
             select {values}, i % 3, i % 5, i from generate_series(1, 9) i"
        );
        let kind = Kind {
            ddl: format!(
                "create table {{p}}a ({columns}, g int, k int, v int, primary key ({key})); \
                 {insert}; \
                 create table {{p}}b (id int primary key, h int, k int unique, v int); \
                 insert into {{p}}b select i, i % 2, i, 100 * i from generate_series(0, 5) i;"
            )
            .leak(),
            defs: vec![
                (
                    "one",
                    "FROM {p}a SELECT v AS v",
                    &*format!("select {key}, v from {{p}}a").leak(),
                ),
                (
                    "j1",
                    JOIN_ONE_TO_ONE.defs[0].1,
                    &*format!(
                        "select {key}, a.v, b.v from {{p}}a a left join {{p}}b b on a.k = b.k"
                    )
                    .replace("select id", "select a.id")
                    .leak(),
                ),
            ]
            .leak(),
        };
        lab.case(
            columns,
            &kind,
            &["truncate {p}a".to_string(), unstaged(&insert)],
            Rebuild::RequestBackfill,
            "update {p}a set v = v + 1 where k = 1",
        )
        .await;
    }
}

/// xorshift: a seed's schedule is the same on every run.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Rng {
        Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % n
    }
}

/// A build that read the table after its truncate, and is still open when the
/// truncate's page runs, is waited for and stays: the page reads the ordering
/// state under its table lock.
#[tokio::test]
async fn a_build_open_when_the_truncates_page_runs_stays() {
    for (definition, point, want) in [
        (
            "TRANSFORM t FROM public.a GROUP BY g WITHOUT SOURCE INDEX SELECT SUM(v) AS s",
            PausePoint::BeforeRebuildCommit,
            ["(1,5)", "(2,5)"],
        ),
        (
            "TRANSFORM t FROM public.a SELECT v AS v",
            PausePoint::AfterRederiveRead,
            ["(1,5)", "(2,5)"],
        ),
    ] {
        let mut d = Driver::start(
            "create table public.a (id int primary key, g int, v int); \
             insert into public.a values (1, 1, 1), (3, 3, 3);",
            &[
                ("id", drain_driver::int4()),
                ("g", drain_driver::int4()),
                ("v", drain_driver::int4()),
            ],
            &[definition],
            &["public.a"],
        )
        .await;
        d.write("truncate public.a").await;
        d.write(&unstaged(
            "insert into public.a values (1, 1, 5), (2, 2, 5)",
        ))
        .await;
        let truncate = d.seal().await;
        definer(d.db.dsn())
            .await
            .request_backfill("public.a")
            .await
            .expect("request a backfill");
        d.start_builds().await;
        let mut build = d
            .run_frozen(&[(point, "public.t")], |pool| async move {
                settle_builds(&pool).await;
                Ok::<_, trellis::staging::ApplyError>(())
            })
            .await;
        let pid = build.reached(point).await.backend_pid;
        let page = d.drain_frozen(truncate, "page", &[]).await;
        d.wait_blocked_behind(pid).await;
        d.release(&mut build, point).await;
        build.finish().await;
        page.finish().await;
        d.settle().await;
        let rows = d.rows("select * from t order by 1").await;
        assert_eq!(rows, want, "{definition}");
        assert_eq!(d.deadlocks_logged(), Vec::<String>::new());
    }
}

/// A star's pending fan-outs, of two joined tables and one of them half
/// walked, outlive a truncate of `a` that keeps rows. A second truncate
/// behind it, which nothing read past, leaves no row and drops them.
#[tokio::test]
async fn a_stars_pending_fan_outs_outlive_a_truncate_that_keeps_rows() {
    const FAN_OUTS: &str = "select position, join_key, cursor from join1_fan_out order by 1, 2";
    let mut lab = Lab::new().await;
    let p = lab.tables(&STAR).await;
    lab.define(&p, &STAR).await;
    bring_live_all(&mut lab.raw, &lab.db.pool).await;
    trellis::dev::defs::set_one_to_one_join_fan_out_chunk_rows_in(lab.db.name(), 3);

    exec(&lab.raw, &format!("truncate {p}a")).await;
    let load = format!("insert into {p}a select i, 1, 1, i from generate_series(1, 9) i");
    exec(&lab.raw, &unstaged(&load)).await;
    let first = pipeline::seal(&mut lab.raw).await;
    lab.trellis
        .request_backfill(&format!("{p}a"))
        .await
        .expect("request a backfill");
    settle_builds(&lab.db.pool).await;
    // A batch of the joined tables alone passes the truncate of `a`.
    let joined = format!("update {p}b set v = 7 where k = 1; update {p}c set v = 8 where k = 1");
    exec(&lab.raw, &joined).await;
    let ahead = pipeline::seal(&mut lab.raw).await;
    pipeline::drain(&lab.db.pool, ahead, "ahead").await;
    one_to_one_join_fan_out_step(&lab.db.pool)
        .await
        .expect("one chunk");
    let pending = pipeline::rows(&lab.raw, FAN_OUTS).await;
    assert_eq!(pending, ["(1,{1},3)", "(2,{1},)"]);

    exec(&lab.raw, &reload(&format!("{p}a"))).await;
    let second = pipeline::seal(&mut lab.raw).await;
    pipeline::drain(&lab.db.pool, first, "first").await;
    assert_eq!(pipeline::rows(&lab.raw, FAN_OUTS).await, pending);
    pipeline::drain(&lab.db.pool, second, "second").await;
    assert!(pipeline::rows(&lab.raw, FAN_OUTS).await.is_empty());
    settle(&lab.db.pool, &mut lab.raw).await;
    assert_eq!(lab.wrong(&p, &STAR).await, Vec::<String>::new());
}

/// Sealed batches, oldest first, drained a few pages at a time.
#[derive(Default)]
struct Batches(VecDeque<i64>);

impl Batches {
    async fn drain_pages(&mut self, db: &TestDatabase, pages: usize, keys: usize) {
        let Some(batch) = self.0.front().copied() else {
            return;
        };
        let outcome = drain_many_with_hooks(
            &db.pool,
            &[batch],
            "w",
            1,
            pipeline::WAKE,
            keys,
            &mut DrainHooks {
                stop_after_pages: Some(pages),
                ..DrainHooks::default()
            },
        )
        .await
        .expect("drain a page");
        if outcome.is_none_or(|o| o.segments_drained.iter().any(|(_, drained)| *drained)) {
            self.0.pop_front();
        }
    }
}

/// One random write of `table`, in template form.
fn random_write(r: &mut Rng, id: u64, table: &str) -> String {
    let (g, k, v, m) = (r.below(3), r.below(5), r.below(100), 2 + r.below(4));
    if table.ends_with('b') {
        return match r.below(4) {
            0 => {
                format!("insert into {table} values ({id}, {g}, {id}, {v}) on conflict do nothing")
            }
            1 => format!("delete from {table} where id % {m} = 1"),
            2 => format!(
                "insert into {table} select i, i % 2, i, {v} from generate_series(0, 5) i \
                 on conflict do nothing"
            ),
            _ => format!("update {table} set v = v + {v} where id % {m} = 0"),
        };
    }
    match r.below(6) {
        0 | 1 => format!(
            "insert into {table} select {id} + i, {g}, (i + {k}) % 5, {v} \
             from generate_series(1, 6) i"
        ),
        2 => format!("delete from {table} where id % {m} = 1"),
        3 => format!("update {table} set g = {g} where id % {m} = 0"),
        4 => format!("update {table} set k = {k} where id % {m} = 0"),
        _ => format!("update {table} set v = v + {v} where id % {m} = 0"),
    }
}

/// Random schedules of captured writes, truncates and reloads of both tables,
/// writes the ring misses, repairs, passes, single build chunks and single
/// pages. Each missed write is followed by one repair, wherever the ring and
/// the builds are by then. Once settled, every target is exact.
async fn random_schedules(kind: &Kind, seeds: &[u64]) {
    let mut bad = Vec::new();
    let mut lab = Lab::new().await;
    for &seed in seeds {
        let (log, wrong) = Box::pin(random_schedule(&mut lab, kind, seed)).await;
        if !wrong.is_empty() {
            bad.push(format!("seed {seed}: {log:#?}\n{wrong:#?}"));
        }
    }
    assert!(bad.is_empty(), "{} wrong:\n{}", bad.len(), bad.join("\n"));
}

macro_rules! random_schedules {
    ($($name:ident: $kind:ident, $seeds:expr;)*) => {
        mod random_schedules {
            use super::*;
            $(#[tokio::test]
            async fn $name() {
                super::random_schedules(&$kind, &$seeds).await;
            })*
        }
    };
}

// Each kind but the last two has seeds that end wrong when a truncate removes
// every row. A truncate of `b` rebuilds those two, which hides most such ends.
random_schedules! {
    an_aggregate: AGGREGATE, [27, 36, 53];
    a_one_to_one: ONE_TO_ONE, [27, 53];
    an_inner_join_aggregate: JOIN_INNER, [26, 43, 47];
    a_left_join_aggregate: JOIN_LEFT, [26, 43, 47];
    a_partitioned_aggregate: PARTITIONED_AGGREGATE, [27, 36, 53];
    a_join_aggregate_from_a_partitioned_table: PARTITIONED_FROM, [26, 43, 47];
    an_aggregate_over_an_aggregate: OVER_AN_AGGREGATE, [6, 16, 27];
    an_aggregate_over_a_one_to_one: OVER_A_ONE_TO_ONE, [6, 16, 27];
    a_one_to_one_join: JOIN_ONE_TO_ONE, [1, 2, 3];
    a_star: STAR, [1, 2, 3];
}

/// Runs `seed`'s schedule over `kind`: what it did, and what ended wrong.
async fn random_schedule(lab: &mut Lab, kind: &Kind, seed: u64) -> (Vec<String>, Vec<String>) {
    let mut r = Rng::new(seed);
    let options = WorkerOptions {
        chunk_rows: 7,
        drain_batch_cap: usize::MAX,
        heartbeat_interval: std::time::Duration::from_secs(5),
        reclaim_ttl: std::time::Duration::from_secs(60),
    };
    let partitioned = std::ptr::eq(kind.ddl, PARTITIONED_A);
    let two = kind.defs[0].1.contains("JOIN");
    let p = lab.tables(kind).await;
    let bare = p.trim_start_matches("public.").to_string();
    lab.define(&p, kind).await;
    bring_live_all(&mut lab.raw, &lab.db.pool).await;
    let app = connect(lab.db.dsn()).await;
    let (a, b) = (format!("{p}a"), format!("{p}b"));
    let mut batches = Batches::default();
    let mut log: Vec<String> = Vec::new();
    // Tables with a missed write not repaired yet.
    let mut owed: BTreeSet<String> = BTreeSet::new();
    for step in 0..30 {
        let id = 1000 + 10 * step;
        let t = if two && r.below(3) == 0 { &b } else { &a };
        let sql = match r.below(22) {
            0..=4 => {
                let writes: Vec<String> = (0..1 + r.below(3))
                    .map(|i| random_write(&mut r, id + 100_000 * i, t))
                    .collect();
                format!("begin; {}; commit", writes.join("; "))
            }
            5 | 6 => format!("truncate {t}"),
            7 | 8 => reload(t),
            9 if partitioned && t == &a => format!("truncate {a}_{}", r.below(2)),
            9 if two => format!("truncate {a}, {b}"),
            10 | 11 => {
                owed.insert(t.clone());
                unstaged(&random_write(&mut r, id, t))
            }
            12 | 13 => {
                let owed = std::mem::take(&mut owed);
                let (target, _, _) = kind.defs[0];
                if kind.defs.len() == 1 && r.below(2) == 0 {
                    // A definition a build still holds refuses one of them.
                    let paused = lab
                        .trellis
                        .apply(&format!("PAUSE TRANSFORM {bare}{target}"))
                        .await;
                    if r.below(2) == 0 {
                        // Its tables' capture goes, and the load is missed.
                        reconcile_pass(&mut lab.raw, &lab.db.pool).await;
                        exec(
                            &app,
                            &format!(
                                "insert into {a} select {id} + i, i % 3, i % 5, 9 \
                                 from generate_series(1, 5) i"
                            ),
                        )
                        .await;
                    }
                    let resumed = lab
                        .trellis
                        .apply(&format!("RESUME TRANSFORM {bare}{target}"))
                        .await;
                    log.push(format!("pause {paused:?}, resume {resumed:?}"));
                } else {
                    for table in &owed {
                        lab.trellis
                            .request_backfill(table)
                            .await
                            .expect("request a backfill");
                    }
                    log.push(format!("request a backfill of {owed:?}"));
                }
                reconcile_pass(&mut lab.raw, &lab.db.pool).await;
                continue;
            }
            14 => {
                reconcile_pass(&mut lab.raw, &lab.db.pool).await;
                log.push("a pass".to_string());
                continue;
            }
            15 | 16 => {
                let steps = 1 + r.below(3);
                for _ in 0..steps {
                    work_once(&lab.db.pool, "b", &options)
                        .await
                        .expect("a build step");
                }
                log.push(format!("{steps} build steps"));
                continue;
            }
            17 => {
                batches.0.push_back(pipeline::seal(&mut lab.raw).await);
                log.push("a seal".to_string());
                continue;
            }
            18 => {
                settle_builds_with(&lab.db.pool, 7).await;
                log.push("every build".to_string());
                continue;
            }
            _ => {
                if batches.0.is_empty() {
                    batches.0.push_back(pipeline::seal(&mut lab.raw).await);
                }
                let pages = 1 + usize::from(r.below(2) == 0);
                // One key a page, or the truncate with every change after it.
                let keys = if r.below(2) == 0 { 1 } else { 1000 };
                batches.drain_pages(&lab.db, pages, keys).await;
                log.push(format!("{pages} pages of {keys} keys"));
                continue;
            }
        };
        exec(&app, &sql).await;
        log.push(sql);
    }
    // The last repair, wherever the ring is.
    for table in &owed {
        lab.trellis
            .request_backfill(table)
            .await
            .expect("request a backfill");
    }
    log.push(format!("request a backfill of {owed:?}"));
    reconcile_pass(&mut lab.raw, &lab.db.pool).await;
    settle_builds_with(&lab.db.pool, 7).await;
    while !batches.0.is_empty() {
        batches.drain_pages(&lab.db, 100, 3).await;
    }
    settle(&lab.db.pool, &mut lab.raw).await;
    bring_live_all(&mut lab.raw, &lab.db.pool).await;
    let wrong = lab.wrong(&p, kind).await;
    (log, wrong)
}
