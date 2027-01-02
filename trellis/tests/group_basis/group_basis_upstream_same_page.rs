//! One page that recomputes a reader's group from another definition's
//! target and also changes that target
//! (`docs/staging-and-claiming/group-basis.md`, the basis a page stores).
//!
//! A page settles its targets in a fixed order, so the recompute reads the
//! upstream either before or after the page's own change to it. The group's
//! basis must count the page's transaction in the second case only: the
//! page's seam row for the change is drained later and weighed against it.
//! Postgres's snapshot says nothing about which case it is. It counts the
//! page's own transaction exactly when a later one has completed, so each
//! shape below runs both ways:
//!
//! - `later_xid`: a later transaction completes before the read. A reader
//!   that settles first would lose the change.
//! - `no_later_xid`: none has. A reader that settles second would count the
//!   change twice.

use crate::support::drain_driver;

use std::collections::HashMap;

use drain_driver::{Driver, int4};
use trellis::defs::ValueType;
use trellis::integer::IntWidth;
use trellis::staging::interleave::PausePoint;

const DDL: &str = "create table public.a (id integer primary key, g integer, k integer, \
                       v integer); \
                   create table public.b (k integer primary key, w integer); \
                   create table public.c (id integer primary key, g integer, y integer)";
const CAPTURED: [&str; 3] = ["public.a", "public.b", "public.c"];

/// A reader over one or more upstreams, and the page under test.
struct Shape {
    /// The definitions over captured tables.
    upstreams: &'static [&'static str],
    /// The definitions over the upstreams' targets, in the order they are
    /// defined: one, or a chain.
    readers: &'static [&'static str],
    /// The reader that settles first, where the page is held.
    held: &'static str,
    /// Each column the readers read that is a `bigint`, not an `integer`.
    bigints: &'static [&'static str],
    seed: &'static str,
    /// The upstream targets whose key 1 the page re-reads (a `Recompute`).
    recomputes: &'static [&'static str],
    /// The prior image each `Recompute` carries, as a key release's can.
    prior: Option<&'static str>,
    /// The page's own source writes.
    write: &'static str,
    actual: &'static str,
    oracle: &'static str,
}

/// Defines `definition` and runs its build. What the build staged is still to
/// drain.
async fn define(d: &Driver, definition: &str, bigints: &[&str]) {
    let mut columns: HashMap<String, ValueType> = ["id", "g", "v", "tot"]
        .into_iter()
        .map(|name| (name.to_string(), int4()))
        .collect();
    columns.insert("s".to_string(), ValueType::Numeric);
    for name in bigints {
        columns.insert(name.to_string(), ValueType::Integer(IntWidth::Int8));
    }
    trellis::defs::install_definition(d.pool(), definition, &columns, "public")
        .await
        .unwrap_or_else(|e| panic!("install {definition}: {e}"));
    trellis::intake::harness::settle_builds(d.pool()).await;
}

/// The captured tables, empty, with `upstreams` live over them and `readers`
/// live over those.
async fn start(upstreams: &[&str], readers: &[&str], bigints: &[&str]) -> Driver {
    let sources = ["id", "g", "k", "v", "w", "y"].map(|name| (name, int4()));
    let mut d = Driver::start(DDL, &sources, upstreams, &CAPTURED).await;
    for reader in readers {
        define(&d, reader, bigints).await;
        d.settle().await;
    }
    d
}

/// Asserts that the settled reader holds its query's rows over the source
/// tables.
async fn assert_right(d: &mut Driver, shape: &Shape, when: &str) {
    d.settle().await;
    assert_eq!(
        d.rows(shape.actual).await,
        d.rows(shape.oracle).await,
        "{when}: the reader (left) differs from its query (right)"
    );
}

/// Runs `shape`'s page, held between its first reader's group lock and read.
async fn check(shape: &Shape, later_xid: bool) {
    let mut d = start(shape.upstreams, shape.readers, shape.bigints).await;
    d.write(shape.seed).await;
    assert_right(&mut d, shape, "before the page").await;

    for upstream in shape.recomputes {
        d.stage_recomputes_with_prior(upstream, &[("1", shape.prior.map(str::to_string))])
            .await;
    }
    d.write(shape.write).await;
    let batch = d.seal().await;
    let mut page = d
        .drain_frozen(batch, "page", &[(PausePoint::AfterEntryLock, shape.held)])
        .await;
    let pid = page.reached(PausePoint::AfterEntryLock).await.backend_pid;
    if later_xid {
        d.write("begin; select pg_current_xact_id(); commit").await;
    }
    let counts_itself = d
        .rows(&format!(
            "select backend_xid::text::bigint \
                 < pg_snapshot_xmax(pg_current_snapshot())::text::bigint \
             from pg_stat_activity where pid = {pid}"
        ))
        .await;
    assert_eq!(
        counts_itself,
        [if later_xid { "(t)" } else { "(f)" }],
        "whether Postgres's snapshot would count the page's own transaction"
    );
    d.release(&mut page, PausePoint::AfterEntryLock).await;
    page.finish().await;
    assert_right(&mut d, shape, "after the page").await;
    // A group whose rows are all gone shows nothing of what it holds until
    // it has a row again.
    d.write("insert into public.a values (9, 1, 7, 1000)").await;
    assert_right(&mut d, shape, "after the next change").await;
}

macro_rules! shapes {
    ($($(#[$doc:meta])* $name:ident: $shape:expr;)*) => {$(
        $(#[$doc])*
        mod $name {
            use super::*;

            #[tokio::test]
            async fn later_xid() {
                check(&$shape, true).await;
            }

            #[tokio::test]
            async fn no_later_xid() {
                check(&$shape, false).await;
            }
        }
    )*};
}

/// An aggregate that sorts before `roll`, and one that sorts after it:
/// aggregates settle in target order.
const AGG: &str = "TRANSFORM agg FROM public.a GROUP BY g WITHOUT SOURCE INDEX \
                   SELECT SUM(v) AS tot, COUNT(*) AS n";
const ZAGG: &str = "TRANSFORM zagg FROM public.a GROUP BY g WITHOUT SOURCE INDEX \
                    SELECT SUM(v) AS tot, COUNT(*) AS n";
/// A plain 1-1 target, which settles before every other kind.
const ONE: &str = "TRANSFORM one FROM public.a SELECT g AS g, v + 0 AS tot";
/// A `JOIN` and a 1-1 `JOIN`, which settle after every aggregate.
const JOIN: &str = "TRANSFORM zjt FROM public.a LEFT JOIN public.b ON a.k = b.k \
                    GROUP BY a.g WITHOUT SOURCE INDEX SELECT a.g AS g, SUM(a.v) AS tot";
const ONE_JOIN: &str = "TRANSFORM oj FROM public.a LEFT JOIN public.b ON a.k = b.k \
                        SELECT a.g AS g, a.v + COALESCE(b.w, 0) AS tot";

const SEED: &str = "insert into public.b values (7, 0); \
                    insert into public.a values (1, 1, 7, 5), (2, 1, 7, 9)";
const INSERT: &str = "insert into public.a values (3, 1, 7, 100)";
const UPDATE: &str = "update public.a set v = 100 where id = 1";
const REFILL: &str = "truncate public.a; insert into public.a values (3, 1, 7, 100)";

macro_rules! roll_over {
    ($upstream:literal) => {
        concat!(
            "TRANSFORM roll FROM public.",
            $upstream,
            " GROUP BY g WITHOUT SOURCE INDEX SELECT SUM(tot) AS s, COUNT(*) AS rows"
        )
    };
}

/// `roll` over the one upstream `$def` of target `$upstream`, whose row 1 the
/// page re-reads. `$rows` is how many upstream rows a group of `a` has.
macro_rules! roll {
    ($def:expr, $upstream:literal, $bigints:expr, $rows:literal, $prior:expr, $write:expr) => {
        Shape {
            upstreams: &[$def],
            readers: &[roll_over!($upstream)],
            held: "public.roll",
            bigints: $bigints,
            seed: SEED,
            recomputes: &[concat!("public.", $upstream)],
            prior: $prior,
            write: $write,
            actual: "select g, s, rows from public.roll order by g",
            oracle: concat!(
                "select g, sum(v), ",
                $rows,
                " from public.a group by g order by g"
            ),
        }
    };
}

/// A `JOIN` of `zjt`, which settles after it, and `agg`, which settles
/// before it.
macro_rules! join_between {
    ($write:expr) => {
        Shape {
            upstreams: &[
                JOIN,
                "TRANSFORM agg FROM public.c GROUP BY g WITHOUT SOURCE INDEX SELECT SUM(y) AS ys",
            ],
            readers: &[
                "TRANSFORM jb FROM public.zjt LEFT JOIN public.agg ON zjt.g = agg.g \
                 GROUP BY zjt.g WITHOUT SOURCE INDEX \
                 SELECT zjt.g AS g, SUM(zjt.tot) AS st, SUM(agg.ys) AS sy",
            ],
            held: "public.jb",
            bigints: &["tot", "ys"],
            seed: "insert into public.a values (1, 1, 7, 5); \
                   insert into public.c values (1, 1, 50)",
            recomputes: &["public.zjt", "public.agg"],
            prior: None,
            write: $write,
            actual: "select g, st, sy from public.jb order by g",
            oracle: "select g, sum(v), (select sum(y) from public.c where c.g = a.g) \
                     from public.a group by g order by g",
        }
    };
}

/// `roll` over the aggregate `$def` of target `$upstream`, and `$top` over
/// `roll`, each recomputed from its upstream's row 1. `$held` settles first.
macro_rules! chain {
    ($def:expr, $upstream:literal, $top:literal, $held:literal) => {
        Shape {
            upstreams: &[$def],
            readers: &[
                roll_over!($upstream),
                concat!(
                    "TRANSFORM ",
                    $top,
                    " FROM public.roll GROUP BY g WITHOUT SOURCE INDEX SELECT SUM(s) AS s2"
                ),
            ],
            held: $held,
            bigints: &["tot", "n"],
            seed: SEED,
            recomputes: &[concat!("public.", $upstream), "public.roll"],
            prior: None,
            write: INSERT,
            actual: concat!(
                "select g, s, s2 from public.roll full join public.",
                $top,
                " using (g) order by g"
            ),
            oracle: "select g, sum(v), sum(v) from public.a group by g order by g",
        }
    };
}

shapes! {
    over_a_one_to_one: roll!(ONE, "one", &[], "count(*)", None, UPDATE);
    over_an_aggregate_named_earlier:
        roll!(AGG, "agg", &["tot", "n"], "1", None, INSERT);
    over_an_aggregate_named_later:
        roll!(ZAGG, "zagg", &["tot", "n"], "1", None, INSERT);
    over_a_join: roll!(JOIN, "zjt", &["tot"], "1", None, INSERT);
    over_a_one_to_one_join: roll!(ONE_JOIN, "oj", &[], "count(*)", None, UPDATE);

    /// Each side keeps its own basis: one counts the page, the other doesn't.
    a_join_with_an_upstream_on_each_side_of_its_step: join_between!(
        "insert into public.a values (2, 1, 7, 100); insert into public.c values (2, 1, 1000)"
    );

    /// The page writes one side's table through the other's aggregate, and the
    /// group's own rows through the `FROM` side.
    a_join_of_a_table_with_its_own_aggregate: Shape {
        upstreams: &[AGG],
        readers: &[
            "TRANSFORM jb FROM public.a LEFT JOIN public.agg ON a.g = agg.g \
             GROUP BY a.g WITHOUT SOURCE INDEX \
             SELECT a.g AS g, SUM(a.v) AS st, SUM(agg.tot) AS sy",
        ],
        held: "public.jb",
        bigints: &["tot", "n"],
        seed: SEED,
        recomputes: &["public.agg", "public.a"],
        prior: None,
        write: INSERT,
        actual: "select g, st, sy from public.jb order by g",
        oracle: "select g, sum(v), sum(v) * count(*) from public.a group by g order by g",
    };

    a_chain_settled_from_its_source_up: chain!(AGG, "agg", "top", "public.roll");
    a_chain_settled_from_its_end_down: chain!(ZAGG, "zagg", "peak", "public.peak");
    a_chain_whose_middle_settles_first: chain!(ZAGG, "zagg", "top", "public.roll");
    a_chain_whose_middle_settles_last: chain!(AGG, "agg", "peak", "public.peak");

    over_a_refilled_one_to_one: roll!(
        ONE, "one", &[], "count(*)", Some(r#"{"id": "1", "g": "1", "tot": "5"}"#), REFILL
    );
    over_a_refilled_aggregate_named_earlier:
        roll!(AGG, "agg", &["tot", "n"], "1", None, REFILL);
    over_a_refilled_aggregate_named_later:
        roll!(ZAGG, "zagg", &["tot", "n"], "1", None, REFILL);
    /// The `Recompute` names the group by its prior image, so it reads the
    /// group whether or not the upstream holds its row at that point.
    over_a_refilled_aggregate_named_later_by_its_prior_image: roll!(
        ZAGG, "zagg", &["tot", "n"], "1", Some(r#"{"g": "1", "tot": "14", "n": "2"}"#), REFILL
    );
    over_a_refilled_join: roll!(JOIN, "zjt", &["tot"], "1", None, REFILL);
    over_a_refilled_one_to_one_join: roll!(
        ONE_JOIN, "oj", &[], "count(*)", Some(r#"{"id": "1", "g": "1", "tot": "5"}"#), REFILL
    );
    a_join_with_a_refilled_upstream: join_between!(
        "insert into public.a values (2, 1, 7, 100); \
         truncate public.c; insert into public.c values (2, 1, 1000)"
    );

    /// A truncate that leaves the upstream empty is its target's whole step.
    over_an_emptied_one_to_one: roll!(
        ONE, "one", &[], "count(*)", Some(r#"{"id": "1", "g": "1", "tot": "5"}"#),
        "truncate public.a"
    );
    over_an_emptied_aggregate_named_earlier: roll!(
        AGG, "agg", &["tot", "n"], "1", Some(r#"{"g": "1", "tot": "14", "n": "2"}"#),
        "truncate public.a"
    );
    over_an_emptied_aggregate_named_later:
        roll!(ZAGG, "zagg", &["tot", "n"], "1", None, "truncate public.a");
}

/// Nothing else runs: a held key is released just after its upstream row
/// changed again. The release stages a `Recompute` of the key, and one page
/// takes both.
#[tokio::test]
async fn a_held_key_released_beside_a_change_of_its_upstream() {
    let mut d = start(&[AGG], &[roll_over!("agg")], &["tot", "n"]).await;
    d.step_settle(SEED).await;
    d.ctl
        .execute(
            "insert into poison (transform_id, src_table, key, last_error) \
             select id, 'public.agg', '1', 'test' from transform_definitions \
             where target_table = 'public.roll'",
            &[],
        )
        .await
        .expect("hold the key");
    // One round drains the change into `agg`, the next parks `agg`'s own.
    for write in ["insert into public.a values (3, 1, 7, 100)", "select 1"] {
        d.step(write).await;
    }

    d.write("insert into public.a values (4, 1, 7, 1000)").await;
    trellis::staging::release_key(d.pool(), "roll", "public.agg", "1")
        .await
        .expect("release the key");
    d.settle().await;
    assert_eq!(
        d.rows("select g, s, rows from public.roll").await,
        ["(1,1114,1)"]
    );
}

/// Nothing else runs: a 1-1 transform defined over an aggregate re-reads the
/// aggregate's `NULL` group through the ring, which the aggregate's other
/// readers recompute too, beside a change of that group.
#[tokio::test]
async fn a_one_to_one_defined_over_an_upstream_with_a_null_group() {
    let mut d = start(&[AGG], &[roll_over!("agg")], &["tot", "n"]).await;
    d.step_settle("insert into public.a values (1, null, 7, 5)")
        .await;
    define(
        &d,
        "TRANSFORM one FROM public.agg SELECT tot + tot AS dbl",
        &["tot", "n"],
    )
    .await;
    d.write("insert into public.a values (2, null, 7, 100)")
        .await;
    d.settle().await;
    assert_eq!(
        d.rows("select g, s, rows from public.roll").await,
        ["(,105,1)"]
    );
}

/// The page empties its upstream's group 1, then recomputes the reader's
/// group 1 to zero with a basis that counts the page. Both batches sealed
/// before the page commits, the one the zero group is stamped with and the
/// next, miss the page's seam row. The GC must keep the group until that row,
/// which only its basis refuses, has drained.
#[tokio::test]
async fn a_zero_group_outlives_the_pages_own_seam_row() {
    let mut d = start(&[AGG], &[roll_over!("agg")], &["tot", "n"]).await;
    d.step_settle(SEED).await;
    d.stage_recomputes_with_prior(
        "public.agg",
        &[(
            "1",
            Some(r#"{"g": "1", "tot": "14", "n": "2"}"#.to_string()),
        )],
    )
    .await;
    d.write("delete from public.a").await;
    let batch = d.seal().await;
    let mut page = d
        .drain_frozen(batch, "page", &[(PausePoint::BeforeCommit, "public.roll")])
        .await;
    page.reached(PausePoint::BeforeCommit).await;
    let beside = [d.seal().await, d.seal().await];
    d.release(&mut page, PausePoint::BeforeCommit).await;
    page.finish().await;
    for batch in beside {
        d.drain(batch, "a").await;
    }
    assert_eq!(
        d.collect_tombstones().await,
        1,
        "the upstream's own zero group"
    );
    d.settle().await;
    assert_eq!(d.rows("select g, s, rows from public.roll").await, [""; 0]);
    d.step_settle("insert into public.a values (9, 1, 7, 1000)")
        .await;
    assert_eq!(
        d.rows("select g, s, rows from public.roll").await,
        ["(1,1000,1)"]
    );
}
