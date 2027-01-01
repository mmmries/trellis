//! An aggregate (plain or `JOIN`) over source columns whose own collation
//! isn't the database's default (#2583).
//!
//! What `REGEXP_COUNT` counts depends on the collation: `é` is a letter
//! under the test clusters' default (ICU `en-US`), and isn't under `"C"`. A
//! build reads the source's rows, and a page or a check reads a captured
//! change's images; both have to read a column under its own collation, or a
//! group's sum mixes the two.
//!
//! Changes are applied by sealing and draining until nothing is pending, and
//! a check of changes not applied yet is one comparison (`compare_page`), so
//! no test waits on convergence.

use crate::support::{drain_driver, pipeline};

use drain_driver::{Driver, int4};
use trellis::defs::ValueType;
use trellis::staging::build::{self, Step, WorkerOptions};
use trellis::staging::self_check::{
    SelfCheckMode, SelfCheckOutcome, SelfCheckScope, check_page, compare_page, explain_page,
};

/// A page of one key and of every key.
const LIMITS: [i64; 2] = [1, 1000];

/// A walk of `target`'s check finds no divergence.
async fn assert_converged(d: &Driver, target: &str, stage: &str) {
    for limit in LIMITS {
        let mut after = None;
        loop {
            let page = check_page(
                d.pool(),
                target,
                SelfCheckScope { after, limit },
                SelfCheckMode::Standard,
                std::time::Duration::from_secs(30),
            )
            .await
            .unwrap_or_else(|e| panic!("{stage}: a page of {target}'s check: {e}"));
            assert_eq!(
                page.outcome,
                SelfCheckOutcome::Converged,
                "{stage}: {target} at {limit}"
            );
            after = page.next_after;
            if after.is_none() {
                break;
            }
        }
    }
}

/// One comparison of each page of `target`'s check, whatever the ring holds,
/// finds no divergence and vouches for every key.
async fn assert_compares_clean(d: &Driver, target: &str, stage: &str) {
    for limit in LIMITS {
        let mut after = None;
        loop {
            let page = compare_page(d.pool(), target, SelfCheckScope { after, limit })
                .await
                .unwrap_or_else(|e| panic!("{stage}: a comparison of {target}: {e}"));
            assert_eq!(
                (page.divergences, page.uncertain_keys, page.uncertain_all),
                (vec![], vec![], false),
                "{stage}: {target} at {limit}"
            );
            after = page.next_after;
            if after.is_none() {
                break;
            }
        }
    }
}

/// The targets hold what Postgres computes from the sources now: each
/// `(target query, oracle query)` pair gives the same rows, in any order.
async fn assert_matches(d: &Driver, pairs: &[(&str, &str)], stage: &str) {
    for (target, oracle) in pairs {
        let mut have = d.rows(target).await;
        let mut want = d.rows(oracle).await;
        have.sort();
        want.sort();
        assert_eq!(have, want, "{stage}: {target}");
    }
}

/// A `request_backfill` of `public.o`, its build steps run to idle.
async fn rebuild(d: &Driver) {
    let trellis = trellis::Trellis::connect(
        trellis::config::Config::from_dsn(d.db.dsn().to_string()).expect("valid dsn"),
        trellis::TrellisOptions::default(),
    )
    .await
    .expect("connect a Trellis");
    trellis
        .request_backfill("public.o")
        .await
        .expect("request a rebuild");
    let options = WorkerOptions {
        chunk_rows: 3,
        drain_batch_cap: 10_000,
        heartbeat_interval: std::time::Duration::from_secs(1),
        reclaim_ttl: std::time::Duration::from_secs(60),
    };
    for _ in 0..200 {
        let step = build::work_once(d.pool(), "builder", &options)
            .await
            .expect("a build step");
        if matches!(step, Step::Idle) {
            return;
        }
    }
    panic!("the build never went idle");
}

const ONE: &str = "TRANSFORM one FROM public.o SELECT REGEXP_COUNT(s, '[[:alpha:]]') AS n, \
                   REGEXP_COUNT(q, '[[:alpha:]]') AS qn";
const AGG: &str = "TRANSFORM agg FROM public.o GROUP BY g WITHOUT SOURCE INDEX \
                   SELECT SUM(REGEXP_COUNT(s, '[[:alpha:]]')) AS n, \
                   SUM(REGEXP_COUNT(q, '[[:alpha:]]')) AS qn, \
                   SUM(REGEXP_COUNT(d, '[[:alpha:]]')) AS dn, \
                   SUM(CASE WHEN s = d THEN 1 ELSE 0 END) AS same, \
                   COUNT(NULLIF(s, 'b')) AS other, COUNT(*) AS c \
                   WHERE s <> 'skip'";

/// An aggregate reads each column of a captured change under the column's own
/// collation, whether the change inserts, updates or deletes a row: the count
/// of letters is the source's, as the build's was. Beside it, a column with
/// the database's default collation, a comparison of the two, a `WHERE` and a
/// group key under such a collation, and a collation only a qualified, quoted
/// name finds. The 1-1 transform is the control, and its check, like the
/// aggregate's, reads the images of changes not applied yet.
#[tokio::test]
async fn an_aggregate_counts_a_change_under_its_columns_collations() {
    let mut d = Driver::start(
        "create schema \"My.Sch\"; \
         create collation \"My.Sch\".\"c c\" (provider = libc, locale = 'C'); \
         create table public.o (id integer primary key, g text collate \"C\" not null, \
             s text collate \"C\", q text collate \"My.Sch\".\"c c\", d text); \
         insert into public.o values (1, 'é', 'aé', 'aé', 'aé'), (2, 'é', 'b', 'b', 'b'), \
             (3, 'f', 'éa', 'éé', 'ab'), (4, 'f', 'skip', 'é', 'é'), (5, 'é', null, null, null)",
        &[
            ("id", int4()),
            ("g", ValueType::Text),
            ("s", ValueType::Text),
            ("q", ValueType::Text),
            ("d", ValueType::Text),
        ],
        &[ONE, AGG],
        &["public.o"],
    )
    .await;
    let pairs = [
        (
            "select id, n, qn from public.one",
            "select id, regexp_count(s, '[[:alpha:]]'), regexp_count(q, '[[:alpha:]]') \
             from public.o",
        ),
        (
            "select g, n, qn, dn, same, other, c from public.agg",
            "select g, sum(regexp_count(s, '[[:alpha:]]')), \
                    sum(regexp_count(q, '[[:alpha:]]')), sum(regexp_count(d, '[[:alpha:]]')), \
                    sum(case when s = d then 1 else 0 end), count(nullif(s, 'b')), count(*) \
             from public.o where s <> 'skip' group by g",
        ),
    ];
    assert_matches(&d, &pairs, "built").await;
    for (stage, change) in [
        (
            "insert",
            "insert into public.o values (6, 'é', 'éé', 'éx', 'éé'), (7, 'new é', 'é', 'é', 'b')",
        ),
        (
            "update",
            "update public.o set s = 'é' || s, q = q || 'é', d = s where id in (1, 3, 6); \
             update public.o set g = 'f' where id = 2; \
             update public.o set s = 'é1' where id = 4",
        ),
        ("delete", "delete from public.o where id in (1, 7)"),
    ] {
        d.write(change).await;
        for target in ["public.one", "public.agg"] {
            assert_compares_clean(&d, target, &format!("{stage}, not applied")).await;
        }
        d.settle().await;
        assert_matches(&d, &pairs, stage).await;
        for target in ["public.one", "public.agg"] {
            assert_converged(&d, target, stage).await;
        }
    }
}

/// The same for a `JOIN`, on either side, joined and grouped by text columns
/// of such a collation: a side's partials are of its own table's rows, and
/// the pages and the check meet its images with its hidden table. The 1-1
/// `JOIN` is the control.
#[tokio::test]
async fn a_join_counts_a_change_of_either_side_under_its_columns_collations() {
    let count = |c: &str| format!("REGEXP_COUNT({c}, '[[:alpha:]]')");
    let (from, joined) = (count("a.s"), count("b.s"));
    let agg = format!(
        "TRANSFORM agg FROM public.a LEFT JOIN public.b ON a.k = b.k GROUP BY a.g \
         WITHOUT SOURCE INDEX \
         SELECT SUM({from}) AS an, SUM({joined}) AS bn, COUNT(NULLIF(b.s, 'b')) AS other, \
                COUNT(*) AS c \
         WHERE a.s <> 'skip'"
    );
    let one = format!(
        "TRANSFORM one FROM public.b LEFT JOIN public.p ON b.k = p.k \
         SELECT {joined} AS bn, {} AS pn",
        count("p.s")
    );
    let mut d = Driver::start(
        "create table public.a (id integer primary key, g text collate \"C\", \
             k text collate \"C\", s text collate \"C\"); \
         create table public.b (id integer primary key, k text collate \"C\", \
             s text collate \"C\"); \
         create table public.p (k text collate \"C\" primary key, s text collate \"C\"); \
         create index on public.a (k); create index on public.b (k); \
         insert into public.a values (1, 'é', 'é1', 'aé'), (2, 'é', 'k2', 'b'), \
             (3, 'f', 'é1', 'é'), (4, 'f', 'none', 'éa'), (5, 'f', 'é1', 'skip'); \
         insert into public.b values (1, 'é1', 'éb'), (2, 'é1', 'b'), (3, 'k2', 'é'); \
         insert into public.p values ('é1', 'éb'), ('k2', 'é')",
        &[
            ("id", int4()),
            ("g", ValueType::Text),
            ("k", ValueType::Text),
            ("s", ValueType::Text),
        ],
        &[&agg, &one],
        &["public.a", "public.b", "public.p"],
    )
    .await;
    let pairs = [
        (
            "select g, an, bn, other, c from public.agg",
            "select a.g, sum(regexp_count(a.s, '[[:alpha:]]')), \
                    sum(regexp_count(b.s, '[[:alpha:]]')), count(nullif(b.s, 'b')), count(*) \
             from public.a left join public.b on a.k = b.k where a.s <> 'skip' group by a.g",
        ),
        (
            "select id, bn, pn from public.one",
            "select b.id, regexp_count(b.s, '[[:alpha:]]'), regexp_count(p.s, '[[:alpha:]]') \
             from public.b left join public.p on b.k = p.k",
        ),
    ];
    assert_matches(&d, &pairs, "built").await;
    for (stage, change) in [
        (
            "insert",
            "insert into public.a values (6, 'é', 'é1', 'éé'), (7, 'new é', 'k9', 'é')",
        ),
        (
            "insert, joined",
            "insert into public.b values (4, 'k9', 'éé'), (5, 'é1', 'é'), (6, 'none', 'éb'); \
             insert into public.p values ('k9', 'éé')",
        ),
        (
            "update",
            "update public.a set s = s || 'é' where id in (1, 6); \
             update public.a set g = 'f' where id = 2",
        ),
        (
            "update, joined",
            "update public.b set s = 'é' || s where id in (1, 5); \
             update public.b set k = 'k2' where id = 2; \
             update public.p set s = s || 'é'",
        ),
        ("delete", "delete from public.a where id in (1, 7)"),
        (
            "delete, joined",
            "delete from public.b where id in (1, 6); delete from public.p where k = 'k2'",
        ),
    ] {
        d.write(change).await;
        for target in ["public.agg", "public.one"] {
            assert_compares_clean(&d, target, &format!("{stage}, not applied")).await;
        }
        d.settle().await;
        assert_matches(&d, &pairs, stage).await;
        for target in ["public.agg", "public.one"] {
            assert_converged(&d, target, stage).await;
        }
    }
}

/// A field that reads a `GROUP BY` key reads it under the source column's
/// collation, in the build, on a page and in the check, though the hidden
/// table keeps the key under the database's default. Two keys of different
/// collations still meet in an expression no collation matters to.
#[tokio::test]
async fn a_field_over_a_group_key_reads_it_under_its_columns_collation() {
    let count = |c: &str| format!("REGEXP_COUNT({c}, '[[:alpha:]]')");
    let (g, nm, d_key) = (count("g"), count("nm"), count("d"));
    let agg = format!(
        "TRANSFORM agg FROM public.o GROUP BY g, h, nm, d WITHOUT SOURCE INDEX \
         SELECT SUM(v) AS total, {g} AS gn, {nm} AS nn, {d_key} AS dn, \
                CHAR_LENGTH(COALESCE(h, g)) AS len"
    );
    let mut d = Driver::start(
        "create table public.o (id integer primary key, g text collate \"C\", \
             h text collate \"POSIX\", nm name, d text, v integer); \
         insert into public.o values (1, 'aé', null, 'éb', 'é', 1), (2, 'b', 'x', 'b', 'b', 2)",
        &[
            ("id", int4()),
            ("g", ValueType::Text),
            ("h", ValueType::Text),
            ("nm", ValueType::Text),
            ("d", ValueType::Text),
            ("v", int4()),
        ],
        &[&agg],
        &["public.o"],
    )
    .await;
    let pairs = [(
        "select g, h, nm, d, total, gn, nn, dn, len from public.agg",
        "select g, h, nm, d, sum(v), regexp_count(g, '[[:alpha:]]'), \
                regexp_count(nm, '[[:alpha:]]'), regexp_count(d, '[[:alpha:]]'), \
                char_length(coalesce(h, g)) \
         from public.o group by g, h, nm, d",
    )];
    assert_matches(&d, &pairs, "built").await;
    assert_converged(&d, "public.agg", "built").await;
    d.write(
        "insert into public.o values (3, 'éé', 'é', 'é', 'éé', 3); \
         update public.o set g = 'éa' where id = 1; delete from public.o where id = 2",
    )
    .await;
    assert_compares_clean(&d, "public.agg", "not applied").await;
    d.settle().await;
    assert_matches(&d, &pairs, "applied").await;
    assert_converged(&d, "public.agg", "applied").await;
    rebuild(&d).await;
    d.settle().await;
    assert_matches(&d, &pairs, "rebuilt").await;
}

/// A check finds the group each change not applied yet lands in by the hidden
/// table's index, though the index has the database's default collation and
/// the image's column has its own: a comparison under the column's would read
/// the whole hidden table once per change.
#[tokio::test]
async fn a_check_finds_a_changes_group_by_the_hidden_tables_index() {
    let d = Driver::start(
        "create table public.o (id integer primary key, g text collate \"C\", v integer); \
         create index on public.o (g, v); \
         insert into public.o select i, 'g' || i, i from generate_series(1, 20) i",
        &[("id", int4()), ("g", ValueType::Text), ("v", int4())],
        &["TRANSFORM agg FROM public.o GROUP BY g SELECT SUM(v) AS total, MAX(v) AS top"],
        &["public.o"],
    )
    .await;
    d.write("update public.o set v = v + 1").await;
    let plan = explain_page(d.pool(), "public.agg", None, 1000)
        .await
        .expect("explain the page");
    let probes = plan
        .lines()
        .filter(|l| l.contains("Index Cond: (g = r_") || l.contains("Index Cond: (g = (r_"))
        .count();
    assert_eq!(
        probes, 2,
        "the partials' basis and the extremes' are each one index probe:\n{plan}"
    );
    assert_compares_clean(&d, "public.agg", "not applied").await;
}

/// A column re-collated after the build: what an aggregate counted before the
/// change keeps the old count, a `request_backfill` counts every row under
/// the new collation, and later changes go on counting under it.
#[tokio::test]
async fn a_rebuild_after_a_re_collation_lasts() {
    let mut d = Driver::start(
        "create table public.o (id integer primary key, g integer, s text); \
         insert into public.o values (1, 1, 'aé'), (2, 1, 'b')",
        &[("id", int4()), ("g", int4()), ("s", ValueType::Text)],
        &[
            "TRANSFORM agg FROM public.o GROUP BY g WITHOUT SOURCE INDEX \
           SELECT SUM(REGEXP_COUNT(s, '[[:alpha:]]')) AS n",
        ],
        &["public.o"],
    )
    .await;
    assert_eq!(d.rows("select g, n from public.agg").await, ["(1,3)"]);
    d.write("alter table public.o alter column s type text collate \"C\"")
        .await;
    d.write("insert into public.o values (3, 1, 'éb')").await;
    d.settle().await;
    assert_eq!(
        d.rows("select g, n from public.agg").await,
        ["(1,4)"],
        "the earlier rows' count, and the new row's under the new collation"
    );
    rebuild(&d).await;
    d.settle().await;
    let pairs = [(
        "select g, n from public.agg",
        "select g, sum(regexp_count(s, '[[:alpha:]]')) from public.o group by g",
    )];
    assert_matches(&d, &pairs, "rebuilt").await;
    d.write(
        "insert into public.o values (4, 1, 'éé'); update public.o set s = s || 'é' where id = 1; \
         delete from public.o where id = 3",
    )
    .await;
    assert_compares_clean(&d, "public.agg", "after the rebuild, not applied").await;
    d.settle().await;
    assert_matches(&d, &pairs, "changes after the rebuild").await;
    assert_converged(&d, "public.agg", "changes after the rebuild").await;
}

/// A read column made case-insensitive while the aggregate is live, which
/// define and a resume refuse: a change after it compares under the new
/// collation, an update's old image too, so the group mixes the two. A
/// `request_backfill` counts every row under the new one, and later changes
/// agree with it.
#[tokio::test]
async fn a_comparison_follows_a_column_made_case_insensitive() {
    let mut d = Driver::start(
        "create collation public.ci (provider = icu, locale = 'und-u-ks-level2', \
             deterministic = false); \
         create table public.o (id integer primary key, g integer, s text); \
         insert into public.o values (1, 1, 'open'), (2, 1, 'OPEN'), (3, 1, 'x')",
        &[("id", int4()), ("g", int4()), ("s", ValueType::Text)],
        &[
            "TRANSFORM agg FROM public.o GROUP BY g WITHOUT SOURCE INDEX \
           SELECT SUM(CASE WHEN s = 'open' THEN 1 ELSE 0 END) AS n",
        ],
        &["public.o"],
    )
    .await;
    assert_eq!(d.rows("select g, n from public.agg").await, ["(1,1)"]);
    d.write("alter table public.o alter column s type text collate public.ci")
        .await;
    d.step_settle("insert into public.o values (4, 1, 'Open')")
        .await;
    assert_eq!(
        d.rows("select g, n from public.agg").await,
        ["(1,2)"],
        "the new row matches, and the row built before the change still doesn't"
    );
    d.step_settle("update public.o set s = 'y' where id = 2")
        .await;
    assert_eq!(
        d.rows("select g, n from public.agg").await,
        ["(1,1)"],
        "the old image matches under the new collation, so a match that was never added is taken off"
    );
    rebuild(&d).await;
    d.settle().await;
    let pairs = [(
        "select g, n from public.agg",
        "select g, sum(case when s = 'open' then 1 else 0 end) from public.o group by g",
    )];
    assert_matches(&d, &pairs, "rebuilt").await;
    d.write("insert into public.o values (5, 1, 'OPEN'); delete from public.o where id = 4")
        .await;
    assert_compares_clean(&d, "public.agg", "after the rebuild, not applied").await;
    d.settle().await;
    assert_matches(&d, &pairs, "changes after the rebuild").await;
    assert_converged(&d, "public.agg", "changes after the rebuild").await;
}

/// A column re-collated while the aggregate is live so that Postgres refuses
/// its expression (a regular expression under a nondeterministic collation,
/// a comparison of two columns whose collations now differ): each changed key
/// is held, which `status` reports, as a 1-1 transform's is. The definition
/// stays live and its groups keep what they counted.
#[tokio::test]
async fn a_change_postgres_refuses_after_a_re_collation_holds_its_key() {
    for (case, argument, collation, sqlstate) in [
        (
            "nondeterministic",
            "REGEXP_COUNT(s, 'a')",
            "public.ci",
            "0A000",
        ),
        (
            "two collations",
            "CASE WHEN s = p THEN 1 ELSE 0 END",
            "\"POSIX\"",
            "42P22",
        ),
    ] {
        let definition = format!(
            "TRANSFORM agg FROM public.o GROUP BY g WITHOUT SOURCE INDEX \
             SELECT SUM({argument}) AS n"
        );
        let mut d = Driver::start(
            "create collation public.ci (provider = icu, locale = 'und-u-ks-level2', \
                 deterministic = false); \
             create table public.o (id integer primary key, g integer, \
                 s text collate \"C\", p text collate \"C\"); \
             insert into public.o values (1, 1, 'a', 'a')",
            &[
                ("id", int4()),
                ("g", int4()),
                ("s", ValueType::Text),
                ("p", ValueType::Text),
            ],
            &[&definition],
            &["public.o"],
        )
        .await;
        d.write(&format!(
            "alter table public.o alter column s type text collate {collation}; \
             insert into public.o values (2, 1, 'a', 'a')"
        ))
        .await;
        let batch = d.seal().await;
        for _ in 0..20 {
            let drained =
                trellis::staging::drain_once(d.pool(), batch, "probe", 1, pipeline::WAKE).await;
            if matches!(drained, Ok(None)) {
                break;
            }
        }
        assert_eq!(
            d.rows("select key, sqlstate from poison").await,
            [format!("(2,{sqlstate})")],
            "{case}"
        );
        assert_eq!(
            d.rows("select key from poison_held").await,
            ["(2)"],
            "{case}"
        );
        assert_eq!(
            d.rows("select status from transform_definitions").await,
            ["(live)"],
            "{case}"
        );
        assert_eq!(
            d.rows("select g, n from public.agg").await,
            ["(1,1)"],
            "{case}"
        );
    }
}

/// A `GROUP BY` column made case-insensitive and put back before the capture
/// pass, which would pause the aggregate, sees it: a page applied in between
/// keeps the groups apart as the target does, by their exact text.
#[tokio::test]
async fn a_key_made_case_insensitive_and_back_merges_no_groups() {
    let mut d = Driver::start(
        "create collation public.ci (provider = icu, locale = 'und-u-ks-level2', \
             deterministic = false); \
         create table public.o (id integer primary key, g text, v integer); \
         insert into public.o values (1, 'a', 1), (2, 'A', 2)",
        &[("id", int4()), ("g", ValueType::Text), ("v", int4())],
        &["TRANSFORM agg FROM public.o GROUP BY g WITHOUT SOURCE INDEX SELECT SUM(v) AS total"],
        &["public.o"],
    )
    .await;
    d.write("alter table public.o alter column g type text collate public.ci")
        .await;
    d.write("insert into public.o values (3, 'a', 10), (4, 'A', 20), (5, 'B', 30), (6, 'b', 40)")
        .await;
    d.settle().await;
    d.write("alter table public.o alter column g type text")
        .await;
    assert_matches(
        &d,
        &[(
            "select g, total from public.agg",
            "select g, sum(v) from public.o group by g",
        )],
        "put back",
    )
    .await;
    assert_converged(&d, "public.agg", "put back").await;
}
