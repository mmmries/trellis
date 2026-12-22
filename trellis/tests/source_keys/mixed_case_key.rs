//! A composite key whose column names sort differently under `C` and under
//! the database collation defines, goes live and resumes, for a 1-1 reader
//! keyed by the primary key and an aggregate and a JOIN keyed by a declared
//! `KEY (...)`. Two cases: a lower-case and a capitalised name (`c0`,
//! `"C6"`), and all-lower-case names with a digit and an underscore
//! (`line1`, `line_id`). The test databases collate under ICU `en-US`, where
//! `c0 < C6` and `line_id < line1`, while `name` collates under `C`, where
//! `C6 < c0` and `line1 < line_id`. Every pass, build and drain is stepped
//! by hand. Nothing polls for convergence.

use crate::support::resume_passes::{bring_live, rows, setup, status};
use testkit::TestCluster;
use trellis::defs::TransformStatus;

/// Column names of the two key pairs: `m`'s primary key and `n`'s declared key.
struct Case {
    m: [&'static str; 2],
    n: [&'static str; 2],
}

const MIXED: Case = Case {
    m: ["c0", "\"C6\""],
    n: ["a", "\"B\""],
};
const LOWER: Case = Case {
    m: ["line1", "line_id"],
    n: ["item1", "item_id"],
};

const TARGETS: [&str; 3] = ["m_one", "n_sums", "mn"];

fn sources(c: &Case) -> String {
    let [m0, m1] = c.m;
    let [n0, n1] = c.n;
    format!(
        "create table public.m ({m0} int not null, {m1} int not null, \
             g int, v int, primary key ({m0}, {m1})); \
         insert into public.m select i, i * 10, i % 2, i from generate_series(1, 6) i; \
         create table public.n ({n0} int not null, {n1} int not null, g int, v int); \
         create unique index n_key on public.n ({n0}, {n1}); \
         insert into public.n select i, i * 10, i % 2, i from generate_series(1, 6) i"
    )
}

fn agg(c: &Case) -> String {
    let [n0, n1] = c.n;
    format!(
        "TRANSFORM n_sums FROM public.n KEY ({n0}, {n1}) GROUP BY g \
         WITHOUT SOURCE INDEX SELECT COUNT(*) AS n, SUM(v) AS total"
    )
}

fn join(c: &Case) -> String {
    let [n0, n1] = c.n;
    let m0 = c.m[0];
    format!(
        "TRANSFORM mn FROM public.m JOIN public.n KEY ({n0}, {n1}) ON m.{m0} = n.{n0} \
         GROUP BY m.g WITHOUT SOURCE INDEX SELECT SUM(n.v) AS total"
    )
}

fn checks(c: &Case) -> [(String, String); 3] {
    let [m0, m1] = c.m;
    let n0 = c.n[0];
    [
        (
            format!("select {m0}::text, {m1}::text, v::text from public.m_one order by 1, 2"),
            format!("select {m0}::text, {m1}::text, v::text from public.m order by 1, 2"),
        ),
        (
            "select g::text, n::text, total::text from public.n_sums order by 1".into(),
            "select g::text, count(*)::text, sum(v)::text from public.n group by g order by 1"
                .into(),
        ),
        (
            "select g::text, total::text from public.mn order by 1".into(),
            format!(
                "select m.g::text, sum(n.v)::text from public.m join public.n \
                 on m.{m0} = n.{n0} group by m.g order by 1"
            ),
        ),
    ]
}

async fn converged(raw: &tokio_postgres::Client, c: &Case) {
    for (actual, oracle) in checks(c) {
        assert_eq!(
            rows(raw, &actual).await,
            rows(raw, &oracle).await,
            "{actual}"
        );
    }
}

/// The 1-1 reader goes live (which records the table's key), is paused and
/// resumes without a refusal; the aggregate and the JOIN then define over
/// the recorded and the declared key, and everything keeps converging.
async fn readers_define_and_resume(c: &Case) {
    let [m0, _] = c.m;
    let [n0, _] = c.n;
    let cluster = TestCluster::start();
    let one = "TRANSFORM m_one FROM public.m SELECT v AS v";
    let (db, mut raw, trellis) = setup(&cluster, &sources(c), &[one]).await;
    trellis.apply("PAUSE TRANSFORM m_one").await.expect("pause");
    raw.batch_execute(&format!(
        "insert into public.m values (7, 70, 1, 7); update public.m set v = 9 where {m0} = 1"
    ))
    .await
    .unwrap();
    assert_eq!(
        status(&trellis, "m_one").await.status,
        TransformStatus::Paused
    );
    trellis
        .apply("RESUME TRANSFORM m_one")
        .await
        .expect("resume m_one");
    bring_live(&mut raw, &db.pool, &trellis, &["m_one"]).await;
    for text in [agg(c), join(c)] {
        trellis.apply(&text).await.expect(&text);
    }
    bring_live(&mut raw, &db.pool, &trellis, &TARGETS).await;
    converged(&raw, c).await;
    for target in TARGETS {
        trellis
            .apply(&format!("PAUSE TRANSFORM {target}"))
            .await
            .expect("pause");
        trellis
            .apply(&format!("RESUME TRANSFORM {target}"))
            .await
            .unwrap_or_else(|e| panic!("resume {target}: {e}"));
    }
    raw.batch_execute(&format!(
        "insert into public.n values (7, 70, 0, 7); delete from public.n where {n0} = 2; \
         update public.m set v = 11 where {m0} = 3; delete from public.m where {m0} = 4"
    ))
    .await
    .unwrap();
    bring_live(&mut raw, &db.pool, &trellis, &TARGETS).await;
    converged(&raw, c).await;
}

#[tokio::test]
async fn readers_of_a_mixed_case_composite_key_define_and_resume() {
    readers_define_and_resume(&MIXED).await;
}

#[tokio::test]
async fn readers_of_an_underscore_and_digit_composite_key_define_and_resume() {
    readers_define_and_resume(&LOWER).await;
}
