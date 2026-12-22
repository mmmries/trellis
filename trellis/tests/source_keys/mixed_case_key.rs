//! A composite key over a lower-case and a capitalised column (`c0`, `"C6"`)
//! defines, goes live and resumes, for a 1-1 reader keyed by the primary key
//! and an aggregate and a JOIN keyed by a declared `KEY (...)`. The test
//! databases collate under ICU `en-US`, where `c0 < C6`, while `name`
//! collates under `C`, where `C6 < c0`. Every pass, build and drain is
//! stepped by hand. Nothing polls for convergence.

use crate::support::resume_passes::{bring_live, rows, setup, status};
use testkit::TestCluster;
use trellis::defs::TransformStatus;

const SOURCES: &str = "create table public.m (c0 int not null, \"C6\" int not null, \
         g int, v int, primary key (c0, \"C6\")); \
     insert into public.m select i, i * 10, i % 2, i from generate_series(1, 6) i; \
     create table public.n (a int not null, \"B\" int not null, g int, v int); \
     create unique index n_key on public.n (a, \"B\"); \
     insert into public.n select i, i * 10, i % 2, i from generate_series(1, 6) i";

const ONE: &str = "TRANSFORM m_one FROM public.m SELECT v AS v";
const AGG: &str = "TRANSFORM n_sums FROM public.n KEY (a, \"B\") GROUP BY g \
     WITHOUT SOURCE INDEX SELECT COUNT(*) AS n, SUM(v) AS total";
const JOIN: &str = "TRANSFORM mn FROM public.m JOIN public.n KEY (a, \"B\") ON m.c0 = n.a \
     GROUP BY m.g WITHOUT SOURCE INDEX SELECT SUM(n.v) AS total";

const TARGETS: [&str; 3] = ["m_one", "n_sums", "mn"];

const CHECKS: [(&str, &str); 3] = [
    (
        "select c0::text, \"C6\"::text, v::text from public.m_one order by 1, 2",
        "select c0::text, \"C6\"::text, v::text from public.m order by 1, 2",
    ),
    (
        "select g::text, n::text, total::text from public.n_sums order by 1",
        "select g::text, count(*)::text, sum(v)::text from public.n group by g order by 1",
    ),
    (
        "select g::text, total::text from public.mn order by 1",
        "select m.g::text, sum(n.v)::text from public.m join public.n on m.c0 = n.a \
         group by m.g order by 1",
    ),
];

async fn converged(raw: &tokio_postgres::Client) {
    for (actual, oracle) in CHECKS {
        assert_eq!(rows(raw, actual).await, rows(raw, oracle).await, "{actual}");
    }
}

/// The 1-1 reader goes live (which records the table's key), is paused and
/// resumes without a refusal; the aggregate and the JOIN then define over
/// the recorded and the declared key, and everything keeps converging.
#[tokio::test]
async fn readers_of_a_mixed_case_composite_key_define_and_resume() {
    let cluster = TestCluster::start();
    let (db, mut raw, trellis) = setup(&cluster, SOURCES, &[ONE]).await;
    trellis.apply("PAUSE TRANSFORM m_one").await.expect("pause");
    raw.batch_execute(
        "insert into public.m values (7, 70, 1, 7); update public.m set v = 9 where c0 = 1",
    )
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
    for text in [AGG, JOIN] {
        trellis.apply(text).await.expect(text);
    }
    bring_live(&mut raw, &db.pool, &trellis, &TARGETS).await;
    converged(&raw).await;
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
    raw.batch_execute(
        "insert into public.n values (7, 70, 0, 7); delete from public.n where a = 2; \
         update public.m set v = 11 where c0 = 3; delete from public.m where c0 = 4",
    )
    .await
    .unwrap();
    bring_live(&mut raw, &db.pool, &trellis, &TARGETS).await;
    converged(&raw).await;
}
