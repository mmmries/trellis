//! Releasing a held key of a group-basis aggregate and of an aggregate
//! over a `JOIN` whose cause persists, by hand (`release_key`) and by the
//! automatic retry (`retry_held_keys`), on the real engine, driven by hand
//! through `support/drain_driver.rs`. No test sleeps or polls.
//!
//! A release on these shapes recomputes the key's groups in its own
//! transaction (ADR-0003, "Releasing held keys"). Every key here is held
//! for a check constraint on the target that its groups' recompute still
//! violates at the release.

use crate::support::drain_driver;

use std::time::{Duration, SystemTime};

use drain_driver::{Driver, int4};
use trellis::staging::quarantine::{self, HeldKeyRetry};
use trellis::staging::{ApplyError, DEFAULT_DEATH_THRESHOLD, apply};

const POLICY: HeldKeyRetry = HeldKeyRetry {
    initial_backoff: Duration::from_secs(60),
    max_backoff: Duration::from_secs(3600),
    batch: 100,
};
const CAP: usize = 100_000;

/// One shape under test: the definition, the source tables, the target's
/// constraint, and the write that violates it.
struct Shape {
    transform: &'static str,
    ddl: &'static str,
    definition: &'static str,
    captured: &'static [&'static str],
    constraint: &'static str,
    /// The held key's table and key.
    table: &'static str,
    key: &'static str,
    /// Moves the key into a group the constraint refuses.
    violate: &'static str,
    actual: &'static str,
    expected: &'static str,
}

/// A group-basis aggregate: key 1 moves into group 2, whose total the
/// constraint refuses.
const AGG: Shape = Shape {
    transform: "agg",
    ddl: "create table public.src (id integer primary key, g integer, v integer); \
          create index on public.src (g); \
          insert into public.src values (1, 1, 10), (2, 2, 20), (3, 3, 1)",
    definition: "TRANSFORM agg FROM public.src GROUP BY g WITHOUT SOURCE INDEX \
                 SELECT SUM(v) AS total, COUNT(*) AS n",
    captured: &["public.src"],
    constraint: "alter table public.agg add constraint small check (total < 25)",
    table: "public.src",
    key: "1",
    violate: "update public.src set g = 2 where id = 1",
    actual: "select g, total, n from public.agg order by g",
    expected: "select g, sum(v), count(*) from public.src group by g order by g",
};

const JOIN_DDL: &str = "create table public.a (id integer primary key, k integer, g integer, \
                            x integer); \
                        create table public.b (id integer primary key, k integer, y integer); \
                        create index on public.a (k); create index on public.a (g); \
                        create index on public.b (k); \
                        insert into public.a values (1, 1, 1, 10), (2, 2, 2, 20), (3, 3, 3, 1); \
                        insert into public.b values (1, 1, 5), (2, 2, 5), (3, 3, 5)";
const JOIN_DEFINITION: &str = "TRANSFORM j FROM public.a JOIN public.b ON a.k = b.k \
                               GROUP BY a.g WITHOUT SOURCE INDEX \
                               SELECT a.g AS g, COUNT(*) AS n, SUM(a.x) AS sx, SUM(b.y) AS sy";
const JOIN_CONSTRAINT: &str =
    "alter table public.j add constraint small check (sx < 25 and sy < 25)";
const JOIN_ACTUAL: &str = "select g, n, sx, sy from public.j order by g";
const JOIN_EXPECTED: &str = "select a.g, count(*), sum(a.x), sum(b.y) \
                             from public.a join public.b on a.k = b.k group by a.g order by a.g";

/// An aggregate over a `JOIN`, the key of its `FROM` side: `a` row 1 moves
/// into group 2, whose `SUM(a.x)` the constraint refuses.
const JOIN_FROM: Shape = Shape {
    transform: "j",
    ddl: JOIN_DDL,
    definition: JOIN_DEFINITION,
    captured: &["public.a", "public.b"],
    constraint: JOIN_CONSTRAINT,
    table: "public.a",
    key: "1",
    violate: "update public.a set g = 2 where id = 1",
    actual: JOIN_ACTUAL,
    expected: JOIN_EXPECTED,
};

/// The same, the key of its joined side: `b` row 1's `y` makes group 1's
/// `SUM(b.y)` one the constraint refuses.
const JOIN_JOINED: Shape = Shape {
    transform: "j",
    ddl: JOIN_DDL,
    definition: JOIN_DEFINITION,
    captured: &["public.a", "public.b"],
    constraint: JOIN_CONSTRAINT,
    table: "public.b",
    key: "1",
    violate: "update public.b set y = 30 where id = 1",
    actual: JOIN_ACTUAL,
    expected: JOIN_EXPECTED,
};

const SHAPES: [&Shape; 3] = [&AGG, &JOIN_FROM, &JOIN_JOINED];

/// A driver with `shape` live and its target constrained.
async fn start(shape: &Shape) -> Driver {
    let d = Driver::start(
        shape.ddl,
        &[
            ("id", int4()),
            ("g", int4()),
            ("v", int4()),
            ("k", int4()),
            ("x", int4()),
            ("y", int4()),
        ],
        &[shape.definition],
        shape.captured,
    )
    .await;
    d.ctl
        .batch_execute(shape.constraint)
        .await
        .expect("constrain the target");
    d
}

/// Drains `batch` until a page commits, returning how many attempts failed
/// first.
async fn drain_through_evictions(d: &Driver, batch: i64) -> usize {
    let mut failures = 0;
    loop {
        match apply::drain_once(d.pool(), batch, "worker", 1, drain_driver::WAKE).await {
            Ok(Some(_)) => continue,
            Ok(None) => return failures,
            Err(err) => {
                failures += 1;
                assert!(failures <= 20, "the batch never drained: {err}");
            }
        }
    }
}

/// Writes `shape`'s violating change and drains it until the key is held.
async fn hold(d: &mut Driver, shape: &Shape) {
    d.write(shape.violate).await;
    let batch = d.seal().await;
    assert_eq!(
        drain_through_evictions(d, batch).await,
        DEFAULT_DEATH_THRESHOLD as usize - 1,
        "{}: the key is evicted at the threshold",
        shape.table
    );
    assert_eq!(held(d).await, [format!("({},{})", shape.table, shape.key)]);
}

async fn held(d: &Driver) -> Vec<String> {
    d.rows("select src_table, key from poison order by src_table, key")
        .await
}

/// Everything a held key's state is: its `poison` row (`poisoned_at`,
/// `retry_attempts`, `last_error`, `sqlstate`), its parked row's groups and
/// its death counter.
async fn held_state(d: &Driver) -> Vec<String> {
    let mut state = d
        .rows(
            "select src_table, key, poisoned_at, retry_attempts, last_error, sqlstate \
             from poison order by src_table, key",
        )
        .await;
    state.extend(
        d.rows(
            "select src_table, key, seg_seq, agg_groups from poison_held \
             order by src_table, key",
        )
        .await,
    );
    state.extend(
        d.rows("select src_table, key, deaths, retry_attempts from key_deaths order by 1, 2")
            .await,
    );
    state
}

async fn poisoned_at(d: &Driver) -> SystemTime {
    d.ctl
        .query_one("select poisoned_at from poison", &[])
        .await
        .expect("read the held key")
        .get(0)
}

/// The ring's rows, all segments: a release that committed stages a
/// `Recompute` here.
async fn ring(d: &Driver) -> Vec<String> {
    d.rows(
        "select (select count(*) from seg_0) + (select count(*) from seg_1) \
         + (select count(*) from seg_2) + (select count(*) from seg_3)",
    )
    .await
}

/// The SQLSTATE of the first Postgres error on `err`'s source chain.
fn sqlstate(err: &(dyn std::error::Error + 'static)) -> Option<String> {
    let mut link = Some(err);
    while let Some(err) = link {
        if let Some(pg) = err.downcast_ref::<tokio_postgres::Error>() {
            return pg.code().map(|code| code.code().to_string());
        }
        link = err.source();
    }
    None
}

async fn retry_at(d: &Driver, now: SystemTime) -> quarantine::RetryPass {
    quarantine::retry_held_keys(d.pool(), &POLICY, CAP, Some(now))
        .await
        .expect("retry pass")
}

/// Today's operator release of an aggregate key whose cause persists: the
/// recompute fails in the release's transaction, which rolls back whole.
/// The release errs with the constraint's own failure, and the key stays
/// held exactly as it was: same `poisoned_at`, attempt count and parked
/// row, nothing staged, the target as before.
#[tokio::test]
async fn today_an_operators_release_whose_cause_persists_errs_and_changes_nothing() {
    for shape in SHAPES {
        let mut d = start(shape).await;
        hold(&mut d, shape).await;
        let before = held_state(&d).await;
        let ring_before = ring(&d).await;
        let target_before = d.rows(shape.actual).await;

        let err = trellis::staging::release_key(d.pool(), shape.transform, shape.table, shape.key)
            .await
            .expect_err("the recompute still violates the constraint");
        assert!(matches!(err, ApplyError::Db(_)), "{}: {err:?}", shape.table);
        assert_eq!(sqlstate(&err).as_deref(), Some("23514"), "{}", shape.table);

        assert_eq!(held_state(&d).await, before, "{}", shape.table);
        assert_eq!(ring(&d).await, ring_before, "{}", shape.table);
        assert_eq!(d.rows(shape.actual).await, target_before, "{}", shape.table);

        // Nothing else holds it back: once the cause is gone, the same release
        // repairs the target.
        d.ctl
            .batch_execute(&format!(
                "alter table public.{} drop constraint small",
                shape.transform
            ))
            .await
            .expect("fix the cause");
        trellis::staging::release_key(d.pool(), shape.transform, shape.table, shape.key)
            .await
            .expect("release");
        assert_eq!(held(&d).await, Vec::<String>::new());
        assert_eq!(
            d.rows(shape.actual).await,
            d.rows(shape.expected).await,
            "{}",
            shape.table
        );
        d.settle().await;
        assert_eq!(d.rows(shape.actual).await, d.rows(shape.expected).await);
    }
}

/// Today's automatic retry of an aggregate key whose cause persists: the
/// release fails, the pass logs it and counts nothing released, and the
/// key's `poisoned_at` and attempt count stay as they were. So the key is
/// due again at once, on every later pass, with no growing backoff.
#[tokio::test]
async fn today_the_automatic_retry_whose_cause_persists_leaves_the_key_due_with_no_backoff() {
    for shape in SHAPES {
        let mut d = start(shape).await;
        hold(&mut d, shape).await;
        let before = held_state(&d).await;
        let ring_before = ring(&d).await;
        let due = poisoned_at(&d).await + POLICY.initial_backoff;

        for pass in 0..3 {
            assert_eq!(
                retry_at(&d, due).await,
                quarantine::RetryPass {
                    released: 0,
                    yielded: false
                },
                "{}: pass {pass}",
                shape.table
            );
            assert_eq!(held_state(&d).await, before, "{}: pass {pass}", shape.table);
        }
        assert_eq!(ring(&d).await, ring_before, "{}", shape.table);
    }
}
