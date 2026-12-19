//! Releasing a held key of a group-basis aggregate and of an aggregate
//! over a `JOIN` whose cause persists, by hand (`release_key`) and by the
//! automatic retry (`retry_held_keys`), on the real engine, driven by hand
//! through `support/drain_driver.rs`. No test sleeps or polls.
//!
//! A release on these shapes recomputes the key's groups in its own
//! transaction (ADR-0003, "Releasing held keys"). Every key here is held
//! for a check constraint on the target that its groups' recompute still
//! violates at the release, so the release holds the key again: the
//! recompute is rolled back whole, and the key's `poison` row is stamped as
//! an eviction stamps it.

use crate::support::drain_driver;

use std::time::{Duration, SystemTime};

use drain_driver::{Driver, int4};
use trellis::config::DEFAULT_SCHEMA;
use trellis::staging::interleave::PausePoint;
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

/// A group-basis aggregate with `MIN` and `MAX`: key 1's new value is a
/// maximum the constraint refuses.
const MIN_MAX: Shape = Shape {
    transform: "mm",
    ddl: "create table public.src (id integer primary key, g integer, v integer); \
          create index on public.src (g, v); \
          insert into public.src values (1, 1, 10), (2, 2, 20), (3, 3, 1)",
    definition: "TRANSFORM mm FROM public.src GROUP BY g \
                 SELECT MIN(v) AS lo, MAX(v) AS hi, COUNT(*) AS n",
    captured: &["public.src"],
    constraint: "alter table public.mm add constraint small check (hi < 25)",
    table: "public.src",
    key: "1",
    violate: "update public.src set v = 30 where id = 1",
    actual: "select g, lo, hi, n from public.mm order by g",
    expected: "select g, min(v), max(v), count(*) from public.src group by g order by g",
};

const SHAPES: [&Shape; 4] = [&AGG, &MIN_MAX, &JOIN_FROM, &JOIN_JOINED];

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

/// The held key's `(poisoned_at, retry_attempts, sqlstate)`.
async fn poison_row(d: &Driver) -> (SystemTime, i32, Option<String>) {
    let row = d
        .ctl
        .query_one(
            "select poisoned_at, retry_attempts, sqlstate from poison",
            &[],
        )
        .await
        .expect("read the held key");
    (row.get(0), row.get(1), row.get(2))
}

/// The held key's `poison_held` row and death counter, which a re-hold
/// leaves as they were.
async fn parked_state(d: &Driver) -> Vec<String> {
    let mut state = d
        .rows(
            "select src_table, key, seg_seq, old_image, origin_lsn, src_changed, hop_gen, \
                    agg_groups from poison_held order by src_table, key",
        )
        .await;
    state.extend(
        d.rows("select src_table, key, deaths, retry_attempts from key_deaths order by 1, 2")
            .await,
    );
    state
}

/// Every row of the definition's hidden tables (an aggregate's partials and
/// extremes; a `JOIN`'s `P`, `M`, `J` and `T`) and of the seam, plus the
/// visible target: a re-hold that kept any of the recompute's writes changes
/// one of them.
async fn written_state(d: &Driver, shape: &Shape) -> Vec<String> {
    let tables = d
        .rows(&format!(
            "select tablename from pg_tables where schemaname = '{DEFAULT_SCHEMA}' \
             and (tablename ~ '^(agg|join)_[0-9]+' or tablename like '%mutation%') order by 1"
        ))
        .await;
    assert!(
        tables
            .iter()
            .any(|t| t.starts_with("(agg_") || t.starts_with("(join_")),
        "{}: no hidden table: {tables:?}",
        shape.table
    );
    let mut state = Vec::new();
    for table in tables {
        let table = table.trim_matches(|c| c == '(' || c == ')');
        state.push(table.to_string());
        state.extend(
            d.rows(&format!(
                "select t::text from {DEFAULT_SCHEMA}.\"{table}\" t order by 1"
            ))
            .await,
        );
    }
    state.extend(d.rows(shape.actual).await);
    state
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

fn drop_constraint(shape: &Shape) -> String {
    format!(
        "alter table public.{} drop constraint small",
        shape.transform
    )
}

async fn release(d: &Driver, shape: &Shape) -> Result<usize, ApplyError> {
    trellis::staging::release_key(d.pool(), shape.transform, shape.table, shape.key).await
}

/// Asserts `err` is the re-hold's, naming the key and the constraint's
/// failure.
fn assert_held_again(err: &ApplyError, shape: &Shape) {
    match err {
        ApplyError::ReleaseHeldAgain {
            transform,
            src_table,
            key,
            error,
        } => {
            assert_eq!(
                (transform.as_str(), src_table.as_str(), key.as_str()),
                (shape.transform, shape.table, shape.key)
            );
            assert!(error.contains("small"), "{}: {error}", shape.table);
        }
        other => panic!("{}: not a re-hold: {other:?}", shape.table),
    }
    assert_eq!(err.error_id().to_string(), "T0259");
}

async fn retry_at(d: &Driver, now: SystemTime) -> quarantine::RetryPass {
    quarantine::retry_held_keys(d.pool(), &POLICY, CAP, Some(now))
        .await
        .expect("retry pass")
}

/// An operator's release whose cause persists holds the key again: the
/// release errs with `ReleaseHeldAgain`, the key's `poisoned_at` is now and
/// its attempt count 0 (an operator's release restarts the backoff, as on a
/// 1-1 target), its failure is recorded, and everything else is as it was:
/// the parked row and death counter, the ring, and every hidden table and
/// the target. In [`AGG`] key 1 is group 1's only row, so the recompute takes
/// group 1 to zero before group 2 fails, and the re-hold keeps group 1's
/// visible row. Once the cause is gone the same release repairs the target.
#[tokio::test]
async fn an_operators_release_whose_cause_persists_holds_the_key_again() {
    for shape in SHAPES {
        let mut d = start(shape).await;
        hold(&mut d, shape).await;
        d.ctl
            .batch_execute("update poison set retry_attempts = 3")
            .await
            .expect("as if retried before");
        let (poisoned_at, _, _) = poison_row(&d).await;
        let parked = parked_state(&d).await;
        let ring_before = ring(&d).await;
        let written = written_state(&d, shape).await;

        let err = release(&d, shape).await.expect_err("held again");
        assert_held_again(&err, shape);
        assert_eq!(held(&d).await.len(), 1, "{}", shape.table);
        let (poisoned_again_at, attempts, sqlstate) = poison_row(&d).await;
        assert!(poisoned_again_at > poisoned_at, "{}", shape.table);
        assert_eq!(attempts, 0, "{}", shape.table);
        assert_eq!(sqlstate.as_deref(), Some("23514"), "{}", shape.table);
        assert_eq!(parked_state(&d).await, parked, "{}", shape.table);
        assert_eq!(ring(&d).await, ring_before, "{}", shape.table);
        assert_eq!(written_state(&d, shape).await, written, "{}", shape.table);

        d.ctl
            .batch_execute(&drop_constraint(shape))
            .await
            .expect("fix the cause");
        release(&d, shape).await.expect("release");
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

/// The automatic retry of a key whose cause persists holds it again with
/// its attempt count one higher, so each retry waits twice as long as the
/// one before, as on a 1-1 target. Once the cause is gone, the next due
/// retry releases it and the target matches.
#[tokio::test]
async fn the_automatic_retry_whose_cause_persists_holds_the_key_again_and_backs_off() {
    for shape in SHAPES {
        let mut d = start(shape).await;
        hold(&mut d, shape).await;
        let parked = parked_state(&d).await;
        let written = written_state(&d, shape).await;
        let (mut poisoned_at, _, _) = poison_row(&d).await;

        for attempt in 1..=3 {
            let backoff = POLICY.backoff((attempt - 1) as u32);
            let not_due = poisoned_at + backoff - Duration::from_secs(1);
            assert_eq!(
                retry_at(&d, not_due).await,
                quarantine::RetryPass::default(),
                "{}: attempt {attempt} before its backoff",
                shape.table
            );
            assert_eq!(
                retry_at(&d, poisoned_at + backoff).await,
                quarantine::RetryPass::default(),
                "{}: attempt {attempt} is held again, not released",
                shape.table
            );
            let (poisoned_again_at, attempts, sqlstate) = poison_row(&d).await;
            assert_eq!(attempts, attempt, "{}", shape.table);
            assert!(poisoned_again_at > poisoned_at, "{}", shape.table);
            assert_eq!(sqlstate.as_deref(), Some("23514"), "{}", shape.table);
            assert_eq!(parked_state(&d).await, parked, "{}", shape.table);
            assert_eq!(written_state(&d, shape).await, written, "{}", shape.table);
            poisoned_at = poisoned_again_at;
        }
        assert_eq!(POLICY.backoff(3), Duration::from_secs(480));

        d.ctl
            .batch_execute(&drop_constraint(shape))
            .await
            .expect("fix the cause");
        assert_eq!(
            retry_at(&d, poisoned_at + POLICY.backoff(3)).await.released,
            1,
            "{}",
            shape.table
        );
        assert_eq!(held(&d).await, Vec::<String>::new());
        d.settle().await;
        assert_eq!(
            d.rows(shape.actual).await,
            d.rows(shape.expected).await,
            "{}",
            shape.table
        );
        assert_eq!(
            d.rows("select count(*) from key_deaths").await,
            vec!["(0)"],
            "{}: a clean apply ends the retry's state",
            shape.table
        );
    }
}

/// A held key that moved through several groups keeps every one of them
/// through a re-hold: its parked row still names them all, and the release
/// once the cause is gone recomputes each.
#[tokio::test]
async fn a_key_whose_groups_moved_keeps_every_group_through_a_re_hold() {
    let mut d = start(&AGG).await;
    hold(&mut d, &AGG).await;
    d.step("update public.src set g = 3 where id = 1").await;
    d.step("update public.src set g = 4, v = 30 where id = 1")
        .await;
    let groups = "select g from poison_held, unnest(agg_groups) g order by 1";
    assert_eq!(
        d.rows(groups).await,
        [1, 2, 3, 4].map(|g| format!(r#"("{{""g"": ""{g}""}}")"#))
    );
    let err = release(&d, &AGG).await.expect_err("group 4 still fails");
    assert_held_again(&err, &AGG);
    assert_eq!(
        d.rows(groups).await.len(),
        4,
        "the re-hold keeps every group"
    );
    d.ctl
        .batch_execute(&drop_constraint(&AGG))
        .await
        .expect("fix the cause");
    release(&d, &AGG).await.expect("release");
    assert_eq!(d.rows(AGG.actual).await, d.rows(AGG.expected).await);
    d.settle().await;
    assert_eq!(d.rows(AGG.actual).await, d.rows(AGG.expected).await);
}

/// A re-hold releases the locks its recompute took before it commits: frozen
/// just before its commit, a release of a `JOIN`'s key that is held again
/// holds neither the key's `J` rows nor its cells or groups, so a page of
/// the other side on the same join key and groups applies meanwhile. Only
/// the held key's table's version fence and the definition row, taken
/// before the recompute, are held to the commit. A page of the held key's
/// own table waits for that fence, as it waits for any release, and applies
/// after.
#[tokio::test]
async fn a_re_hold_holds_no_group_lock_past_its_failed_recompute() {
    for (shape, other, same) in [
        (
            &JOIN_FROM,
            "update public.b set y = 6 where id = 1",
            "update public.a set x = 11 where id = 3",
        ),
        (
            &JOIN_JOINED,
            "update public.a set x = 9 where id = 1",
            "update public.b set y = 4 where id = 2",
        ),
    ] {
        let mut d = start(shape).await;
        hold(&mut d, shape).await;
        d.write(other).await;
        let other_batch = d.seal().await;

        let (transform, table, key) = (shape.transform, shape.table, shape.key);
        let mut frozen = d
            .run_frozen(
                &[(PausePoint::BeforeReleaseCommit, shape.table)],
                move |pool| async move {
                    trellis::staging::release_key(&pool, transform, table, key).await
                },
            )
            .await;
        frozen.reached(PausePoint::BeforeReleaseCommit).await;
        let page = d.drain_frozen(other_batch, "other", &[]).await;
        tokio::time::timeout(Duration::from_secs(20), page.finish())
            .await
            .unwrap_or_else(|_| panic!("{}: the other side's page waited", shape.table));

        d.write(same).await;
        let same_batch = d.seal().await;
        let page = d.drain_frozen(same_batch, "same", &[]).await;
        d.wait_blocked(1).await;
        d.release(&mut frozen, PausePoint::BeforeReleaseCommit)
            .await;
        let err = frozen.finish_result().await.expect_err("held again");
        assert_held_again(&err, shape);
        page.finish().await;
        assert_eq!(held(&d).await.len(), 1, "{}", shape.table);

        d.ctl
            .batch_execute(&drop_constraint(shape))
            .await
            .expect("fix the cause");
        release(&d, shape).await.expect("release");
        d.settle().await;
        assert_eq!(
            d.rows(shape.actual).await,
            d.rows(shape.expected).await,
            "{}",
            shape.table
        );
    }
}

/// A release whose recompute fails for a reason that is no key's data, here
/// a serialization failure (transient), is not a re-hold: it changes
/// nothing and errs as before, and the key keeps its `poisoned_at` and
/// attempt count.
#[tokio::test]
async fn a_release_failing_for_no_keys_data_is_not_a_re_hold() {
    let mut d = start(&AGG).await;
    hold(&mut d, &AGG).await;
    d.ctl
        .batch_execute(&drop_constraint(&AGG))
        .await
        .expect("fix the cause");
    let before = (poison_row(&d).await, parked_state(&d).await);
    d.ctl
        .batch_execute(
            "create function public.refuse() returns trigger language plpgsql as \
             $$ begin raise exception 'busy' using errcode = '40001'; end $$; \
             create trigger refuse before insert or update on public.agg \
             for each row execute function public.refuse()",
        )
        .await
        .expect("a transient refusal");
    let err = release(&d, &AGG).await.expect_err("a transient failure");
    assert!(matches!(err, ApplyError::Db(_)), "{err:?}");
    assert_eq!((poison_row(&d).await, parked_state(&d).await), before);
}
