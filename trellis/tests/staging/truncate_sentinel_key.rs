//! A source row whose key text equals the truncate marker's ring key
//! (`trellis::staging::TRUNCATE_SENTINEL_KEY`).
//!
//! The fold groups a `TRUNCATE`'s marker apart from every source change, so
//! such a row applies like any other, before or after a truncate in its
//! batch.
//!
//! Capture is real and the ring is sealed and drained by hand
//! (`support/trigger_pipeline.rs`); nothing waits for convergence.

use std::time::Duration;

use trellis::defs::ast::ValueType;
use trellis::defs::install_definition;
use trellis::staging::self_check::CheckPageExt;
use trellis::{SelfCheckMode, SelfCheckOutcome, Trellis};

use crate::support::pipeline;
use crate::support::trigger_pipeline::{self, Pipeline};

/// The marker's key as a SQL literal.
const KEY: &str = "E'\\x1ftrellis-truncate-sentinel'";

/// `src(k text primary key, v, r)` read by the 1-1 `t` and the aggregate
/// `g`, both live, with capture installed.
async fn start() -> (Pipeline, Trellis) {
    assert_eq!(
        trellis::staging::TRUNCATE_SENTINEL_KEY,
        "\u{1f}trellis-truncate-sentinel",
        "KEY spells the marker's key"
    );
    let (cluster, db, raw) = trigger_pipeline::database().await;
    raw.batch_execute(
        "create table public.src (k text primary key, v numeric, r text); \
         create index on public.src (r); \
         insert into public.src values ('a', 1, 'x'), ('b', 2, 'y')",
    )
    .await
    .expect("create src");
    let columns = pipeline::columns(&[
        ("k", ValueType::Text),
        ("v", ValueType::Numeric),
        ("r", ValueType::Text),
    ]);
    for text in [
        "TRANSFORM t FROM public.src SELECT v AS v",
        "TRANSFORM g FROM public.src GROUP BY r SELECT r AS r, SUM(v) AS s",
    ] {
        install_definition(&db.pool, text, &columns, "public")
            .await
            .unwrap_or_else(|e| panic!("install {text:?}: {e}"));
    }
    let trellis = pipeline::definer(db.dsn()).await;
    let mut p = Pipeline::attach(cluster, db, raw, &["public.src"]).await;
    settle(&mut p).await;
    // A page at or below a target's build segment re-derives its keys from
    // the live rows, which the floor doesn't refuse; this write puts every
    // later page above it.
    write(&mut p, "update public.src set v = 5 where k = 'a'").await;
    (p, trellis)
}

/// Runs every queued build and drains what it staged.
async fn settle(p: &mut Pipeline) {
    trellis::intake::harness::settle_builds(&p.db.pool).await;
    p.drain().await;
}

async fn write(p: &mut Pipeline, sql: &str) {
    p.raw
        .batch_execute(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    p.drain().await;
}

/// Whether `t` and `g` hold what their definitions compute from `src`.
async fn targets_match(p: &Pipeline) -> bool {
    p.rows("select k, v::text from public.t").await
        == p.rows("select k, v::text from public.src").await
        && p.rows("select r, s::text from public.g").await
            == p.rows("select r, sum(v)::text from public.src group by r")
                .await
}

async fn self_check(trellis: &Trellis, target: &str) -> SelfCheckOutcome {
    trellis
        .self_check_to_end(target, SelfCheckMode::Strict, Duration::from_secs(5))
        .await
        .unwrap_or_else(|e| panic!("self_check {target}: {e}"))
        .outcome
}

#[tokio::test]
async fn a_row_keyed_as_the_truncate_marker_applies_like_any_other() {
    let (mut p, trellis) = start().await;
    for sql in [
        format!("insert into public.src values ({KEY}, 10, 'x')"),
        format!("update public.src set v = 11 where k = {KEY}"),
        format!("update public.src set r = 'y' where k = {KEY}"),
        format!("delete from public.src where k = {KEY}"),
        format!("insert into public.src values ({KEY}, 20, 'x')"),
        // The truncate follows the row's change in the batch.
        format!("update public.src set v = 21 where k = {KEY}; truncate public.src"),
        format!("insert into public.src values ({KEY}, 30, 'x'), ('c', 3, 'y')"),
    ] {
        write(&mut p, &sql).await;
        assert!(targets_match(&p).await, "after {sql}");
    }
    for target in ["t", "g"] {
        assert!(
            matches!(
                self_check(&trellis, target).await,
                SelfCheckOutcome::Converged
            ),
            "{target}"
        );
    }
}

/// The row's change follows a truncate in one batch: the truncate folds
/// apart from the row's change, so both targets keep the row and `c`,
/// written between the truncate and it.
#[tokio::test]
async fn a_truncate_before_a_change_to_that_row_in_one_batch_loses_nothing() {
    let (mut p, trellis) = start().await;
    write(
        &mut p,
        &format!(
            "truncate public.src; \
             insert into public.src values ('c', 3, 'y'); \
             insert into public.src values ({KEY}, 30, 'x')"
        ),
    )
    .await;
    assert_eq!(
        p.rows("select k, v::text from public.src").await.len(),
        2,
        "the source holds c and the marker-keyed row"
    );
    assert!(targets_match(&p).await);
    for target in ["t", "g"] {
        assert!(
            matches!(
                self_check(&trellis, target).await,
                SelfCheckOutcome::Converged
            ),
            "{target}"
        );
    }
}

/// The row's statement also writes another row, and a later statement a
/// third: all three reach both targets.
#[tokio::test]
async fn rows_written_with_and_after_the_marker_keyed_row_are_kept() {
    let (mut p, _trellis) = start().await;
    write(
        &mut p,
        &format!(
            "truncate public.src; \
             insert into public.src values ({KEY}, 30, 'x'), ('c', 3, 'y'); \
             insert into public.src values ('d', 4, 'z')"
        ),
    )
    .await;
    assert_eq!(p.rows("select k, v::text from public.src").await.len(), 3);
    assert!(targets_match(&p).await);
}
