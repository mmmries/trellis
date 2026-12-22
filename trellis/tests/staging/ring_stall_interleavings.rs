//! Ring stalls driven through the real drain (#2200): a page held at a
//! pause point while later batches of other tables seal and drain, and a
//! dump's `ACCESS SHARE` on every ring slot. Each test steps seals and
//! drains by hand through `support/drain_driver.rs`; nothing sleeps or
//! polls for convergence.

use std::time::Duration;

use trellis::staging::apply;
use trellis::staging::interleave::PausePoint;

use crate::support::drain_driver::{Driver, int4};

const DDL: &str = "create table public.a (id integer primary key, v integer); \
                   create table public.b (id integer primary key, v integer)";
const A_COPY: &str = "TRANSFORM a_copy FROM public.a SELECT v AS v";
const B_COPY: &str = "TRANSFORM b_copy FROM public.b SELECT v AS v";

async fn claimable(d: &Driver) -> Vec<i64> {
    apply::claimable_segments(&d.ctl)
        .await
        .expect("claimable segments")
        .iter()
        .map(|s| s.seg_seq)
        .collect()
}

async fn target_matches(d: &Driver, table: &str) {
    assert_eq!(
        d.rows(&format!(
            "select id, v from public.{table}_copy order by id"
        ))
        .await,
        d.rows(&format!("select id, v from public.{table} order by id"))
            .await,
        "{table}_copy"
    );
}

/// A stuck page of table `a` and a later `TRUNCATE` of table `b`. The
/// truncate barrier is per table (R9): `b`'s truncate waits only for
/// earlier batches that hold `b`, and `b`'s later batch waits only for the
/// truncate. So while `a`'s page is held at its entry lock, `b` drains
/// through its truncate to exact, and `a` catches up once its page goes.
#[tokio::test]
async fn a_stuck_page_holds_back_no_later_truncate_of_another_table() {
    let mut d = Driver::start(
        DDL,
        &[("id", int4()), ("v", int4())],
        &[A_COPY, B_COPY],
        &["public.a", "public.b"],
    )
    .await;
    d.step("insert into public.b values (1, 1), (2, 2)").await;

    d.write("insert into public.a values (1, 10)").await;
    let stuck = d.seal().await;
    let mut page = d
        .drain_frozen(
            stuck,
            "stuck",
            &[(PausePoint::AfterEntryLock, "public.a_copy")],
        )
        .await;
    page.reached(PausePoint::AfterEntryLock).await;

    d.write("truncate public.b").await;
    let truncate = d.seal().await;
    d.write("insert into public.b values (3, 3)").await;
    let after = d.seal().await;
    assert_eq!(
        claimable(&d).await,
        [stuck, truncate],
        "b's later batch waits for b's truncate, not for a's page"
    );
    d.drain(truncate, "b").await;
    assert_eq!(claimable(&d).await, [stuck, after]);
    d.drain(after, "b").await;
    target_matches(&d, "b").await;
    assert_eq!(claimable(&d).await, [stuck], "only a's page is left");

    d.release(&mut page, PausePoint::AfterEntryLock).await;
    page.finish().await;
    d.settle().await;
    target_matches(&d, "a").await;
    target_matches(&d, "b").await;
}

/// Long enough for a loaded box, and reached only by a step that blocks.
const NEVER_BLOCKS: Duration = Duration::from_secs(60);

/// Slots in each state.
async fn slot_states(d: &Driver) -> Vec<String> {
    d.rows("select state from ring_slots order by slot").await
}

/// A dump-length `ACCESS SHARE` hold on every ring slot, as `pg_dump`
/// takes: writes, seals and drains go on at their normal pace, each batch
/// drained before the next is written, past the point where the ring is
/// full and the rotation defers. Retire alone waits (its `NOWAIT` lock
/// skips every slot), and catches up once the hold ends. The bench-style
/// form under timed load is `soak/chaos.py`'s `ring-dump-stall` scenario.
#[tokio::test]
async fn a_dump_length_share_lock_on_the_ring_holds_back_no_drain() {
    let mut d = Driver::start(
        DDL,
        &[("id", int4()), ("v", int4())],
        &[A_COPY, B_COPY],
        &["public.a", "public.b"],
    )
    .await;
    let mut dump = testkit::connect_raw(d.db.dsn()).await;
    let hold = dump.transaction().await.expect("begin the dump");
    hold.batch_execute("lock table seg_0, seg_1, seg_2, seg_3 in access share mode")
        .await
        .expect("the dump's lock on every slot");

    // Twice round the ring: each batch drains while the hold stands, so
    // the drain is never more than the batch in flight behind.
    let rounds = 2 * i32::from(trellis::staging::RING_SIZE);
    for round in 1..=rounds {
        let step = async {
            d.write(&format!(
                "insert into public.a values ({round}, {round}); \
                 insert into public.b values ({round}, {round})"
            ))
            .await;
            let batch = d.seal().await;
            assert_eq!(
                claimable(&d).await,
                [batch],
                "round {round}: one batch behind"
            );
            d.drain(batch, "w").await;
            assert!(claimable(&d).await.is_empty(), "round {round}: drained");
        };
        tokio::time::timeout(NEVER_BLOCKS, step)
            .await
            .unwrap_or_else(|_| panic!("round {round} waited on the dump's lock"));
        target_matches(&d, "a").await;
        target_matches(&d, "b").await;
    }
    assert!(
        !slot_states(&d).await.iter().any(|s| s == "(free)"),
        "retire freed nothing under the hold, so the ring filled: {:?}",
        slot_states(&d).await
    );

    hold.rollback().await.expect("the dump ends");
    d.retire().await;
    assert!(
        slot_states(&d).await.iter().any(|s| s == "(free)"),
        "retire catches up once the hold ends: {:?}",
        slot_states(&d).await
    );
    d.step("update public.a set v = v + 1; update public.b set v = v + 1")
        .await;
    target_matches(&d, "a").await;
    target_matches(&d, "b").await;
}
