//! The build start records its transaction (#2193 rules 28–32): a page
//! re-derives the keys of a definition whose start the fence below its
//! oldest batch does not show, and every page reads its definition list
//! after it claims.
//!
//! Each test starts from a definition that is registered but not started
//! ([`Driver::start_registered`]), so a page drained before the start
//! applies nothing to it. Key 9 is inserted in one batch and deleted in a
//! later one, and the later batch drains first: a page that then applied the
//! insert would put back a key no build chunk can find. Driven by hand, no
//! sleeps.

use crate::support::drain_driver;

use drain_driver::Driver;
use trellis::defs::ValueType;
use trellis::staging::build;
use trellis::staging::interleave::PausePoint;

const ONE: &str = "TRANSFORM one FROM public.src SELECT g AS g, v + v AS dbl";
const ACTUAL: &str = "select id, g, dbl from public.one order by id";
const EXPECTED: &str = "select id, g, v + v from public.src order by id";
const CREATE: &str = "create table public.src (id integer primary key, g integer, v numeric); \
     insert into public.src values (1, 1, 1), (2, 2, 2);";
const KEY_9: &str = "select id from public.one where id = 9";

fn columns() -> Vec<(&'static str, ValueType)> {
    vec![
        ("id", ValueType::Numeric),
        ("g", ValueType::Numeric),
        ("v", ValueType::Numeric),
    ]
}

/// [`ONE`] registered over `public.src`, with one batch sealed and drained
/// before anything else, so every later batch has a fence below it.
async fn registered() -> Driver {
    let mut d = Driver::start_registered(CREATE, &columns(), &[ONE], &["public.src"]).await;
    d.write("update public.src set v = 3 where id = 2").await;
    let first = d.seal().await;
    d.drain(first, "first").await;
    d
}

/// Seals the insert of key 9, then its delete; drains the delete's batch.
/// Returns the insert's batch, still to drain.
async fn insert_then_delete_drained(d: &mut Driver) -> i64 {
    d.write("insert into public.src values (9, 9, 9)").await;
    let insert = d.seal().await;
    d.write("delete from public.src where id = 9").await;
    let delete = d.seal().await;
    d.drain(delete, "delete").await;
    insert
}

/// Runs the build to its end, settles, and checks the target.
async fn finish(d: &mut Driver) {
    build::settle_builds(d.pool()).await;
    d.settle().await;
    assert_eq!(d.rows(ACTUAL).await, d.rows(EXPECTED).await, "the target");
}

/// Rule 29: the delete drains before the start, applying nothing; the
/// insert's page drains after it, and its lower fence was taken before the
/// start, so it re-derives key 9 and finds it gone. Planted
/// `predate_never`, it applies the insert.
#[tokio::test]
async fn a_page_below_the_start_re_derives_a_key_deleted_before_it() {
    let mut d = registered().await;
    let insert = insert_then_delete_drained(&mut d).await;
    d.start_builds().await;
    d.drain(insert, "below").await;
    assert!(d.rows(KEY_9).await.is_empty(), "the page applied key 9");
    finish(&mut d).await;
}

/// Rule 29 tests `S_{first-1}`, not the newest fence: a batch sealed after
/// the start does not make the older page apply. Planted
/// `predate_newest_fence`, it does.
#[tokio::test]
async fn a_page_below_the_start_re_derives_after_later_seals() {
    let mut d = registered().await;
    let insert = insert_then_delete_drained(&mut d).await;
    d.start_builds().await;
    d.write("update public.src set v = 5 where id = 1").await;
    let later = d.seal().await;
    d.drain(insert, "below").await;
    assert!(d.rows(KEY_9).await.is_empty(), "the page applied key 9");
    d.drain(later, "later").await;
    finish(&mut d).await;
}

/// Rule 30, `mixed_fallback`: a start an older release recorded has
/// `build_seg` and no `build_xid`, and a page at or below `build_seg`
/// predates it.
#[tokio::test]
async fn a_start_with_only_a_build_seg_is_judged_by_it() {
    let mut d = registered().await;
    let insert = insert_then_delete_drained(&mut d).await;
    d.start_builds().await;
    d.ctl
        .batch_execute("update transform_definitions set build_xid = null")
        .await
        .expect("an older release's start");
    d.write("update public.src set v = 5 where id = 1").await;
    let later = d.seal().await;
    d.drain(insert, "below").await;
    assert!(d.rows(KEY_9).await.is_empty(), "the page applied key 9");
    d.drain(later, "later").await;
    finish(&mut d).await;
}

/// Rule 32, `chain1`: a drain is held before its claim while the build
/// starts and three batches seal, the first showing the start: key 9's
/// insert, then its delete, the batch the held drain names. Released, it
/// claims and reads the definition list, now applying, and applies the
/// delete; the insert's page above the start then applies nothing over it.
/// Planted `definitions_before_claim`, the held drain applies the list it
/// read before the start, drops the delete, and the insert puts key 9 back.
#[tokio::test]
async fn a_page_reads_its_definitions_after_it_claims() {
    let mut d = registered().await;
    let active: i64 = d
        .ctl
        .query_one("select active_seq from segment_pointer", &[])
        .await
        .expect("the active segment")
        .get(0);
    let delete = active + 2;
    let mut held = d
        .drain_frozen(delete, "held", &[(PausePoint::BeforeDrainClaim, "drain")])
        .await;
    held.reached(PausePoint::BeforeDrainClaim).await;
    d.start_builds().await;
    d.write("update public.src set v = 5 where id = 1").await;
    let shows_start = d.seal().await;
    d.write("insert into public.src values (9, 9, 9)").await;
    let insert = d.seal().await;
    d.write("delete from public.src where id = 9").await;
    assert_eq!(d.seal().await, delete);
    d.release(&mut held, PausePoint::BeforeDrainClaim).await;
    held.finish().await;
    d.drain(shows_start, "shows-start").await;
    d.drain(insert, "insert").await;
    assert!(d.rows(KEY_9).await.is_empty(), "key 9 came back");
    finish(&mut d).await;
}
