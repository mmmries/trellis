//! A transaction split across two batches by an older release's two-phase
//! seal (#2439).
//! Its nested write (an application `AFTER ROW` trigger rewriting the row
//! its statement wrote) captures before the seal's mirror set, and its outer
//! statement after, and it commits before the fence. The nested row lands in
//! slot `k` (batch `k`), the outer row in slot `k + 1`, a phase-gap row of
//! batch `k + 1`. Drained in batch order, the target holds the committed row
//! while the outer row is still in the ring. `self_check` can't read the row
//! before the unapplied changes off that one row, so the key is uncertain
//! (ADR-0013's re-check), never a divergence. A transaction in one batch
//! keeps its exact subtraction.

use std::time::Duration;

use crate::support::drain_driver;
use crate::support::pipeline::leave_unfenced;

use drain_driver::{Driver, int4};
use trellis::staging::one_to_one_join_snapshot::hidden_snapshot;
use trellis::staging::self_check::{Divergence, SelfCheckScope, compare_page};
use trellis::staging::{retire_drained_segments, seal as seal_api};

const LOCK: i64 = 2439;

const JOIN: &str = "TRANSFORM j FROM public.a LEFT JOIN public.b ON a.k = b.id \
                    SELECT a.t AS t, a.x AS x, b.w AS w";
const ONE_TO_ONE: &str = "TRANSFORM j FROM public.a SELECT t AS t, x AS x";

/// `a` with the generative wiring's `AFTER` rewrite of `t` on even keys,
/// which waits on advisory lock [`LOCK`] after its nested update (so after
/// the nested statement's capture) and before the outer statement's capture.
fn ddl() -> String {
    format!(
        "create table public.a (id integer primary key, k integer, t integer, x integer); \
         create table public.b (id integer primary key, w integer); \
         insert into public.a values (40, 1, 1, null), (41, 1, 1, null); \
         insert into public.b values (1, 100); \
         create function public.rewrite() returns trigger language plpgsql as $$ begin \
             if pg_catalog.pg_trigger_depth() = 1 and new.id % 2 = 0 then \
                 update public.a set t = case when t = 1 then 0 else 1 end where id = new.id; \
                 perform pg_catalog.pg_advisory_lock_shared({LOCK}); \
                 perform pg_catalog.pg_advisory_unlock_shared({LOCK}); \
             end if; \
             return null; \
         end $$; \
         create trigger a_app_rewrite after insert or update on public.a \
             for each row execute function public.rewrite()"
    )
}

async fn start(definition: &str) -> Driver {
    let (columns, captured): (&[_], &[_]) = if definition == JOIN {
        (
            &[("t", int4()), ("x", int4()), ("w", int4())],
            &["public.a", "public.b"],
        )
    } else {
        (&[("t", int4()), ("x", int4())], &["public.a"])
    };
    Driver::start(&ddl(), columns, &[definition], captured).await
}

/// `(slot, row_txid)` of every ring row of `a`'s key `key`.
async fn ring_rows(d: &Driver, key: &str) -> Vec<(i16, String)> {
    let mut out = Vec::new();
    for slot in 0..4i16 {
        for row in d
            .ctl
            .query(
                &format!(
                    "select row_txid::text from seg_{slot} \
                     where src_table = 'public.a' and key = $1 order by lsn"
                ),
                &[&key],
            )
            .await
            .expect("ring rows")
        {
            out.push((slot, row.get(0)));
        }
    }
    out
}

type Values = Vec<Option<String>>;

/// The `R` entry of `key`, `a` as applied at `key`, and whether `a` as
/// applied is uncertain there, from one hidden snapshot.
async fn entry_and_applied(d: &Driver, key: &str) -> (Option<Values>, Option<Values>, bool) {
    let s = hidden_snapshot(d.pool(), "public.j")
        .await
        .expect("a snapshot")
        .expect("not skipped");
    assert_eq!(s.status, "live");
    let entry = s
        .from_entries
        .iter()
        .find(|e| e.key == key && !e.tombstone)
        .map(|e| e.values.clone());
    let applied = s
        .from_applied
        .rows
        .iter()
        .find(|(k, _)| k == key)
        .map(|(_, v)| v.clone());
    (entry, applied, s.from_applied.uncertain.contains(key))
}

/// Every page of `self_check`'s comparison of `public.j`, with no wait and
/// no re-check: the divergences and the keys it couldn't vouch for.
async fn compare_walk(d: &Driver) -> (Vec<Divergence>, Vec<String>) {
    let (mut after, mut found, mut keys) = (None, Vec::new(), Vec::new());
    loop {
        let page = compare_page(d.pool(), "public.j", SelfCheckScope { after, limit: 100 })
            .await
            .expect("a page of the comparison");
        assert!(!page.uncertain_all, "no op touches every key");
        found.extend(page.divergences);
        keys.extend(page.uncertain_keys);
        after = page.next_after;
        if after.is_none() {
            keys.sort();
            keys.dedup();
            return (found, keys);
        }
    }
}

/// The key a divergence names, if any.
fn key_of(d: &Divergence) -> Option<&str> {
    match d {
        Divergence::Cell { key, .. }
        | Divergence::MissingRow { key }
        | Divergence::ExtraRow { key } => Some(key),
        _ => None,
    }
}

/// `self_check`'s first pass reports nothing it can't re-check: every
/// divergence's key is uncertain. Returns the uncertain keys.
async fn no_unchecked_divergence(d: &Driver) -> Vec<String> {
    let (found, keys) = compare_walk(d).await;
    let unchecked: Vec<&Divergence> = found
        .iter()
        .filter(|f| key_of(f).is_none_or(|k| !keys.iter().any(|u| u == k)))
        .collect();
    assert!(
        unchecked.is_empty(),
        "divergences outside the re-check: {unchecked:?} (uncertain {keys:?})"
    );
    keys
}

/// The target row of `id`, as its non-`NULL` values `t,x[,w]`.
async fn target(d: &Driver, id: i32) -> Vec<String> {
    let sql =
        format!("select concat_ws(',', t, x, to_jsonb(j) ->> 'w') from public.j j where id = {id}");
    d.ctl
        .query(&sql, &[])
        .await
        .expect("the target row")
        .iter()
        .map(|r| r.get(0))
        .collect()
}

/// Runs `update` so its nested capture lands before the mirror set and its
/// outer capture after, committing before the fence; returns batch `k`. The
/// ring is the one an older release's two-phase seal of `k` leaves when cut
/// after its mirror set (#2193 rule 18): `k` owns the slot the nested row
/// is in, `k + 1` the next, and `k` is sealed with no fence until
/// [`seal_api::seal`] completes it.
async fn straddle(d: &mut Driver, update: &str) -> i64 {
    retire_drained_segments(&mut d.ctl).await.expect("retire");
    let holder = d.user().await;
    let holder_pid: i32 = holder
        .query_one(
            "select pg_catalog.pg_backend_pid(), pg_catalog.pg_advisory_lock($1)",
            &[&LOCK],
        )
        .await
        .expect("hold the lock")
        .get(0);
    let writer = d.user().await;
    let sql = update.to_string();
    let write = tokio::spawn(async move { writer.batch_execute(&sql).await });
    // The writer has run its nested update and its capture, and waits.
    d.wait_blocked_behind(holder_pid).await;
    let seal_api::Rotation::Rotated { from, to } =
        seal_api::rotate(&mut d.ctl).await.expect("rotate")
    else {
        panic!("the mirror moves to the next slot");
    };
    let k = leave_unfenced(&d.ctl).await;
    d.ctl
        .execute(
            "update segments set ring_slot = case seg_seq when $1::bigint then $2::smallint else $3::smallint end \
             where seg_seq in ($1::bigint, $1::bigint + 1)",
            &[&k, &from, &to],
        )
        .await
        .expect("tag batches k and k + 1");
    holder
        .execute("select pg_catalog.pg_advisory_unlock($1)", &[&LOCK])
        .await
        .expect("release");
    tokio::time::timeout(Duration::from_secs(30), write)
        .await
        .expect("the writer finishes")
        .expect("join")
        .expect("the update commits");
    // Batch k's fence, which sees the writer committed.
    let sealed = seal_api::seal(&mut d.ctl, drain_driver::WAKE)
        .await
        .expect("complete batch k")
        .sealed_seg_seq;
    assert_eq!(sealed, k);
    let rows = ring_rows(d, "40").await;
    assert_eq!(rows.len(), 2, "the nested and the outer capture: {rows:?}");
    assert_eq!(rows[0].1, rows[1].1, "one transaction: {rows:?}");
    assert_ne!(rows[0].0, rows[1].0, "one row in each slot: {rows:?}");
    k
}

fn some(values: &[Option<&str>]) -> Option<Values> {
    Some(values.iter().map(|v| v.map(str::to_string)).collect())
}

/// Drained in batch order: between the two batches the target is exact,
/// and the key is uncertain, where the outer row alone would read as the
/// row before the whole statement (`t = 1, x = NULL`).
#[tokio::test]
async fn a_transaction_split_across_two_batches_is_uncertain_between_them() {
    let mut d = start(JOIN).await;
    let k = straddle(&mut d, "update public.a set x = 25 where id = 40").await;

    d.drain(k, "k").await;
    assert_eq!(target(&d, 40).await, ["0,25,100"], "the target is exact");
    let (entry, applied, uncertain) = entry_and_applied(&d, "40").await;
    assert_eq!(
        entry,
        some(&[Some("1"), Some("0"), Some("25")]),
        "R holds the committed row"
    );
    assert!(
        uncertain || entry == applied,
        "a as applied {applied:?} against the entry {entry:?}, and not uncertain"
    );
    let keys = no_unchecked_divergence(&d).await;
    assert!(keys.iter().any(|k| k == "40"), "40 is re-checked: {keys:?}");

    let next = d.seal().await;
    assert_eq!(next, k + 1);
    d.drain(next, "k+1").await;
    let (entry, applied, uncertain) = entry_and_applied(&d, "40").await;
    assert_eq!(entry, applied, "both batches drained");
    assert!(!uncertain);
    assert_eq!(no_unchecked_divergence(&d).await, Vec::<String>::new());
    assert_eq!(target(&d, 40).await, ["0,25,100"]);
}

/// Drained out of order: batch `k + 1` (the outer row, the higher `lsn`)
/// first, then `k`, whose nested row I2 refuses. Exact at every step.
#[tokio::test]
async fn the_split_batches_drained_out_of_order_are_exact() {
    let mut d = start(JOIN).await;
    let k = straddle(&mut d, "update public.a set x = 25 where id = 40").await;
    let next = d.seal().await;
    d.drain(next, "k+1").await;
    assert_eq!(target(&d, 40).await, ["0,25,100"]);
    let (entry, applied, _) = entry_and_applied(&d, "40").await;
    assert_eq!(entry, applied);
    no_unchecked_divergence(&d).await;
    d.drain(k, "k").await;
    assert_eq!(target(&d, 40).await, ["0,25,100"]);
    let (entry, applied, _) = entry_and_applied(&d, "40").await;
    assert_eq!(entry, applied);
    assert_eq!(no_unchecked_divergence(&d).await, Vec::<String>::new());
}

/// A plain 1-1 target reads the same row before the unapplied changes:
/// between the two batches its key is uncertain too.
#[tokio::test]
async fn a_one_to_one_target_holds_a_split_transactions_key_uncertain() {
    let mut d = start(ONE_TO_ONE).await;
    let k = straddle(&mut d, "update public.a set x = 25 where id = 40").await;
    d.drain(k, "k").await;
    assert_eq!(target(&d, 40).await, ["0,25"], "the target is exact");
    let keys = no_unchecked_divergence(&d).await;
    assert_eq!(keys, ["40"], "40 is re-checked");

    let next = d.seal().await;
    d.drain(next, "k+1").await;
    assert_eq!(no_unchecked_divergence(&d).await, Vec::<String>::new());
}

/// The batch-`k` half can be gone while `k + 1` is pending: retire may
/// truncate a slot once every row in it is applied. The truncate stands in
/// for that, so the key's only ring row is the outer one, and it is still
/// uncertain.
#[tokio::test]
async fn a_split_transaction_stays_uncertain_once_its_first_slot_is_truncated() {
    for definition in [JOIN, ONE_TO_ONE] {
        let mut d = start(definition).await;
        let k = straddle(&mut d, "update public.a set x = 25 where id = 40").await;
        d.drain(k, "k").await;
        let slot: i16 = d
            .ctl
            .query_one("select ring_slot from segments where seg_seq = $1", &[&k])
            .await
            .expect("batch k's slot")
            .get(0);
        d.ctl
            .batch_execute(&format!("truncate seg_{slot}"))
            .await
            .expect("truncate batch k's slot");
        assert_eq!(ring_rows(&d, "40").await.len(), 1, "the outer row alone");
        let keys = no_unchecked_divergence(&d).await;
        assert_eq!(keys, ["40"], "{definition}: 40 is re-checked");

        let next = d.seal().await;
        d.drain(next, "k+1").await;
        assert_eq!(no_unchecked_divergence(&d).await, Vec::<String>::new());
    }
}

/// The negative control: a nested write in one batch, after an earlier
/// transaction of the same key drained, is subtracted exactly. Its key is
/// not uncertain, on either path.
#[tokio::test]
async fn a_transaction_in_one_batch_keeps_its_exact_subtraction() {
    for definition in [JOIN, ONE_TO_ONE] {
        let mut d = start(definition).await;
        d.write("update public.a set x = 7 where id = 40").await;
        let first = d.seal().await;
        d.drain(first, "first").await;
        d.write("update public.a set x = 25 where id = 40").await;
        let pending = d.seal().await;
        let rows = ring_rows(&d, "40").await;
        let last = &rows.last().expect("the pending rows").1;
        assert_eq!(
            rows.iter().filter(|(_, txid)| txid == last).count(),
            2,
            "the pending transaction's nested and outer rows: {rows:?}"
        );

        assert_eq!(
            no_unchecked_divergence(&d).await,
            Vec::<String>::new(),
            "{definition}: the pending transaction subtracts exactly"
        );
        if definition == JOIN {
            let (entry, applied, uncertain) = entry_and_applied(&d, "40").await;
            assert_eq!(
                entry,
                some(&[Some("1"), Some("0"), Some("7")]),
                "the first update's row"
            );
            assert_eq!(applied, entry);
            assert!(!uncertain);
        }
        d.drain(pending, "pending").await;
        assert_eq!(no_unchecked_divergence(&d).await, Vec::<String>::new());
    }
}
