//! Bounded drain paging
//! (docs/staging-and-claiming/04-claiming-and-the-fold.md#paging-a-share-larger-than-the-cap).
//!
//! A drain holds at most `ClientOptions::drain_batch_cap` folded records at
//! once. A share that fits is folded directly; a share that
//! doesn't is walked in pages, keyset-ordered on [`PageKey`], each page its
//! own compute-and-apply transaction that advances the bucket's
//! `drain_cursor` row. This module is where pages come from
//! ([`MaterializedPages`]) and where the cursor is read back
//! ([`read_cursors`]); the page's apply, claim check and cursor write live in
//! `super::apply`.

use std::collections::HashMap;

use tokio_postgres::GenericClient;

use crate::pool::{Pool, quote_literal};

use super::apply::{ApplyError, SegmentStep};
use super::fold::{self, BucketFilter, FoldedChange, PageKey};
use super::seal::FenceXids;

/// One page of a share: at most the cap's worth of folded records, plus where
/// the next page starts.
#[derive(Debug)]
pub(crate) struct Page {
    pub records: Vec<FoldedChange>,
    /// The last page key this page covers when more pages follow (what the
    /// page's transaction writes to `drain_cursor`), or `None` when this page
    /// runs to the end of the share and its transaction completes the claim.
    pub next: Option<PageKey>,
}

/// Where an oversized share's pages come from: the share is
/// folded once into a session `TEMP` table ([`fold::materialize_share`]),
/// then read back a page at a time by keyset ([`fold::read_page`]). Linear in
/// the share, where re-scanning the fenced window for every page would be
/// quadratic.
///
/// A page never splits a key and never holds more than `cap` records;
/// successive pages, each starting after the previous page's
/// [`Page::next`], cover the materialized share exactly once.
///
/// **The session is this struct's own.** A `TEMP` table lives in one backend,
/// so the table and every page read of it share one connection, opened by
/// [`Pool::connect_unpooled`] rather than borrowed from the pool, and owned
/// here. Dropping this struct closes the connection, and Postgres drops the
/// table with the session. That holds however the drain call ends: finished,
/// failed on a page, or its future dropped mid-page. A pooled connection
/// never carries the table, so no later borrower can inherit a stale one;
/// and the page loop never waits on the pool for the session, so a paged
/// drain still runs on a one-connection pool. A reclaimed share's next
/// claimant has its own session and materializes again from the bucket's
/// cursor.
pub(crate) struct MaterializedPages {
    client: tokio_postgres::Client,
    seg_seq: i64,
}

impl MaterializedPages {
    /// Opens the session a paged drain of `seg_seq` materializes into.
    pub(crate) async fn open(pool: &Pool, seg_seq: i64) -> Result<Self, ApplyError> {
        Ok(Self {
            client: pool.connect_unpooled().await?,
            seg_seq,
        })
    }

    /// Folds `filter`'s share from strictly after `after` (a resumed
    /// cursor, or the start) into the session's table, replacing the table
    /// any earlier cursor group left. One transaction, committed before any
    /// page applies. Returns the folded record count.
    pub(crate) async fn materialize(
        &mut self,
        filter: &BucketFilter,
        after: Option<&PageKey>,
    ) -> Result<u64, ApplyError> {
        let txn = crate::fence::begin(&mut self.client).await?;
        let records = fold::materialize_share(&txn, self.seg_seq, filter, after).await?;
        txn.commit().await?;
        Ok(records)
    }

    /// The next page of the last [`Self::materialize`]d share after `after`.
    /// Its caller passes the previous page's [`Page::next`], starting from
    /// the `after` it materialized from.
    pub(crate) async fn next_page(
        &self,
        after: Option<&PageKey>,
        cap: usize,
    ) -> Result<Page, ApplyError> {
        let (records, next) = fold::read_page(&self.client, after, cap).await?;
        Ok(Page { records, next })
    }
}

/// The committed `drain_cursor` rows for `buckets` of `seg_seq`: bucket to
/// the last page key a committed page covered. A bucket with no row has
/// applied nothing of this segment yet.
pub(crate) async fn read_cursors(
    client: &impl GenericClient,
    seg_seq: i64,
    buckets: &[i16],
) -> Result<HashMap<i16, PageKey>, ApplyError> {
    let rows = client
        .query(
            "select bucket, after_route, after_src_table, after_key from drain_cursor \
             where seg_seq = $1 and bucket = any($2::smallint[])",
            &[&seg_seq, &buckets],
        )
        .await?;
    Ok(rows
        .into_iter()
        .map(|row| {
            (
                row.get(0),
                PageKey {
                    route: row.get(1),
                    src_table: row.get(2),
                    key: row.get(3),
                },
            )
        })
        .collect())
}

/// The ring rows a Phase 3 transaction applies itself: every
/// row of its claimed buckets up to the page it is applying. They are
/// committed with the transaction's own drain-state update, so to anyone
/// reading after it they are applied, and to the transaction itself they
/// are its own page: a record it already applied wrote what that row
/// names, and one it hasn't yet will.
pub(crate) struct ClaimScope<'a> {
    pub(crate) steps: &'a [SegmentStep],
    pub(crate) claimed_by: &'a str,
}

impl ClaimScope<'_> {
    /// SQL, over ring row `r`, true when `r` is in this claim, given its
    /// owning segment `owner` and its bucket there, `bucket` (both SQL).
    fn sql(&self, owner: &str, bucket: &str) -> String {
        let key = format!(
            "({}, r.src_table collate \"C\", r.key collate \"C\")",
            fold::page_route_sql("r.")
        );
        let arms: Vec<String> = self
            .steps
            .iter()
            .map(|step| {
                let seg_seq = step.seg_seq;
                match &step.page {
                    // The pre-paging contract: every bucket `claimed_by`
                    // holds, whole.
                    None => format!(
                        "({owner}.seg_seq = {seg_seq} and exists (select 1 from seg_claims k \
                             where k.seg_seq = {seg_seq} and k.bucket = {bucket} \
                               and k.claimed_by = {claimed_by}))",
                        claimed_by = quote_literal(self.claimed_by),
                    ),
                    // The page's buckets, from their cursor (rows at or
                    // below it are applied already) through `next`, or to
                    // the end on a final page. A bucket held but paged
                    // separately is not in this transaction.
                    Some(page) => {
                        let buckets = page
                            .buckets
                            .iter()
                            .map(i16::to_string)
                            .collect::<Vec<_>>()
                            .join(", ");
                        let through = page.next.as_ref().map_or(String::new(), |next| {
                            format!(
                                " and {key} <= ({}::bigint, {} collate \"C\", {} collate \"C\")",
                                next.route,
                                quote_literal(&next.src_table),
                                quote_literal(&next.key),
                            )
                        });
                        format!(
                            "({owner}.seg_seq = {seg_seq} \
                              and {bucket} = any(array[{buckets}]::int[]){through})"
                        )
                    }
                }
            })
            .collect();
        if arms.is_empty() {
            "false".to_string()
        } else {
            arms.join(" or ")
        }
    }
}

/// The drained prefix a pending read is judged against, as the one-row
/// relation `pfx (base, sp, p1_slot)`. A statement that asks
/// [`ring_row_pending_sql`] reads it once (`with pfx as materialized (…)`),
/// so `P` and its fence come from the statement's own snapshot.
///
/// - `base` is `P`, the contiguous drained prefix (`retire`'s drained
///   prefix), and `sp` its fence `S_P`. Retire keeps `P`'s registry row
///   while `P + 1` is undrained. Were it gone, `base` falls back to the
///   newest row below it: every batch through `P` is drained, so that row's
///   fence still proves a row applied, and the owner search from it can
///   only name a later batch (over-report, never a false "applied"). With no
///   row at or below `P` (genesis, a restore) both are null: `S_P` is the
///   empty snapshot.
/// - `p1_slot` is the slot batch `P + 1` owns: its `ring_slot` tag.
pub(crate) fn pending_prefix_sql() -> String {
    format!(
        "select b.seg_seq as base, b.fence_snapshot as sp, n.ring_slot as p1_slot \
         from ({prefix}) d (p, highest_drained) \
         left join lateral (select s.seg_seq, s.fence_snapshot from segments s \
                            where s.seg_seq <= d.p order by s.seg_seq desc limit 1) b on true \
         left join segments n on n.seg_seq = d.p + 1",
        prefix = super::retire::DRAINED_PREFIX_SQL,
    )
}

/// `S_P` as read ahead of a pending statement, for
/// [`ring_pending_range_sql`] to inline as `xid8` literals. Any earlier read
/// serves: the statement checks it still covers its own `S_P`.
#[derive(Debug, Clone, Default)]
pub(crate) struct PendingFence(Option<FenceXids>);

impl PendingFence {
    /// Reads `S_P` ([`pending_prefix_sql`]'s `sp`).
    pub(crate) async fn read(client: &impl GenericClient) -> Result<Self, tokio_postgres::Error> {
        let row = client
            .query_one(
                &format!("select p.sp::text from ({}) p", pending_prefix_sql()),
                &[],
            )
            .await?;
        Ok(Self(row.get::<_, Option<&str>>(0).map(FenceXids::of)))
    }

    /// The fence `snapshot` (`None`: none read), as if read ahead.
    #[cfg(test)]
    fn of(snapshot: Option<&str>) -> Self {
        Self(snapshot.map(FenceXids::of))
    }
}

/// SQL, over ring row `r` of ring slot `slot`: false for every row
/// [`ring_row_pending_sql`] could call pending is true, so a reader that
/// wants pending rows filters on it and reads a shared slot through its
/// `row_txid` index rather than whole. Needs `pfx`
/// ([`pending_prefix_sql`]) in scope as a relation.
///
/// A row `S_P` shows is applied, unless batch `P + 1` owns `slot`, whose
/// rows `S_P` may show and `P + 1` still has to apply. So the range is the
/// rows `S_P` doesn't show, in the exact form of a batch window: `row_txid
/// >= xmax(S_P)` or `row_txid` in `xip(S_P)`, as `fence`'s literals
/// ([`FenceXids`]). A long transaction holds `xmin(S_P)` back, never
/// `xmax(S_P)`, so the read stays the size of what is unseen.
///
/// `fence` was read before the statement, so the statement uses its
/// literals only while they cover its own `S_P`: every row `fence` shows,
/// the statement's `S_P` shows too (its `xmax` is no lower, and none of its
/// in-progress ids is visible in `fence`). Otherwise the range starts at
/// `xmin(S_P)`. The slot `P + 1` owns, and every slot while there is no
/// `S_P`, has no lower bound. So has every slot while `whole_when`, an SQL
/// condition over no row, holds (a reader that counts rows other than
/// pending ones there).
///
/// The upper bound is no bound (the largest `xid8`): it makes the filter a
/// range, which the planner estimates as narrow without statistics (ring
/// slots have none on `row_txid`), where a lone `>=` would read as a third
/// of the slot and plan a sequential scan.
pub(crate) fn ring_pending_range_sql(
    slot: i16,
    whole_when: Option<&str>,
    fence: &PendingFence,
) -> String {
    let whole_when = whole_when.map_or(String::new(), |w| format!(" or {w}"));
    let (covered, in_progress) = fence.0.as_ref().map_or_else(Default::default, |f| {
        (
            format!(
                "when pg_snapshot_xmax(pfx.sp) >= {xmax} \
                      and not exists (select 1 from pg_snapshot_xip(pfx.sp) x \
                                      where pg_visible_in_snapshot(x, {text}::pg_snapshot)) \
                 then {xmax} ",
                xmax = f.xmax,
                text = quote_literal(&f.text),
            ),
            f.in_progress_arm("r.row_txid"),
        )
    });
    format!(
        "((r.row_txid >= (select case when pfx.sp is null \
                                          or pfx.p1_slot is not distinct from {slot}{whole_when} \
                                     then '0'::xid8 \
                                     {covered}\
                                     else pg_snapshot_xmin(pfx.sp) end from pfx) \
           and r.row_txid <= '{max}'::xid8){in_progress})",
        max = u64::MAX,
    )
}

/// SQL, over ring row `r` of ring slot `slot` and the prefix `pfx`
/// ([`pending_prefix_sql`]): true while `r`'s change is still pending, that
/// is, no committed drain has applied it, and `claim`, when given, is not
/// applying it now. The definition is ADR-0002's
/// (docs/decisions/0002-async-data-flow.md#convergence-and-status);
/// every reader of a single row's state asks it here.
///
/// A row `S_P` shows is applied: its batch is at or below `P`. The
/// exception is a row of the slot batch `P + 1` owns (its `ring_slot` tag):
/// an older release's two-phase seal's phase-gap rows are visible in the
/// predecessor's fence and belong to the batch that owns the slot
/// (docs/staging-and-claiming/03-sealing-and-the-fence.md#the-scoping-bug-worth-knowing-about).
///
/// Any other row's owner is the first fence after `P` that sees it, found
/// through `segments_fence_xmax_idx`: fences are taken in `seg_seq` order,
/// so `xmax` never decreases along `seg_seq` and a fence that sees the row
/// has `xmax` above its `row_txid`. When that fence's successor owns `slot`,
/// the row is a phase-gap row of the successor, which owns it instead. A
/// row with no such fence yet (the active batch's, or one a seal's crash
/// window left unfenced) is pending, and so is one whose owner has not
/// applied it.
///
/// A change is applied once its bucket has, which drain state alone says:
/// its owner has drained (`state = 'drained'`), its bucket's bit is in the
/// owner's `drained_mask`, or its bucket's `drain_cursor` is at or past its
/// page key (`staging::fold::PageKey`, `(route, src_table, key)` byte-wise:
/// every ring row of a key has the same one, and a committed cursor means
/// every key through it applied). Each is written in the transaction that
/// applied the row, so it is monotonic: once a reader sees a change
/// applied, every later reader does, whatever has been written to a
/// projection since. A change parked as a poisoned key's
/// (`quarantine::park_batch_contribution`) is applied in this sense: its
/// page committed without it, and it never writes anything again.
pub(crate) fn ring_row_pending_sql(slot: i16, claim: Option<&ClaimScope<'_>>) -> String {
    let bucket = "(r.route % o.bucket_count)::int";
    let in_claim = claim.map_or(String::new(), |claim| {
        format!(" or {}", claim.sql("o", bucket))
    });
    format!(
        "(case when {shown} then false \
               else coalesce(( \
                   select not (o.state = 'drained' \
                               or o.drained_mask & (1::bigint << {bucket}) <> 0 \
                               or exists (select 1 from drain_cursor c \
                                          where c.seg_seq = o.seg_seq and c.bucket = {bucket} \
                                            and ({page_route}, r.src_table collate \"C\", \
                                                 r.key collate \"C\") \
                                                <= (c.after_route, \
                                                    c.after_src_table collate \"C\", \
                                                    c.after_key collate \"C\")){in_claim}) \
                   from (select k.seg_seq from segments k \
                         where pg_snapshot_xmax(k.fence_snapshot) > r.row_txid \
                           and k.seg_seq > coalesce(pfx.base, 0) \
                           and pg_visible_in_snapshot(r.row_txid, k.fence_snapshot) \
                         order by pg_snapshot_xmax(k.fence_snapshot), k.seg_seq \
                         limit 1) first \
                   left join segments n \
                     on n.seg_seq = first.seg_seq + 1 and n.ring_slot = {slot} \
                   join segments o on o.seg_seq = coalesce(n.seg_seq, first.seg_seq)), \
                   true) end)",
        shown = shown_by_prefix_sql(slot, "r"),
        page_route = fold::page_route_sql("r."),
    )
}

/// SQL, over ring row `alias` of ring slot `slot` and the prefix `pfx`
/// ([`pending_prefix_sql`]): true when `S_P` proves the row applied
/// ([`ring_row_pending_sql`]'s first test). A reader that only sizes the
/// backlog (`super::ring_gauges`) counts every other row as undrained.
pub(crate) fn shown_by_prefix_sql(slot: i16, alias: &str) -> String {
    format!(
        "(pfx.sp is not null and pfx.p1_slot is distinct from {slot} \
          and pg_visible_in_snapshot({alias}.row_txid, pfx.sp))"
    )
}

/// SQL, over ring row `alias` of ring slot `slot` and the prefix `pfx`
/// ([`pending_prefix_sql`]): true when the row is an older release's two-phase
/// seal's phase-gap row, owned by the batch after the first fence that shows it
/// ([`ring_row_pending_sql`]). Its transaction committed in that seal's
/// phase gap and may have rows in the earlier batch too (ADR-0002, "The seal
/// fence under application writers"), which retire can truncate first.
/// A later fence shows the row too, but its successor owns `slot` only once
/// the slot has been truncated and reused, so for a row still in the ring
/// the test is exact.
pub(crate) fn phase_gap_row_sql(slot: i16, alias: &str) -> String {
    format!(
        "exists (select 1 from segments n join segments k on k.seg_seq = n.seg_seq - 1 \
                 where n.ring_slot = {slot} and k.seg_seq >= coalesce(pfx.base, 0) \
                   and pg_visible_in_snapshot({alias}.row_txid, k.fence_snapshot))"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::DEFAULT_SCHEMA;
    use crate::staging::apply::PageClaim;
    use crate::staging::seal;

    const WAKE: &str = "page_pending_test_wake";

    /// Stages one `orders` update for `key` into ring slot 0.
    async fn stage(client: &tokio_postgres::Client, key: &str) {
        client
            .execute(
                "insert into seg_0 (src_table, key, op, lsn, old_image, new_image, \
                                    origin_lsn, src_changed, hop_gen) \
                 values ('orders', $1, 'update', pg_current_wal_insert_lsn(), \
                         '{\"v\": 0}', '{\"v\": 1}', pg_current_wal_insert_lsn(), now(), 0)",
                &[&key],
            )
            .await
            .expect("stage update");
    }

    /// Whether each of `keys`' ring rows in slot 0 is pending, under `claim`.
    async fn pending(
        client: &tokio_postgres::Client,
        keys: &[&str],
        claim: Option<&ClaimScope<'_>>,
    ) -> Vec<bool> {
        let mut out = Vec::new();
        for key in keys {
            out.push(judge(client, 0, key, claim).await.0);
        }
        out
    }

    /// Ring row `key` of `slot`: whether it is pending, under `claim`, and
    /// whether [`ring_pending_range_sql`] keeps it. Asserts the range keeps
    /// every pending row.
    async fn judge(
        client: &tokio_postgres::Client,
        slot: i16,
        key: &str,
        claim: Option<&ClaimScope<'_>>,
    ) -> (bool, bool) {
        let fence = PendingFence::read(client).await.expect("read S_P");
        judge_with(client, slot, key, claim, &fence).await
    }

    /// [`judge`], with the range's literals from `fence`, read ahead.
    async fn judge_with(
        client: &tokio_postgres::Client,
        slot: i16,
        key: &str,
        claim: Option<&ClaimScope<'_>>,
        fence: &PendingFence,
    ) -> (bool, bool) {
        let row = client
            .query_one(
                &format!(
                    "with pfx as materialized ({prefix}) \
                     select {pending}, {range} from seg_{slot} r, pfx where r.key = $1",
                    prefix = pending_prefix_sql(),
                    pending = ring_row_pending_sql(slot, claim),
                    range = ring_pending_range_sql(slot, None, fence),
                ),
                &[&key],
            )
            .await
            .unwrap_or_else(|e| panic!("judge {key} in slot {slot}: {e}"));
        let (pending, in_range): (bool, bool) = (row.get(0), row.get(1));
        assert!(
            in_range || !pending,
            "the range drops pending row {key} of slot {slot}"
        );
        (pending, in_range)
    }

    /// `key`'s page key in slot 0.
    async fn page_key(client: &tokio_postgres::Client, key: &str) -> fold::PageKey {
        let row = client
            .query_one(
                "select route, src_table, key from seg_0 where key = $1",
                &[&key],
            )
            .await
            .expect("read the page key");
        fold::PageKey {
            route: row.get(0),
            src_table: row.get(1),
            key: row.get(2),
        }
    }

    /// A truncate pages at route -1 whatever its key hashes to, so a cursor
    /// or claimed page that has reached it has applied it, and the pending
    /// read must say so.
    #[tokio::test]
    async fn an_applied_truncate_is_not_pending_mid_segment() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (mut client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
            .batch_execute(&format!("set search_path to {DEFAULT_SCHEMA}, public"))
            .await
            .expect("set search_path");

        client
            .execute(
                "insert into seg_0 (src_table, key, op, lsn, origin_lsn, src_changed, hop_gen) \
                 values ('orders', 'tk', 'truncate', pg_current_wal_insert_lsn(), \
                         pg_current_wal_insert_lsn(), now(), 0)",
                &[],
            )
            .await
            .expect("stage truncate");
        let sealed = seal::seal(&mut client, WAKE).await.expect("seal");
        let seg = sealed.sealed_seg_seq;
        let row = client
            .query_one("select route from seg_0 where key = 'tk'", &[])
            .await
            .expect("route");
        let route: i64 = row.get(0);
        assert!(route > 0, "the test needs a truncate whose route is not -1");
        let bucket = (route % 2) as i16;
        client
            .execute(
                "update segments set state = 'draining', bucket_count = 2 where seg_seq = $1",
                &[&seg],
            )
            .await
            .expect("split the sealed segment in two buckets");
        assert_eq!(pending(&client, &["tk"], None).await, [true]);

        let at_truncate = fold::PageKey {
            route: -1,
            src_table: "orders".into(),
            key: "tk".into(),
        };
        client
            .execute(
                "insert into drain_cursor \
                     (seg_seq, bucket, after_route, after_src_table, after_key) \
                 values ($1, $2, $3, $4, $5)",
                &[
                    &seg,
                    &bucket,
                    &at_truncate.route,
                    &at_truncate.src_table,
                    &at_truncate.key,
                ],
            )
            .await
            .expect("cursor at the truncate");
        assert_eq!(pending(&client, &["tk"], None).await, [false], "the cursor");
        client
            .execute("delete from drain_cursor where seg_seq = $1", &[&seg])
            .await
            .expect("drop the cursor");

        let steps = [SegmentStep {
            seg_seq: seg,
            page: Some(PageClaim {
                held: vec![bucket],
                buckets: vec![bucket],
                next: Some(at_truncate),
            }),
        }];
        let claim = ClaimScope {
            steps: &steps,
            claimed_by: "me",
        };
        assert_eq!(
            pending(&client, &["tk"], Some(&claim)).await,
            [false],
            "the claimed page"
        );
    }

    /// A ring row is pending exactly until drain state says its
    /// bucket applied it: its segment's `drained_mask` bit, or its bucket's
    /// cursor at or past its page key. A late writer's row belongs to the
    /// next segment, and the transaction applying a row counts it applied.
    #[tokio::test]
    async fn a_ring_row_is_pending_until_its_bucket_applies_it() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (mut client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
            .batch_execute(&format!("set search_path to {DEFAULT_SCHEMA}, public"))
            .await
            .expect("set search_path");

        stage(&client, "a").await;
        assert_eq!(
            pending(&client, &["a"], None).await,
            [true],
            "the active segment's row"
        );
        let sealed = seal::seal(&mut client, WAKE).await.expect("seal");
        let seg = sealed.sealed_seg_seq;
        // A late writer's row in the sealed segment's slot: the next
        // segment's.
        stage(&client, "late").await;
        let a = page_key(&client, "a").await;
        let bucket = (a.route % 2) as i16;
        client
            .execute(
                "update segments set state = 'draining', bucket_count = 2 where seg_seq = $1",
                &[&seg],
            )
            .await
            .expect("split the sealed segment in two buckets");
        assert_eq!(pending(&client, &["a", "late"], None).await, [true, true]);

        // The other bucket drains: still pending.
        client
            .execute(
                "update segments set drained_mask = 1::bigint << (1 - $2::int) \
                 where seg_seq = $1",
                &[&seg, &(bucket as i32)],
            )
            .await
            .expect("drain the other bucket");
        assert_eq!(pending(&client, &["a"], None).await, [true]);

        // A cursor short of the key: pending. At the key: applied.
        client
            .execute(
                "insert into drain_cursor \
                     (seg_seq, bucket, after_route, after_src_table, after_key) \
                 values ($1, $2, $3, $4, '')",
                &[&seg, &bucket, &a.route, &a.src_table],
            )
            .await
            .expect("write a cursor short of the key");
        assert_eq!(pending(&client, &["a"], None).await, [true]);
        client
            .execute(
                "update drain_cursor set after_key = $3 where seg_seq = $1 and bucket = $2",
                &[&seg, &bucket, &a.key],
            )
            .await
            .expect("move the cursor to the key");
        assert_eq!(pending(&client, &["a"], None).await, [false]);
        client
            .execute("delete from drain_cursor where seg_seq = $1", &[&seg])
            .await
            .expect("drop the cursor");

        // A page this transaction applies counts it applied when it covers
        // the key, and not when it stops short of it or names another
        // bucket.
        let through = |next: Option<fold::PageKey>, buckets: Vec<i16>| SegmentStep {
            seg_seq: seg,
            page: Some(PageClaim {
                held: buckets.clone(),
                buckets,
                next,
            }),
        };
        let short = fold::PageKey {
            key: String::new(),
            ..a.clone()
        };
        for (step, expected) in [
            (through(Some(a.clone()), vec![bucket]), false),
            (through(None, vec![bucket]), false),
            (through(Some(short), vec![bucket]), true),
            (through(None, vec![1 - bucket]), true),
        ] {
            let steps = [step];
            let claim = ClaimScope {
                steps: &steps,
                claimed_by: "me",
            };
            assert_eq!(
                pending(&client, &["a"], Some(&claim)).await,
                [expected],
                "{:?}",
                steps[0].page
            );
        }
        // The pre-paging contract: every bucket `claimed_by` holds.
        client
            .execute(
                "insert into seg_claims (seg_seq, bucket, claimed_by) values ($1, $2, 'me')",
                &[&seg, &bucket],
            )
            .await
            .expect("claim the key's bucket");
        for (claimed_by, expected) in [("me", false), ("someone else", true)] {
            let steps = [SegmentStep {
                seg_seq: seg,
                page: None,
            }];
            let claim = ClaimScope {
                steps: &steps,
                claimed_by,
            };
            assert_eq!(
                pending(&client, &["a"], Some(&claim)).await,
                [expected],
                "{claimed_by}"
            );
        }

        // The key's bucket drains: applied. The late row is still pending,
        // in the next segment, which isn't sealed.
        client
            .execute(
                "update segments set drained_mask = 3 where seg_seq = $1",
                &[&seg],
            )
            .await
            .expect("drain the key's bucket");
        assert_eq!(pending(&client, &["a", "late"], None).await, [false, true]);

        // The next segment seals with the late row in its window, and drains.
        let next = seal::seal(&mut client, WAKE).await.expect("seal");
        assert_eq!(pending(&client, &["late"], None).await, [true]);
        client
            .execute(
                "update segments set state = 'drained', drained_mask = 1 where seg_seq = $1",
                &[&next.sealed_seg_seq],
            )
            .await
            .expect("drain the next segment");
        assert_eq!(pending(&client, &["late"], None).await, [false]);

        // The next segment is retired before this slot is (its `nowait`
        // lock was busy), which needs the batch above it drained too: the
        // late row stays applied.
        let third = seal::seal(&mut client, WAKE).await.expect("seal");
        client
            .execute(
                "update segments set state = 'drained' where seg_seq = $1",
                &[&third.sealed_seg_seq],
            )
            .await
            .expect("drain the third segment");
        client
            .execute(
                "delete from segments where seg_seq = $1",
                &[&next.sealed_seg_seq],
            )
            .await
            .expect("retire the next segment");
        assert_eq!(pending(&client, &["a", "late"], None).await, [false, false]);
    }

    /// A registry row of a hand-built ring: its `ring_slot` tag (`None` for a
    /// fence-only seal's), state, fence and drained buckets.
    struct Batch {
        seg_seq: i64,
        tag: Option<i16>,
        state: &'static str,
        fence: Option<&'static str>,
        mask: i64,
    }

    const fn batch(
        seg_seq: i64,
        tag: Option<i16>,
        state: &'static str,
        fence: Option<&'static str>,
    ) -> Batch {
        Batch {
            seg_seq,
            tag,
            state,
            fence,
            mask: 0,
        }
    }

    /// A database whose ring is `batches` and `rows` (`(slot, key,
    /// row_txid)`), each row one bucket's. Fences are literal snapshots and
    /// row ids literal `xid8`s: the predicate only compares them. `ring_slot`
    /// accepts NULL, as fence-only seals will write it.
    async fn hand_built(
        batches: &[Batch],
        rows: &[(i16, &str, u64)],
    ) -> (
        testkit::TestCluster,
        testkit::TestDatabase,
        tokio_postgres::Client,
    ) {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
            .batch_execute(&format!(
                "set search_path to {DEFAULT_SCHEMA}, public; \
                 alter table segments alter column ring_slot drop not null; \
                 delete from segments"
            ))
            .await
            .expect("empty the registry");
        for b in batches {
            client
                .execute(
                    "insert into segments (seg_seq, ring_slot, state, fence_snapshot, drained_mask) \
                     values ($1, $2, $3, $4::text::pg_snapshot, $5)",
                    &[&b.seg_seq, &b.tag, &b.state, &b.fence, &b.mask],
                )
                .await
                .expect("insert a registry row");
        }
        for (slot, key, txid) in rows {
            client
                .execute(
                    &format!(
                        "insert into seg_{slot} (src_table, key, op, hop_gen, row_txid) \
                         values ('orders', $1, 'recompute', 0, $2::text::xid8)"
                    ),
                    &[key, &txid.to_string()],
                )
                .await
                .expect("insert a ring row");
        }
        (cluster, db, client)
    }

    /// Each of `expected`'s `(slot, key, pending)` judged as expected.
    async fn assert_pending(client: &tokio_postgres::Client, expected: &[(i16, &str, bool)]) {
        for &(slot, key, want) in expected {
            assert_eq!(
                judge(client, slot, key, None).await.0,
                want,
                "row {key} of slot {slot}"
            );
        }
    }

    async fn set_state(client: &tokio_postgres::Client, seg_seq: i64, state: &str) {
        client
            .execute(
                "update segments set state = $2 where seg_seq = $1",
                &[&seg_seq, &state],
            )
            .await
            .expect("set a batch's state");
    }

    /// Fence-only batches share a slot: a row is its first fence's, and is
    /// pending until that batch applies it. Once `S_P` shows it, it is out
    /// of the range, and applied.
    #[tokio::test]
    async fn untagged_batches_sharing_a_slot_each_own_their_window() {
        let (_c, _db, client) = hand_built(
            &[
                batch(1, None, "drained", Some("1010:1010:")),
                batch(2, None, "draining", Some("1020:1020:")),
                batch(3, None, "sealed", Some("1030:1030:")),
                batch(4, None, "active", None),
            ],
            &[
                (0, "b1", 1005),
                (0, "b2", 1015),
                (0, "b3", 1025),
                (0, "b4", 1035),
            ],
        )
        .await;
        assert_pending(
            &client,
            &[
                (0, "b1", false),
                (0, "b2", true),
                (0, "b3", true),
                (0, "b4", true),
            ],
        )
        .await;
        assert_eq!(judge(&client, 0, "b1", None).await, (false, false));

        client
            .execute(
                "update segments set drained_mask = 1 where seg_seq = 3",
                &[],
            )
            .await
            .expect("drain batch 3's bucket");
        assert_pending(&client, &[(0, "b2", true), (0, "b3", false)]).await;
        set_state(&client, 2, "drained").await;
        assert_pending(&client, &[(0, "b2", false), (0, "b4", true)]).await;
    }

    /// A batch drained above a stuck `P + 1` has applied its rows, wherever
    /// they sit; the stuck batch's rows, in the same slot, are pending.
    #[tokio::test]
    async fn a_batch_drained_out_of_order_above_a_stuck_one_has_applied_its_rows() {
        let (_c, _db, client) = hand_built(
            &[
                batch(1, None, "drained", Some("1010:1010:")),
                batch(2, None, "sealed", Some("1020:1020:")),
                batch(3, None, "drained", Some("1030:1030:")),
                batch(4, None, "sealed", Some("1040:1040:")),
                batch(5, None, "active", None),
            ],
            &[
                (0, "stuck", 1015),
                (0, "out-of-order", 1025),
                (1, "out-of-order-1", 1026),
                (0, "next", 1035),
            ],
        )
        .await;
        assert_pending(
            &client,
            &[
                (0, "stuck", true),
                (0, "out-of-order", false),
                (1, "out-of-order-1", false),
                (0, "next", true),
            ],
        )
        .await;
    }

    /// A row no fence sees yet, at or past the newest fence's `xmax` or in
    /// its in-progress list, has no owner: pending, even with every fenced
    /// batch drained. The next fence that sees it owns it.
    #[tokio::test]
    async fn a_row_no_fence_sees_yet_is_pending() {
        let (_c, _db, client) = hand_built(
            &[
                batch(1, None, "drained", Some("1010:1010:")),
                batch(2, None, "drained", Some("1015:1020:1015")),
                batch(3, None, "active", None),
            ],
            &[(0, "past", 1025), (0, "in-flight", 1015)],
        )
        .await;
        assert_pending(&client, &[(0, "past", true), (0, "in-flight", true)]).await;

        client
            .execute(
                "update segments set state = 'drained', \
                     fence_snapshot = '1030:1030:'::pg_snapshot where seg_seq = 3",
                &[],
            )
            .await
            .expect("fence and drain batch 3");
        assert_pending(&client, &[(0, "past", false), (0, "in-flight", false)]).await;
    }

    /// A transaction in `S_N`'s in-progress list that then commits is the
    /// next fence's, not `N`'s: drained `N` doesn't apply it. It is in
    /// `xip(S_P)`, so the range keeps it.
    #[tokio::test]
    async fn a_row_in_flight_at_a_fence_is_the_next_fences() {
        let (_c, _db, client) = hand_built(
            &[
                batch(1, None, "drained", Some("1010:1010:")),
                batch(2, None, "drained", Some("1012:1020:1012,1013")),
                batch(3, None, "sealed", Some("1030:1030:")),
                batch(4, None, "active", None),
            ],
            &[(0, "in-flight", 1013), (0, "seen", 1014)],
        )
        .await;
        assert_eq!(judge(&client, 0, "in-flight", None).await, (true, true));
        assert_pending(&client, &[(0, "seen", false)]).await;
        set_state(&client, 3, "drained").await;
        assert_pending(&client, &[(0, "in-flight", false)]).await;
        // Batch 2 undrained below batch 3: the row's owner is still 3, the
        // first fence that shows it, not 2, the first whose `xmax` passes it.
        set_state(&client, 2, "sealed").await;
        assert_pending(&client, &[(0, "in-flight", false), (0, "seen", true)]).await;
    }

    /// An older release's two-phase seal's phase-gap row: in the slot batch `P + 1` owns and
    /// visible in `S_P`. `P + 1` owns it, so `S_P` proves nothing and the
    /// range doesn't cut that slot; another slot's row `S_P` shows is
    /// applied.
    #[tokio::test]
    async fn a_row_in_the_slot_tagged_p_plus_1_owns_is_its_until_applied() {
        let (_c, _db, client) = hand_built(
            &[
                batch(1, Some(0), "drained", Some("1010:1010:")),
                batch(2, Some(1), "draining", Some("1020:1020:")),
                batch(3, Some(2), "active", None),
            ],
            &[(1, "gap", 1005), (0, "own", 1005), (1, "own-2", 1015)],
        )
        .await;
        assert_eq!(judge(&client, 1, "gap", None).await, (true, true));
        assert_pending(&client, &[(0, "own", false), (1, "own-2", true)]).await;

        client
            .execute(
                "update segments set drained_mask = 1 where seg_seq = 2",
                &[],
            )
            .await
            .expect("drain batch 2's bucket");
        assert_pending(&client, &[(1, "gap", false), (1, "own-2", false)]).await;
    }

    /// The owner shifts onto a tagged successor: a row first seen by `S_k`
    /// in the slot batch `k + 1` owns is `k + 1`'s phase-gap row, so `k`
    /// draining doesn't apply it. A row first seen by `S_k` elsewhere is
    /// `k`'s.
    #[tokio::test]
    async fn the_owner_shifts_onto_a_tagged_successor_that_owns_the_rows_slot() {
        let (_c, _db, client) = hand_built(
            &[
                batch(1, Some(0), "drained", Some("1010:1010:")),
                batch(2, Some(1), "sealed", Some("1020:1020:")),
                batch(3, Some(2), "drained", Some("1030:1030:")),
                batch(4, Some(3), "active", None),
            ],
            &[
                (3, "gap-of-4", 1025),
                (2, "own-3", 1025),
                (2, "gap-of-3", 1015),
                (1, "own-2", 1015),
            ],
        )
        .await;
        assert_pending(
            &client,
            &[
                (3, "gap-of-4", true),
                (2, "own-3", false),
                (2, "gap-of-3", false),
                (1, "own-2", true),
            ],
        )
        .await;
        // Batch 3 sealed but not drained: its phase-gap row is pending.
        set_state(&client, 3, "sealed").await;
        assert_pending(&client, &[(2, "gap-of-3", true)]).await;
    }

    /// [`phase_gap_row_sql`] names exactly the rows owned by the batch after
    /// their first fence: `P + 1`'s, a later batch's, and with no `S_P`
    /// at all. A batch's own row and a late row (in an older slot, first
    /// seen by its fence) are not, nor is a row no fence sees yet.
    #[tokio::test]
    async fn a_phase_gap_row_is_one_its_first_fences_successor_owns() {
        let (_c, _db, client) = hand_built(
            &[
                batch(1, Some(0), "drained", Some("1010:1010:")),
                batch(2, Some(1), "sealed", Some("1020:1020:")),
                batch(3, Some(2), "drained", Some("1030:1030:")),
                batch(4, Some(3), "active", None),
            ],
            &[
                (1, "gap-of-2", 1005),
                (3, "gap-of-4", 1025),
                (2, "gap-of-3", 1015),
                (2, "own-3", 1025),
                (1, "own-2", 1015),
                (1, "late-of-3", 1025),
                (3, "unfenced", 1035),
            ],
        )
        .await;
        let gap = |slot: i16, key: &'static str| {
            let client = &client;
            async move {
                let row = client
                    .query_one(
                        &format!(
                            "with pfx as materialized ({prefix}) \
                             select {gap} from seg_{slot} r, pfx where r.key = $1",
                            prefix = pending_prefix_sql(),
                            gap = phase_gap_row_sql(slot, "r"),
                        ),
                        &[&key],
                    )
                    .await
                    .unwrap_or_else(|e| panic!("gap {key}: {e}"));
                row.get::<_, bool>(0)
            }
        };
        for (slot, key, want) in [
            (1, "gap-of-2", true),
            (3, "gap-of-4", true),
            (2, "gap-of-3", true),
            (2, "own-3", false),
            (1, "own-2", false),
            (1, "late-of-3", false),
            (3, "unfenced", false),
        ] {
            assert_eq!(gap(slot, key).await, want, "row {key} of slot {slot}");
        }
        // With no drained prefix, the gap row of batch 2 still is one.
        set_state(&client, 1, "sealed").await;
        assert!(gap(1, "gap-of-2").await);
    }

    /// No row at or below `P` (genesis, a restore): `S_P` is empty, every
    /// slot is read whole, and each row waits for its first fence's batch.
    #[tokio::test]
    async fn with_no_drained_prefix_every_row_waits_for_its_owner() {
        let (_c, _db, client) = hand_built(
            &[
                batch(1, Some(0), "sealed", Some("1010:1010:")),
                batch(2, Some(1), "active", None),
            ],
            &[(0, "own-1", 1005), (1, "gap-of-2", 1006)],
        )
        .await;
        assert_eq!(judge(&client, 0, "own-1", None).await, (true, true));
        assert_pending(&client, &[(1, "gap-of-2", true)]).await;
        set_state(&client, 1, "drained").await;
        assert_pending(&client, &[(0, "own-1", false), (1, "gap-of-2", true)]).await;
    }

    /// On a large shared slot behind a long stall, a pending read reaches the
    /// slot's rows through its `row_txid` index and each row's owner through
    /// `segments_fence_xmax_idx`, with no plan pinned: neither scans the slot
    /// or the registry. Asserts the plan's shape, never its timing.
    #[tokio::test]
    async fn a_pending_read_plans_index_scans_on_a_large_slot_and_registry() {
        let (_c, _db, client) = hand_built(&[], &[]).await;
        client
            .batch_execute(
                "insert into segments (seg_seq, ring_slot, state, fence_snapshot) \
                 select i, null, case when i = 1 then 'drained' else 'sealed' end, \
                        format('%s:%s:', 1000 + 10 * i, 1000 + 10 * i)::pg_snapshot \
                 from generate_series(1, 5000) i; \
                 insert into segments (seg_seq, ring_slot, state) values (5001, null, 'active'); \
                 insert into seg_0 (src_table, key, op, hop_gen, row_txid) \
                 select 'orders', i::text, 'recompute', 0, (1000 + i / 4)::text::xid8 \
                 from generate_series(1, 200000) i; \
                 create index seg_0_row_txid_idx on seg_0 (row_txid); \
                 analyze segments",
            )
            .await
            .expect("a stalled ring");
        let fence = PendingFence::read(&client).await.expect("read S_P");
        let plan: Vec<String> = client
            .query(
                &format!(
                    "explain (costs off) with pfx as materialized ({prefix}) \
                     select r.key from seg_0 r cross join pfx \
                     where {range} and {pending}",
                    prefix = pending_prefix_sql(),
                    range = ring_pending_range_sql(0, None, &fence),
                    pending = ring_row_pending_sql(0, None),
                ),
                &[],
            )
            .await
            .expect("explain")
            .iter()
            .map(|row| row.get(0))
            .collect();
        let plan = plan.join("\n");
        assert!(
            plan.contains("seg_0_row_txid_idx") && !plan.contains("Seq Scan on seg_0"),
            "the slot is read through its row_txid index:\n{plan}"
        );
        assert!(
            plan.contains("segments_fence_xmax_idx"),
            "the owner is found through the fence xmax index:\n{plan}"
        );
    }

    /// Behind an old transaction in `S_P`'s in-progress list, `xmin(S_P)`
    /// stays put while `S_P` shows everything written since. A pending read
    /// reads only what `S_P` doesn't show, through the slot's `row_txid`
    /// index: of 200,000 rows, the old transaction's 3. Past the first 32-bit
    /// epoch too, where ids cut to 32 bits would read the whole slot.
    #[tokio::test]
    async fn behind_an_old_in_progress_xid_a_pending_read_reads_only_what_s_p_does_not_show() {
        for epoch in [0_u64, 1 << 32] {
            let (_c, _db, client) = hand_built(&[], &[]).await;
            let (old, xmax) = (epoch + 1000, epoch + 60_001);
            client
                .batch_execute(&format!(
                    "insert into segments (seg_seq, ring_slot, state, fence_snapshot) values \
                         (1, null, 'drained', '{old}:{xmax}:{old}'), (2, null, 'active', null); \
                     insert into seg_0 (src_table, key, op, hop_gen, row_txid) \
                     select 'orders', i::text, 'recompute', 0, ({old} + i / 4)::text::xid8 \
                     from generate_series(1, 200000) i; \
                     create index seg_0_row_txid_idx on seg_0 (row_txid); \
                     analyze segments"
                ))
                .await
                .expect("a slot behind an old transaction");
            let fence = PendingFence::read(&client).await.expect("read S_P");
            let range = ring_pending_range_sql(0, None, &fence);
            let pending = ring_row_pending_sql(0, None);
            let prefix = pending_prefix_sql();
            let row = client
                .query_one(
                    &format!(
                        "with pfx as materialized ({prefix}) \
                         select count(*), count(*) filter (where {pending}) \
                         from seg_0 r cross join pfx where {range}"
                    ),
                    &[],
                )
                .await
                .expect("count the range");
            let (read, pending_rows): (i64, i64) = (row.get(0), row.get(1));
            assert_eq!(
                (read, pending_rows),
                (3, 3),
                "at epoch {epoch}, the range reads only the rows S_P doesn't show"
            );
            let plan: Vec<String> = client
                .query(
                    &format!(
                        "explain (costs off) with pfx as materialized ({prefix}) \
                         select r.key from seg_0 r cross join pfx where {range} and {pending}"
                    ),
                    &[],
                )
                .await
                .expect("explain")
                .iter()
                .map(|row| row.get(0))
                .collect();
            let plan = plan.join("\n");
            assert!(
                plan.contains("seg_0_row_txid_idx") && !plan.contains("Seq Scan on seg_0"),
                "the slot is read through its row_txid index:\n{plan}"
            );
        }
    }

    /// The range's literals may come from any earlier read of `S_P`. One
    /// that still covers the statement's `S_P` bounds the read by its own
    /// `xmax`; one that doesn't (a later fence, or one whose `xmax` passes an
    /// id the statement's `S_P` has in progress) falls back to `xmin(S_P)`.
    /// None drops a pending row.
    #[tokio::test]
    async fn a_fence_read_ahead_bounds_the_range_only_while_it_covers_s_p() {
        let (_c, _db, client) = hand_built(
            &[
                batch(1, None, "drained", Some("1010:1010:")),
                batch(2, None, "drained", Some("1012:1020:1012,1013")),
                batch(3, None, "sealed", Some("1030:1030:")),
                batch(4, None, "active", None),
            ],
            &[
                (0, "applied", 1005),
                (0, "in-flight", 1013),
                (0, "seen", 1014),
                (0, "unfenced-by-2", 1025),
            ],
        )
        .await;
        let keys = ["applied", "in-flight", "seen", "unfenced-by-2"];
        // (fence read ahead, which of `keys` the range keeps)
        let cases = [
            (Some("1012:1020:1012,1013"), [false, true, false, true]),
            (Some("1010:1010:"), [false, true, true, true]),
            (Some("1030:1030:"), [false, true, true, true]),
            (Some("1012:1016:1012"), [false, true, true, true]),
            (None, [false, true, true, true]),
        ];
        for (fence, kept) in cases {
            let read_ahead = PendingFence::of(fence);
            for (key, kept) in keys.iter().zip(kept) {
                let (pending, in_range) = judge_with(&client, 0, key, None, &read_ahead).await;
                assert_eq!(
                    in_range, kept,
                    "{key} under the fence read ahead as {fence:?}"
                );
                assert_eq!(
                    pending,
                    matches!(*key, "in-flight" | "unfenced-by-2"),
                    "{key}"
                );
            }
        }
    }

    /// `P`'s registry row gone while an older one is live (retire never
    /// leaves this): the older fence still proves its rows applied, and a row
    /// `P` applied reads pending rather than applied. Over-report only.
    #[tokio::test]
    async fn a_missing_prefix_row_only_over_reports() {
        let (_c, _db, client) = hand_built(
            &[
                batch(1, None, "drained", Some("1010:1010:")),
                batch(3, None, "sealed", Some("1030:1030:")),
                batch(4, None, "active", None),
            ],
            &[(0, "b1", 1005), (0, "b2", 1015), (0, "b3", 1025)],
        )
        .await;
        assert_pending(
            &client,
            &[(0, "b1", false), (0, "b2", true), (0, "b3", true)],
        )
        .await;
    }
}
