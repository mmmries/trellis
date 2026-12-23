//! The staging ring's gauges: its rows and bytes, how long its oldest
//! undrained batch has waited, and the undrained bytes of each source table
//! (`docs/observability.md`). One statement reads them, together with the
//! segment counts of `trellis_staging_segments`, on the staging worker's
//! housekeeping pass.
//!
//! The statement is cheap on a ring of any size, and adds no transaction to a
//! pass that already counted the segments:
//!
//! - **Bytes** are `pg_total_relation_size` of each slot, a catalog-level
//!   read.
//! - **Rows and the split of bytes by source table** come from
//!   `TABLESAMPLE SYSTEM` over each slot, sized to read at most
//!   [`SAMPLE_PAGES`] pages of it. A slot that small is read whole, and its
//!   counts are exact; a larger one is scaled up from the sample, so its
//!   rows are an estimate and its split follows the sizes of the rows the
//!   sampled pages hold. A row's size is [`ROW_SIZE`], its columns' stored
//!   sizes: a TOASTed image counts what it holds in the TOAST table without
//!   the read fetching it, so the read stays within the sampled pages.
//! - **Undrained** is decided per sampled row: a row is undrained unless the
//!   drained prefix's fence `S_P` proves it applied
//!   ([`super::page::shown_by_prefix_sql`]). A slot's bytes are split by the
//!   undrained share of its sampled bytes.
//! - **The oldest undrained batch's age** is `now() - sealed_at` of batch
//!   `P + 1`, the oldest batch not drained, read from the registry. While
//!   `P + 1` is the active batch it is the active batch's age once a seal
//!   is due (a committed row is in no fence), and 0 otherwise: an open
//!   transaction's rows are not committed, so it adds no age. A pending 1-1
//!   JOIN fan-out marker older than that batch sets the age instead, from its
//!   oldest source change ([`super::fan_out_status`]).
//! - **The reclaim age** is `now() - rotated_at` of the oldest `retiring`
//!   slot (`ring_slots`), 0 while none is.

use std::collections::BTreeMap;
use std::time::Duration;

use tokio_postgres::Client;

use super::converge::per_ring_table;
use super::error::StagingError;
use super::page::{pending_prefix_sql, shown_by_prefix_sql};
use super::state::SegmentState;
use crate::metrics::RingGauges;

/// The most pages of one ring slot a read samples, 4 MiB at the default page
/// size: about 22,000 captured rows.
pub(crate) const SAMPLE_PAGES: u32 = 512;

/// A ring row's size on disk, over ring row `t`: its variable-width columns
/// as stored (a TOASTed one's stored size, without fetching it), plus the
/// tuple header with its null bitmap (32 bytes) and the fixed-width columns
/// (64). Not `pg_column_size(t)`: a
/// whole-row value inlines every TOASTed column, so the sample would read
/// each sampled row's images out of the TOAST table.
const ROW_SIZE: &str = "(96 + pg_column_size(t.src_table) + pg_column_size(t.key) \
     + pg_column_size(t.op) + coalesce(pg_column_size(t.old_image), 0) \
     + coalesce(pg_column_size(t.new_image), 0) \
     + coalesce(pg_column_size(t.transition_images), 0))";

/// What one read of the ring found: the segment counts and the ring's gauges.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct RingReading {
    /// Counts of `segments` rows by state, `Active` first through `Drained`
    /// last. All four states are always present, a state with no segment at
    /// `0`, so a state that just emptied reports `0` rather than leaving a
    /// stale value in whatever renders the gauge.
    pub(crate) segments: [(SegmentState, i64); 4],
    pub(crate) ring: RingGauges,
}

/// The CTE `oldest_undrained_age_sql` reads the newest fence's `xmax` from.
pub(super) const NEWEST_FENCE_CTE: &str = "newest as materialized ( \
         select pg_snapshot_xmax(fence_snapshot) as x from segments \
         where fence_snapshot is not null order by seg_seq desc limit 1)";

/// A scalar subquery: the age in seconds of the oldest undrained batch, from
/// the segment registry (null when nothing waits). Needs [`NEWEST_FENCE_CTE`]
/// in scope. The one definition of the age, shared by the gauge and `status`.
pub(super) fn oldest_undrained_age_sql() -> String {
    // Batch `s` (`P + 1`) is the active one: whether a seal is due, by the
    // idle rule's tagged arm and its range arm (a committed row past the
    // newest fence's `xmax`; the in-progress arm is skipped, its rows the
    // next seal takes anyway).
    let tagged = per_ring_table(" or ", |slot, table| {
        format!("(s.ring_slot = {slot} and exists (select 1 from {table}))")
    });
    // `max` rather than `exists`: a max reads the `row_txid` index's end
    // whatever the slot's statistics, where `exists` over a slot that was
    // never analyzed expects an early match and scans it whole.
    let unfenced = per_ring_table(" or ", |_, table| {
        format!(
            "coalesce((select max(row_txid) from {table}) \
                      >= coalesce((select x from newest), '0'::xid8), false)"
        )
    });
    format!(
        "(select extract(epoch from now() - coalesce(s.sealed_at, \
                    case when ({tagged}) or {unfenced} then s.created_at end))::float8 \
         from segments s \
         where s.state <> 'drained' order by s.seg_seq limit 1)"
    )
}

/// The statement for a read that samples at most `sample_pages` pages of
/// each slot. One row per slot and source table in the slot's sample, or one
/// with a null `src_table` for a slot with no row in it.
fn sql(sample_pages: u32) -> String {
    let slots = per_ring_table("\n union all\n", |slot, table| {
        // The share of the slot's pages to sample, 100 when it fits.
        let pct = format!(
            "least(100.0, 100.0 * {sample_pages} \
                          / greatest(1, pg_relation_size('{table}') \
                                        / current_setting('block_size')::bigint))"
        );
        format!(
            "select {slot}::int as slot, \
                    pg_total_relation_size('{table}'::regclass)::bigint as bytes, \
                    (100.0 / {pct})::float8 as scale, \
                    g.src_table, g.n, g.b, g.ub \
             from (select 1) one \
             left join (select t.src_table, count(*) as n, \
                               sum({ROW_SIZE})::float8 as b, \
                               coalesce(sum({ROW_SIZE}) filter (where not {shown}), 0)::float8 as ub \
                        from {table} t tablesample system ({pct}) cross join pfx \
                        group by t.src_table) g on true",
            shown = shown_by_prefix_sql(slot, "t"),
        )
    });
    let prefix = pending_prefix_sql();
    let (newest, age) = (NEWEST_FENCE_CTE, oldest_undrained_age_sql());
    let fan_out_age = super::fan_out_status::OLDEST_AGE_SQL;
    format!(
        "with pfx as materialized ({prefix}), \
              {newest} \
         select r.*, \
                c.states, c.counts, \
                {age} as age, \
                (select extract(epoch from now() - min(k.rotated_at))::float8 \
                 from ring_slots k where k.state = 'retiring') as reclaim_age, \
                f.fan_out_age \
         from ({slots}) r \
         cross join (select {fan_out_age} as fan_out_age from join1_fan_out) f \
         cross join (select coalesce(array_agg(state), '{{}}') as states, \
                            coalesce(array_agg(n), '{{}}') as counts \
                     from (select state, count(*) as n from segments group by state) q) c"
    )
}

/// The plan the gauges' statement gets now, as `EXPLAIN (COSTS OFF)` text.
#[cfg(test)]
pub(crate) async fn plan(client: &Client) -> String {
    client
        .query(&format!("explain (costs off) {}", sql(SAMPLE_PAGES)), &[])
        .await
        .expect("explain the gauges")
        .iter()
        .map(|row| row.get::<_, String>(0))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Reads the ring's gauges and segment counts in one statement.
pub(crate) async fn read(client: &Client) -> Result<RingReading, StagingError> {
    read_sampling(client, SAMPLE_PAGES).await
}

/// [`read`], sampling at most `sample_pages` pages of each slot.
pub(crate) async fn read_sampling(
    client: &Client,
    sample_pages: u32,
) -> Result<RingReading, StagingError> {
    let rows = client.query_typed(&sql(sample_pages), &[]).await?;

    let mut segments = [
        (SegmentState::Active, 0i64),
        (SegmentState::Sealed, 0i64),
        (SegmentState::Draining, 0i64),
        (SegmentState::Drained, 0i64),
    ];
    // Per slot: its bytes and its sample.
    #[derive(Default)]
    struct Slot {
        bytes: i64,
        /// (source table, scaled rows, sampled bytes, sampled undrained bytes)
        tables: Vec<(String, f64, f64, f64)>,
    }
    let mut slots: BTreeMap<i32, Slot> = BTreeMap::new();
    let mut age: Option<f64> = None;
    let mut reclaim_age: Option<f64> = None;
    let mut fan_out_age: Option<f64> = None;
    for row in &rows {
        let (states, counts): (Vec<String>, Vec<i64>) = (row.get(7), row.get(8));
        for (state, count) in states.iter().zip(counts) {
            if let Some(state) = SegmentState::from_sql(state)
                && let Some(slot) = segments.iter_mut().find(|(s, _)| *s == state)
            {
                slot.1 = count;
            }
        }
        age = row.get(9);
        reclaim_age = row.get(10);
        fan_out_age = row.get(11);
        let slot = slots.entry(row.get(0)).or_default();
        slot.bytes = row.get(1);
        if let Some(table) = row.get::<_, Option<String>>(3) {
            let scale: f64 = row.get(2);
            let rows: i64 = row.get(4);
            slot.tables
                .push((table, rows as f64 * scale, row.get(5), row.get(6)));
        }
    }

    let mut ring = RingGauges::default();
    for slot in slots.values() {
        ring.bytes += slot.bytes.max(0) as u64;
        ring.rows += slot
            .tables
            .iter()
            .map(|(_, rows, _, _)| rows)
            .sum::<f64>()
            .round() as u64;
        let sampled: f64 = slot.tables.iter().map(|(_, _, bytes, _)| bytes).sum();
        if sampled <= 0.0 {
            continue;
        }
        for (table, _, _, undrained) in &slot.tables {
            if *undrained > 0.0 {
                *ring.undrained_bytes.entry(table.clone()).or_default() +=
                    (slot.bytes.max(0) as f64 * undrained / sampled).round() as u64;
            }
        }
    }
    // A pending fan-out marker is undrained work too: the gauge alerts on
    // whichever has waited longer.
    let age = age.unwrap_or(0.0).max(fan_out_age.unwrap_or(0.0));
    ring.oldest_undrained_age = Duration::from_secs_f64(age.max(0.0));
    ring.reclaim_age = Duration::from_secs_f64(reclaim_age.unwrap_or(0.0).max(0.0));
    Ok(RingReading { segments, ring })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A ring row of `src_table`, its key padded so every row of a test
    /// weighs the same.
    const SEED_ROW: &str = "insert into seg_{slot} (src_table, key, op, new_image, appended_at) \
         select '{table}', lpad(i::text, 12, '0'), 'insert', \
                jsonb_build_object('id', i, 'pad', repeat('x', {pad})), \
                now() - interval '{age}'
         from generate_series(1, {rows}) i";

    async fn seed(
        db: &testkit::TestDatabase,
        slot: u8,
        table: &str,
        rows: u32,
        pad: u32,
        age: &str,
    ) {
        let sql = SEED_ROW
            .replace("{slot}", &slot.to_string())
            .replace("{table}", table)
            .replace("{rows}", &rows.to_string())
            .replace("{pad}", &pad.to_string())
            .replace("{age}", age);
        let conn = db.pool.get().await.expect("connection");
        conn.batch_execute(&sql).await.expect("seed the slot");
    }

    async fn total_size(db: &testkit::TestDatabase, slot: u8) -> u64 {
        let conn = db.pool.get().await.expect("connection");
        let size: i64 = conn
            .query_one(&format!("select pg_total_relation_size('seg_{slot}')"), &[])
            .await
            .expect("size")
            .get(0);
        size as u64
    }

    /// An empty ring reads zero everywhere but the empty slots' index pages,
    /// and its one active segment.
    #[tokio::test]
    async fn an_idle_ring_reads_no_rows_no_age_and_no_tables() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let conn = db.pool.get().await.expect("connection");
        let reading = read(&conn).await.expect("read");

        assert_eq!(reading.ring.rows, 0);
        assert_eq!(reading.ring.oldest_undrained_age, Duration::ZERO);
        assert!(reading.ring.undrained_bytes.is_empty());
        let mut size = 0;
        for slot in 0..4 {
            size += total_size(&db, slot).await;
        }
        assert_eq!(reading.ring.bytes, size);
        assert_eq!(
            reading.segments.map(|(_, n)| n),
            [1, 0, 0, 0],
            "the one active segment a migrated ring starts with"
        );
    }

    /// The age is a pending fan-out marker's when it has waited longer than
    /// the ring's oldest batch, which the ring's own rows don't show; a marker
    /// without a source-change time adds no age.
    #[tokio::test]
    async fn the_age_covers_a_pending_fan_out_marker() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let conn = db.pool.get().await.expect("connection");
        conn.batch_execute(
            "insert into source_table_versions (source_table, version) values ('public.s', 1); \
             insert into transform_definitions \
             (target_table, source_table, source_version, definition_text, status) \
             values ('public.t1', 'public.s', 1, 'TRANSFORM t1 FROM s SELECT a AS a', 'live'); \
             insert into join1_fan_out (transform_id, join_key, seg_seq) \
             select id, '{2}', 1 from transform_definitions",
        )
        .await
        .expect("an unaged marker");
        let ring = read(&conn).await.expect("read").ring;
        assert_eq!(ring.oldest_undrained_age, Duration::ZERO);

        conn.batch_execute(
            "insert into join1_fan_out (transform_id, join_key, seg_seq, src_changed) \
             select id, '{1}', 1, now() - interval '4 hours' from transform_definitions",
        )
        .await
        .expect("an aged marker");
        let ring = read(&conn).await.expect("read").ring;
        assert!(ring.oldest_undrained_age >= Duration::from_secs(4 * 3600));
        assert!(ring.oldest_undrained_age < Duration::from_secs(5 * 3600));
    }

    /// While batch `P + 1` is the active one, untagged as a fence-only seal
    /// leaves it, the age is its age once a committed row is in no fence (a
    /// seal is due), and 0 for an open transaction's rows: they are not
    /// committed, and nothing waits on them.
    #[tokio::test]
    async fn the_active_batch_ages_only_once_a_seal_is_due() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let mut conn = testkit::connect_raw(db.dsn()).await;
        let mut writer = testkit::connect_raw(db.dsn()).await;
        crate::staging::seal::seal(&mut conn, "wake")
            .await
            .expect("seal");
        conn.batch_execute(
            "update segments set state = 'drained' where state = 'sealed'; \
             update segments set created_at = now() - interval '10 minutes' \
              where state = 'active'",
        )
        .await
        .expect("drain batch 1 and age the active row");
        let age = async |conn: &Client| read(conn).await.expect("read").ring.oldest_undrained_age;

        let open = crate::fence::begin(&mut writer).await.expect("begin");
        open.batch_execute(
            "insert into seg_0 (src_table, key, op, hop_gen) values ('t', 'a', 'recompute', 0)",
        )
        .await
        .expect("an open writer's row");
        assert_eq!(
            age(&conn).await,
            Duration::ZERO,
            "an open writer adds no age"
        );
        open.commit().await.expect("commit");
        let aged = age(&conn).await;
        assert!(aged >= Duration::from_secs(600), "a seal is due: {aged:?}");
    }

    /// The reclaim age is the oldest `retiring` slot's since its rotation,
    /// 0 while no slot is retiring.
    #[tokio::test]
    async fn the_reclaim_age_is_the_oldest_retiring_slots() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let conn = db.pool.get().await.expect("connection");
        assert_eq!(
            read(&conn).await.expect("read").ring.reclaim_age,
            Duration::ZERO
        );
        conn.batch_execute(
            "update ring_slots set state = 'retiring', rotated_at = now() - interval '10 minutes' \
             where slot = 2; \
             update ring_slots set state = 'retiring', rotated_at = now() - interval '1 minute' \
             where slot = 3",
        )
        .await
        .expect("retiring slots");
        let age = read(&conn).await.expect("read").ring.reclaim_age;
        assert!(
            age >= Duration::from_secs(600) && age < Duration::from_secs(660),
            "{age:?}"
        );
    }

    /// The undrained bytes are the slots' rows the drained prefix's fence
    /// doesn't show, plus every row of the slot batch `P + 1` owns, split by
    /// table in proportion to what each table's rows weigh. The age is batch
    /// `P + 1`'s since its seal, a drained batch's older rows not counting.
    #[tokio::test]
    async fn a_ring_reads_its_rows_bytes_age_and_undrained_bytes_per_table() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let conn = db.pool.get().await.expect("connection");
        let snapshot = async || -> String {
            conn.query_one("select pg_current_snapshot()::text", &[])
                .await
                .expect("snapshot")
                .get(0)
        };
        // Batch 1 (slot 2) drained; batch 2 (slot 1) sealed two hours ago;
        // batch 3 (slot 0) active, holding rows `S_1` doesn't show.
        seed(&db, 2, "public.small", 50, 10, "10 hours").await;
        let s1 = snapshot().await;
        seed(&db, 0, "public.small", 100, 10, "5 minutes").await;
        seed(&db, 1, "public.small", 200, 10, "2 hours").await;
        seed(&db, 1, "public.big", 200, 300, "1 hour").await;
        let s2 = snapshot().await;
        conn.batch_execute("delete from segments")
            .await
            .expect("empty the registry");
        conn.execute(
            "insert into segments (seg_seq, ring_slot, state, fence_snapshot, sealed_at) values \
                 (1, 2, 'drained', $1::text::pg_snapshot, now() - interval '3 hours'), \
                 (2, 1, 'sealed', $2::text::pg_snapshot, now() - interval '2 hours'), \
                 (3, 0, 'active', null, null)",
            &[&s1, &s2],
        )
        .await
        .expect("segments");
        conn.execute(
            "update segments set created_at = now() - interval '5 minutes' where seg_seq = 3",
            &[],
        )
        .await
        .expect("batch 3 active for 5 minutes");

        let reading = read(&conn).await.expect("read");

        assert_eq!(reading.ring.rows, 100 + 200 + 200 + 50);
        let mut sizes = Vec::new();
        for slot in 0..4 {
            sizes.push(total_size(&db, slot).await);
        }
        assert_eq!(reading.ring.bytes, sizes.iter().sum::<u64>());

        // Slots 0 and 1 are undrained, whole; slot 2's rows `S_1` shows.
        let undrained = &reading.ring.undrained_bytes;
        assert_eq!(undrained.len(), 2, "{undrained:?}");
        let (small, big) = (undrained["public.small"], undrained["public.big"]);
        let slots_01 = sizes[0] + sizes[1];
        assert!(
            small + big <= slots_01 + 2 && small + big + 2 >= slots_01,
            "{small} + {big} is the undrained slots' {slots_01}"
        );
        // Slot 1 holds 200 small and 200 big rows, the big ones ~15x heavier.
        assert!(big > small, "{big} should outweigh {small}");
        assert!(
            big > sizes[1] / 2,
            "the big table is most of slot 1: {big} of {}",
            sizes[1]
        );

        // Batch 2 sealed 2 hours ago; batch 1's 3 hours do not count.
        let age = reading.ring.oldest_undrained_age;
        assert!(
            age >= Duration::from_secs(2 * 3600) && age < Duration::from_secs(2 * 3600 + 120),
            "{age:?}"
        );
        assert_eq!(reading.segments.map(|(_, n)| n), [1, 1, 0, 1]);

        // Batch 2 drains. `S_2` shows slot 0's rows, but batch 3 owns that
        // slot, so they stay undrained, and the age is the active batch's.
        conn.execute(
            "update segments set state = 'drained' where seg_seq = 2",
            &[],
        )
        .await
        .expect("drain batch 2");
        let reading = read(&conn).await.expect("read");
        let undrained = &reading.ring.undrained_bytes;
        assert_eq!(undrained.len(), 1, "{undrained:?}");
        assert!(
            undrained["public.small"].abs_diff(sizes[0]) <= 1,
            "{undrained:?} is slot 0's {}",
            sizes[0]
        );
        let age = reading.ring.oldest_undrained_age;
        assert!(
            age >= Duration::from_secs(300) && age < Duration::from_secs(420),
            "{age:?}"
        );
    }

    /// A slot of rows whose images are TOASTed is read without fetching the
    /// images: the read's buffers stay within the sampled and age pages, and
    /// the split weighs a row by what it stores, TOAST included.
    #[tokio::test]
    async fn a_read_does_not_fetch_toasted_images() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let conn = db.pool.get().await.expect("connection");
        // 300 rows of ~19 KB of md5 text each (too random to compress under
        // the TOAST threshold), next to 300 small rows.
        conn.batch_execute(
            "insert into seg_0 (src_table, key, op, new_image) \
             select 'public.wide', lpad(i::text, 12, '0'), 'insert', \
                    jsonb_build_object('pad', (select string_agg(md5(i::text || '.' || k), '') \
                                               from generate_series(1, 600) k)) \
             from generate_series(1, 300) i; \
             insert into seg_0 (src_table, key, op, new_image) \
             select 'public.narrow', lpad(i::text, 12, '0'), 'insert', jsonb_build_object('id', i) \
             from generate_series(1, 300) i",
        )
        .await
        .expect("seed");
        let toast_pages: i64 = conn
            .query_one(
                "select pg_relation_size(reltoastrelid) / 8192 from pg_class \
                 where oid = 'seg_0'::regclass",
                &[],
            )
            .await
            .expect("toast size")
            .get(0);
        assert!(toast_pages > 500, "{toast_pages} TOAST pages");

        let plan: Vec<String> = conn
            .query(
                &format!(
                    "explain (analyze, buffers, format text) {}",
                    sql(SAMPLE_PAGES)
                ),
                &[],
            )
            .await
            .expect("explain")
            .iter()
            .map(|row| row.get(0))
            .collect();
        // The plan's first `Buffers:` line is its root's, the whole read's.
        let buffers: i64 = plan
            .iter()
            .find_map(|line| line.trim().strip_prefix("Buffers: shared "))
            .expect("the root's buffers")
            .split_whitespace()
            .filter_map(|count| count.split_once('=')?.1.parse::<i64>().ok())
            .sum();
        assert!(
            buffers < 100,
            "the read touched {buffers} buffers of a slot of {toast_pages} TOAST pages:\n{}",
            plan.join("\n")
        );

        let reading = read(&conn).await.expect("read");
        let undrained = &reading.ring.undrained_bytes;
        let (wide, narrow) = (undrained["public.wide"], undrained["public.narrow"]);
        assert!(
            wide > 50 * narrow,
            "{wide} is mostly TOAST, {narrow} is not"
        );
    }

    /// A slot bigger than the sample is scaled up from it: its rows are an
    /// estimate, near the true count, and the split by table follows the
    /// sampled rows.
    #[tokio::test]
    async fn a_slot_larger_than_the_sample_is_estimated_from_it() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let conn = db.pool.get().await.expect("connection");
        // Three interleaved tables, so every page holds all of them.
        conn.batch_execute(
            "insert into seg_0 (src_table, key, op, new_image) \
             select 't' || (i % 3), lpad(i::text, 12, '0'), 'insert', \
                    jsonb_build_object('id', i, 'pad', repeat('x', 100)) \
             from generate_series(1, 60000) i",
        )
        .await
        .expect("seed");
        let pages = total_size(&db, 0).await / 8192;
        assert!(pages > 4 * 100, "{pages} pages should dwarf the sample");

        let reading = read_sampling(&conn, 100).await.expect("read");

        let rows = reading.ring.rows as f64;
        assert!(
            (rows - 60000.0).abs() < 60000.0 * 0.35,
            "{rows} should be near 60000"
        );
        let undrained = &reading.ring.undrained_bytes;
        assert_eq!(undrained.len(), 3, "{undrained:?}");
        let total: u64 = undrained.values().sum();
        let slot0 = total_size(&db, 0).await;
        assert!(total.abs_diff(slot0) <= 3, "{total} of {slot0}");
        for (table, bytes) in undrained {
            let share = *bytes as f64 / total as f64;
            assert!((share - 1.0 / 3.0).abs() < 0.02, "{table}: {share}");
        }
    }
}
