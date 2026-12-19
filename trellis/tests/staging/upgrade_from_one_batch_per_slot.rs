//! Taking over a ring an older release wrote, one batch per slot
//! (docs/staging-and-claiming/06-cleanup-and-reclaim.md#retiring-a-batch,
//! and the tagged read of
//! docs/staging-and-claiming/03-sealing-and-the-fence.md#the-scoping-bug-worth-knowing-about).
//!
//! Each test builds 0.4.0's catalog (its migrations, which are never edited
//! once released) and drives its ring with a copy of 0.4.0's seal, drain
//! and retire statements ([`OldRing`]): segments active, sealed (fenced or
//! cut between the phases), draining and drained, with stragglers and
//! phase-gap rows. This build's `migrate` then takes the ring over, and its
//! own seal, window and retire run it to the end. Every key is written once,
//! so "no row lost or applied twice" is: the keys every drain read, old and
//! new, are each written key exactly once.

use std::collections::BTreeMap;
use std::time::Duration;

use testkit::{TestCluster, connect_raw};
use tokio_postgres::{Client, Transaction};
use trellis::Config;
use trellis::staging::{SealConfig, StagingError, TRUNCATE_SENTINEL_KEY, retire, seal};

use super::sealing::assert_pending_is_the_one_segment_read;

const OLD: &str = "0.4.0";
const NEW: &str = "0.5.0";
/// 0.4.0's last migration.
const OLD_LAST_MIGRATION: i32 = 24;

fn config(dsn: &str, version: &str) -> Config {
    Config::from_dsn(dsn.to_string())
        .expect("dsn")
        .with_binary_version(version)
}

/// 0.4.0's statements over its ring, from the v0.4.0 tag's
/// `staging::seal` and `staging::retire` (the partition-correction queue and
/// the bucket split left out), with the keys each drain read.
struct OldRing {
    client: Client,
    /// Every key a drain read, with the batch that read it.
    applied: BTreeMap<String, Vec<i64>>,
    /// Every key a committed writer wrote.
    written: Vec<String>,
}

impl OldRing {
    /// A database with 0.4.0's catalog, owned by 0.4.0.
    async fn create(cluster: &TestCluster) -> (testkit::TestDatabase, OldRing) {
        let db = cluster.create_empty_database().await;
        trellis::migrate::migrate_as_release_through(
            &config(db.dsn(), OLD),
            OLD_LAST_MIGRATION,
            OLD,
        )
        .await
        .expect("0.4.0's migrate");
        let client = connect_raw(db.dsn()).await;
        // Writers reach the ring only through capture triggers, so a ring
        // with rows has one recorded. It also keeps V27 from dropping the
        // `origin_lsn` indexes under the writers' locks.
        client
            .execute(
                "insert into capture_triggers (table_name, trigger_name, trigger_oid, \
                     trigger_xmin, enabled, system_identifier, catalog_oid, node_oid) \
                 select 'public.orders', 'trellis_capture', 0, '0', 'O', system_identifier::text, \
                        'capture_triggers'::regclass::oid, 0 \
                 from pg_control_system()",
                &[],
            )
            .await
            .expect("record a capture trigger");
        let ring = OldRing {
            client,
            applied: BTreeMap::new(),
            written: Vec::new(),
        };
        (db, ring)
    }

    /// 0.4.0's phase 1: the guards, then seal, `seal_step2`, the next row
    /// and the pointer flip in one transaction. Returns the sealed segment.
    async fn phase1(&mut self) -> i64 {
        let txn = self.client.transaction().await.expect("begin phase 1");
        let row = txn
            .query_one("select active_seq, ring_slot from segment_pointer", &[])
            .await
            .expect("read the pointer");
        let (active, slot): (i64, i16) = (row.get(0), row.get(1));
        let next_slot = (slot + 1) % 4;
        let free: bool = txn
            .query_one(
                "select not exists (select 1 from segments where ring_slot = $1)",
                &[&next_slot],
            )
            .await
            .expect("RingFull guard")
            .get(0);
        assert!(free, "0.4.0's RingFull: slot {next_slot} is taken");
        let blocked: bool = txn
            .query_one(
                "select coalesce((select fence_snapshot is null \
                     or pg_snapshot_xmin(pg_current_snapshot()) < pg_snapshot_xmax(fence_snapshot) \
                   from segments where seg_seq = $1), false)",
                &[&(active - 1)],
            )
            .await
            .expect("seal gate")
            .get(0);
        assert!(!blocked, "0.4.0's seal gate holds segment {active}");
        txn.execute(
            "update segments set state = 'sealed', sealed_at = now(), \
                    seal_step1 = pg_current_xact_id() \
             where seg_seq = $1 and state = 'active'",
            &[&active],
        )
        .await
        .expect("seal");
        txn.execute(
            "update segments set seal_step2 = (select seal_step1 from segments where seg_seq = $1) \
             where seg_seq = $2",
            &[&active, &(active - 1)],
        )
        .await
        .expect("seal_step2");
        txn.execute(
            "insert into segments (seg_seq, ring_slot, state) values ($1, $2, 'active')",
            &[&(active + 1), &next_slot],
        )
        .await
        .expect("the next segment");
        txn.execute(
            "update segment_pointer set active_seq = $1, ring_slot = $2",
            &[&(active + 1), &next_slot],
        )
        .await
        .expect("flip");
        txn.commit().await.expect("commit phase 1");
        active
    }

    /// Phase 2's first step: the guarded mirror set.
    async fn mirror_set(&self, seg_seq: i64) {
        self.client
            .execute(
                "with successor as materialized ( \
                     select ring_slot from segment_pointer \
                     where active_seq = $1::bigint + 1 for update) \
                 select setval('ring_slot_mirror', ring_slot, true) from successor",
                &[&seg_seq],
            )
            .await
            .expect("mirror set");
    }

    /// Phase 2's rest: the `xmax` bump, the fence, and the sizing over the
    /// both-slots window in the publishing statement.
    async fn fence(&self, seg_seq: i64) {
        self.client
            .query_one("select pg_current_xact_id()", &[])
            .await
            .expect("the xmax bump");
        let fence: String = self
            .client
            .query_one("select pg_current_snapshot()::text", &[])
            .await
            .expect("the fence")
            .get(0);
        let (window, pred) = self.window_sql(seg_seq).await;
        let mut params = vec![fence];
        params.extend(pred);
        params.push(seg_seq.to_string());
        let seg = params.len();
        self.client
            .execute(
                &format!(
                    "with batch as ({window}), \
                     decided as (select count(*) as n, \
                                        coalesce(bool_or(op = 'truncate'), false) as t \
                                 from batch) \
                     update segments s set fence_snapshot = $1::text::pg_snapshot, \
                            row_count = d.n, has_truncate = d.t, bucket_count = 1 \
                     from decided d \
                     where s.seg_seq = ${seg}::text::bigint and s.state = 'sealed' \
                       and s.fence_snapshot is null"
                ),
                &refs(&params),
            )
            .await
            .expect("publish the fence");
    }

    async fn seal(&mut self) -> i64 {
        let seg_seq = self.phase1().await;
        self.mirror_set(seg_seq).await;
        self.fence(seg_seq).await;
        seg_seq
    }

    /// 0.4.0's both-slots read of `seg_seq` over `(key, op)`, `$1` its fence
    /// and `$2` its predecessor's, which it returns as a parameter when the
    /// predecessor row is live.
    async fn window_sql(&self, seg_seq: i64) -> (String, Option<String>) {
        let slot: i16 = self
            .client
            .query_one(
                "select ring_slot from segments where seg_seq = $1",
                &[&seg_seq],
            )
            .await
            .expect("the batch's slot")
            .get(0);
        let mut sql = format!(
            "select key, op from seg_{slot} \
             where pg_visible_in_snapshot(row_txid, $1::text::pg_snapshot)"
        );
        let pred = self
            .client
            .query_opt(
                "select ring_slot, fence_snapshot::text from segments where seg_seq = $1",
                &[&(seg_seq - 1)],
            )
            .await
            .expect("the predecessor");
        let pred = pred.map(|row| (row.get::<_, i16>(0), row.get::<_, Option<String>>(1)));
        let pred_fence = match pred {
            Some((pred_slot, Some(fence))) => {
                sql.push_str(&format!(
                    " union all select key, op from seg_{pred_slot} \
                     where pg_visible_in_snapshot(row_txid, $1::text::pg_snapshot) \
                       and not pg_visible_in_snapshot(row_txid, $2::text::pg_snapshot)"
                ));
                Some(fence)
            }
            _ => None,
        };
        (sql, pred_fence)
    }

    /// 0.4.0's read of fenced batch `seg_seq`, by key.
    async fn old_read(&self, seg_seq: i64) -> Vec<String> {
        let fence: String = self
            .client
            .query_one(
                "select fence_snapshot::text from segments where seg_seq = $1",
                &[&seg_seq],
            )
            .await
            .expect("the batch's fence")
            .get(0);
        let (window, pred) = self.window_sql(seg_seq).await;
        let mut params = vec![fence];
        params.extend(pred);
        sorted_keys(
            self.client
                .query(&format!("select key from ({window}) b"), &refs(&params))
                .await
                .expect("the both-slots read"),
        )
    }

    /// This build's read of batch `seg_seq` (`seal::fenced_rows`), by key.
    async fn new_read(&self, seg_seq: i64) -> Vec<String> {
        let ids = seal::fenced_rows(&self.client, seg_seq)
            .await
            .unwrap_or_else(|e| panic!("batch {seg_seq}'s window: {e}"));
        let mut keys = Vec::new();
        for id in ids {
            let row = self
                .client
                .query_one(
                    "select key from ( \
                         select tableoid::text || ':' || ctid::text as id, key from seg_0 \
                         union all select tableoid::text || ':' || ctid::text, key from seg_1 \
                         union all select tableoid::text || ':' || ctid::text, key from seg_2 \
                         union all select tableoid::text || ':' || ctid::text, key from seg_3) r \
                     where id = $1",
                    &[&id],
                )
                .await
                .expect("the row's key");
            keys.push(row.get(0));
        }
        keys.sort();
        keys
    }

    /// A drain of `seg_seq` by whichever release reads it (`read`), recorded.
    fn record(&mut self, seg_seq: i64, read: Vec<String>) {
        for key in read {
            self.applied.entry(key).or_default().push(seg_seq);
        }
    }

    async fn mark_drained(&self, seg_seq: i64) {
        self.client
            .execute(
                "update segments set state = 'drained', \
                        drained_mask = (1::bigint << bucket_count) - 1 \
                 where seg_seq = $1",
                &[&seg_seq],
            )
            .await
            .expect("mark drained");
    }

    /// 0.4.0 drains `seg_seq`.
    async fn old_drain(&mut self, seg_seq: i64) {
        let read = self.old_read(seg_seq).await;
        self.record(seg_seq, read);
        self.mark_drained(seg_seq).await;
    }

    /// This build drains `seg_seq`.
    async fn new_drain(&mut self, seg_seq: i64) {
        let read = self.new_read(seg_seq).await;
        self.record(seg_seq, read);
        self.mark_drained(seg_seq).await;
    }

    /// 0.4.0's retirement pass: a drained segment whose successor drained,
    /// with every older one drained and every writer of its slot finished,
    /// loses its registry row and its slot's rows in one transaction.
    async fn old_retire(&mut self) -> Vec<i64> {
        let candidates: Vec<(i64, i16)> = self
            .client
            .query(
                "select seg_seq, ring_slot from segments s \
                 where s.state = 'drained' and s.seal_step2 is not null \
                   and pg_snapshot_xmin(pg_current_snapshot()) > s.seal_step2 \
                   and not exists (select 1 from segments n \
                                   where n.seg_seq = s.seg_seq + 1 and n.state <> 'drained') \
                   and not exists (select 1 from segments o \
                                   where o.seg_seq < s.seg_seq + 1 and o.state <> 'drained') \
                 order by s.seg_seq",
                &[],
            )
            .await
            .expect("0.4.0's retire candidates")
            .into_iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect();
        let mut retired = Vec::new();
        for (seg_seq, slot) in candidates {
            let txn = self.client.transaction().await.expect("begin retire");
            txn.batch_execute(&format!(
                "lock table seg_{slot} in access exclusive mode nowait"
            ))
            .await
            .expect("lock the slot");
            txn.execute(
                "delete from segments where seg_seq = $1 and ring_slot = $2 and state = 'drained'",
                &[&seg_seq, &slot],
            )
            .await
            .expect("delete the registry row");
            txn.batch_execute(&format!("truncate seg_{slot}"))
                .await
                .expect("truncate");
            txn.commit().await.expect("commit retire");
            retired.push(seg_seq);
        }
        retired
    }

    /// A committed ring write of `key`, as a capture trigger makes one.
    async fn write(&mut self, key: &str) {
        let txn = self.client.transaction().await.expect("begin a writer");
        let slot = resolve(&txn).await;
        insert(&txn, slot, key, "recompute").await;
        txn.commit().await.expect("commit the writer");
        self.written.push(key.to_string());
    }

    /// Asserts every written key was read by exactly one drain, and no other
    /// key was read.
    fn assert_each_key_applied_once(&self) {
        let twice: Vec<_> = self.applied.iter().filter(|(_, b)| b.len() > 1).collect();
        assert!(twice.is_empty(), "applied twice: {twice:?}");
        let mut written = self.written.clone();
        written.sort();
        let applied: Vec<&String> = self.applied.keys().collect();
        let written: Vec<&String> = written.iter().collect();
        assert_eq!(applied, written, "lost or invented rows");
    }
}

fn refs(params: &[String]) -> Vec<&(dyn tokio_postgres::types::ToSql + Sync)> {
    params
        .iter()
        .map(|p| p as &(dyn tokio_postgres::types::ToSql + Sync))
        .collect()
}

fn sorted_keys(rows: Vec<tokio_postgres::Row>) -> Vec<String> {
    let mut keys: Vec<String> = rows.into_iter().map(|row| row.get(0)).collect();
    keys.sort();
    keys
}

/// A ring writer's slot resolution: its xid first, then the mirror.
async fn resolve(txn: &Transaction<'_>) -> i16 {
    let slot: i64 = txn
        .query_one(
            "select pg_current_xact_id()::text, pg_sequence_last_value('ring_slot_mirror')",
            &[],
        )
        .await
        .expect("take an xid and read the mirror")
        .get(1);
    slot as i16
}

async fn insert(txn: &Transaction<'_>, slot: i16, key: &str, op: &str) {
    txn.execute(
        &format!(
            "insert into seg_{slot} (src_table, key, op, lsn, hop_gen) \
             values ('orders', $1, $2, pg_current_wal_insert_lsn(), 0)"
        ),
        &[&key, &op],
    )
    .await
    .expect("a ring row");
}

/// Each slot's `(state, rot_xid)`, as text.
async fn ring_slots(client: &Client) -> Vec<(String, Option<String>)> {
    client
        .query(
            "select state, rot_xid::text from ring_slots order by slot",
            &[],
        )
        .await
        .expect("read ring_slots")
        .into_iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect()
}

async fn fence_xmax(client: &Client, seg_seq: i64) -> String {
    client
        .query_one(
            "select pg_snapshot_xmax(fence_snapshot)::text from segments where seg_seq = $1",
            &[&seg_seq],
        )
        .await
        .expect("the fence's xmax")
        .get(0)
}

async fn rows_in(client: &Client, slot: i16) -> i64 {
    client
        .query_one(&format!("select count(*) from seg_{slot}"), &[])
        .await
        .expect("count the slot")
        .get(0)
}

fn retiring(rot_xid: Option<String>) -> (String, Option<String>) {
    ("retiring".to_string(), rot_xid)
}

fn state(word: &str) -> (String, Option<String>) {
    (word.to_string(), None)
}

/// This build's seal, both phases.
async fn new_seal(client: &mut Client) -> i64 {
    let outcome = seal::seal_phase1(client).await.expect("seal phase 1");
    seal::seal_phase2(client, outcome.sealed_seg_seq, "wake")
        .await
        .expect("seal phase 2");
    outcome.sealed_seg_seq
}

/// The ring in every segment state 0.4.0 leaves, taken over by this build's
/// `migrate` with two writers in flight:
///
/// - segment 2 drained (slot 1), holding a straggler that belongs to
///   segment 3;
/// - segment 3 draining (slot 2), with a truncate, so its `NULL` table set
///   holds every later batch (#2193 rule 23);
/// - segment 4 sealed and fenced (slot 3), whose slot holds a phase-gap row
///   of segment 4 and a straggler open across the upgrade;
/// - segment 5 active (slot 0), with a writer open across the upgrade.
///
/// The slot table is derived from the registry: the pointer's slot active,
/// every slot a segment owns retiring at its owner's fence `xmax`. Every
/// batch this build reads is 0.4.0's both-slots read, pending is 0.4.0's
/// one-segment-per-slot predicate, retire keeps a slot until its rows are
/// applied, and 0.4.0 is refused afterwards. This build then runs the ring
/// round twice: every key is applied exactly once.
#[tokio::test]
async fn every_segment_state_is_taken_over_without_losing_or_reapplying_a_row() {
    let cluster = TestCluster::start();
    let (db, mut ring) = OldRing::create(&cluster).await;
    let mut straddler = connect_raw(db.dsn()).await;
    let mut late = connect_raw(db.dsn()).await;
    let mut gap = connect_raw(db.dsn()).await;

    ring.write("k1a").await;
    ring.write("k1b").await;
    assert_eq!(ring.seal().await, 1);
    ring.write("k2a").await;
    // A straggler of segment 2: open at its fence, its row lands in slot 1
    // after it, so segment 3's predecessor half reads it.
    let s2 = straddler.transaction().await.expect("begin");
    let s2_slot = resolve(&s2).await;
    assert_eq!(ring.seal().await, 2);
    insert(&s2, s2_slot, "s2", "recompute").await;
    s2.commit().await.expect("commit s2");
    ring.written.push("s2".into());
    ring.write("k3a").await;
    {
        let txn = ring.client.transaction().await.expect("begin");
        let slot = resolve(&txn).await;
        insert(&txn, slot, TRUNCATE_SENTINEL_KEY, "truncate").await;
        txn.commit().await.expect("commit the truncate");
        ring.written.push(TRUNCATE_SENTINEL_KEY.into());
    }
    // Segment 3's phase gap: a writer that reads the moved mirror and
    // commits before the fence writes into slot 3, which segment 3 skips
    // and segment 4 reads whole.
    let three = ring.phase1().await;
    ring.mirror_set(three).await;
    {
        let txn = gap.transaction().await.expect("begin");
        let slot = resolve(&txn).await;
        assert_eq!(slot, 3);
        insert(&txn, slot, "g3", "recompute").await;
        txn.commit().await.expect("commit g3");
        ring.written.push("g3".into());
    }
    ring.fence(three).await;
    ring.old_drain(1).await;
    ring.old_drain(2).await;
    assert_eq!(ring.old_retire().await, vec![1], "0.4.0 retires segment 1");
    ring.write("k4a").await;
    // A straggler of segment 4 open across the upgrade.
    let s4 = straddler.transaction().await.expect("begin");
    let s4_slot = resolve(&s4).await;
    assert_eq!(s4_slot, 3);
    assert_eq!(ring.seal().await, 4);
    insert(&s4, s4_slot, "s4", "recompute").await;
    ring.write("k5a").await;
    let w5 = late.transaction().await.expect("begin");
    let w5_slot = resolve(&w5).await;
    assert_eq!(w5_slot, 0);
    ring.client
        .execute(
            "update segments set state = 'draining' where seg_seq = 3",
            &[],
        )
        .await
        .expect("segment 3 claimed");

    trellis::migrate::migrate(&config(db.dsn(), NEW))
        .await
        .expect("this build's migrate");

    let expected = vec![
        state("active"),
        retiring(Some(fence_xmax(&ring.client, 2).await)),
        retiring(Some(fence_xmax(&ring.client, 3).await)),
        retiring(Some(fence_xmax(&ring.client, 4).await)),
    ];
    assert_eq!(
        ring_slots(&ring.client).await,
        expected,
        "the derived slot table"
    );
    let refused = trellis::migrate::migrate_as_release_through(
        &config(db.dsn(), OLD),
        OLD_LAST_MIGRATION,
        OLD,
    )
    .await
    .expect_err("0.4.0 is below the raised catalog floor");
    assert!(
        refused.to_string().contains("0.5.0"),
        "the refusal names the floor: {refused}"
    );

    insert(&w5, w5_slot, "w5", "recompute").await;
    w5.commit().await.expect("commit w5");
    s4.commit().await.expect("commit s4");
    ring.written.push("w5".into());
    ring.written.push("s4".into());

    for seg_seq in [3, 4] {
        assert_eq!(
            ring.new_read(seg_seq).await,
            ring.old_read(seg_seq).await,
            "batch {seg_seq} reads as 0.4.0 sealed it"
        );
    }
    assert!(ring.new_read(3).await.contains(&"s2".to_string()));
    assert!(ring.new_read(4).await.contains(&"g3".to_string()));
    assert!(!ring.new_read(3).await.contains(&"g3".to_string()));
    assert_pending_is_the_one_segment_read(&ring.client, "after the upgrade").await;

    // Rule 23: segment 3's truncate holds segment 4, whose tables 0.4.0
    // never recorded.
    let claimable: Vec<i64> = trellis::staging::apply::claimable_segments(&ring.client)
        .await
        .expect("claimable")
        .into_iter()
        .map(|s| s.seg_seq)
        .collect();
    assert_eq!(claimable, vec![3]);

    // Slot 1 holds `s2`, which segment 3 hasn't applied: it stays.
    retire::retire_drained_segments(&mut ring.client)
        .await
        .expect("retire");
    assert_eq!(rows_in(&ring.client, 1).await, 2, "slot 1 keeps k2a and s2");
    assert_eq!(ring_slots(&ring.client).await[1].0, "retiring");

    ring.new_drain(3).await;
    ring.new_drain(4).await;
    // Segment 4's slot holds `s4`, which segment 5 will read: it stays.
    retire::retire_drained_segments(&mut ring.client)
        .await
        .expect("retire");
    let slots = ring_slots(&ring.client).await;
    assert_eq!(slots[1].0, "free", "slot 1 retires once segment 3 drained");
    assert_eq!(slots[3].0, "retiring", "slot 3 waits for segment 5");
    assert!(rows_in(&ring.client, 3).await > 0);

    // This build runs the ring round twice.
    for round in 0..8 {
        ring.write(&format!("n{round}")).await;
        let sealed = new_seal(&mut ring.client).await;
        assert_eq!(
            ring.new_read(sealed).await,
            ring.old_read(sealed).await,
            "batch {sealed}"
        );
        ring.new_drain(sealed).await;
        retire::retire_drained_segments(&mut ring.client)
            .await
            .expect("retire");
        assert_pending_is_the_one_segment_read(&ring.client, &format!("round {round}")).await;
    }
    ring.assert_each_key_applied_once();
}

/// A seal 0.4.0 cut between its phases: the flip committed, the mirror
/// still on the sealed slot, and writers still landing there across the
/// upgrade. The slot table leaves that slot without a `rot_xid`; this
/// build's recovery publishes the fence, sized over the both-slots window
/// with its own slot read whole, which holds the predecessor's phase-gap row
/// (#2193 section F `boundary_sized`), and records the bump as `rot_xid`
/// below it. The slot retires only after the batch drains.
#[tokio::test]
async fn a_seal_cut_between_its_phases_is_completed_and_sized_by_the_new_build() {
    let cluster = TestCluster::start();
    let (db, mut ring) = OldRing::create(&cluster).await;
    let mut writer = connect_raw(db.dsn()).await;

    ring.write("k1a").await;
    assert_eq!(ring.phase1().await, 1);
    ring.mirror_set(1).await;
    // Segment 1's phase gap: in slot 1 and visible in segment 1's fence, so
    // only segment 2's tagged window, its own slot read whole, holds it.
    ring.write("g1").await;
    ring.fence(1).await;
    ring.write("k2a").await;
    assert_eq!(ring.phase1().await, 2, "phase 1 only");
    ring.write("k2-after-flip").await;
    let open = writer.transaction().await.expect("begin");
    let open_slot = resolve(&open).await;
    assert_eq!(open_slot, 1, "the mirror still names the sealed slot");

    trellis::migrate::migrate(&config(db.dsn(), NEW))
        .await
        .expect("this build's migrate");
    assert_eq!(
        ring_slots(&ring.client).await,
        vec![
            retiring(Some(fence_xmax(&ring.client, 1).await)),
            retiring(None),
            state("active"),
            state("free"),
        ],
        "an unfenced owner leaves its slot without a rot_xid"
    );

    insert(&open, open_slot, "k2-open", "recompute").await;
    ring.write("k2-late").await;
    let recovered = seal::recover_stuck_seals(
        &ring.client,
        &SealConfig {
            age_gate: Duration::ZERO,
        },
        "wake",
    )
    .await
    .expect("recovery");
    assert_eq!(recovered, vec![2]);
    open.commit().await.expect("commit");
    ring.written.push("k2-open".into());

    let (rot, xmax): (String, String) = {
        let row = ring
            .client
            .query_one(
                "select (select rot_xid::text from ring_slots where slot = 1), \
                        pg_snapshot_xmax(fence_snapshot)::text from segments where seg_seq = 2",
                &[],
            )
            .await
            .expect("rot_xid and fence");
        (row.get(0), row.get(1))
    };
    assert!(
        rot.parse::<u64>().unwrap() < xmax.parse::<u64>().unwrap(),
        "rot_xid {rot} is the bump, below the fence's xmax {xmax}"
    );
    let row_count: i64 = ring
        .client
        .query_one("select row_count from segments where seg_seq = 2", &[])
        .await
        .expect("row_count")
        .get(0);
    let read = ring.new_read(2).await;
    assert_eq!(read, ring.old_read(2).await);
    assert!(read.contains(&"g1".to_string()), "segment 1's phase gap");
    assert_eq!(row_count, read.len() as i64, "sized over the window");
    // `k2-open` is in flight at the recovered fence: segment 3 reads it.
    assert!(!read.contains(&"k2-open".to_string()));
    assert_pending_is_the_one_segment_read(&ring.client, "after recovery").await;

    ring.new_drain(1).await;
    retire::retire_drained_segments(&mut ring.client)
        .await
        .expect("retire");
    assert_eq!(
        ring_slots(&ring.client).await[1].0,
        "retiring",
        "segment 2 undrained"
    );
    ring.new_drain(2).await;
    for round in 0..6 {
        ring.write(&format!("n{round}")).await;
        let sealed = new_seal(&mut ring.client).await;
        assert_eq!(ring.new_read(sealed).await, ring.old_read(sealed).await);
        ring.new_drain(sealed).await;
        retire::retire_drained_segments(&mut ring.client)
            .await
            .expect("retire");
    }
    ring.assert_each_key_applied_once();
}

/// A batch that won't drain, taken over with the ring full and a dump in
/// progress (a Repeatable Read transaction holding every slot's
/// `ACCESS SHARE` and an old `xmin`). The upgrade doesn't wait on either.
/// This build's seal finds no free slot (`RingFull`) and its retire frees
/// nothing while the stuck batch holds the drained prefix: every slot keeps
/// its rows. Once the batch drains, retire still skips the slots the dump
/// holds; once the dump ends, the ring runs on and every key is applied
/// exactly once.
#[tokio::test]
async fn a_stuck_batch_and_a_dump_hold_the_ring_across_the_upgrade() {
    let cluster = TestCluster::start();
    let (db, mut ring) = OldRing::create(&cluster).await;
    let mut dump = connect_raw(db.dsn()).await;

    for seg_seq in 1..=3 {
        ring.write(&format!("k{seg_seq}a")).await;
        ring.write(&format!("k{seg_seq}b")).await;
        assert_eq!(ring.seal().await, seg_seq);
    }
    ring.write("k4a").await;
    ring.client
        .execute(
            "update segments set state = 'draining' where seg_seq = 1",
            &[],
        )
        .await
        .expect("segment 1 claimed, never finished");
    ring.old_drain(2).await;
    ring.old_drain(3).await;
    assert!(
        ring.old_retire().await.is_empty(),
        "segment 1 holds 0.4.0's retire"
    );

    let dump_txn = dump
        .build_transaction()
        .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
        .start()
        .await
        .expect("begin the dump");
    dump_txn
        .batch_execute(
            "select count(*) from seg_0; select count(*) from seg_1; \
             select count(*) from seg_2; select count(*) from seg_3",
        )
        .await
        .expect("the dump reads the ring");

    trellis::migrate::migrate(&config(db.dsn(), NEW))
        .await
        .expect("this build's migrate, beside the dump");

    match seal::seal_phase1(&mut ring.client).await {
        Err(StagingError::RingFull { ring_slot: 0 }) => {}
        other => panic!("expected RingFull on slot 0, got {other:?}"),
    }
    assert!(
        retire::retire_drained_segments(&mut ring.client)
            .await
            .expect("retire")
            .is_empty(),
        "nothing retires behind the stuck batch"
    );
    for slot in 0..4 {
        assert!(
            rows_in(&ring.client, slot).await > 0,
            "slot {slot} keeps its rows"
        );
    }
    ring.write("k4b").await;

    ring.new_drain(1).await;
    assert!(
        retire::retire_drained_segments(&mut ring.client)
            .await
            .expect("retire")
            .is_empty(),
        "the dump's lock skips every slot"
    );
    dump_txn.commit().await.expect("the dump ends");
    let retired = retire::retire_drained_segments(&mut ring.client)
        .await
        .expect("retire");
    assert!(
        retired.contains(&0),
        "slot 0 retires once the dump ends: {retired:?}"
    );

    for round in 0..6 {
        let sealed = new_seal(&mut ring.client).await;
        assert_eq!(ring.new_read(sealed).await, ring.old_read(sealed).await);
        ring.new_drain(sealed).await;
        retire::retire_drained_segments(&mut ring.client)
            .await
            .expect("retire");
        ring.write(&format!("n{round}")).await;
    }
    let last = new_seal(&mut ring.client).await;
    ring.new_drain(last).await;
    ring.assert_each_key_applied_once();
}
