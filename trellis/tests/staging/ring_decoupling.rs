//! The seal and rotation, decoupled
//! (docs/staging-and-claiming/03-sealing-and-the-fence.md): a seal records a
//! fence and needs no free slot, rotation runs only when the next slot is
//! free, and neither waits on the other or on a writer. The idle rule
//! decides when the maintenance tick seals.
//!
//! Each writer here does what a production ring writer does: takes its xid,
//! reads its slot from `ring_slot_mirror`, then inserts. Every interleaving
//! is forced by the order of statements on held sessions; nothing sleeps.

use testkit::{TestCluster, TestDatabase, connect_raw};
use tokio_postgres::{Client, GenericClient};
use trellis::staging::{Rotation, retire, seal};

use crate::support::pipeline::leave_unfenced;

/// Drains batch `seg_seq` as a drain would: reads the keys its window
/// claims, then marks it drained. Returns the keys.
async fn drain(client: &impl GenericClient, seg_seq: i64) -> Vec<String> {
    let keys = seal::fenced_keys(client, seg_seq)
        .await
        .expect("the batch's window");
    client
        .execute(
            "update segments set state = 'drained' where seg_seq = $1",
            &[&seg_seq],
        )
        .await
        .expect("mark drained");
    keys
}

async fn retire_pass(client: &mut Client) -> Vec<i16> {
    retire::retire_drained_segments(client)
        .await
        .expect("retire")
}

/// What every ring writer does before it inserts: takes its xid, then reads
/// the mirror. Returns its xid and the slot it read.
async fn read_mirror(writer: &impl GenericClient) -> (u64, i16) {
    let row = writer
        .query_one(
            "select pg_current_xact_id()::text, pg_sequence_last_value('ring_slot_mirror')",
            &[],
        )
        .await
        .expect("take an xid and read the mirror");
    let xid: String = row.get(0);
    (xid.parse().expect("an xid8"), row.get::<_, i64>(1) as i16)
}

async fn write_ring(writer: &impl GenericClient, slot: i16, key: &str) {
    writer
        .execute(
            &format!(
                "insert into seg_{slot} (src_table, key, op, hop_gen) \
                 values ('orders', $1, 'recompute', 0)"
            ),
            &[&key],
        )
        .await
        .expect("the writer's ring row");
}

/// A committed ring write, as one autocommit writer makes it.
async fn write_committed(client: &mut Client, key: &str) {
    let txn = client.transaction().await.expect("begin");
    let (_, slot) = read_mirror(&txn).await;
    write_ring(&txn, slot, key).await;
    txn.commit().await.expect("commit");
}

async fn mirror(client: &Client) -> i16 {
    client
        .query_one("select pg_sequence_last_value('ring_slot_mirror')", &[])
        .await
        .expect("the mirror")
        .get::<_, i64>(0) as i16
}

async fn newest_fence_xmax(client: &Client) -> u64 {
    let xmax: String = client
        .query_one(
            "select pg_snapshot_xmax(fence_snapshot)::text from segments \
             where fence_snapshot is not null order by seg_seq desc limit 1",
            &[],
        )
        .await
        .expect("the newest fence")
        .get(0);
    xmax.parse().expect("an xid8")
}

fn times(batches: &[Vec<String>], key: &str) -> usize {
    batches.iter().flatten().filter(|k| *k == key).count()
}

async fn sealer(db: &TestDatabase) -> Client {
    connect_raw(db.dsn()).await
}

/// The idle rule's seal step, which must seal.
async fn seal_due(client: &mut Client) -> i64 {
    seal::seal_if_due(client, "wake")
        .await
        .expect("seal_if_due")
        .expect("a seal is due")
        .sealed_seg_seq
}

async fn nothing_due(client: &mut Client, why: &str) {
    let sealed = seal::seal_if_due(client, "wake")
        .await
        .expect("seal_if_due");
    assert!(sealed.is_none(), "{why}: sealed {sealed:?}");
}

/// A ring writer held open across a full wrap holds no seal. It holds its
/// slot, so rotation stops when the ring comes round to it (`Deferred`),
/// and the active slot grows; seals go on throughout, each batch taking
/// what committed. Once the writer commits, the idle rule seals its row,
/// read from the slot it read the mirror on; once that batch drains, the
/// slot retires and rotation resumes. Every key is applied exactly once.
#[tokio::test]
async fn a_ring_writer_open_across_a_full_wrap_holds_no_seal_and_the_ring_recovers() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut c = sealer(&db).await;
    let mut writer = connect_raw(db.dsn()).await;
    let mut other = connect_raw(db.dsn()).await;

    let open = writer.transaction().await.expect("begin");
    let (_, slot) = read_mirror(&open).await;
    assert_eq!(slot, 0);
    write_ring(&open, slot, "open").await;

    let mut batches = Vec::new();
    let mut rotations = Vec::new();
    for round in 0..6 {
        write_committed(&mut other, &format!("k{round}")).await;
        rotations.push(seal::rotate(&mut c).await.expect("rotate"));
        let sealed = seal_due(&mut c).await;
        batches.push(drain(&c, sealed).await);
        retire_pass(&mut c).await;
    }
    assert_eq!(
        &rotations[..3],
        &[
            Rotation::Rotated { from: 0, to: 1 },
            Rotation::Rotated { from: 1, to: 2 },
            Rotation::Rotated { from: 2, to: 3 },
        ],
    );
    assert!(
        rotations[3..]
            .iter()
            .all(|r| *r == Rotation::Deferred { ring_slot: 0 }),
        "the open writer holds slot 0: {rotations:?}"
    );
    assert_eq!(mirror(&c).await, 3, "writers stay on the active slot");
    nothing_due(&mut c, "every committed row is fenced").await;

    write_ring(&open, slot, "open-late").await;
    open.commit().await.expect("commit the writer");
    let sealed = seal_due(&mut c).await;
    batches.push(drain(&c, sealed).await);
    assert!(
        batches.last().unwrap().contains(&"open".to_string()),
        "the batch after the commit reads slot 0"
    );
    assert!(retire_pass(&mut c).await.contains(&0), "slot 0 retires");
    assert_eq!(
        seal::rotate(&mut c).await.expect("rotate"),
        Rotation::Rotated { from: 3, to: 0 }
    );
    for key in ["open", "open-late", "k0", "k1", "k2", "k3", "k4", "k5"] {
        assert_eq!(times(&batches, key), 1, "{key}: {batches:?}");
    }
}

/// A transaction open across a seal holds no later seal: two more seal
/// while it is open, and the one after its commit takes its rows.
#[tokio::test]
async fn a_transaction_open_across_a_seal_holds_no_later_seal() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut c = sealer(&db).await;
    let mut writer = connect_raw(db.dsn()).await;
    let mut other = connect_raw(db.dsn()).await;

    let open = writer.transaction().await.expect("begin");
    let (_, slot) = read_mirror(&open).await;
    write_ring(&open, slot, "straddler").await;
    let mut batches = Vec::new();
    for key in ["a", "b", "c"] {
        write_committed(&mut other, key).await;
        let sealed = seal::seal(&mut c, "wake")
            .await
            .expect("seal")
            .sealed_seg_seq;
        batches.push(drain(&c, sealed).await);
    }
    open.commit().await.expect("commit");
    let sealed = seal_due(&mut c).await;
    batches.push(drain(&c, sealed).await);
    assert_eq!(batches.last().unwrap(), &vec!["straddler".to_string()]);
    for key in ["a", "b", "c", "straddler"] {
        assert_eq!(times(&batches, key), 1, "{key}: {batches:?}");
    }
}

/// A writer open across three seals and three rotations writes a row in
/// each slot it reads from the mirror, so its rows lie in three slots, each
/// drawn before a later writer's that a fence shows. It is in every fence's
/// in-progress list until it commits, so no batch takes a row of it before
/// then, and retire frees none of its slots. Once it commits, on a quiet
/// ring, the idle rule seals, and that one batch holds all three rows,
/// exactly once.
#[tokio::test]
async fn a_writer_open_across_three_seals_and_rotations_is_one_batch() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut c = sealer(&db).await;
    let mut writer = connect_raw(db.dsn()).await;
    let mut other = connect_raw(db.dsn()).await;

    let open = writer.transaction().await.expect("begin");
    let mut batches = Vec::new();
    for round in 0..3_i16 {
        let (_, slot) = read_mirror(&open).await;
        assert_eq!(slot, round);
        write_ring(&open, slot, &format!("open{round}")).await;
        write_committed(&mut other, &format!("k{round}")).await;
        assert_eq!(
            seal::rotate(&mut c).await.expect("rotate"),
            Rotation::Rotated {
                from: round,
                to: round + 1
            }
        );
        let sealed = seal_due(&mut c).await;
        batches.push(drain(&c, sealed).await);
        assert!(
            retire_pass(&mut c).await.is_empty(),
            "round {round}: the open writer holds every slot it read"
        );
    }
    nothing_due(&mut c, "the writer is still open").await;
    open.commit().await.expect("commit the writer");

    let sealed = seal_due(&mut c).await;
    let last = drain(&c, sealed).await;
    let mut held = last.clone();
    held.sort();
    assert_eq!(held, ["open0", "open1", "open2"]);
    batches.push(last);
    for key in ["open0", "open1", "open2", "k0", "k1", "k2"] {
        assert_eq!(times(&batches, key), 1, "{key}: {batches:?}");
    }
    assert_eq!(retire_pass(&mut c).await, vec![0, 1, 2]);
}

/// A `TRUNCATE` writer frozen across a rotation: it takes its xid and reads
/// slot 0 from the mirror, then stops while a rotation moves writers to
/// slot 1 and a seal fences a batch it isn't in. Retire keeps slot 0 for
/// it. It then writes its `truncate` row into slot 0 and commits on a quiet
/// ring: the idle rule seals, and that batch carries the barrier
/// (`has_truncate`, its table in `truncated_tables`, one bucket), though its
/// only row is in a slot no longer active, through the window's straddler
/// half.
#[tokio::test]
async fn a_truncate_writer_frozen_across_a_rotation_raises_the_barrier() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut c = sealer(&db).await;
    let mut writer = connect_raw(db.dsn()).await;
    let mut other = connect_raw(db.dsn()).await;

    let frozen = writer.transaction().await.expect("begin");
    let (_, slot) = read_mirror(&frozen).await;
    assert_eq!(slot, 0);
    write_committed(&mut other, "before").await;
    assert_eq!(
        seal::rotate(&mut c).await.expect("rotate"),
        Rotation::Rotated { from: 0, to: 1 }
    );
    let first = seal_due(&mut c).await;
    assert_eq!(drain(&c, first).await, vec!["before".to_string()]);
    assert!(
        retire_pass(&mut c).await.is_empty(),
        "the frozen writer holds slot 0"
    );

    frozen
        .execute(
            &format!(
                "insert into seg_{slot} (src_table, key, op, hop_gen) \
                 values ('orders', '', 'truncate', 0)"
            ),
            &[],
        )
        .await
        .expect("the truncate's ring row");
    frozen.commit().await.expect("commit the truncate");
    let second = seal_due(&mut c).await;
    let row = c
        .query_one(
            "select has_truncate, truncated_tables, bucket_count from segments \
             where seg_seq = $1",
            &[&second],
        )
        .await
        .expect("the batch's sizing");
    let (has_truncate, truncated, buckets): (bool, Vec<String>, i16) =
        (row.get(0), row.get(1), row.get(2));
    assert!(has_truncate, "the batch raises the barrier");
    assert_eq!(truncated, ["orders"]);
    assert_eq!(buckets, 1);
    assert_eq!(drain(&c, second).await, vec![String::new()]);
    assert_eq!(retire_pass(&mut c).await, vec![0]);
}

/// The idle rule: a tick with nothing new adds no fence; an open writer's
/// rows make nothing due, and its commit does; so does a committed write.
#[tokio::test]
async fn the_idle_rule_seals_only_for_a_committed_row_in_no_fence() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut c = sealer(&db).await;
    let mut writer = connect_raw(db.dsn()).await;

    nothing_due(&mut c, "an empty ring").await;
    write_committed(&mut writer, "a").await;
    let first = seal_due(&mut c).await;
    nothing_due(&mut c, "nothing new since the seal").await;

    let open = writer.transaction().await.expect("begin");
    let (_, slot) = read_mirror(&open).await;
    write_ring(&open, slot, "b").await;
    nothing_due(&mut c, "the row isn't committed").await;
    open.commit().await.expect("commit");
    let second = seal_due(&mut c).await;
    assert_eq!(second, first + 1);
    assert_eq!(drain(&c, second).await, vec!["b".to_string()]);
    nothing_due(&mut c, "nothing new since the seal").await;
}

/// The `xmax` trap: a writer whose xid is assigned before a seal, but above
/// every xid that had finished when the seal's snapshot was taken, is past
/// that fence's `xmax` rather than in its in-progress list. Once it
/// commits, the idle rule's `row_txid >= xmax(S_N)` arm finds its row.
#[tokio::test]
async fn a_writer_past_the_fences_xmax_makes_a_seal_due_once_it_commits() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut c = sealer(&db).await;
    let mut writer = connect_raw(db.dsn()).await;

    // A server process can finish a later xid between the writer's and the
    // seal's snapshot, which puts the writer in the in-progress list
    // instead; another attempt then sets the trap.
    for _ in 0..20 {
        let open = writer.transaction().await.expect("begin");
        let (xid, slot) = read_mirror(&open).await;
        seal::seal(&mut c, "wake").await.expect("seal");
        if xid < newest_fence_xmax(&c).await {
            open.rollback().await.expect("rollback");
            continue;
        }
        write_ring(&open, slot, "trap").await;
        nothing_due(&mut c, "the trap writer is still open").await;
        open.commit().await.expect("commit");
        let sealed = seal_due(&mut c).await;
        assert_eq!(drain(&c, sealed).await, vec!["trap".to_string()]);
        return;
    }
    panic!("no attempt put the writer past the fence's xmax");
}

/// #2193 section F `idle_untagged` (rule 17): while the active row is
/// tagged, any row in its own slot makes a seal due. An older release's
/// phase gap leaves a row in the active batch's slot that the newest fence
/// already shows: the batch below skipped the slot, and the active batch
/// reads it whole. Without the tagged arm no seal comes, and the row is
/// never applied.
#[tokio::test]
async fn idle_untagged() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut c = sealer(&db).await;
    let mut writer = connect_raw(db.dsn()).await;

    // An older release's seal of batch 1 (genesis, tagged slot 0), cut
    // after its mirror set: batch 2 owns slot 1, writers write there, and
    // batch 1's fence is not yet taken.
    seal::rotate(&mut c).await.expect("rotate");
    let one = leave_unfenced(&c).await;
    c.execute(
        "update segments set ring_slot = 1 where seg_seq = $1",
        &[&(one + 1)],
    )
    .await
    .expect("tag batch 2");
    write_committed(&mut writer, "gap").await;
    assert_eq!(
        seal::seal(&mut c, "wake")
            .await
            .expect("complete batch 1")
            .sealed_seg_seq,
        one
    );
    assert!(drain(&c, one).await.is_empty(), "batch 1 skips slot 1");

    let two = seal_due(&mut c).await;
    assert_eq!(two, one + 1);
    assert_eq!(drain(&c, two).await, vec!["gap".to_string()]);
    nothing_due(&mut c, "batch 3 is untagged and nothing is new").await;
}

/// Rotation's due test: the active slot must hold a row and have been
/// active for `RING_ROTATE_AGE`; with the next slot not free it is
/// deferred, and a seal still goes through.
#[tokio::test]
async fn rotation_waits_for_a_row_and_its_age_and_defers_on_a_slot_not_free() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut c = sealer(&db).await;
    let mut writer = connect_raw(db.dsn()).await;
    let age = async |c: &Client, slot: i16| {
        c.execute(
            "update ring_slots set rotated_at = now() - interval '1 hour' where slot = $1",
            &[&slot],
        )
        .await
        .expect("age the slot");
    };
    let due = async |c: &mut Client| seal::rotate_if_due(c).await.expect("rotate_if_due");

    age(&c, 0).await;
    assert_eq!(due(&mut c).await, Rotation::NotDue, "slot 0 is empty");
    write_committed(&mut writer, "a").await;
    assert_eq!(due(&mut c).await, Rotation::Rotated { from: 0, to: 1 });
    write_committed(&mut writer, "b").await;
    assert_eq!(due(&mut c).await, Rotation::NotDue, "slot 1 is too young");

    for slot in 1..3 {
        age(&c, slot).await;
        write_committed(&mut writer, "c").await;
        assert_eq!(
            due(&mut c).await,
            Rotation::Rotated {
                from: slot,
                to: slot + 1
            }
        );
    }
    age(&c, 3).await;
    write_committed(&mut writer, "d").await;
    assert_eq!(
        due(&mut c).await,
        Rotation::Deferred { ring_slot: 0 },
        "slot 0's row is in no drained batch"
    );
    seal_due(&mut c).await;
}
