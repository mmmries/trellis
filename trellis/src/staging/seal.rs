//! Sealing: turning the append stream into immutable batches
//! (docs/staging-and-claiming/03-sealing-and-the-fence.md). In file order:
//! the two-phase seal ([`seal_phase1`], [`seal_phase2`]) with its guards,
//! seal-on-demand ([`seal_if_active_nonempty`]), age-gated crash recovery
//! ([`recover_stuck_seals`]), and the fence window ([`fenced_window`]).
//!
//! Transaction ids are the `pg_snapshot`/`xid8` family throughout
//! (`pg_current_xact_id()`, `pg_current_snapshot()`,
//! `pg_visible_in_snapshot`), matching `row_txid`'s and `fence_snapshot`'s
//! column types, not the legacy `txid_*` family. tokio-postgres has no
//! `FromSql`/`ToSql` for `xid8`/`pg_snapshot`, so every value crosses the
//! wire as text (`::text` out, `::text::xid8`/`::text::pg_snapshot` back
//! in).

use std::time::Duration;

use tokio_postgres::types::{ToSql, Type};
use tokio_postgres::{Client, GenericClient, Transaction};

use super::append::{self, RING_SIZE, ring_table_name};
use super::claim::SEG_BUCKETS;
use super::error::StagingError;
use super::state::SegmentState;
use crate::capture::partitions;
use crate::pool::quote_literal;

/// [`STAMP_SQL`]'s text, for `concat!` into a constant statement.
macro_rules! stamp_sql {
    () => {
        "(coalesce((select max(seg_seq) from segments), 0) + 1)"
    };
}
pub(crate) use stamp_sql;

/// An absolute write's stamp (ADR-0002 R5): one past the newest segment, as
/// a SQL expression. It must run in the statement that takes the write's
/// snapshot, so that the segment is the one that snapshot saw. Every
/// absolute write reads its stamp through it: the 1-1 Re-derive read, the 1-1
/// build chunk, and the group basis's recompute, build and extremes.
///
/// The `+ 1` covers a change committed between a fence's capture and its
/// seal's commit: it is in the next batch, while a snapshot taken in that
/// gap sees the fenced segment as the newest. The GC tests a stamp with `<=`
/// against the contiguous drained prefix, so a larger stamp only keeps a
/// tombstone or zero group one batch longer.
pub(crate) const STAMP_SQL: &str = stamp_sql!();

/// The age gate on crash recovery
/// (docs/staging-and-claiming/03-sealing-and-the-fence.md#crash-recovery-the-one-window-that-wedges):
/// a `sealed` segment with `seal_step1` set and no `fence_snapshot` is only
/// recovered once it's been stuck for at least this long, so recovery can
/// never stomp a healthy in-flight seal's sub-millisecond phase gap.
#[derive(Debug, Clone)]
pub struct SealConfig {
    pub age_gate: Duration,
}

impl Default for SealConfig {
    fn default() -> Self {
        Self {
            age_gate: Duration::from_secs(10),
        }
    }
}

/// What one successful seal did: which batch it closed and which segment is
/// now active in its place.
#[derive(Debug, Clone, Copy)]
pub struct SealOutcome {
    pub sealed_seg_seq: i64,
    /// Which ring slot the sealed segment held. Read only by tests, so it
    /// rides the `internals` feature (ADR-0012).
    #[cfg(any(test, feature = "internals"))]
    pub sealed_ring_slot: i16,
    /// Which ring slot the newly-active segment took. Read only by tests, so
    /// it rides the `internals` feature (ADR-0012).
    #[cfg(any(test, feature = "internals"))]
    pub next_ring_slot: i16,
}

/// Fetches the active segment's `(seg_seq, ring_slot)` from the pointer
/// table with the row locked `FOR UPDATE`: phase 1's first statement.
///
/// This reads `segment_pointer`, not the `ring_slot_mirror` sequence ring
/// writers read ([`append::active_ring_slot`]), on purpose: the table is the
/// registry's authority for `active_seq`. The two disagree between phase 1's
/// commit and phase 2's mirror set, which the fence argument in
/// [`seal_phase2`] depends on.
///
/// The pointer comes before every `segments` row phase 1 writes, as in a
/// restore's response (`capture::restore::respond`), which holds the
/// pointer while it deletes every segment row; a seal that held the active
/// row while it waited for the pointer would deadlock with it. It also
/// serializes two sealers.
async fn active_pointer(client: &impl GenericClient) -> Result<(i64, i16), StagingError> {
    let row = client
        .query_typed_one(
            "select active_seq, ring_slot from segment_pointer for update",
            &[],
        )
        .await?;
    Ok((row.get(0), row.get(1)))
}

/// [`active_pointer`] and whether the active ring slot holds a row, as one
/// statement: this is what the staging worker asks every tick, and two
/// autocommit statements cost two transactions on an idle database.
/// The `case` evaluates only the active slot's `exists` (each arm is an
/// initplan, run on first use), though planning takes `AccessShareLock` on
/// every ring table for the statement's duration. A slot outside the ring
/// fails as [`ring_table_name`] does, rather than reading as empty.
async fn active_pointer_and_nonempty(
    client: &impl GenericClient,
) -> Result<(i64, bool), StagingError> {
    let mut sql = String::from("select active_seq, ring_slot, case ring_slot");
    for slot in 0..RING_SIZE {
        let table = ring_table_name(slot)?;
        sql.push_str(&format!(" when {slot} then exists (select 1 from {table})"));
    }
    sql.push_str(" end from segment_pointer");
    let row = client.query_typed_one(&sql, &[]).await?;
    ring_table_name(row.get(1))?;
    Ok((row.get(0), row.get(2)))
}

/// The seal gate
/// (docs/staging-and-claiming/03-sealing-and-the-fence.md#the-two-guards--both-are-backpressure-never-overwrite):
/// `xmin(now) < xmax(predecessor's fence)` means a writer that targeted the
/// predecessor's slot hasn't settled yet. No predecessor row (genesis, or
/// already retired) does **not** hold the gate: there's no `S_k` to wait on.
/// A predecessor row with no captured fence yet (mid-seal, or crashed
/// between its phases) **holds** it: settlement can't be proved against a
/// snapshot that can't be read, and sealing here would let an in-flight
/// writer land in neither batch. Age-gated recovery, not this check, clears
/// that wedge by publishing `S_k`.
async fn seal_gate_blocked(
    txn: &Transaction<'_>,
    predecessor_seg_seq: i64,
) -> Result<bool, StagingError> {
    let Some(row) = txn
        .query_opt(
            "select fence_snapshot::text from segments where seg_seq = $1",
            &[&predecessor_seg_seq],
        )
        .await?
    else {
        return Ok(false);
    };

    let fence: Option<String> = row.get(0);
    let Some(fence) = fence else {
        return Ok(true);
    };

    let blocked: bool = txn
        .query_one(
            "select pg_snapshot_xmin(pg_current_snapshot()) < pg_snapshot_xmax($1::text::pg_snapshot)",
            &[&fence],
        )
        .await?
        .get(0);
    Ok(blocked)
}

/// Phase 1 of the two-phase seal: one transaction. Checks both guards,
/// stamps `seal_step1`, rotates the slots (the sealed slot `retiring`, the
/// next `active`), allocates the next active segment, and flips the pointer
/// last. Does **not** capture the
/// fence — that's [`seal_phase2`], deliberately a separate transaction (the
/// `xmax` trap: capturing `S_k` before this commits can miss the highest
/// live xid at commit time).
///
/// Nor does it size the batch. `bucket_count`, `has_truncate` and
/// `row_count` keep their column defaults here and are decided by
/// [`seal_phase2`] over the fenced window: a writer that
/// resolved this slot before the flip can still commit into it after this
/// transaction does, so the slot's contents at the flip are not the batch.
///
/// Returns [`StagingError::RingFull`] or [`StagingError::SealGateBlocked`]
/// from the guards, or [`StagingError::Raced`] if another worker's flip won
/// first — all three are for the caller to retry/back off on, not to
/// surface as failures.
pub async fn seal_phase1(client: &mut Client) -> Result<SealOutcome, StagingError> {
    let txn = crate::fence::begin(client).await?;

    let (active_seq, ring_slot) = active_pointer(&*txn).await?;
    let next_ring_slot = (ring_slot + 1) % RING_SIZE;
    let next_seg_seq = active_seq + 1;

    if !append::ring_slot_is_free(&*txn, next_ring_slot).await? {
        return Err(StagingError::RingFull {
            ring_slot: next_ring_slot,
        });
    }

    let predecessor_seg_seq = active_seq - 1;
    if predecessor_seg_seq > 0 && seal_gate_blocked(&txn, predecessor_seg_seq).await? {
        return Err(StagingError::SealGateBlocked);
    }

    debug_assert!(SegmentState::Active.can_transition_to(SegmentState::Sealed));
    let sealed = txn
        .query_opt(
            "update segments \
               set state = 'sealed', sealed_at = now(), seal_step1 = pg_current_xact_id() \
             where seg_seq = $1 and state = 'active' \
             returning seg_seq",
            &[&active_seq],
        )
        .await?;
    if sealed.is_none() {
        // Another worker's flip won the race on this row; back off rather
        // than blindly inserting an already-taken seg_seq.
        return Err(StagingError::Raced);
    }

    // The rotation: the sealed slot goes `retiring`, its `rot_xid` left for
    // phase 2, and the next slot `active`. The `state = 'free'` guard is the
    // `RingFull` check again, under the row's lock.
    let activated = txn
        .execute(
            "update ring_slots set state = 'active', rotated_at = null \
             where slot = $1 and state = 'free'",
            &[&next_ring_slot],
        )
        .await?;
    if activated == 0 {
        return Err(StagingError::RingFull {
            ring_slot: next_ring_slot,
        });
    }
    txn.execute(
        "update ring_slots set state = 'retiring', rot_xid = null, rotated_at = now() \
         where slot = $1",
        &[&ring_slot],
    )
    .await?;

    txn.execute(
        "insert into segments (seg_seq, ring_slot, state) values ($1, $2, 'active')",
        &[&next_seg_seq, &next_ring_slot],
    )
    .await?;

    // The next slot's `row_txid` index, if it has none: the slot is free,
    // so empty, and no writer reaches it before the mirror moves to it,
    // after this transaction commits.
    super::ring_index::create_before_flip(&*txn, next_ring_slot).await?;

    // Flip the pointer (locked since the first statement).
    txn.execute(
        "update segment_pointer set active_seq = $1, ring_slot = $2",
        &[&next_seg_seq, &next_ring_slot],
    )
    .await?;

    txn.commit().await?;

    Ok(SealOutcome {
        sealed_seg_seq: active_seq,
        #[cfg(any(test, feature = "internals"))]
        sealed_ring_slot: ring_slot,
        #[cfg(any(test, feature = "internals"))]
        next_ring_slot,
    })
}

/// Phase 2 of the two-phase seal, and also crash recovery's reconstruction
/// step (recovery runs this long after the flip committed): the ring-slot
/// mirror set, then the `xmax`-trap fix (`SELECT pg_current_xact_id()`, in
/// **autocommit**, immediately before the snapshot), then capturing and
/// publishing `fence_snapshot`.
///
/// **The publishing statement also sizes the batch**
/// (docs/staging-and-claiming/03-sealing-and-the-fence.md#the-batch-is-sized-when-its-fence-is-published).
/// It counts the fenced window ([`fenced_window`], over the fence it just
/// captured), and writes `row_count`, `has_truncate` and `bucket_count`
/// alongside `fence_snapshot`:
///
/// - Every row in that window committed before `S_k` was taken, so the count
///   is final. Counting the slot at the flip would miss a straddler that
///   resolved the slot before the flip and committed after it, including one
///   committing a truncate, and would never look at the predecessor's slot,
///   where a straddler still open at `S_{k-1}` lands.
/// - The truncate barrier (`truncate-propagation-spec.md`) needs
///   `has_truncate` on every batch whose window holds a truncate row, and
///   such a batch seals single-bucket so one claimant runs the clear and the
///   same-batch post-truncate writes. A batch over the drain cap pages, but
///   the sentinel sorts first and the bucket's cursor orders the pages, so
///   the clear still lands first.
/// - The barrier is per table: `src_tables` is every `src_table` in the
///   window and `truncated_tables` those with a `truncate` row, so a
///   `node_truncate` marker is no barrier. An empty window records empty
///   sets, never `NULL`, which means every table (a batch an older release
///   sealed).
/// - `bucket_count` comes from the row count and configuration alone, never
///   from the live-worker registry, which would make an immutable,
///   safety-critical partition swing with whoever happened to be registered.
/// - A claim can't read any of the three before the fence exists: the drain
///   checks the fence before it claims, and `next_claimable_segments` skips
///   unfenced segments. One statement publishes all four, so whoever sees the
///   fence sees the final sizing. A raced call publishes nothing, so the
///   winner's fence and sizing always agree.
///
/// **The mirror set comes first**
/// (docs/staging-and-claiming/03-sealing-and-the-fence.md#the-pointer-writers-read-is-a-mirror).
/// Ring writers resolve their slot from `ring_slot_mirror`
/// ([`append::active_ring_slot`]), not from `segment_pointer`, so they keep
/// targeting the sealed slot until this statement moves the mirror to the
/// slot phase 1 activated. A writer takes its xid before it reads the
/// mirror, so every writer that read the old slot did so before this set,
/// hence before the bump below assigned its xid, hence with an xid below
/// `xmax(S_k)`. It is either visible in `S_k` (batch *k* claims it) or in
/// `S_k`'s in-progress list (the seal gate blocks `S_{k+1}` until it
/// settles, and batch *k+1*'s window claims it).
///
/// The same placement covers crash recovery: a sealer that died between
/// phase 1's commit and this set leaves the mirror on the sealed slot, and
/// writers keep landing there until recovery runs this function, every one
/// of them still before the recovery's own bump.
///
/// The set is guarded to the pointer still naming this seal's successor
/// (`active_seq = seg_seq + 1`), with the pointer row locked for the length
/// of the statement. A normal phase 2 always matches: the successor can't
/// seal until this fence is published. The guard is for a phase 2 that
/// stalls past the recovery age gate: recovery publishes `S_k`, the
/// successor seals and moves the mirror on, and the stalled call must not
/// then drag the mirror back to a slot that is already sealed. The row lock
/// orders the check against the successor's flip; a successor flip that
/// commits first makes the re-checked row fail the guard, so nothing is set.
/// A raced call that does match (a recoverer and a normal completion) sets
/// the same value twice, which is harmless.
///
/// **The bump is the sealed slot's `rot_xid`** ([`record_rot_xid`]), the
/// retire bridge: it is assigned after the mirror set, so it is above every
/// writer of the slot, which is what retire's rule asks of it.
///
/// Takes `&Client`, never a `Transaction`, so the xmax fix can't run inside
/// an open transaction: there the `SELECT` wouldn't commit and
/// `latestCompletedXid` wouldn't move, silently reintroducing the trap. The
/// mirror set must also commit before the bump. The mirror set and the
/// publishing statement are writes, so a background process sends each as a
/// fenced transaction of its own (`crate::fence::execute`), committed before
/// the next statement; the bump and the snapshot capture stay autocommit.
///
/// The write is scoped `state = 'sealed' and fence_snapshot is null`, so a
/// raced call (a concurrent recoverer, or a normal completion that beat it)
/// matches zero rows: a benign no-op, not an error.
///
/// `wake_channel` is `pg_notify`'d only when this call publishes the fence,
/// the one transition that makes the segment claimable. The `update` and the
/// `pg_notify` are one statement (a `with` clause feeding the updated row,
/// if any, into `pg_notify`), so the notify can't precede the fact it
/// announces: a NOTIFY reaches another backend only once the statement's
/// implicit transaction commits, and a raced no-op call notifies nobody. An
/// explicit transaction around two statements is not an option, since the
/// bump and the snapshot capture must each commit as their own autocommit
/// statement.
///
/// The same statement queues a `truncated` partition correction
/// (`capture::partitions::Kind::Truncated`) for each node a
/// `node_truncate` marker in the window names (see
/// `capture::sql::NODE_TRUNCATE_OP`), gated on the publishing `update` like
/// the notify, so each marker is read once. It adds none for a node with an
/// unstarted `new_leaf` or `truncated` correction queued, which re-derives
/// the same keys after the truncate anyway. A started one may have walked
/// past the rows the truncate removed, so it gets another.
pub async fn seal_phase2(
    client: &Client,
    seg_seq: i64,
    wake_channel: &str,
) -> Result<(), StagingError> {
    // Planted bug: `rot_xid` assigned before the mirror set. See
    // `crate::plant`.
    #[cfg(any(test, feature = "test-util"))]
    let early = crate::plant::fires(crate::plant::Plant::RotXidBeforeMirrorSet, true);
    #[cfg(not(any(test, feature = "test-util")))]
    let early = false;
    if early {
        let bump: String = client
            .query_one("select pg_current_xact_id()::text", &[])
            .await?
            .get(0);
        record_rot_xid(client, seg_seq, &bump).await?;
    }
    #[cfg(any(test, feature = "test-util"))]
    super::interleave::pause_at(
        client,
        super::interleave::PausePoint::BeforeMirrorSet,
        &seg_seq.to_string(),
    )
    .await?;
    crate::fence::execute(
        client,
        "with successor as materialized ( \
             select ring_slot from segment_pointer \
             where active_seq = $1::bigint + 1 \
             for update \
         ) \
         select setval('ring_slot_mirror', ring_slot, true) from successor",
        &[&seg_seq],
    )
    .await?;
    let bump: String = client
        .query_one("select pg_current_xact_id()::text", &[])
        .await?
        .get(0);
    if !early {
        record_rot_xid(client, seg_seq, &bump).await?;
    }
    let fence: String = client
        .query_one("select pg_current_snapshot()::text", &[])
        .await?
        .get(0);
    let Some(row) = client.query_opt(WINDOW_REGISTRY_SQL, &[&seg_seq]).await? else {
        return Ok(());
    };
    let inputs = window_inputs(seg_seq, &row, fence)?;
    #[cfg(any(test, feature = "test-util"))]
    let columns = planted_sizing_columns(client, &inputs).await?;
    #[cfg(not(any(test, feature = "test-util")))]
    let columns = "op, src_table, new_image".to_string();
    let Window {
        sql: window,
        params,
        pin_plan,
    } = Window::new(&inputs, &columns);
    let sql = publish_sql(&window, params.len() + 1, params.len() + 2);
    let mut param_refs: Vec<&(dyn ToSql + Sync)> =
        params.iter().map(|p| p as &(dyn ToSql + Sync)).collect();
    param_refs.push(&seg_seq);
    param_refs.push(&wake_channel);
    // The statement is its transaction's only one, so a pinned plan
    // (`with_window_plan`) needs no reset.
    let pin = pin_plan.then_some(PIN_PLAN_SQL);
    crate::fence::execute_after(client, pin, &sql, &param_refs).await?;
    Ok(())
}

/// The columns [`seal_phase2`]'s sizing reads from the window: with the
/// `trunc_slot_only` plant armed, a truncate row outside the batch's own
/// slot reads as no truncate when the window holds one.
#[cfg(any(test, feature = "test-util"))]
async fn planted_sizing_columns(
    client: &Client,
    inputs: &WindowInputs,
) -> Result<String, StagingError> {
    use crate::plant::{Plant, fires, visit};
    let columns = "op, src_table, new_image".to_string();
    let Some(own) = inputs.own_slot.filter(|_| visit(Plant::TruncSlotOnly)) else {
        return Ok(columns);
    };
    let elsewhere = format!("op = 'truncate' and tableoid <> 'seg_{own}'::regclass");
    let probe = Window::new(inputs, &format!("({elsewhere}) as elsewhere"));
    let params: Vec<&(dyn ToSql + Sync)> = probe
        .params
        .iter()
        .map(|p| p as &(dyn ToSql + Sync))
        .collect();
    let found: bool = client
        .query_one(
            &format!(
                "select exists (select 1 from ({}) w where elsewhere)",
                probe.sql
            ),
            &params,
        )
        .await?
        .get(0);
    Ok(if fires(Plant::TruncSlotOnly, found) {
        format!("case when {elsewhere} then 'planted' else op end as op, src_table, new_image")
    } else {
        columns
    })
}

/// The retire bridge (rule 7's step 3 on the two-phase ring): records
/// phase 2's bump xid, `bump`, as the `rot_xid` of batch `seg_seq`'s slot,
/// write-once. The bump follows the mirror set, so every writer that landed
/// in the slot has an xid below it.
///
/// Written only while the batch's fence is unpublished. Every publisher
/// records `rot_xid` first, so once the fence exists the slot already has
/// it; and until it exists the successor can't seal, so the slot can't have
/// been truncated and rotated away again. A stalled call that wakes after
/// that therefore writes nothing, rather than an old xid on a later
/// rotation of the same slot.
async fn record_rot_xid(client: &Client, seg_seq: i64, bump: &str) -> Result<(), StagingError> {
    crate::fence::execute(
        client,
        "update ring_slots r set rot_xid = $2::text::xid8 \
         from segments s \
         where s.seg_seq = $1 and s.fence_snapshot is null and r.slot = s.ring_slot \
           and r.state = 'retiring' and r.rot_xid is null",
        &[&seg_seq, &bump],
    )
    .await?;
    Ok(())
}

/// [`seal_phase2`]'s publishing statement over `window`, the batch's fenced
/// read, with the batch's `seg_seq` and the wake channel as parameters
/// `seg_seq_param` and `channel_param`.
///
/// The window is grouped by `src_table` first and the batch's sizing is
/// decided over those few groups: an aggregate with `distinct` over the
/// window's rows sorts them all, which spills to disk on a large batch.
fn publish_sql(window: &str, seg_seq_param: usize, channel_param: usize) -> String {
    let (marker, new_leaf, truncated, truncated_cause) = (
        crate::capture::sql::NODE_TRUNCATE_OP,
        partitions::Kind::NewLeaf.as_str(),
        partitions::Kind::Truncated.as_str(),
        partitions::Cause::Truncated.as_str(),
    );
    let min_rows = super::claim::min_rows_to_split();
    format!(
        "with batch as ({window}), \
         per_table as ( \
             select src_table, count(*) as row_count, \
                    bool_or(op = 'truncate') as truncated, \
                    bool_or(op = 'schema_changed') as schema_changed, \
                    jsonb_agg(jsonb_build_object('src', src_table) || new_image) \
                        filter (where op = '{marker}') as node_truncates \
             from batch group by src_table \
         ), \
         decided as ( \
             select coalesce(sum(row_count), 0)::bigint as row_count, \
                    coalesce(bool_or(truncated), false) as has_truncate, \
                    coalesce(bool_or(schema_changed), false) as has_schema_change, \
                    coalesce(array_agg(src_table order by src_table), '{{}}') as src_tables, \
                    coalesce(array_agg(src_table order by src_table) filter (where truncated), \
                        '{{}}') as truncated_tables \
             from per_table \
         ), \
         published as ( \
             update segments s \
                set fence_snapshot = $1::text::pg_snapshot, \
                    row_count = d.row_count, \
                    has_truncate = d.has_truncate, \
                    has_schema_change = d.has_schema_change, \
                    src_tables = d.src_tables, \
                    truncated_tables = d.truncated_tables, \
                    bucket_count = (case \
                        when d.has_truncate then 1 \
                        when d.row_count >= {min_rows} then {SEG_BUCKETS} \
                        else 1 end)::smallint \
               from decided d \
              where s.seg_seq = ${seg_seq_param} and s.state = 'sealed' \
                and s.fence_snapshot is null \
              returning s.seg_seq \
         ), \
         queued as ( \
             insert into partition_corrections (table_name, kind, node_oid, node_name, cause) \
             select distinct on (t.src, t.oid) t.src, '{truncated}', t.oid, t.node, \
                    '{truncated_cause}' \
             from published, per_table g, \
                  jsonb_to_recordset(g.node_truncates) as t(src text, node text, oid bigint) \
             where not exists ( \
                 select 1 from partition_corrections c \
                 where c.table_name = t.src and c.node_oid = t.oid \
                   and c.kind in ('{new_leaf}', '{truncated}') \
                   and not exists (select 1 from partition_correction_progress p \
                                   where p.correction_id = c.id)) \
             order by t.src, t.oid \
         ) \
         select pg_notify(${channel_param}, '') from published"
    )
}

/// Whether an **empty** active segment must seal anyway, because of what its
/// immediate predecessor (`predecessor_seg_seq`) leaves in its ring slot.
/// Two cases, both answered by asking the slot itself, never by trusting the
/// fence invariant
/// (docs/staging-and-claiming/03-sealing-and-the-fence.md#who-seals-and-when):
///
/// - **The idle seal.** The predecessor is `drained` and its slot still holds
///   any row (`exists (select 1 from seg_N)`, which stops at the first row).
///   The slot retires only once a drained fence is past every writer of it
///   ([`super::retire`]); a writer still open at the predecessor's fence
///   needs the successor's, so without this seal an idle ring can keep its
///   last batch resident and every reader that asks the slot reads it
///   whole. A straggler in the slot needs no separate scan here: the
///   seal's successor read ([`fenced_window`] of the next batch) folds it
///   exactly as the straggler seal does. Self-limiting: the next active
///   segment's predecessor is the empty segment just sealed, whose slot holds
///   a row only if a write landed in it.
/// - **The straggler seal** ([`predecessor_has_unfenced_row`]), for a
///   predecessor that isn't drained yet.
///
/// Returns `false` for a genesis segment and an already-retired predecessor.
async fn empty_active_segment_needs_seal(
    client: &impl GenericClient,
    predecessor_seg_seq: i64,
) -> Result<bool, StagingError> {
    if predecessor_seg_seq <= 0 {
        return Ok(false);
    }
    let Some(row) = client
        .query_opt(
            "select ring_slot, state = 'drained', fence_snapshot::text \
             from segments where seg_seq = $1",
            &[&predecessor_seg_seq],
        )
        .await?
    else {
        return Ok(false);
    };
    let ring_slot: i16 = row.get(0);
    let drained: bool = row.get(1);
    let fence: Option<String> = row.get(2);
    let table = ring_table_name(ring_slot)?;
    if drained {
        // An empty drained slot holds no straggler either, so this one
        // `exists` answers both cases.
        let holds_row: bool = client
            .query_typed_one(&format!("select exists (select 1 from {table})"), &[])
            .await?
            .get(0);
        return Ok(holds_row);
    }
    predecessor_has_unfenced_row(client, table, fence).await
}

/// Whether a not-yet-drained predecessor's ring table (`table`) still holds
/// a row that was never visible in its own published fence, a **phase-gap
/// straggler**
/// (docs/staging-and-claiming/03-sealing-and-the-fence.md#the-phase-gap-straggler):
/// a writer that resolved the pointer as the predecessor but committed into
/// its slot only *after* that segment's fence (`S_k`) was captured. `S_k` is
/// immutable once published, so only the immediate successor's fenced read
/// ([`fenced_window`] of the next batch) can fold the row in, and that read
/// runs only once the successor itself is sealed. Returns `false` for a
/// predecessor with no fence published yet (a stall `recover_stuck_seals`
/// owns).
async fn predecessor_has_unfenced_row(
    client: &impl GenericClient,
    table: &str,
    fence: Option<String>,
) -> Result<bool, StagingError> {
    let Some(fence) = fence else {
        return Ok(false);
    };
    let exists: bool = client
        .query_typed_one(
            &format!(
                "select exists (select 1 from {table} \
                 where not pg_visible_in_snapshot(row_txid, $1::text::pg_snapshot))"
            ),
            &[(&fence, Type::TEXT)],
        )
        .await?
        .get(0);
    Ok(exists)
}

/// Seal-on-demand
/// (docs/staging-and-claiming/03-sealing-and-the-fence.md#who-seals-and-when):
/// seals the active segment if it's non-empty (the busy-loop guard), **or**
/// if it's empty but its immediate predecessor's slot needs a successor read
/// ([`empty_active_segment_needs_seal`]). At most one segment per call.
///
/// A `RingFull` guard is answered with exactly one retirement pass
/// ([`super::retire::retire_drained_segments`]) plus one retry: without it,
/// a ring full of drained-but-not-yet-retired slots wedges every later seal.
/// A `SealGateBlocked` guard is this call having nothing to do yet
/// (`Ok(None)`), never an error: a refused seal is a correct, retryable
/// outcome, not a reason to reconnect the maintenance loop's connection.
///
/// `wake_channel` goes to [`seal_phase2`]; a refused seal never reaches it,
/// so it never notifies.
pub async fn seal_if_active_nonempty(
    client: &mut Client,
    wake_channel: &str,
) -> Result<Option<SealOutcome>, StagingError> {
    let (active_seq, nonempty) = active_pointer_and_nonempty(client).await?;
    if !nonempty && !empty_active_segment_needs_seal(client, active_seq - 1).await? {
        return Ok(None);
    }

    let attempt = match seal_phase1(client).await {
        Ok(outcome) => Ok(outcome),
        Err(StagingError::RingFull { .. }) => {
            super::retire::retire_drained_segments(client).await?;
            seal_phase1(client).await
        }
        Err(other) => Err(other),
    };
    let outcome = match attempt {
        Ok(outcome) => outcome,
        Err(StagingError::SealGateBlocked) => return Ok(None),
        Err(err @ StagingError::RingFull { .. }) => {
            crate::metrics::increment_seal_refused();
            return Err(err);
        }
        Err(other) => return Err(other),
    };
    seal_phase2(client, outcome.sealed_seg_seq, wake_channel).await?;
    Ok(Some(outcome))
}

/// Age-gated crash recovery: finds every segment stuck `state = 'sealed'`
/// with `seal_step1` set, `fence_snapshot` still `NULL`, and sealed longer
/// ago than `age_gate`, and reconstructs its fence via [`seal_phase2`].
/// Returns the recovered `seg_seq`s.
///
/// The age gate is what keeps this from racing every normal seal — without
/// it, recovery would be a second, unsynchronized writer to the
/// soon-to-be-published fence.
///
/// `wake_channel` goes to [`seal_phase2`]: a recovered segment becomes
/// claimable when its fence is published here, as with a normal seal.
pub async fn recover_stuck_seals(
    client: &Client,
    config: &SealConfig,
    wake_channel: &str,
) -> Result<Vec<i64>, StagingError> {
    let age_gate_secs = config.age_gate.as_secs_f64();
    let stuck: Vec<(i64, i16)> = client
        .query_typed(
            "select seg_seq, ring_slot from segments \
             where state = 'sealed' and seal_step1 is not null and fence_snapshot is null \
               and sealed_at < now() - (interval '1 second' * $1)",
            &[(&age_gate_secs, Type::FLOAT8)],
        )
        .await?
        .into_iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();

    for &(seg_seq, _) in &stuck {
        seal_phase2(client, seg_seq, wake_channel).await?;
    }
    recover_rot_xids(client).await?;
    Ok(stuck.into_iter().map(|(seg_seq, _)| seg_seq).collect())
}

/// Rotation recovery (rule 7): gives each `retiring` slot with no `rot_xid`
/// one, by running the rotation's last two steps in order: the mirror set,
/// guarded on the pointer row locked `for update`, then a fresh xid as
/// `rot_xid`, each committed on its own. Every writer that read the slot
/// from the mirror did so before the set, so before the xid was assigned.
/// One transaction can't do both: its row lock would assign its xid before
/// the set.
///
/// A slot whose owner is a seal still between its phases is left to
/// [`seal_phase2`] or its recovery above, which record `rot_xid` before
/// they publish the fence. What remains is a crash this recovery itself
/// left, and any slot a later rotation step leaves without one.
///
/// Both statements are guarded on the pointer not having moved since it was
/// read: a slot can be truncated and rotated away again only after flips,
/// so the slots read are still the rotations the mirror set closes.
async fn recover_rot_xids(client: &Client) -> Result<(), StagingError> {
    let rows = client
        .query(
            "select r.slot, p.active_seq from ring_slots r cross join segment_pointer p \
             where r.state = 'retiring' and r.rot_xid is null \
               and not exists (select 1 from segments s \
                               where s.ring_slot = r.slot and s.state = 'sealed' \
                                 and s.fence_snapshot is null)",
            &[],
        )
        .await?;
    let Some(active_seq) = rows.first().map(|row| row.get::<_, i64>(1)) else {
        return Ok(());
    };
    let slots: Vec<i16> = rows.iter().map(|row| row.get(0)).collect();
    let set = crate::fence::execute(
        client,
        "with p as materialized ( \
             select ring_slot from segment_pointer where active_seq = $1 for update \
         ) \
         select setval('ring_slot_mirror', ring_slot, true) from p",
        &[&active_seq],
    )
    .await?;
    if set == 0 {
        return Ok(());
    }
    crate::fence::execute(
        client,
        "update ring_slots set rot_xid = pg_current_xact_id() \
         where slot = any($1) and state = 'retiring' and rot_xid is null \
           and (select active_seq from segment_pointer) = $2",
        &[&slots, &active_seq],
    )
    .await?;
    Ok(())
}

/// The fence window, the **one** definition of a batch
/// (docs/staging-and-claiming/03-sealing-and-the-fence.md#the-fence): batch
/// `seg_seq` is every ring row, in any slot, visible in its fence `S_k` and
/// not in its predecessor's `S_{k-1}`. A batch whose registry row names a
/// slot (`ring_slot`, the tag of a two-phase seal) reads that slot with no
/// lower filter and skips the slot its successor names
/// (docs/staging-and-claiming/03-sealing-and-the-fence.md#the-scoping-bug-worth-knowing-about).
///
/// `columns` is the caller's projection: `fenced_rows` below projects a
/// physical row identity, [`super::fold::fold`] full columns for
/// aggregation.
///
/// Returns the window as raw SQL text plus its fence parameters in
/// placeholder order (`$1` = this segment's fence, `$2` = the predecessor's,
/// if one applies) — the caller embeds the text (as a CTE or subquery) and
/// binds the returned params first, continuing its own placeholders from
/// `params.len() + 1` — and runs its statement through
/// [`with_window_plan`].
///
/// Fails loud rather than guess admit-all or admit-none: a `sealed` segment
/// with no fence is the crash window (`UnfencedSealedSegment`), and so is a
/// predecessor with none; a predecessor row that is gone while an older row
/// is still live is `MissingPredecessor`. With no older row at all (genesis,
/// a restore) `S_{k-1}` is empty.
pub(crate) async fn fenced_window(
    client: &impl GenericClient,
    seg_seq: i64,
    columns: &str,
) -> Result<Window, StagingError> {
    let row = client.query_one(WINDOW_REGISTRY_SQL, &[&seg_seq]).await?;
    let fence: Option<String> = row.get(1);
    let fence = fence.ok_or(StagingError::UnfencedSealedSegment { seg_seq })?;
    let inputs = window_inputs(seg_seq, &row, fence)?;
    Ok(Window::new(&inputs, columns))
}

/// A rendered window ([`fenced_window`]): its SQL, its fence parameters in
/// placeholder order, and whether a statement reading it pins its plan
/// ([`with_window_plan`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Window {
    pub(crate) sql: String,
    pub(crate) params: Vec<String>,
    pub(crate) pin_plan: bool,
}

impl Window {
    fn new(inputs: &WindowInputs, columns: &str) -> Window {
        let (sql, params) = window_sql(inputs, columns);
        Window {
            sql,
            params,
            pin_plan: pins_plan(inputs),
        }
    }
}

/// Whether a read of the window pins its plan: when it locates rows by an
/// `in` list of `xip(S_{k-1})` literals. Without statistics (the ring is
/// never analyzed on `row_txid`) each literal adds the planner's default
/// equality selectivity, so a long enough list tips every arm to a
/// sequential scan even with the `row_txid` index; where it tips varies by
/// version and slot size (about 30 to 300 literals on a 500k-row slot,
/// Postgres 15 to 18), so any list pins. A bare range plans the index
/// unaided. Without the index the pin changes nothing: a sequential scan is
/// then the arm's only plan.
fn pins_plan(w: &WindowInputs) -> bool {
    w.pred
        .as_ref()
        .is_some_and(|pred| !pred.bounds.xip.is_empty())
}

/// Reads `enable_seqscan`, then turns it off for the rest of the
/// transaction; returns the value it had.
const PIN_PLAN_SQL: &str = "\
    with prior as materialized (select current_setting('enable_seqscan') as v) \
    select v, set_config('enable_seqscan', 'off', true) from prior";

/// Runs `read`, one statement over a window, inside the open transaction
/// `txn`, with the plan pinned when the window asks for it
/// ([`Window::pin_plan`]): `enable_seqscan` is off for that statement and
/// back to its prior value right after, so no other statement of the
/// transaction plans under it. A failed `read` leaves the transaction
/// aborted, so nothing else runs in it before its rollback (or a savepoint's,
/// which reverts the setting too).
///
/// `enable_seqscan` only adds a cost to a sequential scan, so a scan with no
/// other plan (the batch's own slot, a slot without the index, a small
/// catalog table) still runs as one. Every caller's statement reads only the
/// window's slots and small tables, and Trellis sessions run with JIT off,
/// so the added cost moves no other plan.
pub(crate) async fn with_window_plan<T>(
    txn: &impl GenericClient,
    window: &Window,
    read: impl AsyncFnOnce() -> Result<T, StagingError>,
) -> Result<T, StagingError> {
    if !window.pin_plan {
        return read().await;
    }
    let prior: String = txn.query_one(PIN_PLAN_SQL, &[]).await?.get(0);
    let out = read().await?;
    txn.execute("select set_config('enable_seqscan', $1, true)", &[&prior])
        .await?;
    Ok(out)
}

/// The registry rows a window reads, in one statement: batch `$1`'s tag and
/// fence, the newest `seg_seq` below it, its predecessor's fence, and its
/// successor's tag. The newest lower row comes from the primary key, so it
/// tells a missing predecessor from genesis without a scan.
const WINDOW_REGISTRY_SQL: &str = "\
    select k.ring_slot, k.fence_snapshot::text, \
           (select b.seg_seq from segments b where b.seg_seq < k.seg_seq \
            order by b.seg_seq desc limit 1), \
           p.fence_snapshot::text, n.ring_slot \
    from segments k \
    left join segments p on p.seg_seq = k.seg_seq - 1 \
    left join segments n on n.seg_seq = k.seg_seq + 1 \
    where k.seg_seq = $1";

/// [`window_sql`]'s inputs from a [`WINDOW_REGISTRY_SQL`] row, with `fence`
/// as batch `seg_seq`'s `S_k`: read back from `segments` or, in
/// [`seal_phase2`], just captured and not yet published.
fn window_inputs(
    seg_seq: i64,
    row: &tokio_postgres::Row,
    fence: String,
) -> Result<WindowInputs, StagingError> {
    let own_slot: Option<i16> = row.get(0);
    let next_owner_slot: Option<i16> = row.get(4);
    for slot in own_slot.into_iter().chain(next_owner_slot) {
        ring_table_name(slot)?;
    }
    let pred = predecessor_fence(seg_seq, row.get(2), row.get(3))?;
    Ok(WindowInputs {
        own_slot,
        fence: Fence::new(fence),
        pred: pred.map(Fence::new),
        next_owner_slot,
    })
}

/// `S_{k-1}` for batch `seg_seq`, given the newest `seg_seq` below it
/// (`below`) and that row's fence when it is the predecessor. `None` means
/// the empty snapshot: no row below at all.
fn predecessor_fence(
    seg_seq: i64,
    below: Option<i64>,
    fence: Option<String>,
) -> Result<Option<String>, StagingError> {
    match below {
        None => Ok(None),
        Some(below) if below == seg_seq - 1 => fence
            .map(Some)
            .ok_or(StagingError::UnfencedSealedSegment { seg_seq: below }),
        Some(below) => Err(StagingError::MissingPredecessor { seg_seq, below }),
    }
}

/// A fence's `pg_snapshot` text, bound as a parameter, and the bounds
/// parsed from it, inlined as `xid8` literals. Both come from the same text,
/// after the `fence_xid32` plant's rewrite.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Fence {
    text: String,
    bounds: FenceBounds,
}

impl Fence {
    fn new(text: String) -> Self {
        // Planted bug: the fences compared as 32-bit ids. See `crate::plant`.
        #[cfg(any(test, feature = "test-util"))]
        let text = planted_fence(text);
        let bounds = FenceBounds::parse(&text);
        Fence { text, bounds }
    }
}

/// A `pg_snapshot`'s `xmax` and in-progress list, from its text form
/// `xmin:xmax:xip,…`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct FenceBounds {
    xmax: u64,
    xip: Vec<u64>,
}

impl FenceBounds {
    /// # Panics
    ///
    /// On text that isn't a `pg_snapshot`'s. Fences are only ever written as
    /// `pg_current_snapshot()`, and Postgres's text form is fixed.
    fn parse(snapshot: &str) -> FenceBounds {
        let id = |id: &str| -> u64 {
            id.parse()
                .unwrap_or_else(|_| panic!("fence {snapshot:?} is not a pg_snapshot"))
        };
        let mut parts = snapshot.splitn(3, ':');
        let (Some(_xmin), Some(xmax), Some(xip)) = (parts.next(), parts.next(), parts.next())
        else {
            panic!("fence {snapshot:?} is not a pg_snapshot");
        };
        FenceBounds {
            xmax: id(xmax),
            xip: xip.split(',').filter(|x| !x.is_empty()).map(id).collect(),
        }
    }
}

/// Everything [`window_sql`] renders from: the batch's tag (`own_slot`), its
/// fence, its predecessor's (`None`: no row below, the empty snapshot), and
/// its successor's tag.
#[derive(Debug, Clone, PartialEq, Eq)]
struct WindowInputs {
    own_slot: Option<i16>,
    fence: Fence,
    pred: Option<Fence>,
    next_owner_slot: Option<i16>,
}

/// The window's SQL and its parameters (see [`fenced_window`]). Pure, so the
/// generated text is unit-tested.
///
/// Every slot but a tagged batch's own and its successor's is read by
/// `row_txid`: `[xmax(S_{k-1}), xmax(S_k))` or `in xip(S_{k-1})`, as `xid8`
/// literals, then "visible in `S_k`, not in `S_{k-1}`". The literals locate
/// the rows; the visibility tests alone decide membership. One `or`, not two
/// arms, so a slot is read once whether or not it has an index on
/// `row_txid`.
fn window_sql(w: &WindowInputs, columns: &str) -> (String, Vec<String>) {
    let sql = window_sql_spelled(w, columns, "$1::text::pg_snapshot", "$2::text::pg_snapshot");
    let mut params = vec![w.fence.text.clone()];
    params.extend(w.pred.as_ref().map(|pred| pred.text.clone()));
    (sql, params)
}

/// [`window_sql`]'s SQL with `S_k` spelled `s_k` and `S_{k-1}` spelled
/// `s_prev`: parameters, or literals.
fn window_sql_spelled(w: &WindowInputs, columns: &str, s_k: &str, s_prev: &str) -> String {
    let visible = format!("pg_visible_in_snapshot(row_txid, {s_k})");
    let xmax = xid8_literal(w.fence.bounds.xmax);
    // Planted bug: the window without the `xip(S_{k-1})` arm. See
    // `crate::plant`.
    #[cfg(any(test, feature = "test-util"))]
    let without_xip = crate::plant::fires(
        crate::plant::Plant::WindowWithoutXip,
        w.pred
            .as_ref()
            .is_some_and(|pred| !pred.bounds.xip.is_empty()),
    );
    #[cfg(not(any(test, feature = "test-util")))]
    let without_xip = false;
    let mut arms = Vec::new();
    for slot in 0..RING_SIZE {
        let table = format!("seg_{slot}");
        if w.own_slot.is_some() && w.next_owner_slot == Some(slot) {
            continue;
        }
        if w.own_slot == Some(slot) {
            arms.push(format!("select {columns} from {table} where {visible}"));
            continue;
        }
        let located = match &w.pred {
            None => format!("row_txid < {xmax}"),
            Some(pred) => {
                let range = format!(
                    "row_txid >= {} and row_txid < {xmax}",
                    xid8_literal(pred.bounds.xmax)
                );
                if pred.bounds.xip.is_empty() || without_xip {
                    range
                } else {
                    let xip: Vec<String> =
                        pred.bounds.xip.iter().map(|&x| xid8_literal(x)).collect();
                    format!("({range} or row_txid in ({}))", xip.join(", "))
                }
            }
        };
        let unseen = if w.pred.is_some() {
            format!(" and not pg_visible_in_snapshot(row_txid, {s_prev})")
        } else {
            String::new()
        };
        arms.push(format!(
            "select {columns} from {table} where {located} and {visible}{unseen}"
        ));
    }
    arms.join(" union all ")
}

/// Batch `k`'s window (as [`fenced_window`]'s) from registry values read
/// earlier, with every fence inlined as a literal: for a statement sent
/// without parameters, which reads no fence itself. `own_slot` and
/// `next_owner_slot` are the batch's and its successor's tags, `pred` is
/// `S_{k-1}` (`None`: no row below). Rows are `select {columns}`.
pub(crate) fn literal_window_sql(
    own_slot: Option<i16>,
    fence: &str,
    pred: Option<&str>,
    next_owner_slot: Option<i16>,
    columns: &str,
) -> String {
    let w = WindowInputs {
        own_slot,
        fence: Fence::new(fence.to_string()),
        pred: pred.map(|pred| Fence::new(pred.to_string())),
        next_owner_slot,
    };
    let literal = |fence: &Fence| format!("{}::pg_snapshot", quote_literal(&fence.text));
    let s_prev = w.pred.as_ref().map_or(String::new(), literal);
    window_sql_spelled(&w, columns, &literal(&w.fence), &s_prev)
}

/// A fence's `pg_snapshot` text and the ids that locate the rows it doesn't
/// show, as `xid8` literals: its `xmax` and its in-progress list. The ids are
/// read from the text as full 64-bit `xid8`s, never cut to a 32-bit `xid`,
/// whose wraparound order would misplace a row across an epoch boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FenceXids {
    /// The fence's text, after the `fence_xid32` plant's rewrite.
    pub(crate) text: String,
    /// `xmax(fence)`.
    pub(crate) xmax: String,
    /// `xip(fence)`, one literal each.
    pub(crate) xip: Vec<String>,
}

impl FenceXids {
    /// # Panics
    ///
    /// On text that isn't a `pg_snapshot`'s (see [`FenceBounds::parse`]).
    pub(crate) fn of(fence: &str) -> Self {
        let fence = Fence::new(fence.to_string());
        FenceXids {
            xmax: xid8_literal(fence.bounds.xmax),
            xip: fence.bounds.xip.iter().map(|&x| xid8_literal(x)).collect(),
            text: fence.text,
        }
    }

    /// SQL: ` or {column} in (…)` over the in-progress list, or nothing
    /// when it is empty.
    pub(crate) fn in_progress_arm(&self, column: &str) -> String {
        if self.xip.is_empty() {
            String::new()
        } else {
            format!(" or {column} in ({})", self.xip.join(", "))
        }
    }

    /// SQL over the `xid8` `column`: true when the fence doesn't show it,
    /// `column >= xmax` or `column` in the in-progress list, so a slot's
    /// `row_txid` index serves it.
    pub(crate) fn unseen_sql(&self, column: &str) -> String {
        format!(
            "({column} >= {}{})",
            self.xmax,
            self.in_progress_arm(column)
        )
    }
}

/// SQL over ring row `row_txid`: true when the fence `fence` doesn't show
/// the row ([`FenceXids::unseen_sql`]).
pub(crate) fn unseen_by_fence_sql(fence: &str) -> String {
    FenceXids::of(fence).unseen_sql("row_txid")
}

fn xid8_literal(xid: u64) -> String {
    format!("'{xid}'::xid8")
}

/// `fence`, or its ids cut to 32 bits when the `fence_xid32` plant is armed
/// and that changes it.
#[cfg(any(test, feature = "test-util"))]
fn planted_fence(fence: String) -> String {
    use crate::plant::{Plant, fires, snapshot_as_32_bit, snapshot_past_first_epoch};
    if fires(Plant::FenceXid32, snapshot_past_first_epoch(&fence)) {
        snapshot_as_32_bit(&fence)
    } else {
        fence
    }
}

/// The fence read: [`fenced_window`] projected down to a physical
/// row identity (`tableoid:ctid`) per matching row — stable enough to check
/// "exactly once" across batches in tests, without requiring test data to
/// use globally-unique keys.
#[cfg(any(test, feature = "internals"))]
pub async fn fenced_rows(
    client: &impl GenericClient,
    seg_seq: i64,
) -> Result<Vec<String>, StagingError> {
    let window = fenced_window(client, seg_seq, "tableoid::text || ':' || ctid::text").await?;
    let param_refs: Vec<&(dyn ToSql + Sync)> = window
        .params
        .iter()
        .map(|p| p as &(dyn ToSql + Sync))
        .collect();
    let rows = client
        .query(&window.sql, &param_refs)
        .await?
        .into_iter()
        .map(|r| r.get(0))
        .collect();
    Ok(rows)
}

/// The ring keys of the rows batch `seg_seq`'s fenced read claims, in no
/// order: [`fenced_rows`] by key, for a test whose writers write distinct
/// keys across several slots.
#[cfg(any(test, feature = "internals"))]
pub async fn fenced_keys(
    client: &impl GenericClient,
    seg_seq: i64,
) -> Result<Vec<String>, StagingError> {
    let window = fenced_window(client, seg_seq, "key").await?;
    let param_refs: Vec<&(dyn ToSql + Sync)> = window
        .params
        .iter()
        .map(|p| p as &(dyn ToSql + Sync))
        .collect();
    Ok(client
        .query(&window.sql, &param_refs)
        .await?
        .into_iter()
        .map(|r| r.get(0))
        .collect())
}

/// The plan batch `seg_seq`'s fold-shaped read gets, as `EXPLAIN (COSTS
/// OFF)` text, planned as production plans it (`with_window_plan`, in a
/// read-only transaction), and whether the window pinned it.
#[cfg(any(test, feature = "internals"))]
pub async fn fenced_window_plan(
    client: &mut Client,
    seg_seq: i64,
) -> Result<(String, bool), StagingError> {
    let txn = crate::fence::build(client).read_only(true).start().await?;
    let seqscan = "select current_setting('enable_seqscan')";
    let before: String = txn.query_one(seqscan, &[]).await?.get(0);
    let window = fenced_window(&*txn, seg_seq, "key").await?;
    let param_refs: Vec<&(dyn ToSql + Sync)> = window
        .params
        .iter()
        .map(|p| p as &(dyn ToSql + Sync))
        .collect();
    let sql = format!("explain (costs off) {}", window.sql);
    let rows = with_window_plan(&*txn, &window, async || {
        Ok(txn.query(&sql, &param_refs).await?)
    })
    .await?;
    // The pin ends with the statement: the transaction's next one plans as
    // before it.
    let after: String = txn.query_one(seqscan, &[]).await?.get(0);
    assert_eq!(after, before, "the pinned plan leaked past its statement");
    txn.commit().await?;
    let plan = rows
        .into_iter()
        .map(|r| r.get::<_, String>(0))
        .collect::<Vec<_>>()
        .join("\n");
    Ok((plan, window.pin_plan))
}

/// How long [`seal_phase1_waiting`] waits for the seal gate: long enough for
/// a server process stalled on a loaded box, short enough that a transaction
/// the test itself left open fails the test in one timeout.
#[cfg(any(test, feature = "internals"))]
pub const SEAL_GATE_WAIT: Duration = Duration::from_secs(60);

/// How often [`seal_phase1_within`] re-asks a blocked gate.
#[cfg(any(test, feature = "internals"))]
const SEAL_GATE_POLL: Duration = Duration::from_millis(10);

/// [`seal_phase1`] for a test that expects the seal to succeed, waiting up
/// to [`SEAL_GATE_WAIT`] for the seal gate. Panics, naming every session
/// holding an xid open, if the gate never clears; panics at once on any
/// other refusal.
///
/// The gate holds while a transaction that was in flight at the previous
/// batch's fence is still open. That is backpressure the engine's own
/// sealer retries, and on a loaded box the holder can be a server process
/// (an autovacuum worker holds an xid while it works), so a bare
/// `seal_phase1(..).expect(..)` would panic on the first refusal.
#[cfg(any(test, feature = "internals"))]
pub async fn seal_phase1_waiting(client: &mut Client) -> SealOutcome {
    seal_phase1_within(client, SEAL_GATE_WAIT)
        .await
        .unwrap_or_else(|refused| panic!("seal phase 1: {refused}"))
}

/// [`seal_phase1_waiting`] with the wait given; `Err` says why it gave up:
/// the sessions still holding an xid open when the gate stayed blocked for
/// `wait`, or the refusal that is not the gate's.
#[cfg(any(test, feature = "internals"))]
pub async fn seal_phase1_within(
    client: &mut Client,
    wait: Duration,
) -> Result<SealOutcome, String> {
    match seal_phase1_retrying(client, wait).await {
        Ok(outcome) => Ok(outcome),
        Err(StagingError::SealGateBlocked) => Err(format!(
            "the seal gate stayed blocked for {wait:?}; transactions holding an xid: {}",
            xid_holders(client).await
        )),
        Err(other) => Err(format!("{other:?}")),
    }
}

/// [`seal_phase1`], asking again while the seal gate is blocked, for at most
/// `wait`: for a caller that answers the other refusals itself (a full
/// ring's retirement pass, say) and wants only the gate waited out.
#[cfg(any(test, feature = "internals"))]
pub async fn seal_phase1_retrying(
    client: &mut Client,
    wait: Duration,
) -> Result<SealOutcome, StagingError> {
    retry_gate(wait, SEAL_GATE_POLL, client, async |client| {
        seal_phase1(client).await
    })
    .await
}

/// Runs `attempt` on `ctx` until it is anything but a `SealGateBlocked`
/// refusal, or `wait` has passed (the last refusal is then the answer),
/// pausing `poll` between tries.
#[cfg(any(test, feature = "internals"))]
async fn retry_gate<C>(
    wait: Duration,
    poll: Duration,
    ctx: &mut C,
    mut attempt: impl AsyncFnMut(&mut C) -> Result<SealOutcome, StagingError>,
) -> Result<SealOutcome, StagingError> {
    let deadline = crate::clock::now() + wait;
    loop {
        match attempt(ctx).await {
            Err(StagingError::SealGateBlocked) if crate::clock::now() < deadline => {
                tokio::time::sleep(poll).await;
            }
            settled => return settled,
        }
    }
}

/// Every session (and prepared transaction) other than `client`'s holding an
/// xid open, one per line: what a blocked seal gate is waiting on. A failed
/// read is reported in the text rather than raised, since it only
/// annotates a failure already on its way.
#[cfg(any(test, feature = "internals"))]
pub async fn xid_holders(client: &Client) -> String {
    let sessions = client
        .query(
            "select pid, state, backend_xid::text, backend_type, \
                    coalesce(left(query, 120), '') \
             from pg_stat_activity \
             where backend_xid is not null and pid <> pg_backend_pid()",
            &[],
        )
        .await;
    let prepared = client
        .query("select gid, transaction::text from pg_prepared_xacts", &[])
        .await;
    let (sessions, prepared) = match (sessions, prepared) {
        (Ok(sessions), Ok(prepared)) => (sessions, prepared),
        (Err(err), _) | (_, Err(err)) => return format!("unreadable ({err})"),
    };
    let mut lines: Vec<String> = sessions
        .iter()
        .map(|row| {
            format!(
                "pid {} ({}, {}) xid {}: {}",
                row.get::<_, i32>(0),
                row.get::<_, String>(3),
                row.get::<_, Option<String>>(1).unwrap_or_default(),
                row.get::<_, String>(2),
                row.get::<_, String>(4)
            )
        })
        .collect();
    lines.extend(prepared.iter().map(|row| {
        format!(
            "prepared {} xid {}",
            row.get::<_, String>(0),
            row.get::<_, String>(1)
        )
    }));
    if lines.is_empty() {
        "none".to_string()
    } else {
        lines.join("; ")
    }
}

#[cfg(test)]
mod seal_gate_retry_tests {
    use std::time::Duration;

    use super::{SealOutcome, StagingError, retry_gate};

    fn sealed() -> SealOutcome {
        SealOutcome {
            sealed_seg_seq: 7,
            sealed_ring_slot: 1,
            next_ring_slot: 2,
        }
    }

    /// A blocked gate is asked again until it clears.
    #[tokio::test]
    async fn blocked_gate_is_retried_until_it_clears() {
        let mut tries = 0;
        let got = retry_gate(
            Duration::from_secs(60),
            Duration::ZERO,
            &mut tries,
            async |tries| {
                *tries += 1;
                if *tries < 3 {
                    Err(StagingError::SealGateBlocked)
                } else {
                    Ok(sealed())
                }
            },
        )
        .await;
        assert_eq!(got.expect("the third try seals").sealed_seg_seq, 7);
        assert_eq!(tries, 3);
    }

    /// A gate still blocked once the wait has passed is the answer.
    #[tokio::test]
    async fn gate_blocked_past_the_wait_is_refused() {
        let mut tries = 0;
        let got = retry_gate(Duration::ZERO, Duration::ZERO, &mut tries, async |tries| {
            *tries += 1;
            Err(StagingError::SealGateBlocked)
        })
        .await;
        assert!(matches!(got, Err(StagingError::SealGateBlocked)));
        assert_eq!(tries, 1);
    }

    /// Only the gate's refusal is waited out: a full ring or a lost race is
    /// the caller's to see at once.
    #[tokio::test]
    async fn other_refusals_are_not_retried() {
        let mut tries = 0;
        let got = retry_gate(
            Duration::from_secs(60),
            Duration::ZERO,
            &mut tries,
            async |tries| {
                *tries += 1;
                Err(StagingError::RingFull { ring_slot: 2 })
            },
        )
        .await;
        assert!(matches!(got, Err(StagingError::RingFull { ring_slot: 2 })));
        assert_eq!(tries, 1);
    }
}

#[cfg(test)]
mod stamp_tests {
    /// Every absolute write reads its stamp through [`super::STAMP_SQL`], so
    /// a new stamp site can't drop R5's `+ 1`. The only other readers of the
    /// newest segment number are the drained prefix and its watermark
    /// (`staging::retire`) and a restore's registry reset
    /// (`capture::restore`), which number segments, not stamps. A count
    /// that changes in any file fails this until the new read is checked
    /// and listed.
    #[test]
    fn every_stamp_read_is_the_stamp_constant() {
        const EXPECTED: [(&str, usize); 3] = [
            ("staging/seal.rs", 1),
            ("staging/retire.rs", 2),
            ("capture/restore.rs", 1),
        ];
        // Built so this test's own text doesn't match.
        let needle = ["max(", "seg_seq)"].concat();
        fn visit(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
            for entry in std::fs::read_dir(dir).expect("read src") {
                let path = entry.expect("dir entry").path();
                if path.is_dir() {
                    visit(&path, out);
                } else if path.extension().is_some_and(|ext| ext == "rs") {
                    out.push(path);
                }
            }
        }
        let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut files = Vec::new();
        visit(&src, &mut files);
        assert!(files.len() > 50, "the walk found the sources");
        let mut found: Vec<(String, usize)> = files
            .iter()
            .filter_map(|path| {
                let rel = path.strip_prefix(&src).expect("under src");
                let rel = rel.to_string_lossy().replace('\\', "/");
                let text = std::fs::read_to_string(path).expect("read a source");
                let count = text.matches(&needle).count();
                (count > 0).then_some((rel, count))
            })
            .collect();
        found.sort();
        let mut expected: Vec<(String, usize)> = EXPECTED
            .iter()
            .map(|(file, count)| (file.to_string(), *count))
            .collect();
        expected.sort();
        assert_eq!(
            found, expected,
            "read an absolute write's stamp through staging::seal::STAMP_SQL"
        );
    }
}

#[cfg(test)]
mod window_tests {
    use super::{
        Fence, FenceBounds, StagingError, WindowInputs, pins_plan, predecessor_fence, window_sql,
    };

    fn fence(text: &str) -> Fence {
        Fence::new(text.to_string())
    }

    /// The arm `window_sql` renders for `seg_{slot}`, or `None` if it skips
    /// the slot.
    fn arm(sql: &str, slot: i16) -> Option<&str> {
        sql.split(" union all ")
            .find(|arm| arm.contains(&format!(" from seg_{slot} ")))
    }

    const SEEN_NOT_PRIOR: &str = "pg_visible_in_snapshot(row_txid, $1::text::pg_snapshot) \
        and not pg_visible_in_snapshot(row_txid, $2::text::pg_snapshot)";

    #[test]
    fn a_fence_parses_its_xmax_and_in_progress_ids() {
        assert_eq!(
            FenceBounds::parse("10:15:"),
            FenceBounds {
                xmax: 15,
                xip: vec![]
            }
        );
        assert_eq!(
            FenceBounds::parse("10:15:10,12,14"),
            FenceBounds {
                xmax: 15,
                xip: vec![10, 12, 14]
            }
        );
        let epoch = 1u64 << 32;
        assert_eq!(
            FenceBounds::parse(&format!("{}:{}:{}", epoch + 3, epoch + 9, epoch + 3)),
            FenceBounds {
                xmax: epoch + 9,
                xip: vec![epoch + 3]
            }
        );
    }

    #[test]
    #[should_panic(expected = "is not a pg_snapshot")]
    fn text_that_isnt_a_snapshot_panics() {
        FenceBounds::parse("10:15");
    }

    /// A batch tagged with slot 1 whose successor owns slot 2: its own slot
    /// unfiltered, the successor's skipped, every other slot by `row_txid`
    /// range or the predecessor's in-progress ids, then visibility.
    #[test]
    fn a_tagged_batch_reads_its_own_slot_whole_and_skips_its_successors() {
        let (sql, params) = window_sql(
            &WindowInputs {
                own_slot: Some(1),
                fence: fence("20:30:22"),
                pred: Some(fence("10:20:12,15")),
                next_owner_slot: Some(2),
            },
            "key",
        );
        assert_eq!(
            params,
            vec!["20:30:22".to_string(), "10:20:12,15".to_string()]
        );
        assert_eq!(
            arm(&sql, 1),
            Some(
                "select key from seg_1 where pg_visible_in_snapshot(row_txid, $1::text::pg_snapshot)"
            )
        );
        assert_eq!(arm(&sql, 2), None);
        for slot in [0, 3] {
            assert_eq!(
                arm(&sql, slot),
                Some(
                    format!(
                        "select key from seg_{slot} where (row_txid >= '20'::xid8 \
                         and row_txid < '30'::xid8 or row_txid in ('12'::xid8, '15'::xid8)) \
                         and {SEEN_NOT_PRIOR}"
                    )
                    .as_str()
                )
            );
        }
        assert_eq!(sql.matches(" union all ").count(), 2);
    }

    /// An untagged batch (a fence-only seal's) reads every slot the same
    /// way, its successor's included. With no in-progress ids at its
    /// predecessor's fence the `in` list is left out.
    #[test]
    fn an_untagged_batch_reads_every_slot_by_range() {
        let (sql, params) = window_sql(
            &WindowInputs {
                own_slot: None,
                fence: fence("25:30:"),
                pred: Some(fence("20:20:")),
                next_owner_slot: Some(2),
            },
            "key",
        );
        assert_eq!(params.len(), 2);
        for slot in 0..super::RING_SIZE {
            assert_eq!(
                arm(&sql, slot),
                Some(
                    format!(
                        "select key from seg_{slot} where row_txid >= '20'::xid8 \
                         and row_txid < '30'::xid8 and {SEEN_NOT_PRIOR}"
                    )
                    .as_str()
                )
            );
        }
    }

    /// The batch active when a fence-only release claims the ring: tagged,
    /// with an untagged successor, so it skips no slot.
    #[test]
    fn a_tagged_batch_before_an_untagged_one_skips_no_slot() {
        let (sql, _) = window_sql(
            &WindowInputs {
                own_slot: Some(3),
                fence: fence("25:30:"),
                pred: Some(fence("20:21:")),
                next_owner_slot: None,
            },
            "key",
        );
        assert!(arm(&sql, 3).is_some_and(|a| !a.contains("$2")));
        for slot in 0..3 {
            assert!(arm(&sql, slot).is_some_and(|a| a.contains("row_txid >= '21'::xid8")));
        }
    }

    /// With no row below (genesis, a restore), `S_{k-1}` is empty: no lower
    /// bound and no `$2`, so the caller binds one parameter.
    #[test]
    fn a_batch_with_no_row_below_has_no_lower_bound() {
        let (sql, params) = window_sql(
            &WindowInputs {
                own_slot: Some(0),
                fence: fence("5:9:7"),
                pred: None,
                next_owner_slot: Some(1),
            },
            "key",
        );
        assert_eq!(params, vec!["5:9:7".to_string()]);
        assert!(!sql.contains("$2"));
        assert_eq!(arm(&sql, 1), None);
        for slot in [2, 3] {
            assert_eq!(
                arm(&sql, slot),
                Some(
                    format!(
                        "select key from seg_{slot} where row_txid < '9'::xid8 \
                         and pg_visible_in_snapshot(row_txid, $1::text::pg_snapshot)"
                    )
                    .as_str()
                )
            );
        }
    }

    /// Every `row_txid` boundary a window must place, around a predecessor
    /// fence `100:110:100,103,107` and a fence `105:120:105,112`: ids in
    /// flight at the predecessor's fence and finished by this one, its
    /// `xmax`, ids in flight at both, and ids at and past this fence's
    /// `xmax`.
    const IDS: [u64; 14] = [
        95, 100, 103, 104, 105, 107, 109, 110, 111, 112, 115, 119, 120, 125,
    ];

    /// The rendered window against the definition, run on Postgres: rows
    /// with fabricated `row_txid`s in every slot, read once through
    /// [`window_sql`] and once by the visibility tests alone (no `row_txid`
    /// literals), for each kind of batch, below and past the first 32-bit
    /// epoch.
    #[tokio::test]
    async fn the_rendered_window_reads_exactly_the_fence_window() {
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
                "set search_path to {}, public",
                crate::config::DEFAULT_SCHEMA
            ))
            .await
            .expect("set search_path");

        for base in [0u64, 1 << 32] {
            for slot in 0..super::RING_SIZE {
                for id in IDS {
                    let id = base + id;
                    client
                        .execute(
                            &format!(
                                "insert into seg_{slot} (src_table, key, op, row_txid) \
                                 values ('t', '{slot}:{id}', 'recompute', '{id}'::xid8)"
                            ),
                            &[],
                        )
                        .await
                        .expect("insert a ring row");
                }
            }
            let snap = |xmin: u64, xmax: u64, xip: &[u64]| {
                let xip: Vec<String> = xip.iter().map(|x| (base + x).to_string()).collect();
                format!("{}:{}:{}", base + xmin, base + xmax, xip.join(","))
            };
            let fence = snap(105, 120, &[105, 112]);
            let pred = snap(100, 110, &[100, 103, 107]);
            for (own_slot, pred, next_owner_slot) in [
                (Some(1), Some(pred.clone()), Some(2)),
                (Some(3), Some(pred.clone()), Some(0)),
                (Some(3), Some(pred.clone()), None),
                (None, Some(pred.clone()), Some(2)),
                (None, Some(pred.clone()), None),
                (Some(0), None, Some(1)),
                (None, None, None),
            ] {
                let inputs = WindowInputs {
                    own_slot,
                    fence: super::Fence::new(fence.clone()),
                    pred: pred.clone().map(super::Fence::new),
                    next_owner_slot,
                };
                let (sql, params) = window_sql(&inputs, "key");
                let got = keys(&client, &sql, &params).await;

                let mut want = Vec::new();
                for slot in 0..super::RING_SIZE {
                    let filter = if own_slot.is_some() && next_owner_slot == Some(slot) {
                        continue;
                    } else if own_slot == Some(slot) || pred.is_none() {
                        "pg_visible_in_snapshot(row_txid, $1::text::pg_snapshot)"
                    } else {
                        SEEN_NOT_PRIOR
                    };
                    let sql = format!("select key from seg_{slot} where {filter}");
                    let bound = if filter.contains("$2") { 2 } else { 1 };
                    want.extend(keys(&client, &sql, &params[..bound]).await);
                }
                want.sort();
                assert_eq!(
                    got, want,
                    "own {own_slot:?}, predecessor {pred:?}, successor {next_owner_slot:?}"
                );
            }
            client
                .batch_execute("truncate seg_0, seg_1, seg_2, seg_3")
                .await
                .expect("empty the ring");
        }
    }

    async fn keys(client: &tokio_postgres::Client, sql: &str, params: &[String]) -> Vec<String> {
        let refs: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = params
            .iter()
            .map(|p| p as &(dyn tokio_postgres::types::ToSql + Sync))
            .collect();
        let mut keys: Vec<String> = client
            .query(sql, &refs)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .into_iter()
            .map(|row| row.get(0))
            .collect();
        keys.sort();
        keys
    }

    /// A window pins its plan exactly when it locates rows by an `in` list:
    /// not at genesis, not with an empty `xip(S_{k-1})`.
    #[test]
    fn a_window_pins_its_plan_only_for_an_in_list() {
        let inputs = |pred: Option<&str>| WindowInputs {
            own_slot: Some(1),
            fence: fence("100:120:"),
            pred: pred.map(fence),
            next_owner_slot: Some(2),
        };
        assert!(!pins_plan(&inputs(None)));
        assert!(!pins_plan(&inputs(Some("90:100:"))));
        assert!(pins_plan(&inputs(Some("90:100:95"))));
        let (sql, _) = window_sql(&inputs(Some("90:100:95")), "key");
        assert!(sql.contains("row_txid in ('95'::xid8)"), "{sql}");
    }

    /// The predecessor is the row right below; no row below is genesis; a
    /// gap with an older row live, or a predecessor with no fence, fails
    /// loud.
    #[test]
    fn the_predecessor_fence_is_read_or_the_window_fails_loud() {
        let f = || Some("1:2:".to_string());
        assert_eq!(predecessor_fence(5, None, None).unwrap(), None);
        assert_eq!(predecessor_fence(5, Some(4), f()).unwrap(), f());
        assert!(matches!(
            predecessor_fence(5, Some(4), None),
            Err(StagingError::UnfencedSealedSegment { seg_seq: 4 })
        ));
        assert!(matches!(
            predecessor_fence(5, Some(3), f()),
            Err(StagingError::MissingPredecessor {
                seg_seq: 5,
                below: 3
            })
        ));
    }
}

#[cfg(test)]
mod publish_plan_tests {
    use super::{Fence, WindowInputs, publish_sql, window_sql};

    /// A plan line's node name, for a node line.
    fn node(line: &str) -> Option<&str> {
        let (head, _) = line.split_once("  (cost=")?;
        Some(head.trim().trim_start_matches("->").trim())
    }

    fn indent(line: &str) -> usize {
        line.len() - line.trim_start().len()
    }

    /// Whether the node at `plan[at]` has a scan of a ring slot below it.
    fn reads_the_ring(plan: &[String], at: usize) -> bool {
        plan[at + 1..]
            .iter()
            .take_while(|line| indent(line) > indent(&plan[at]))
            .any(|line| line.contains(" on seg_"))
    }

    /// The publishing statement hashes the window's rows into one group per
    /// table and sorts only those groups: an aggregate with `distinct` over
    /// the window sorts every row, which spills to disk on a large batch.
    /// Shape only: 300k rows so the planner's choice is the one a large
    /// batch gets.
    #[tokio::test]
    async fn the_publishing_statement_groups_the_window_without_sorting_it() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let conn = db.pool.get().await.expect("connection");
        // Analyzed as the seal analyzes a slot: `origin_lsn` only.
        conn.batch_execute(
            "insert into seg_0 (src_table, key, op, new_image) \
             select 'public.t' || (i % 4), lpad(i::text, 12, '0'), \
                    case when i % 100000 = 0 then 'truncate' else 'insert' end, \
                    case when i % 100000 = 0 then null else jsonb_build_object('id', i) end \
             from generate_series(1, 300000) i; \
             analyze seg_0 (origin_lsn)",
        )
        .await
        .expect("seed");
        let fence: String = conn
            .query_one("select pg_current_snapshot()::text", &[])
            .await
            .expect("fence")
            .get(0);
        let inputs = WindowInputs {
            own_slot: Some(0),
            fence: Fence::new(fence),
            pred: None,
            next_owner_slot: None,
        };
        let (window, params) = window_sql(&inputs, "op, src_table, new_image");
        let sql = publish_sql(&window, params.len() + 1, params.len() + 2);
        let plan: Vec<String> = conn
            .query(&format!("explain {sql}"), &[&params[0], &0_i64, &"wake"])
            .await
            .expect("explain")
            .iter()
            .map(|row| row.get(0))
            .collect();
        let shown = plan.join("\n");
        assert!(
            plan.windows(2)
                .any(|pair| node(&pair[0]) == Some("HashAggregate")
                    && pair[1].contains("Group Key:")
                    && pair[1].contains("src_table")),
            "no hash aggregate grouped by src_table:\n{shown}"
        );
        assert!(
            !(0..plan.len()).any(|at| node(&plan[at]) == Some("Sort") && reads_the_ring(&plan, at)),
            "a sort over the window's rows:\n{shown}"
        );
    }
}
