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
    pub sealed_ring_slot: i16,
    /// Which ring slot the newly-active segment took. Read only by tests, so
    /// it rides the `internals` feature (ADR-0012).
    #[cfg(any(test, feature = "internals"))]
    pub next_ring_slot: i16,
}

/// Fetches the currently active segment's `(seg_seq, ring_slot)` from the
/// pointer — a plain read, no lock (see `trellis::staging::append`).
///
/// This reads the `segment_pointer` table, not the `ring_slot_mirror`
/// sequence ring writers read ([`append::active_ring_slot`]), on purpose:
/// the seal's own statements run at `READ COMMITTED`, and the table is the
/// registry's authority for `active_seq`. The two disagree between phase 1's
/// commit and phase 2's mirror set, which the fence argument in
/// [`seal_phase2`] depends on.
async fn active_pointer(client: &impl GenericClient) -> Result<(i64, i16), StagingError> {
    let row = client
        .query_typed_one("select active_seq, ring_slot from segment_pointer", &[])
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
/// stamps `seal_step1`, fills the predecessor's `seal_step2`, allocates the
/// next active segment, and flips the pointer last. Does **not** capture the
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

    // Fill the predecessor's seal_step2 with this flip's xid. Best-effort:
    // there is no predecessor for the very first segment.
    txn.execute(
        "update segments \
           set seal_step2 = (select seal_step1 from segments where seg_seq = $1) \
         where seg_seq = $2",
        &[&active_seq, &predecessor_seg_seq],
    )
    .await?;

    txn.execute(
        "insert into segments (seg_seq, ring_slot, state) values ($1, $2, 'active')",
        &[&next_seg_seq, &next_ring_slot],
    )
    .await?;

    // Flip the pointer last.
    txn.execute(
        "update segment_pointer set active_seq = $1, ring_slot = $2",
        &[&next_seg_seq, &next_ring_slot],
    )
    .await?;

    txn.commit().await?;

    Ok(SealOutcome {
        sealed_seg_seq: active_seq,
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
/// It counts the fenced window, both halves ([`fenced_window`]'s own-slot
/// rows visible in `S_k` plus the predecessor-slot rows visible in `S_k` and
/// not in `S_{k-1}`), and writes `row_count`, `has_truncate` and
/// `bucket_count` alongside `fence_snapshot`:
///
/// - Every row in that window committed before `S_k` was taken, so the count
///   is final. Counting the slot at the flip would miss a straddler that
///   resolved the slot before the flip and committed after it, including one
///   committing a truncate, and would never look at the predecessor half,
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
/// settles, and batch *k+1*'s predecessor half claims it).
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
    client.query_one("select pg_current_xact_id()", &[]).await?;
    let fence: String = client
        .query_one("select pg_current_snapshot()::text", &[])
        .await?
        .get(0);
    let Some(row) = client
        .query_opt(
            "select ring_slot from segments where seg_seq = $1",
            &[&seg_seq],
        )
        .await?
    else {
        return Ok(());
    };
    let ring_slot: i16 = row.get(0);
    let (window, params) = window_over_fence(
        client,
        seg_seq,
        ring_slot,
        fence,
        "op, src_table, new_image",
    )
    .await?;
    let seg_seq_param = params.len() + 1;
    let channel_param = params.len() + 2;
    let (marker, new_leaf, truncated, truncated_cause) = (
        crate::capture::sql::NODE_TRUNCATE_OP,
        partitions::Kind::NewLeaf.as_str(),
        partitions::Kind::Truncated.as_str(),
        partitions::Cause::Truncated.as_str(),
    );
    let min_rows = super::claim::min_rows_to_split();
    let sql = format!(
        "with batch as ({window}), \
         decided as ( \
             select count(*) as row_count, \
                    coalesce(bool_or(op = 'truncate'), false) as has_truncate, \
                    coalesce(bool_or(op = 'schema_changed'), false) as has_schema_change, \
                    coalesce(array_agg(distinct src_table), '{{}}') as src_tables, \
                    coalesce(array_agg(distinct src_table) filter (where op = 'truncate'), \
                        '{{}}') as truncated_tables, \
                    coalesce(jsonb_agg(jsonb_build_object('src', src_table) || new_image) \
                        filter (where op = '{marker}'), '[]') as node_truncates \
             from batch \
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
             from published, decided d, \
                  jsonb_to_recordset(d.node_truncates) as t(src text, node text, oid bigint) \
             where not exists ( \
                 select 1 from partition_corrections c \
                 where c.table_name = t.src and c.node_oid = t.oid \
                   and c.kind in ('{new_leaf}', '{truncated}') \
                   and not exists (select 1 from partition_correction_progress p \
                                   where p.correction_id = c.id)) \
             order by t.src, t.oid \
         ) \
         select pg_notify(${channel_param}, '') from published"
    );
    let mut param_refs: Vec<&(dyn ToSql + Sync)> =
        params.iter().map(|p| p as &(dyn ToSql + Sync)).collect();
    param_refs.push(&seg_seq);
    param_refs.push(&wake_channel);
    crate::fence::execute(client, &sql, &param_refs).await?;
    Ok(())
}

/// Whether an **empty** active segment must seal anyway, because of what its
/// immediate predecessor (`predecessor_seg_seq`) leaves in its ring slot.
/// Two cases, both answered by asking the slot itself, never by trusting the
/// fence invariant
/// (docs/staging-and-claiming/03-sealing-and-the-fence.md#who-seals-and-when):
///
/// - **The idle seal.** The predecessor is `drained` and its slot still holds
///   any row (`exists (select 1 from seg_N)`, which stops at the first row).
///   A drained segment retires only once its successor has sealed and drained
///   ([`super::retire`]'s conditions 1 and 3), so without this seal an idle
///   ring keeps its last batch resident and every reader that asks the slot
///   reads it whole. A straggler in the slot needs no separate scan here: the
///   seal's successor read ([`fenced_window`]'s predecessor half) folds it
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
/// ([`fenced_window`]'s predecessor half) can fold the row in, and that read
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
    analyze_sealed_slot_best_effort(client, outcome.sealed_ring_slot).await;
    Ok(Some(outcome))
}

/// Best-effort, single-column `ANALYZE (origin_lsn)` on a slot that just
/// stopped growing
/// (docs/staging-and-claiming/07-convergence-and-await.md#making-the-honest-question-cheap):
/// ring tables carry `autovacuum_enabled = off`, which also disables
/// autoANALYZE, so condition 3 of the convergence predicate
/// (`trellis::staging::converge::converged_through`) would otherwise pick a
/// sequential scan at every table size. Single-column so no other plan
/// moves.
///
/// Best-effort: a failed `ANALYZE` costs plan quality on this one slot, not
/// correctness, so it must never fail the seal that has already committed.
async fn analyze_sealed_slot_best_effort(client: &Client, ring_slot: i16) {
    let Ok(table) = ring_table_name(ring_slot) else {
        return;
    };
    let _ = client
        .batch_execute(&format!("analyze {table} (origin_lsn)"))
        .await;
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

    for &(seg_seq, ring_slot) in &stuck {
        seal_phase2(client, seg_seq, wake_channel).await?;
        // As the normal seal path does: a recovered slot has just stopped
        // growing too. Best-effort, never fails recovery.
        analyze_sealed_slot_best_effort(client, ring_slot).await;
    }
    Ok(stuck.into_iter().map(|(seg_seq, _)| seg_seq).collect())
}

/// The both-slots fence window, the **one** place this predicate lives
/// (docs/staging-and-claiming/03-sealing-and-the-fence.md#the-fence): batch
/// `seg_seq` = rows of its own slot visible in its fence, `UNION ALL` rows of
/// the predecessor's slot visible in this fence and **not** visible in the
/// predecessor's own fence. The `NOT visible` clause is scoped to the
/// predecessor half only: applied uniformly it silently loses phase-gap
/// writers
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
/// `params.len() + 1`.
///
/// A `sealed` segment with no `fence_snapshot` is the crash window; this
/// fails loud (`UnfencedSealedSegment`) rather than guessing admit-all or
/// admit-none.
pub(crate) async fn fenced_window(
    client: &impl GenericClient,
    seg_seq: i64,
    columns: &str,
) -> Result<(String, Vec<String>), StagingError> {
    let row = client
        .query_one(
            "select ring_slot, fence_snapshot::text from segments where seg_seq = $1",
            &[&seg_seq],
        )
        .await?;
    let ring_slot: i16 = row.get(0);
    let fence: Option<String> = row.get(1);
    let fence = fence.ok_or(StagingError::UnfencedSealedSegment { seg_seq })?;
    window_over_fence(client, seg_seq, ring_slot, fence, columns).await
}

/// [`fenced_window`] over a fence the caller already holds: `fence` is
/// batch `seg_seq`'s `S_k`, whether read back from `segments` or, in
/// [`seal_phase2`], just captured and not yet published. `ring_slot` is the
/// batch's own slot.
async fn window_over_fence(
    client: &impl GenericClient,
    seg_seq: i64,
    ring_slot: i16,
    fence: String,
    columns: &str,
) -> Result<(String, Vec<String>), StagingError> {
    let table = ring_table_name(ring_slot)?;
    // Planted bug: the fences compared as 32-bit ids. See `crate::plant`.
    #[cfg(any(test, feature = "test-util"))]
    let fence = planted_fence(fence);

    let mut sql = format!(
        "select {columns} from {table} \
         where pg_visible_in_snapshot(row_txid, $1::text::pg_snapshot)"
    );
    let mut params = vec![fence];

    // Batch 0 has no predecessor row at all — S_{-1} is the empty snapshot,
    // so there is no predecessor half to add.
    if let Some(predecessor) = client
        .query_opt(
            "select ring_slot, fence_snapshot::text from segments where seg_seq = $1",
            &[&(seg_seq - 1)],
        )
        .await?
    {
        let predecessor_ring_slot: i16 = predecessor.get(0);
        let predecessor_fence: Option<String> = predecessor.get(1);
        if let Some(predecessor_fence) = predecessor_fence {
            let predecessor_table = ring_table_name(predecessor_ring_slot)?;
            sql.push_str(&format!(
                " union all select {columns} from {predecessor_table} \
                 where pg_visible_in_snapshot(row_txid, $1::text::pg_snapshot) \
                   and not pg_visible_in_snapshot(row_txid, $2::text::pg_snapshot)"
            ));
            #[cfg(any(test, feature = "test-util"))]
            let predecessor_fence = planted_fence(predecessor_fence);
            params.push(predecessor_fence);
        }
        // A predecessor that exists but has no fence yet is itself mid-crash-
        // window; that's `UnfencedSealedSegment` on *its own* fenced window
        // call, not something this batch's read can paper over.
    }

    Ok((sql, params))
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

/// The both-slots fence read: [`fenced_window`] projected down to a physical
/// row identity (`tableoid:ctid`) per matching row — stable enough to check
/// "exactly once" across batches in tests, without requiring test data to
/// use globally-unique keys.
#[cfg(any(test, feature = "internals"))]
pub async fn fenced_rows(
    client: &impl GenericClient,
    seg_seq: i64,
) -> Result<Vec<String>, StagingError> {
    let (sql, params) =
        fenced_window(client, seg_seq, "tableoid::text || ':' || ctid::text").await?;
    let param_refs: Vec<&(dyn ToSql + Sync)> =
        params.iter().map(|p| p as &(dyn ToSql + Sync)).collect();
    let rows = client
        .query(&sql, &param_refs)
        .await?
        .into_iter()
        .map(|r| r.get(0))
        .collect();
    Ok(rows)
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
