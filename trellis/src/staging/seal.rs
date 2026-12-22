//! Sealing: turning the append stream into immutable batches
//! (docs/staging-and-claiming/03-sealing-and-the-fence.md). In file order:
//! the one-transaction seal ([`seal`]) and the idle rule that decides when
//! the maintenance tick runs it ([`seal_if_due`]), rotation as a separate
//! maintenance step ([`rotate_if_due`]) with its recovery, and the fence
//! window ([`fenced_window`]).
//!
//! Transaction ids are the `pg_snapshot`/`xid8` family throughout
//! (`pg_current_xact_id()`, `pg_current_snapshot()`,
//! `pg_visible_in_snapshot`), matching `row_txid`'s and `fence_snapshot`'s
//! column types, not the legacy `txid_*` family. tokio-postgres has no
//! `FromSql`/`ToSql` for `xid8`/`pg_snapshot`, so every value crosses the
//! wire as text (`::text` out, `::text::xid8`/`::text::pg_snapshot` back
//! in).

use std::time::Duration;

use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, GenericClient};

use super::append::{RING_SIZE, ring_table_name};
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

/// How long a slot stays active before rotation may move writers off it
/// (`ring_rotate_age`). Rotation has no size trigger: the `row_txid` index
/// locates a batch's rows in a slot of any size.
pub const RING_ROTATE_AGE: Duration = Duration::from_secs(1);

/// What one successful seal did: which batch it fenced.
#[derive(Debug, Clone, Copy)]
pub struct SealOutcome {
    /// Read by tests and the harnesses that seal by hand.
    #[cfg_attr(not(any(test, feature = "test-util")), allow(dead_code))]
    pub sealed_seg_seq: i64,
}

/// What one rotation step did ([`rotate_if_due`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rotation {
    /// Nothing to rotate: the active slot is empty or younger than its age,
    /// or an earlier rotation is still finishing.
    NotDue,
    /// Writers moved from slot `from` to slot `to`, and `from` is retiring.
    Rotated { from: i16, to: i16 },
    /// The next slot, `ring_slot`, is not yet retired. Nothing is refused:
    /// writers stay on the active slot, which grows, and seals go on.
    Deferred { ring_slot: i16 },
}

/// What the seal step reads before it decides, in one statement: the active
/// row and its tag, a row an older release left `sealed` without a fence
/// (its crash between the two phases), and the newest published fence.
const SEAL_STATE_SQL: &str = "\
    select p.active_seq, a.ring_slot, \
           (select u.seg_seq from segments u \
            where u.state = 'sealed' and u.fence_snapshot is null \
            order by u.seg_seq limit 1), \
           (select f.fence_snapshot::text from segments f \
            where f.fence_snapshot is not null order by f.seg_seq desc limit 1) \
    from segment_pointer p left join segments a on a.seg_seq = p.active_seq";

/// [`SEAL_STATE_SQL`]'s row.
struct SealState {
    active_seq: i64,
    /// The active row's tag: a row a two-phase seal created owns its slot.
    active_slot: Option<i16>,
    /// A `sealed` row with no fence.
    unfenced: Option<i64>,
    /// `S_N`, the newest fence (`None`: none yet).
    newest_fence: Option<String>,
}

impl SealState {
    fn from_row(row: &tokio_postgres::Row) -> Result<SealState, StagingError> {
        let active_slot: Option<i16> = row.get(1);
        if let Some(slot) = active_slot {
            ring_table_name(slot)?;
        }
        Ok(SealState {
            active_seq: row.get(0),
            active_slot,
            unfenced: row.get(2),
            newest_fence: row.get(3),
        })
    }
}

/// The idle rule
/// (docs/staging-and-claiming/03-sealing-and-the-fence.md#who-seals-and-when):
/// a seal is due iff some committed ring row is in no fence. One statement
/// ([`idle_probe_sql`]), over `state`'s `S_N`, run with `enable_seqscan` off
/// for its message's implicit transaction only.
///
/// Nothing here reads rotation state: a seal is never held back by it.
async fn seal_due(client: &impl GenericClient, state: &SealState) -> Result<bool, StagingError> {
    let message = format!(
        "select set_config('enable_seqscan', 'off', true); {}",
        idle_probe_sql(state)?
    );
    let due = client
        .simple_query(&message)
        .await?
        .into_iter()
        .filter_map(|message| match message {
            tokio_postgres::SimpleQueryMessage::Row(row) => row.get(0).map(str::to_string),
            _ => None,
        })
        .next_back();
    Ok(due.as_deref() == Some("true"))
}

/// [`seal_due`]'s probe:
///
/// - Every slot is asked for a row `S_N` doesn't show, located by
///   `row_txid` literals ([`FenceXids::unseen_arms`]: `>= xmax(S_N)`, or in
///   `xip(S_N)`) so the `row_txid` index serves it. The scan sees committed
///   rows only, so an open writer's rows make nothing due, and a writer that
///   took its xid before `S_N` but above its `xmax` is found by the range.
/// - While the active row is tagged, any row in its own slot is due: a
///   tagged batch reads its slot whole, so a row `S_N` shows there can still
///   be the active batch's.
///
/// Each arm is an `exists` of its own, planned with `enable_seqscan` off.
/// Without statistics an `exists` costs a sequential scan as finding a match
/// at once, but the rows `S_N` doesn't show are the slot's newest, at the
/// end of its heap, so that scan reads the whole slot. An `or` of the two
/// literals in one `exists` plans no better: a full index scan that filters
/// every entry.
fn idle_probe_sql(state: &SealState) -> Result<String, StagingError> {
    let unseen = state.newest_fence.as_deref().map_or_else(
        || vec!["true".to_string()],
        |fence| FenceXids::of(fence).unseen_arms("row_txid"),
    );
    #[cfg(any(test, feature = "test-util"))]
    let unseen = planted_unseen(state, unseen);
    let mut arms = Vec::new();
    // Planted bug: the idle rule ignores the active row's tag. See
    // `crate::plant`.
    #[cfg(any(test, feature = "test-util"))]
    let untagged = crate::plant::fires(crate::plant::Plant::IdleUntagged, true);
    #[cfg(not(any(test, feature = "test-util")))]
    let untagged = false;
    if let Some(slot) = state.active_slot.filter(|_| !untagged) {
        arms.push(format!("exists (select 1 from {})", ring_table_name(slot)?));
    }
    for slot in 0..RING_SIZE {
        let table = ring_table_name(slot)?;
        for pred in &unseen {
            arms.push(format!("exists (select 1 from {table} where {pred})"));
        }
    }
    Ok(format!("select ({})::text", arms.join(" or ")))
}

/// The plan the idle rule's probe gets, as `EXPLAIN (COSTS OFF)` text,
/// planned as [`seal_due`] plans it.
#[cfg(any(test, feature = "internals"))]
pub async fn idle_probe_plan(client: &mut Client) -> Result<String, StagingError> {
    let txn = crate::fence::build(client).read_only(true).start().await?;
    let state = SealState::from_row(&txn.query_one(SEAL_STATE_SQL, &[]).await?)?;
    txn.execute("select set_config('enable_seqscan', 'off', true)", &[])
        .await?;
    let rows = txn
        .query(
            &format!("explain (costs off) {}", idle_probe_sql(&state)?),
            &[],
        )
        .await?;
    txn.rollback().await?;
    Ok(rows
        .into_iter()
        .map(|r| r.get::<_, String>(0))
        .collect::<Vec<_>>()
        .join("\n"))
}

/// The idle rule's test for a row the newest fence doesn't show, or a
/// planted wrong one: with `idle_no_xmax_arm`, its in-progress arm alone;
/// with `idle_by_change_id`, a `change_id` above every row the fence shows.
#[cfg(any(test, feature = "test-util"))]
fn planted_unseen(state: &SealState, unseen: Vec<String>) -> Vec<String> {
    use crate::plant::{Plant, fires};
    let Some(fence) = state.newest_fence.as_deref() else {
        return unseen;
    };
    if fires(Plant::IdleNoXmaxArm, true) {
        return vec![format!(
            "(false{})",
            FenceXids::of(fence).in_progress_arm("row_txid")
        )];
    }
    if fires(Plant::IdleByChangeId, true) {
        let shown = (0..RING_SIZE)
            .filter_map(|slot| ring_table_name(slot).ok())
            .map(|table| {
                format!(
                    "select max(change_id) from {table} \
                     where pg_visible_in_snapshot(row_txid, {}::pg_snapshot)",
                    quote_literal(fence)
                )
            })
            .collect::<Vec<_>>()
            .join(" union all ");
        return vec![format!(
            "change_id > (select coalesce(max(m), 0) from ({shown}) as shown(m))"
        )];
    }
    unseen
}

/// The seal
/// (docs/staging-and-claiming/03-sealing-and-the-fence.md#the-fence), one
/// transaction: fences the active row with its publishing statement's
/// snapshot `S_k`, sizes the batch over that window in the same statement,
/// then inserts the next active row (untagged: it owns no slot) and moves
/// `active_seq` to it. It needs no free slot and waits on no writer: a row
/// committed after `S_k`, in any slot, is in a later batch's window.
///
/// A row an older release left `sealed` without a fence is completed first,
/// and is this call's seal: fenced the same way, sized over its tagged
/// window, with no mirror set and no bump. Rotation recovery
/// ([`rotate_if_due`]) moves the mirror off its slot.
///
/// Seals even an empty window; [`seal_if_due`] is the maintenance tick's
/// call, which seals only when the idle rule says so.
///
/// The pointer row is locked first, as restore and rotation lock it, so two
/// sealers take turns. [`StagingError::Raced`] is a row that changed state
/// under a concurrent writer of the registry anyway.
pub async fn seal(client: &mut Client, wake_channel: &str) -> Result<SealOutcome, StagingError> {
    let txn = crate::fence::begin(client).await?;
    let row = txn
        .query_one(&format!("{SEAL_STATE_SQL} for update of p"), &[])
        .await?;
    let state = SealState::from_row(&row)?;
    let (seg_seq, completing) = match state.unfenced {
        Some(unfenced) => (unfenced, true),
        None => (state.active_seq, false),
    };
    let registry = txn.query_one(WINDOW_REGISTRY_SQL, &[&seg_seq]).await?;
    let shape = window_shape(seg_seq, &registry)?;
    #[cfg(any(test, feature = "test-util"))]
    let columns = planted_sizing_columns(&*txn, &shape).await?;
    #[cfg(not(any(test, feature = "test-util")))]
    let columns = SIZING_COLUMNS.to_string();
    let window = Window {
        sql: window_arms(
            &shape,
            &columns,
            "(select s from snap)",
            "$1::text::pg_snapshot",
            "pg_snapshot_xmax((select s from snap))",
        ),
        params: shape.pred.iter().map(|pred| pred.text.clone()).collect(),
        pin_plan: pins_plan(shape.pred.as_ref()),
    };
    let sql = publish_sql(
        &window.sql,
        window.params.len() + 1,
        window.params.len() + 2,
        completing,
    );
    let mut params: Vec<&(dyn ToSql + Sync)> = window
        .params
        .iter()
        .map(|p| p as &(dyn ToSql + Sync))
        .collect();
    params.push(&seg_seq);
    params.push(&wake_channel);
    let published = with_window_plan(&*txn, &window, async || {
        Ok(txn.query(&sql, &params).await?.len())
    })
    .await?;
    if published == 0 {
        return Err(StagingError::Raced);
    }
    if !completing {
        debug_assert!(SegmentState::Active.can_transition_to(SegmentState::Sealed));
        let next_seg_seq = seg_seq + 1;
        txn.execute(
            "insert into segments (seg_seq, ring_slot, state) values ($1, null, 'active')",
            &[&next_seg_seq],
        )
        .await?;
        txn.execute(
            "update segment_pointer set active_seq = $1",
            &[&next_seg_seq],
        )
        .await?;
    }
    txn.commit().await?;
    Ok(SealOutcome {
        sealed_seg_seq: seg_seq,
    })
}

/// The columns the seal's sizing reads from its window.
const SIZING_COLUMNS: &str = "op, src_table, new_image";

/// [`SIZING_COLUMNS`], or with the `trunc_slot_only` plant armed, those
/// columns with a truncate row the window holds through its straddler half
/// (`row_txid < xmax(S_{k-1})`) read as no truncate, when the window holds
/// one. The probe spells `S_k` as its own snapshot, which the seal's later
/// statement only extends, so a row it finds is in the seal's window.
#[cfg(any(test, feature = "test-util"))]
async fn planted_sizing_columns(
    client: &impl GenericClient,
    shape: &WindowShape,
) -> Result<String, StagingError> {
    use crate::plant::{Plant, fires, visit};
    let Some(pred) = shape.pred.as_ref().filter(|_| visit(Plant::TruncSlotOnly)) else {
        return Ok(SIZING_COLUMNS.to_string());
    };
    let straddler = format!(
        "op = 'truncate' and row_txid < {}",
        xid8_literal(pred.bounds.xmax)
    );
    let probe = window_arms(
        shape,
        &format!("({straddler}) as straddler"),
        "pg_current_snapshot()",
        "$1::text::pg_snapshot",
        "pg_snapshot_xmax(pg_current_snapshot())",
    );
    let found: bool = client
        .query_one(
            &format!("select exists (select 1 from ({probe}) w where straddler)"),
            &[&pred.text],
        )
        .await?
        .get(0);
    Ok(if fires(Plant::TruncSlotOnly, found) {
        format!("case when {straddler} then 'planted' else op end as op, src_table, new_image")
    } else {
        SIZING_COLUMNS.to_string()
    })
}

/// The maintenance tick's seal step: [`seal`], when the idle rule
/// ([`seal_due`]) says a committed row is in no fence, or a row an older
/// release left unfenced needs completing. A tick with nothing new adds no
/// fence.
pub async fn seal_if_due(
    client: &mut Client,
    wake_channel: &str,
) -> Result<Option<SealOutcome>, StagingError> {
    let row = client.query_one(SEAL_STATE_SQL, &[]).await?;
    let state = SealState::from_row(&row)?;
    if state.unfenced.is_none() && !seal_due(&*client, &state).await? {
        return Ok(None);
    }
    seal(client, wake_channel).await.map(Some)
}

/// A [`WINDOW_REGISTRY_SQL`] row's [`WindowShape`]: the facts the seal's
/// window needs before its statement takes `S_k`.
fn window_shape(seg_seq: i64, row: &tokio_postgres::Row) -> Result<WindowShape, StagingError> {
    let own_slot: Option<i16> = row.get(0);
    let next_owner_slot: Option<i16> = row.get(4);
    for slot in own_slot.into_iter().chain(next_owner_slot) {
        ring_table_name(slot)?;
    }
    let pred = predecessor_fence(seg_seq, row.get(2), row.get(3))?;
    Ok(WindowShape {
        own_slot,
        pred: pred.map(Fence::new),
        next_owner_slot,
    })
}

/// Rotation, the maintenance step that moves writers to the next slot
/// (docs/staging-and-claiming/03-sealing-and-the-fence.md#the-pointer-writers-read-is-a-mirror): due
/// when the active slot holds a row and has been active for
/// [`RING_ROTATE_AGE`]. Runs only when the next slot is `free`; otherwise it
/// is [`Rotation::Deferred`] after one retirement pass, and nothing waits on
/// it.
///
/// First finishes any earlier rotation ([`finish_rotations`]): a flip is
/// refused while a slot is `retiring` with no `rot_xid`.
pub async fn rotate_if_due(client: &mut Client) -> Result<Rotation, StagingError> {
    rotate_after(client, Some(RING_ROTATE_AGE)).await
}

/// [`rotate_if_due`] whatever the active slot's age and contents, for a
/// test that forces a rotation. The next slot must still be `free`.
#[cfg(any(test, feature = "test-util"))]
pub async fn rotate(client: &mut Client) -> Result<Rotation, StagingError> {
    rotate_after(client, None).await
}

/// A rotation when the active slot holds a row and has been active for
/// `age`; with no `age`, unconditionally.
async fn rotate_after(
    client: &mut Client,
    age: Option<Duration>,
) -> Result<Rotation, StagingError> {
    finish_rotations(&*client).await?;
    match flip(client, age).await? {
        Rotation::Deferred { .. } => {
            super::retire::retire_drained_segments(client).await?;
            flip(client, age).await
        }
        other => Ok(other),
    }
}

/// Rotation's step 1, one transaction: the active slot goes `retiring` with
/// no `rot_xid`, the next slot `active`, and the pointer's slot moves to it.
/// Writers still read the old slot from the mirror until
/// [`finish_rotations`] sets it.
async fn flip(client: &mut Client, age: Option<Duration>) -> Result<Rotation, StagingError> {
    let txn = crate::fence::begin(client).await?;
    let row = txn
        .query_one(
            "select p.ring_slot, \
                    a.rotated_at is null \
                        or a.rotated_at <= now() - make_interval(secs => $1), \
                    exists (select 1 from ring_slots r \
                            where r.state = 'retiring' and r.rot_xid is null) \
             from segment_pointer p left join ring_slots a on a.slot = p.ring_slot \
             for update of p",
            &[&age.unwrap_or_default().as_secs_f64()],
        )
        .await?;
    let (slot, aged, unfinished): (i16, Option<bool>, bool) = (row.get(0), row.get(1), row.get(2));
    let table = ring_table_name(slot)?;
    if unfinished {
        return Ok(Rotation::NotDue);
    }
    if age.is_some() {
        let holds_row = aged == Some(true)
            && txn
                .query_one(&format!("select exists (select 1 from {table})"), &[])
                .await?
                .get::<_, bool>(0);
        if !holds_row {
            return Ok(Rotation::NotDue);
        }
    }
    let next = (slot + 1) % RING_SIZE;
    let activated = txn
        .execute(
            "update ring_slots set state = 'active', rotated_at = now() \
             where slot = $1 and state = 'free'",
            &[&next],
        )
        .await?;
    if activated == 0 {
        return Ok(Rotation::Deferred { ring_slot: next });
    }
    txn.execute(
        "update ring_slots set state = 'retiring', rot_xid = null, rotated_at = now() \
         where slot = $1",
        &[&slot],
    )
    .await?;
    // The next slot's `row_txid` index, if it has none: the slot is free,
    // so empty, and no writer reaches it before the mirror moves to it,
    // after this transaction commits.
    super::ring_index::create_before_flip(&*txn, next).await?;
    txn.execute("update segment_pointer set ring_slot = $1", &[&next])
        .await?;
    txn.commit().await?;
    finish_rotations(&*client).await?;
    Ok(Rotation::Rotated {
        from: slot,
        to: next,
    })
}

/// Rotation's steps 2 and 3, and their recovery: for every `retiring` slot
/// with no `rot_xid`, the mirror set, guarded on the pointer row locked
/// `for update`, then a fresh xid as `rot_xid`, each committed on its own.
/// A writer takes its xid before it reads the mirror, so every writer that
/// read such a slot did so before the set, hence with an xid below
/// `rot_xid`. One transaction can't do both: its row lock would assign its
/// xid before the set.
///
/// Both statements are guarded on the pointer's slot not having moved since
/// it was read. It can't: a flip is refused while any slot lacks its
/// `rot_xid`.
pub async fn finish_rotations(client: &Client) -> Result<(), StagingError> {
    let rows = client
        .query(
            "select r.slot, p.ring_slot from ring_slots r cross join segment_pointer p \
             where r.state = 'retiring' and r.rot_xid is null",
            &[],
        )
        .await?;
    let Some(active_slot) = rows.first().map(|row| row.get::<_, i16>(1)) else {
        return Ok(());
    };
    let slots: Vec<i16> = rows.iter().map(|row| row.get(0)).collect();
    let record_rot_xid = async || {
        crate::fence::execute(
            client,
            "update ring_slots set rot_xid = pg_current_xact_id() \
             where slot = any($1) and state = 'retiring' and rot_xid is null \
               and (select ring_slot from segment_pointer) = $2",
            &[&slots, &active_slot],
        )
        .await
    };
    // Planted bug: `rot_xid` assigned before the mirror set. See
    // `crate::plant`.
    #[cfg(any(test, feature = "test-util"))]
    let early = crate::plant::fires(crate::plant::Plant::RotXidBeforeMirrorSet, true);
    #[cfg(not(any(test, feature = "test-util")))]
    let early = false;
    if early {
        record_rot_xid().await?;
    }
    #[cfg(any(test, feature = "test-util"))]
    for &slot in &slots {
        super::interleave::pause_at(
            client,
            super::interleave::PausePoint::BeforeMirrorSet,
            ring_table_name(slot)?,
        )
        .await?;
    }
    let guarded = "with p as materialized ( \
             select ring_slot from segment_pointer where ring_slot = $1 for update \
         ) \
         select setval('ring_slot_mirror', ring_slot, true) from p";
    // Planted bug: the mirror set isn't guarded on the pointer. See
    // `crate::plant`.
    #[cfg(any(test, feature = "test-util"))]
    let guarded = if crate::plant::fires(crate::plant::Plant::RotationMirrorUnguarded, true) {
        "select setval('ring_slot_mirror', $1::smallint, true)"
    } else {
        guarded
    };
    let set = crate::fence::execute(client, guarded, &[&active_slot]).await?;
    if set == 0 {
        return Ok(());
    }
    #[cfg(any(test, feature = "test-util"))]
    for &slot in &slots {
        super::interleave::pause_at(
            client,
            super::interleave::PausePoint::BeforeRotXid,
            ring_table_name(slot)?,
        )
        .await?;
    }
    if !early {
        record_rot_xid().await?;
    }
    Ok(())
}

/// The seal's publishing statement over `window`, the batch's window with
/// `S_k` spelled `(select s from snap)`: the statement's own snapshot,
/// taken once in its first CTE. The batch's `seg_seq` and the wake channel
/// are parameters `seg_seq_param` and `channel_param`. With `completing`,
/// it fences a row an older release left `sealed`; otherwise it seals the
/// active row.
///
/// **One statement fences and sizes the batch**
/// (docs/staging-and-claiming/03-sealing-and-the-fence.md#the-batch-is-sized-when-its-fence-is-published).
/// It writes `row_count`, `has_truncate`, `has_schema_change`, the table
/// sets and `bucket_count` alongside `fence_snapshot`:
///
/// - Every row in the window committed before `S_k` was taken, so the count
///   is final.
/// - The truncate barrier (`truncate-propagation-spec.md`) needs
///   `has_truncate` on every batch whose window holds a truncate row, and
///   such a batch seals single-bucket so one claimant runs the clear and the
///   same-batch post-truncate writes.
/// - The barrier is per table: `src_tables` is every `src_table` in the
///   window and `truncated_tables` those with a `truncate` row, so a
///   `node_truncate` marker is no barrier. An empty window records empty
///   sets, never `NULL`, which means every table (a batch an older release
///   sealed).
/// - `bucket_count` comes from the row count and configuration alone, never
///   from the live-worker registry.
/// - A claim can't read any of them before the fence commits, and whoever
///   sees the fence sees the final sizing.
///
/// The window is grouped by `src_table` first and the batch's sizing is
/// decided over those few groups: an aggregate with `distinct` over the
/// window's rows sorts them all, which spills to disk on a large batch.
///
/// `wake_channel` is `pg_notify`'d from the same statement, so the notify
/// is delivered when the seal's transaction commits, never before the fence
/// it announces. The statement also queues a `truncated` partition
/// correction (`capture::partitions::Kind::Truncated`) for each node a
/// `node_truncate` marker in the window names (see
/// `capture::sql::NODE_TRUNCATE_OP`), so each marker is read once. It adds
/// none for a node with an unstarted `new_leaf` or `truncated` correction
/// queued, which re-derives the same keys after the truncate anyway. A
/// started one may have walked past the rows the truncate removed, so it
/// gets another.
fn publish_sql(
    window: &str,
    seg_seq_param: usize,
    channel_param: usize,
    completing: bool,
) -> String {
    let (marker, new_leaf, truncated, truncated_cause) = (
        crate::capture::sql::NODE_TRUNCATE_OP,
        partitions::Kind::NewLeaf.as_str(),
        partitions::Kind::Truncated.as_str(),
        partitions::Cause::Truncated.as_str(),
    );
    let min_rows = super::claim::min_rows_to_split();
    let (state, sealed) = if completing {
        ("sealed", "")
    } else {
        ("active", "state = 'sealed', sealed_at = now(), ")
    };
    format!(
        "with snap as materialized (select pg_current_snapshot() as s), \
         batch as ({window}), \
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
                set {sealed}fence_snapshot = (select s from snap), \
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
              where s.seg_seq = ${seg_seq_param} and s.state = '{state}' \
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
/// Fails loud rather than guess admit-all or admit-none (`MissingFence`): a
/// segment with no fence, a predecessor with none, or a predecessor row that
/// is gone while an older row is still live. With no older row at all
/// (genesis, a restore) `S_{k-1}` is empty.
pub(crate) async fn fenced_window(
    client: &impl GenericClient,
    seg_seq: i64,
    columns: &str,
) -> Result<Window, StagingError> {
    let row = client.query_one(WINDOW_REGISTRY_SQL, &[&seg_seq]).await?;
    let fence: Option<String> = row.get(1);
    let fence = fence.ok_or(StagingError::MissingFence {
        seg_seq,
        missing: seg_seq,
    })?;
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
            pin_plan: pins_plan(inputs.pred.as_ref()),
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
fn pins_plan(pred: Option<&Fence>) -> bool {
    pred.is_some_and(|pred| !pred.bounds.xip.is_empty())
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
/// as batch `seg_seq`'s `S_k`, read back from `segments`.
fn window_inputs(
    seg_seq: i64,
    row: &tokio_postgres::Row,
    fence: String,
) -> Result<WindowInputs, StagingError> {
    let shape = window_shape(seg_seq, row)?;
    Ok(WindowInputs {
        own_slot: shape.own_slot,
        fence: Fence::new(fence),
        pred: shape.pred,
        next_owner_slot: shape.next_owner_slot,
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
        Some(below) if below == seg_seq - 1 => fence.map(Some).ok_or(StagingError::MissingFence {
            seg_seq,
            missing: below,
        }),
        Some(_) => Err(StagingError::MissingFence {
            seg_seq,
            missing: seg_seq - 1,
        }),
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
    let shape = WindowShape {
        own_slot: w.own_slot,
        pred: w.pred.clone(),
        next_owner_slot: w.next_owner_slot,
    };
    window_arms(
        &shape,
        columns,
        s_k,
        s_prev,
        &xid8_literal(w.fence.bounds.xmax),
    )
}

/// A window's registry facts but its own fence: the batch's tag, `S_{k-1}`
/// (`None`: no row below) and its successor's tag. What the seal knows
/// before its statement takes `S_k`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct WindowShape {
    own_slot: Option<i16>,
    pred: Option<Fence>,
    next_owner_slot: Option<i16>,
}

/// The window's arms over `shape`, with `S_k` spelled `s_k`, `S_{k-1}`
/// spelled `s_prev`, and `xmax(S_k)` spelled `xmax`: literals, parameters,
/// or (in the seal) expressions over the statement's own snapshot.
fn window_arms(shape: &WindowShape, columns: &str, s_k: &str, s_prev: &str, xmax: &str) -> String {
    let w = shape;
    let visible = format!("pg_visible_in_snapshot(row_txid, {s_k})");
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

    /// [`Self::unseen_sql`] as its separate tests, each one an index can
    /// serve alone: `column >= xmax`, and `column` in the in-progress list
    /// when it isn't empty.
    pub(crate) fn unseen_arms(&self, column: &str) -> Vec<String> {
        let mut arms = vec![format!("{column} >= {}", self.xmax)];
        if !self.xip.is_empty() {
            arms.push(format!("{column} in ({})", self.xip.join(", ")));
        }
        arms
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
        assert!(!pins_plan(inputs(None).pred.as_ref()));
        assert!(!pins_plan(inputs(Some("90:100:")).pred.as_ref()));
        assert!(pins_plan(inputs(Some("90:100:95")).pred.as_ref()));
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
            Err(StagingError::MissingFence {
                seg_seq: 5,
                missing: 4
            })
        ));
        assert!(matches!(
            predecessor_fence(5, Some(3), f()),
            Err(StagingError::MissingFence {
                seg_seq: 5,
                missing: 4
            })
        ));
    }
}

#[cfg(test)]
mod publish_plan_tests {
    use super::{WindowShape, publish_sql, window_arms};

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
        // The seal's own form: `S_k` is the statement's snapshot.
        let shape = WindowShape {
            own_slot: Some(0),
            pred: None,
            next_owner_slot: None,
        };
        let window = window_arms(
            &shape,
            "op, src_table, new_image",
            "(select s from snap)",
            "$9::text::pg_snapshot",
            "pg_snapshot_xmax((select s from snap))",
        );
        let sql = publish_sql(&window, 1, 2, false);
        let plan: Vec<String> = conn
            .query(&format!("explain {sql}"), &[&0_i64, &"wake"])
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

#[cfg(test)]
mod rotation_tests {
    use super::{Rotation, flip};

    /// Rule 7: a flip is refused while a slot is `retiring` with no
    /// `rot_xid`. Every public caller finishes such a rotation first, so
    /// only a concurrent flip reaches this; the flip is called directly.
    #[tokio::test]
    async fn a_flip_is_refused_while_a_rotation_is_unfinished() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let mut client = testkit::connect_raw(db.dsn()).await;
        client
            .batch_execute(
                "update ring_slots set state = 'retiring', rot_xid = null, rotated_at = now() \
                 where slot = 3",
            )
            .await
            .expect("an unfinished rotation");
        assert_eq!(
            flip(&mut client, None).await.expect("flip"),
            Rotation::NotDue
        );
        let (pointer, next): (i16, String) = {
            let row = client
                .query_one(
                    "select p.ring_slot, n.state from segment_pointer p \
                     join ring_slots n on n.slot = 1",
                    &[],
                )
                .await
                .expect("pointer");
            (row.get(0), row.get(1))
        };
        assert_eq!((pointer, next.as_str()), (0, "free"), "nothing moved");
    }
}
