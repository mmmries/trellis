//! Convergence and the read-your-writes predicate (stage 07,
//! docs/staging-and-claiming/07-convergence-and-await.md): the four-condition
//! predicate, the cheap gate, the (never polled) observability count, and the
//! caller-side await poll, in that order below.
//!
//! **Condition 4, the quarantine/poison band**
//! (docs/staging-and-claiming/07-convergence-and-await.md#what-the-await-waits-for)
//! reads `poison_held` — not `poison` (the marker; a poisoned key with
//! nothing parked yet has nothing pending) and not `key_deaths` (a counter
//! with no origin position). A parked row keeps the `origin_lsn`/`lsn` of the
//! batch that excluded it (see `quarantine::park_batch_contribution`), so it
//! gates the predicate like an un-drained ring row until
//! [`quarantine::release_key`] replays it onto the active batch.
//!
//! **No per-batch summary band:** `segments` carries no
//! `min_origin_lsn`/`max_lsn`, and condition 3 asks the slot directly; see
//! docs/staging-and-claiming/07-convergence-and-await.md#the-trap-no-per-batch-summary-band.

use std::time::{Duration, Instant};

use tokio_postgres::error::SqlState;
use tokio_postgres::types::PgLsn;
use tokio_postgres::{Client, GenericClient, SimpleQueryMessage, SimpleQueryRow};

use super::append::{RING_SIZE, ring_table_name};
use super::error::StagingError;
use super::page::{pending_prefix_sql, ring_pending_range_sql, ring_row_pending_sql};

/// Builds one fragment per ring slot (`seg_0..seg_3`) via `f(ring_slot,
/// table_name)`, then joins them with `sep`: the one unroll of `RING_SIZE`
/// every "every ring table" predicate shares.
pub(crate) fn per_ring_table(sep: &str, f: impl Fn(i16, &str) -> String) -> String {
    (0..RING_SIZE)
        .map(|slot| {
            let table = ring_table_name(slot).expect("0..RING_SIZE is always a valid ring slot");
            f(slot, table)
        })
        .collect::<Vec<_>>()
        .join(sep)
}

/// `converged_through(token)`: true iff every un-reflected effect of a
/// commit at or below `token` is already reflected. **One SQL statement**,
/// so all conditions are evaluated against one committed snapshot
/// (docs/staging-and-claiming/07-convergence-and-await.md#the-predicate).
///
/// - **No condition 1**. Trigger capture writes a change's
///   ring rows in the writer's own transaction, so every commit at or below
///   `token` already has its rows in the ring, with an `origin_lsn` below its
///   commit, and conditions 2–4 see them.
/// - **Condition 2** — the active batch's ring table holds no row with
///   `origin_lsn <= token`. The active `ring_slot` is resolved from
///   `segment_pointer` in this same statement (so a concurrent seal can't
///   slip between the resolve and the scan), and each candidate slot's term
///   is written as `(select min(origin_lsn) from seg_N) <= token` — a
///   `Limit 1` plan over the `origin_lsn` index regardless of statistics —
///   never `exists(...)`, because the active slot grows continuously and no
///   `ANALYZE` cadence keeps a growing table's histogram current
///   (docs/staging-and-claiming/07-convergence-and-await.md#making-the-honest-question-cheap).
/// - **Condition 3** — no *non-active* slot holds a still-pending row with
///   `origin_lsn <= token`, under one definition of "pending": the row's
///   owning `segments` row has `state <> 'drained'`. This is `exists(...)`
///   (short-circuits on the first hit), because sealed/draining slots *do*
///   get a single-column `ANALYZE (origin_lsn)` on seal (see
///   `super::seal::seal_phase2`), so the planner has real statistics to seek
///   with. Deliberately **not** narrowed to "buckets not drained" or
///   "band-only" — a part-drained batch's whole slot counts as pending, the
///   safe over-report.
/// - **Condition 4** — the quarantine/poison band: no `poison_held` row with
///   `origin_lsn is null or origin_lsn <= $1` (a parked recompute-shaped row
///   carries no `origin_lsn` either).
/// - **Condition 5** — no 1-1 `JOIN` pending fan-out (`join1_fan_out`) with
///   `origin_lsn is null or origin_lsn <= $1`: its marker carries the
///   earliest origin of the `b` changes some of its rows don't reflect yet.
///
/// `origin_lsn = '0/0'` means "unknown, conservatively old" and is `<=` any
/// token, so plain `<=` gates a zero-origin row. A `NULL` `origin_lsn` means
/// the same and is tested explicitly (`origin_lsn is null or origin_lsn <=
/// token`): `NULL <= token` is `NULL`, which a `WHERE` filter or an
/// aggregate would drop instead of gating the row.
///
/// A capture trigger stamps every row it writes with
/// `pg_current_wal_insert_lsn()`, and a row a drain derives for a downstream
/// transform inherits the earliest origin of the changes that produced it
/// (unknown if any was). Rows of unknown origin stay `NULL`: a 1-1 build's
/// `NULL`-key `Recompute`s (ADR-0002's "What `live` promises" relies on them
/// gating every token) and the propagation of a write made outside a drain.
/// A missing origin can only make a wait longer, never let it return early.
///
/// The engine itself only polls through [`await_converged`], which inlines
/// [`converged_sql`] into its bounded poll; this typed, unbounded form is
/// for tests and harnesses that re-check once.
#[cfg(any(test, feature = "test-util", feature = "internals"))]
pub async fn converged_through(
    client: &impl GenericClient,
    token: PgLsn,
) -> Result<bool, StagingError> {
    let row = client
        .query_one(&converged_sql("$1", HeldScope::All), &[&token])
        .await?;
    Ok(row.get(0))
}

/// [`converged_through`] without condition 4: a key any definition holds in
/// quarantine, with its parked changes, doesn't gate the token. The ring's
/// pending rows (conditions 2 and 3) and every 1-1 `JOIN`'s pending fan-out
/// (condition 5) still do, so a key whose change is still failing, and not
/// yet held, keeps the token open until the key fuse holds it.
///
/// Test-only, for a harness that models held keys and so must settle
/// "converged except the held keys" rather than wait for a release that never
/// comes (the generative suite's held-key tier). Not an engine wait: the
/// engine never reports convergence across a parked key.
#[cfg(any(test, feature = "test-util", feature = "internals"))]
pub async fn converged_through_except_held(
    client: &impl GenericClient,
    token: PgLsn,
) -> Result<bool, StagingError> {
    let row = client
        .query_one(&converged_sql("$1", HeldScope::Ignored), &[&token])
        .await?;
    Ok(row.get(0))
}

/// [`await_converged`] without condition 4, as [`converged_through_except_held`]
/// checks. Test-only, like it.
#[cfg(any(test, feature = "test-util", feature = "internals"))]
pub async fn await_converged_except_held(
    client: &Client,
    token: PgLsn,
    timeout: Duration,
) -> Result<(), StagingError> {
    poll_converged(client, token, timeout, HeldScope::Ignored).await
}

/// Which held keys gate a convergence check's condition 4 (and which pending
/// fan-outs gate condition 5).
#[derive(Debug, Clone, Copy)]
enum HeldScope {
    /// Every definition's held keys and fan-outs.
    All,
    /// One definition's held keys and fan-outs ([`await_converged_for`]).
    Of(i64),
    /// No held key; every definition's fan-outs. Test-only
    /// ([`converged_through_except_held`]).
    #[cfg_attr(
        not(any(test, feature = "test-util", feature = "internals")),
        allow(dead_code)
    )]
    Ignored,
}

/// [`converged_through`]'s query, one boolean column, with the token spelled
/// as the SQL expression `token`: `$1` for the typed query above, or an
/// inlined `pg_lsn` literal for [`await_converged`]'s simple-protocol poll.
///
/// `held` scopes conditions 4 and 5 ([`HeldScope`]).
fn converged_sql(token: &str, held: HeldScope) -> String {
    // A NULL `origin_lsn` (a build's `NULL`-key `Recompute`, say) must gate
    // like `'0/0'`. Left implicit, `min(origin_lsn)` ignores NULL rows and a
    // bare `origin_lsn <= $1` in a `WHERE` clause excludes them: a false
    // `converged` the day a batch is recompute-only. `... or origin_lsn is
    // null` covers it in a form the `origin_lsn` btree index still serves (an
    // existence probe on the same index; a `coalesce(...)` wrapper would
    // rewrite the indexed expression). The outer `coalesce(..., false)` on
    // condition 2 is for the *empty*-table case: `min()` over zero rows is
    // NULL too, and that must mean "nothing to gate on", not "unknown, so
    // block everything".
    //
    // Conditions 2 and 3 read `segment_pointer`, not the `ring_slot_mirror`
    // sequence ring writers resolve their slot from. Between a
    // seal's phase 1 commit and its phase 2 mirror set, writers still land in
    // the slot the table already calls sealed; condition 3 gates those rows
    // like any other row in a sealed slot, so the table read is the right one
    // here. Don't switch this to the mirror.
    let condition2 = per_ring_table(" or ", |slot, table| {
        format!(
            "((select ring_slot from segment_pointer) = {slot} \
              and coalesce( \
                  (select min(origin_lsn) from {table}) <= {token} \
                  or exists (select 1 from {table} where origin_lsn is null), \
                  false \
              ))"
        )
    });

    let held_by = match held {
        HeldScope::Of(transform_id) => format!("transform_id = {transform_id} and "),
        HeldScope::All | HeldScope::Ignored => String::new(),
    };
    let condition4 = match held {
        HeldScope::Ignored => "select 1 where false".to_string(),
        HeldScope::All | HeldScope::Of(_) => format!(
            "select 1 from poison_held \
             where {held_by}(origin_lsn is null or origin_lsn <= {token})"
        ),
    };
    // Condition 5: a 1-1 `JOIN`'s pending fan-out, whose marker carries the
    // earliest origin of the `b` changes its remaining rows don't reflect
    // yet (`super::join_one_to_one::fan_out`), gates like a parked row.
    let condition5 = format!(
        "select 1 from join1_fan_out \
         where {held_by}(origin_lsn is null or origin_lsn <= {token})"
    );

    // Invariant this leans on: a physical `seg_N` only holds rows while it has
    // a `segments` row (the `exists (... segments ...)` term). A slot's rows
    // are appended only by writers that resolved it from `ring_slot_mirror`,
    // which names a slot with a registry row. Such a writer took its xid
    // before the read (`append::active_ring_slot`), so it holds the
    // successor's seal gate and retirement waits for it to settle. Retirement
    // (`retire::retire_drained_segments`) always deletes the `segments` row
    // and truncates the table atomically, in one transaction — so a populated
    // slot with no registry row is unreachable.
    // If that ever changed, such orphaned rows would silently *not* gate (the
    // `exists` is false) — a false `converged`.
    //
    // **A `'drained'` owner does not, on its own, clear a row.** A phase-gap
    // straggler
    // (docs/staging-and-claiming/03-sealing-and-the-fence.md#the-phase-gap-straggler)
    // can land in `r`'s slot *after* its owning segment's fence
    // (`s.fence_snapshot`) was captured. It can never become visible in that
    // immutable fence, so `s` can reach `'drained'` while the straggler sits
    // there, folded by nobody. Only a later batch's window
    // (`seal::fenced_window`) can claim it, and
    // that only runs once the successor itself seals
    // (`seal::seal_if_active_nonempty`'s empty-segment seals). So a
    // `'drained'` owner clears `r` only when `r` was visible in that owner's
    // own fence. Without this, a straggler landing right as the ring goes
    // quiet reports `converged` while its target never gets written.
    let condition3 = per_ring_table(" union all ", |slot, table| {
        format!(
            "select 1 from {table} r \
             where (select ring_slot from segment_pointer) <> {slot} \
               and (r.origin_lsn is null or r.origin_lsn <= {token}) \
               and exists ( \
                   select 1 from segments s \
                   where s.ring_slot = {slot} \
                     and (s.state <> 'drained' \
                          or (s.fence_snapshot is not null \
                              and not pg_visible_in_snapshot( \
                                  r.row_txid, s.fence_snapshot))) \
               )"
        )
    });

    format!(
        "select \
             not ({condition2}) \
             and not exists ({condition3}) \
             and not exists ({condition4}) \
             and not exists ({condition5})"
    )
}

/// "Is anything pending at all?" — the cheap gate
/// (docs/staging-and-claiming/07-convergence-and-await.md#ask-for-the-sign-not-the-number):
/// `exists(...)` over every slot's pending rows
/// ([`super::page::ring_row_pending_sql`]), short-circuiting on the first.
/// No token.
#[cfg(any(test, feature = "test-util"))]
pub async fn has_pending(client: &impl GenericClient) -> Result<bool, StagingError> {
    // A parked `poison_held` row is pending too (excluded from the active
    // batch until release replays it). So is a 1-1 `JOIN`'s pending fan-out.
    let prefix = pending_prefix_sql();
    let sql = format!(
        "with pfx as materialized ({prefix}) \
         select exists ({rows} union all select 1 from poison_held \
         union all select 1 from join1_fan_out)",
        rows = pending_rows_sql("1", ""),
    );
    let row = client.query_one(&sql, &[]).await?;
    Ok(row.get(0))
}

/// "How much is pending?" — observability only. **Never poll this**: it
/// counts every pending ring row, linear in their number. Every polled
/// consumer wants [`has_pending`] or [`converged_through`]'s sign, not this
/// number.
#[cfg(any(test, feature = "internals"))]
pub async fn pending_count(client: &impl GenericClient) -> Result<i64, StagingError> {
    let prefix = pending_prefix_sql();
    let sql = format!(
        "with pfx as materialized ({prefix}) \
         select (select count(*) from ({rows}) p) \
              + (select count(*) from poison_held) \
              + (select count(*) from join1_fan_out)",
        rows = pending_rows_sql("1", ""),
    );
    let row = client.query_one(&sql, &[]).await?;
    Ok(row.get(0))
}

/// Every ring row's physical identity (`tableoid:ctid`), whether it is
/// pending ([`super::page::ring_row_pending_sql`]), and whether the pending
/// range ([`super::page::ring_pending_range_sql`]) keeps it: the predicate
/// row by row, for tests that compare it against another reading of the
/// ring.
#[cfg(any(test, feature = "internals"))]
pub async fn ring_rows_pending(
    client: &impl GenericClient,
) -> Result<Vec<(String, bool, bool)>, StagingError> {
    let arms = per_ring_table(" union all ", |slot, table| {
        format!(
            "select r.tableoid::text || ':' || r.ctid::text, {pending}, {range} \
             from {table} r cross join pfx",
            pending = ring_row_pending_sql(slot, None),
            range = ring_pending_range_sql(slot, None),
        )
    });
    let prefix = pending_prefix_sql();
    let sql = format!("with pfx as materialized ({prefix}) {arms}");
    Ok(client
        .query(&sql, &[])
        .await?
        .into_iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect())
}

/// Every slot's pending ring rows `r` ([`super::page::ring_row_pending_sql`],
/// over `pfx`), as `select {columns}`, `filter` (` and …`, or nothing)
/// restricting them: one `union all` arm per slot, each read from
/// `xmin(S_P)` up ([`super::page::ring_pending_range_sql`]).
fn pending_rows_sql(columns: &str, filter: &str) -> String {
    per_ring_table(" union all ", |slot, table| {
        format!(
            "select {columns} from {table} r cross join pfx \
             where {range}{filter} and {pending}",
            range = ring_pending_range_sql(slot, None),
            pending = ring_row_pending_sql(slot, None),
        )
    })
}

/// Whether some change to `table` that carries an image and whose origin is
/// at or below `gate` hasn't drained yet: it sits in a ring slot a batch
/// still has to claim. The capture gate a
/// trigger install or widen records (`capture::gate`) holds a
/// definition's build while this is true, so no row staged by the replaced
/// capture function reaches a definition that starts applying with it.
///
/// "Pending" is [`super::page::ring_row_pending_sql`]'s. A row of unknown
/// origin (`NULL`) is conservatively old. `recompute`, `truncate`, `node_truncate`
/// and `schema_changed` rows carry no image a reader could miss a column of,
/// so they don't hold the gate.
///
/// A row held in `poison_held` doesn't count. Its release stages an
/// image-less `Recompute` (`quarantine::release_key`), so its images never
/// reach a reader, and it is held for the definitions whose key it is, never
/// for one whose build starts: a new definition holds no key, and a resume
/// deletes the resumed definition's held keys. A gate that waited on
/// one would hold a definition on another definition's quarantine.
///
/// Reads each slot from `xmin(S_P)` up for `table`'s rows: no index serves
/// `src_table`. It runs once per reconcile pass, and only for a gated table.
pub async fn table_changes_pending_through(
    client: &impl GenericClient,
    table: &str,
    gate: PgLsn,
) -> Result<bool, StagingError> {
    pending_through(
        client,
        table,
        gate,
        " and r.op not in ('recompute', 'truncate', 'schema_changed', 'node_truncate')",
    )
    .await
}

/// [`table_changes_pending_through`], counting every row of `table`, an
/// image-less one included: a `recompute` names its key as text, which an
/// enum relabel can leave naming a label that no longer exists, so
/// a relabel's resume waits for those too.
pub(crate) async fn table_rows_pending_through(
    client: &impl GenericClient,
    table: &str,
    gate: PgLsn,
) -> Result<bool, StagingError> {
    pending_through(client, table, gate, "").await
}

/// The statement behind [`table_changes_pending_through`] and
/// [`table_rows_pending_through`]: `ops` (` and …`, or nothing) restricts
/// which of `table`'s own rows count.
async fn pending_through(
    client: &impl GenericClient,
    table: &str,
    gate: PgLsn,
    ops: &str,
) -> Result<bool, StagingError> {
    let rows = pending_rows_sql(
        "1",
        &format!(" and r.src_table = $1{ops} and (r.origin_lsn is null or r.origin_lsn <= $2)"),
    );
    let prefix = pending_prefix_sql();
    let sql = format!("with pfx as materialized ({prefix}) select exists ({rows})");
    let row = client.query_one(&sql, &[&table, &gate]).await?;
    Ok(row.get(0))
}

/// Takes a watermark token: `pg_current_wal_insert_lsn()` on the caller's
/// own connection. The caller must run this *after* its mutation has
/// committed — taken any earlier, it would bound the write from below
/// instead of above, and [`await_converged`] could return before the write
/// is actually reflected
/// (docs/staging-and-claiming/07-convergence-and-await.md#watermark-tokens).
///
/// The *insert* position, not `pg_current_wal_lsn()`'s *write* position:
/// a writer with `synchronous_commit = off` gets its commit
/// back before its WAL is written, so the write position can still be below
/// the `origin_lsn` its capture trigger stamped (itself an insert position),
/// and a token taken from it would let the wait return before that change is
/// applied. Every WAL record of a transaction, its commit record included,
/// is inserted before the commit returns, whatever `synchronous_commit` says.
pub async fn watermark_token(client: &impl GenericClient) -> Result<PgLsn, StagingError> {
    let row = client
        .query_one("select pg_current_wal_insert_lsn()", &[])
        .await?;
    Ok(row.get(0))
}

/// Polls [`converged_through`] until it reports `true` or `timeout` is
/// exhausted. Backoff starts at 5ms and doubles to a 250ms ceiling
/// (monotonic — never resets within one call).
///
/// `timeout` bounds the whole call, including a poll that blocks (on a lock,
/// say) rather than returning: each poll runs under a
/// server-side `statement_timeout` of the remaining budget, but never less
/// than [`MIN_POLL_BUDGET`]; see [`poll_within_deadline`]. So a call always
/// makes at least one real check, even with a zero or spent `timeout`, and
/// a blocked poll overruns the deadline by at most that floor.
///
/// The engine's own workers do the actual draining; this only waits for
/// them. On timeout, returns [`StagingError::ConvergenceTimeout`].
///
/// Takes a plain [`Client`], not a transaction: each poll is its own
/// implicit transaction, and the timeout it sets must not outlive it.
///
/// Cluster-wide: a key any definition holds in quarantine keeps blocking a
/// token at or above its band (condition 4), as does any 1-1 `JOIN`'s
/// pending fan-out (condition 5). [`await_converged_for`] waits on one
/// definition's held keys and pending fan-outs only.
pub async fn await_converged(
    client: &Client,
    token: PgLsn,
    timeout: Duration,
) -> Result<(), StagingError> {
    poll_converged(client, token, timeout, HeldScope::All).await
}

/// [`await_converged`], with condition 4 counting only the keys the
/// definition `transform_id` holds in quarantine, and condition 5 only its
/// pending fan-outs. Whole-key poison is
/// per transform, so a key another definition holds is applied by this one
/// as usual and gives it nothing to wait for. Its own held keys still
/// block, as they block every cluster-wide wait. The ring's pending rows
/// (conditions 2 and 3) count in full, as for [`await_converged`]. The
/// self-check auditor waits with it on the definition it audits.
pub async fn await_converged_for(
    client: &Client,
    token: PgLsn,
    timeout: Duration,
    transform_id: i64,
) -> Result<(), StagingError> {
    poll_converged(client, token, timeout, HeldScope::Of(transform_id)).await
}

/// [`await_converged`]'s poll loop, with conditions 4 and 5 scoped by `held`
/// ([`converged_sql`]).
async fn poll_converged(
    client: &Client,
    token: PgLsn,
    timeout: Duration,
    held: HeldScope,
) -> Result<(), StagingError> {
    const INITIAL_BACKOFF: Duration = Duration::from_millis(5);
    const MAX_BACKOFF: Duration = Duration::from_millis(250);

    let started = crate::clock::now();
    let wait = Deadline {
        token,
        started,
        timeout,
    };
    // `PgLsn`'s `Display` is Postgres's own `X/Y` hex form: nothing to escape.
    let token_literal = format!("'{token}'::pg_lsn");
    let converged = converged_sql(&token_literal, held);
    let mut backoff = INITIAL_BACKOFF;
    loop {
        let rows = poll_within_deadline(client, &wait, &converged).await?;
        // Anything but a `true` reads as "not yet": fails closed, never early.
        if rows.last().and_then(|row| row.get(0)) == Some("t") {
            return Ok(());
        }
        let waited = crate::clock::elapsed(started);
        if waited >= timeout {
            return Err(wait.expired());
        }
        tokio::time::sleep(backoff.min(timeout - waited)).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

/// One [`await_converged`] call's deadline, and the error it expires into.
struct Deadline {
    token: PgLsn,
    started: Instant,
    timeout: Duration,
}

impl Deadline {
    fn remaining(&self) -> Duration {
        self.timeout
            .saturating_sub(crate::clock::elapsed(self.started))
    }

    fn passed(&self) -> bool {
        crate::clock::elapsed(self.started) >= self.timeout
    }

    fn expired(&self) -> StagingError {
        StagingError::ConvergenceTimeout {
            token: self.token,
            waited: crate::clock::elapsed(self.started),
        }
    }
}

/// The least server time any one poll gets, however little of the budget is
/// left. A zero `timeout` still means "check once", and the poll the backoff
/// times to land on the deadline is a real check. Callers lean on that:
/// generative's `quiesce` passes
/// what's left of its own budget, possibly nothing. A healthy poll takes a
/// few milliseconds; the floor leaves room for that and for a brief lock
/// wait (a segment retire's `TRUNCATE`, say), and bounds how far a poll
/// blocked for longer can run past the deadline.
const MIN_POLL_BUDGET: Duration = Duration::from_millis(250);

/// How far past the server's own `statement_timeout` [`poll_within_deadline`]
/// waits for the server to report it before giving up client-side. Only a
/// connection that has stopped delivering anything at all (a network stall)
/// ever reaches it.
const SERVER_REPORT_GRACE: Duration = Duration::from_secs(1);

/// Runs `statement` (one SQL statement, no parameters) under `wait`'s
/// remaining budget, or [`MIN_POLL_BUDGET`] if that's longer, returning its
/// rows.
///
/// The budget is enforced by the server, not by dropping the future: the
/// statement runs in the same simple-protocol message as a
/// `set_config('statement_timeout', …, true)` (`SET LOCAL`), which makes the
/// two one implicit transaction. Postgres starts a fresh statement timer
/// per statement of such a message, so the timer covers the whole of
/// `statement`, lock waits included, and the setting ends with the message.
/// When it fires the server has already abandoned the query and rolled the
/// implicit transaction back: the connection is idle and clean, so a pooled
/// one goes back to the pool as-is. Dropping a `tokio-postgres` future
/// instead would leave the query running server-side, and cancelling it
/// with a cancel token races the connection's next query.
///
/// A session `statement_timeout` shorter than the budget is kept, not
/// raised. A `57014` (`query_canceled`) that arrives once the deadline has
/// passed is the budget firing and becomes
/// [`StagingError::ConvergenceTimeout`]; the server's timer ran at least the
/// (rounded-up, floored) budget, which is at least the remaining budget, from
/// after it was computed, so it can't arrive earlier. One that arrives before
/// the deadline is someone else's (the session's own shorter
/// `statement_timeout`, a `pg_cancel_backend`) and stays a
/// [`StagingError::Db`], like any other failure. The poll sets no
/// `lock_timeout`, so a `55P03` is always the session's own.
///
/// [`SERVER_REPORT_GRACE`] past its budget, the poll gives up client-side
/// too, as a backstop for a connection that has stopped responding. That
/// abandoned request is still bounded server-side by the budget.
async fn poll_within_deadline(
    client: &Client,
    wait: &Deadline,
    statement: &str,
) -> Result<Vec<SimpleQueryRow>, StagingError> {
    let budget = wait.remaining().max(MIN_POLL_BUDGET);
    // Round up so the server can't fire before the deadline (and the floor
    // keeps it off 0, which would disable the timeout). The GUC's ceiling is
    // `i32::MAX` ms.
    let budget_ms = budget.as_nanos().div_ceil(1_000_000).min(i32::MAX as u128);
    let message = format!(
        "{}; {statement}",
        crate::locks::cap_timeout_sql("statement_timeout", budget_ms, true)
    );
    let messages = match tokio::time::timeout(
        budget.saturating_add(SERVER_REPORT_GRACE),
        client.simple_query(&message),
    )
    .await
    {
        Ok(Ok(messages)) => messages,
        Ok(Err(err)) if err.code() == Some(&SqlState::QUERY_CANCELED) && wait.passed() => {
            return Err(wait.expired());
        }
        Ok(Err(err)) => return Err(err.into()),
        Err(_) => return Err(wait.expired()),
    };
    // The first row is `set_config`'s; the caller's statement's rows follow.
    Ok(messages
        .into_iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::Row(row) => Some(row),
            _ => None,
        })
        .skip(1)
        .collect())
}

// --- Boundary marker: the loose observability view lives on the other side ---
//
// A "list every pending row" helper belongs *below this line*: it is a read
// view, not a fenced one, and must never be wired into [`converged_through`]
// or any other fenced/strict read above
// (docs/staging-and-claiming/07-convergence-and-await.md#no-loose-view-feeds-the-predicate).
