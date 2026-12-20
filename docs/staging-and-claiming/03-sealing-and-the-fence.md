# Stage 3 — Sealing: turning an append stream into immutable batches

← [The staging ring](02-the-staging-ring.md) · next → [Claiming and the fold](04-claiming-and-the-fold.md)

**What this stage owns:** cutting the continuous append stream into immutable
batches, proving every appended row belongs to exactly one, and rotating
writers from slot to slot.

**The guarantee:** *every staged row is claimed by exactly one batch — none in
two (a double apply), none in zero (lost work).* Both failure modes are silent,
so this is the part most likely to be got subtly wrong.

## The state machine

```mermaid
stateDiagram-v2
    [*] --> active : the pointer's segment
    active --> active : producers append blind
    active --> sealed : seal (one transaction, no guard)
    sealed --> draining : claim
    draining --> draining : heartbeat
    draining --> sealed : reclaim (heartbeat stale)
    draining --> drained : apply ∪ mark, one txn
    drained --> [*] : pruned below the drained prefix
```

One function is the single source of truth for which edges are legal. Keep that
function; a state machine whose transitions are spread across call sites cannot
be reviewed.

## Why a batch is not a table

The instinct is: flip the pointer to a new slot, and declare the old slot a
complete batch. A writer may have read the pointer *before* the flip and commit
its insert into the old slot *after* it. That row is applied twice or never,
both silently. Locking the pointer is exactly the coordination
[02](02-the-staging-ring.md) refuses to pay for. So a batch is defined in
**transaction-visibility space**, not table space, and the seal never moves the
pointer at all.

## The fence

Every ring row carries `row_txid`, force-assigned by `DEFAULT pg_current_xact_id()` —
the writer's real top-level transaction id. The seal records a **transaction
snapshot** `S_k` on the registry row (`fence_snapshot`). The batch is then:

> **Batch *k*** = every ring row, in any slot, **visible in `S_k`** and **not**
> visible in `S_{k-1}`.

A row belongs to the first fence that shows it. Fences are taken in order and
only grow, so no two batches claim a row, and every committed row is claimed by
the first fence taken after its commit. A writer still open at `S_k`, whether
in its in-progress list or at or above its `xmax`, is in no fence yet and lands
in a later batch.

A slot is read by `row_txid`: from `xmax(S_{k-1})` up to `xmax(S_k)`, plus the
ids in progress at `S_{k-1}`, inlined as `xid8` literals, through the slot's
[`row_txid` index](02-the-staging-ring.md#the-objects) where it has one and by
sequential scan where it doesn't. The ring has no planner statistics, so a long
in-progress list would plan a sequential scan even with the index: a read
with any such literal turns `enable_seqscan` off for its one statement. The two
visibility tests then decide. With no batch below *k* (genesis, a restore)
`S_{k-1}` is empty. A fence the window needs that isn't there fails loud
([T0258](../errors.md#t0258-missingfence)).

### The scoping bug worth knowing about

A release before 0.5.0 sealed in two phases and recorded the batch's slot on
its registry row (`ring_slot`). Such a batch keeps the read it was sealed
under: its own slot **without** the `NOT visible in S_{k-1}` filter, and
nothing from the slot its successor owns. Every other slot is read as above.
An upgrade reads each such batch as it was sealed; a batch this release seals
has no tag.

The two terms go together. A writer that resolved the pointer between the old
flip's `COMMIT` and the capture of `S_k` writes into the *new* slot and can
commit before `S_k` is taken. Batch *k* skips that slot, and batch *k+1* reads
it with no lower filter, so the row is *k+1*'s. Filter the new slot uniformly
and *k+1* discards the row as visible in `S_k`, while *k* never reads it: the
work is gone. Drop the skip instead and both batches claim it.

## The seal

The seal is **one transaction**:

1. lock the pointer row `FOR UPDATE`, so two sealers take turns. The pointer
   comes first, before any `segments` row, as a restore's response takes it
   ([lock order](05-apply-and-exactly-once-deltas.md#lock-ordering-because-parallel-workers-will-overlap));
2. fence the active row with the statement's own snapshot `S_k`, and size the
   batch over that window **in the same statement** (below);
3. insert the next active row, untagged;
4. move `active_seq` to it.

It needs no free slot and waits on no writer: a row committed after `S_k`, in
any slot, is in a later batch's window. Nothing about rotation is read, so a
full ring, a dump or a long transaction never holds a seal back.

The fence is written only on a row still `active` with no fence, so it is
immutable once published. A seal that matches zero rows is **`Raced`**: another
writer of the registry changed the row first.

> **Invariant:** a fence is written once, by the statement that sizes its batch.

A row an older release left `sealed` without a fence (its crash between the two
phases) is completed first, as that call's seal: fenced and sized the same way,
over its tagged window. The drain never claims it before then
([04](04-claiming-and-the-fold.md#partitioning-a-batch-across-workers)).

### The batch is sized when its fence is published

A batch's sizing is `row_count`, `has_truncate` (the truncate barrier,
[truncate-propagation-spec.md](truncate-propagation-spec.md)),
`has_schema_change`, the window's source tables, and `bucket_count` (the
partition, [04](04-claiming-and-the-fold.md)). All describe the batch's
**contents**, which only its fenced window fixes. So the statement that
publishes `S_k` also sizes the batch:

```sql
WITH snap AS MATERIALIZED (SELECT pg_current_snapshot() AS s),
batch AS (<fenced window of batch k, under snap.s>),
decided AS (SELECT count(*) AS row_count,
                   coalesce(bool_or(op = 'truncate'), false) AS has_truncate, ...
            FROM batch)
UPDATE segments SET state = 'sealed', fence_snapshot = snap.s,
       row_count = decided.row_count, has_truncate = decided.has_truncate,
       bucket_count = CASE WHEN decided.has_truncate THEN 1
                           WHEN decided.row_count >= MIN_ROWS_TO_SPLIT THEN SEG_BUCKETS
                           ELSE 1 END, ...
FROM decided
WHERE seg_seq = k AND state = 'active' AND fence_snapshot IS NULL;
```

Every row in the window committed before `S_k`, so the answer is final.
Whoever sees the fence sees the sizing. `bucket_count` comes from the row count
and configuration alone, never from the live-worker registry.

The same statement queues a `truncated` partition correction for each
`node_truncate` marker in the window (a leaf or middle of a partitioned source
truncated, [01](01-capture-by-triggers.md#a-partitioned-sources-truncate)),
unless an unstarted correction of the node is already queued. The fence is
published once, so each marker is read once.

> **Invariant:** a batch's sizing is decided over its fenced window, in the
> statement that publishes its fence.

## Who seals, and when

The staging worker's maintenance loop calls `seal_if_due` on every tick (300 ms
by default, `maintenance_interval`). It seals when the **idle rule** holds: some
committed ring row is in no fence. Against the newest fence `S_N`, each slot is
asked for a row with `row_txid` at or above `xmax(S_N)`, or in `xip(S_N)`,
through its `row_txid` index. A tick with nothing new adds no fence, and an
open writer's rows make nothing due until it commits.

The `xmax` arm is load-bearing. `xmax` is `latestCompletedXid + 1`, not the
next unassigned id, and the in-progress list holds only xids below it. A writer
that took the highest xid around before `S_N` is neither shown by `S_N` nor in
its list; once it commits, only the range finds it.

While the active row is tagged (the batch an upgrade inherited), any row in its
own slot makes a seal due: a tagged batch reads its slot whole.

**A batch is not a transaction** — it is everything committed since the last
fence, so a trickle seals on the next tick and a bulk workload accumulates
larger batches. Batch size adapts to load without a knob.

## Rotation

Rotation moves writers to the next slot so that old slots can be truncated
([06](06-cleanup-and-reclaim.md#retiring-a-batch)). It is a maintenance step of
its own, run on the tick after the seal, and nothing waits on it. It is due
when the active slot holds a row and has been active for `RING_ROTATE_AGE`
(1 s). It runs in three steps, each committed on its own:

1. **The flip.** The active slot goes `retiring`, the next one `active`, and
   the pointer's slot moves to it. The next slot's `row_txid` index is built
   first if it has none: the slot is free, so empty, and no writer reaches it
   before the mirror set.
2. **The mirror set** (below), guarded on the pointer row locked `FOR UPDATE`.
3. **`rot_xid`**: a fresh xid, recorded write-once on the old slot.

A rotation cut between its steps leaves a `retiring` slot with no `rot_xid`.
Every rotation first finishes such slots with steps 2 and 3, and a flip is
refused while one exists. One transaction can't do steps 2 and 3: its row lock
would assign its xid before the set.

When the next slot isn't `free`, rotation is **deferred**: it runs one
retirement pass and tries again. Still deferred, writers stay on the active
slot, which grows, and the staging worker reports
[T0185](../errors.md#t0185-ringfull) once it persists. Seals and drains go on.

### The pointer writers read is a mirror

Writers never read `segment_pointer`. They read `ring_slot_mirror`, a sequence
holding the same slot, with `pg_sequence_last_value()`, in the statement that
first assigns their xid (`pg_current_xact_id()`). Sequence reads are not
transactional, so the value is the latest one at every isolation level. A
plain `SELECT` at `REPEATABLE READ` or `SERIALIZABLE` answers from the
transaction's snapshot, which can be any number of rotations old. The capture
trigger runs at whatever level the application chose.

Rotation sets the mirror before it takes `rot_xid`, which is what retire relies
on:

> A writer that read the old slot did so before the set, hence before `rot_xid`
> was assigned, hence with an xid below `rot_xid`.

**The writer contract.** Every transaction that inserts into a slot assigns
its xid, then reads the mirror, in that transaction, before the insert, at
every isolation level. The capture trigger and `staging::append` are the only
two writers. The read also takes a lock on the sequence that lasts until the
top-level transaction ends, which is how retire recognises a writer still in
progress ([06](06-cleanup-and-reclaim.md#retiring-a-batch)). A writer that
skips the mirror is invisible to retire.

The set is guarded to the pointer still naming the slot read before it. It
always matches, because a flip is refused until every earlier rotation has its
`rot_xid`; the guard keeps a stalled call from dragging the mirror back.
`segment_pointer` stays the registry's authority for the seal, rotation and
convergence, which run at `READ COMMITTED`.

## Crash recovery

| Crash point | Left behind | Recovery |
|---|---|---|
| producer mid-append | nothing (rolls back with its transaction) | — |
| sealer mid-seal | nothing (one transaction) | the next tick seals |
| rotation after the flip, before the mirror set or `rot_xid` | a `retiring` slot with no `rot_xid`, and possibly the mirror still naming it, so writers keep landing there | the next rotation step finishes it first; every writer that landed there took its xid before the set |
| an older release's sealer between its two phases | a `sealed` row with no fence | the drain skips it, and the first seal of this release completes it |

## What is load-bearing here

- **A per-row writer identity the store assigns**, not one the client supplies —
  `pg_current_xact_id()` in a column default. The fence window depends on it.
- **Snapshot isolation with an inspectable snapshot.** Trellis relies on
  `pg_snapshot`; under "read committed" alone the window has no meaning.
- **The fence and the sizing in one statement**, so whoever sees one sees the
  other.
- **A snapshot-independent pointer read, after the writer's xid exists**, and
  the mirror set before `rot_xid`, so retire can tell every writer of a slot.
- **The boundary is tested directly.** Named tests hold a writer open across a
  seal, across a full wrap of the ring, past a fence's `xmax`, and at
  `REPEATABLE READ`; none of these writers appears unless a test holds one
  open on purpose.
