# Stage 6 — Cleanup: retiring a batch, and quarantining a killer change

← [Apply and exactly-once deltas](05-apply-and-exactly-once-deltas.md) · next → [Convergence and await](07-convergence-and-await.md)

**What this stage owns:** bounding storage, returning ring slots to service, and
keeping one undrainable change from wedging the system forever.

**The guarantee:** *no cleanup step can retire un-applied work.* Every removal is
gated on a proof that nobody can still need it.

## Retiring a batch

A slot is truncated once no writer that could land in it is in progress and
every row it holds is applied. Batches are fence windows, so a slot's rows can
belong to several batches, and retire asks about the slot, not about one batch.
A long transaction that never wrote the ring holds no slot back.

The rotation marks the old slot `retiring` and gives it a `rot_xid`: an xid
assigned after the mirror moved off the slot, so above every writer that read
it ([03](03-sealing-and-the-fence.md#the-pointer-writers-read-is-a-mirror)).
That xid is the seal's phase-2 bump. A `retiring` slot with `rot_xid` set
is truncated in three steps, each its own Read Committed statement, in this
order:

1. **(a) No writer is in progress.** No other in-progress transaction in the
   database holds a lock on `ring_slot_mirror` with an xid below `rot_xid`.
   Every writer reads the mirror after taking its xid, and that read takes a
   lock held to the end of its top-level transaction, so the lock names the
   writer. `pg_locks` gives the holder's xid in 32 bits; it is matched against
   the in-progress list of a fresh snapshot, never compared directly. When
   `xmin(now) > rot_xid`, (a) passes without reading `pg_locks`.
2. **(c) Lock:** `ACCESS EXCLUSIVE NOWAIT` on the slot. If the lock is held,
   the pass **skips** the slot and retries next pass: a blocking cleanup pass
   turns a slow drain into a stalled fleet.
3. **(b) Every row is applied.** No row of the slot has a `row_txid` at or past
   `xmax(S_P)`, or in `xip(S_P)` below `rot_xid`, where `S_P` is the fence of
   the contiguous drained prefix `P`. Every other row is visible in `S_P`, so
   its batch is drained. The slot's `row_txid` index answers both probes. The
   slot batch `P + 1` owns by its tag is excluded
   ([03](03-sealing-and-the-fence.md#the-scoping-bug-worth-knowing-about)).

(b) never runs on a snapshot taken before (a) passed or (c) was granted: that
snapshot hides a writer still in progress, which could then commit and pass
(a). One statement that reads `pg_locks` and the slot together is wrong.

The lock that (a) reads is undocumented Postgres behaviour, pinned on every
supported major by `retire_writers`'s
`the_mirror_read_takes_a_lock_retire_can_see`.

Then, in the same transaction: mark the slot `free`, `TRUNCATE` it, and create
its [`row_txid` index](02-the-staging-ring.md#the-objects) if it has none. The
update re-checks the slot is still `retiring`, so a racing reclaimer that freed
it first leaves nothing to match and nothing is truncated. Until the commit the
slot isn't `free`, so no flip rotates into it. `TRUNCATE` also makes an
`INVALID` index valid, which `IF NOT EXISTS` alone would skip.

A `retiring` slot without `rot_xid` never retires. The housekeeping pass's
rotation recovery gives it one: the mirror set, guarded on the pointer row
locked `FOR UPDATE`, then a fresh xid, each committed on its own.

**An upgrade from a release before the slot table** (0.4.x, one batch per
slot) derives it from the registry, in the migration that adds it, under the
claim's exclusive handover lock: the pointer's slot is `active`, a slot a
registry row owns is `retiring`, and any other is `free`. A `retiring` slot
whose owner is fenced takes the fence's `xmax` as `rot_xid`: the old seal's
bump came before that fence, so it is above every writer of the slot. One
whose seal was cut between its phases gets the bump from the seal's recovery.

**Registry rows are pruned by the drained prefix alone.** Rows below `P`'s own
row are deleted on each pass; `S_P` and everything above it stay, since batch
`P + 1`'s window and every pending read need `S_P`. A row's deletion is never
tied to a slot's truncation.

**A stuck batch stops reclaim instance-wide**, not per table: `P` can't pass it,
so no slot written to after it retires, the ring fills and seals fail. That is
why no failure class must leave a batch undrainable: a genuine schema error
pauses the definitions it reaches so the batch drains without them
([05](05-apply-and-exactly-once-deltas.md#failure-classification)), and
quarantine exists for everything that is *not* one. The one fallback that
re-claims instead is a halt that pauses nothing (see 05).

## Who runs the sweeps

The staging worker's maintenance loop seals on every tick (300 ms) and runs the
**housekeeping pass** every `housekeeping_interval` (5 s, and at most a sixth of
the reclaim TTL), whether or not the drain is busy. The pass:

1. recovers any crashed mid-seal batch's fence ([03](03-sealing-and-the-fence.md)),
   and any `retiring` slot's missing `rot_xid`;
2. reclaims claims older than the reclaim window (default 30 s);
3. retires eligible slots and prunes the registry;
4. collects the tombstones no change can still need, and the zero groups of
   group-basis aggregates and the zero `P` and `M` cells of `JOIN`s: those
   with no basis, or whose stamp the drained prefix has passed
   ([ADR-0002](../decisions/0002-async-data-flow.md) R4,
   [ADR-0019](../decisions/0019-join-transforms.md)). A `JOIN`'s zero `T`
   groups have no basis, so each goes once no writer holds it.

So a crashed seal is recovered within its 10 s age gate plus about 5 s, and a dead
claimant's buckets are freed within the reclaim TTL plus about 5 s. A full ring
does not change that: a refused seal still lets the pass run, and the pass is what
frees a dead claimant's hold on the oldest batch. A tombstone collection that
stopped at its per-ledger cap runs again on the next tick rather than 5 s later.
While the ring is idle, a tombstone stamped one past the empty active segment
lives until the next two seals.

The seal itself is the **liveness unblock for a saturated ring**: a seal that gets
`RingFull` runs retirement and retries once, so a ring full of retirable slots
never waits for the pass.

A deferred reclaim stays sound: every pending predicate counts non-`drained`
batches, so it adds latency, never false convergence.

## Quarantine: when a change deterministically kills its worker

A change that reliably crashes the apply must not wedge its batch forever — but
silently skipping it makes a caller waiting on that change wait forever, or worse,
be told it converged.

**1. Isolate before blaming.** On a non-transient, non-halting failure of a
page's apply or its `COMMIT` (a
halting one pauses its closure instead — see *What must never be quarantined*
below), the batch is bisected with `BEGIN … ROLLBACK` probes: each half is
applied on its own, and only a half that fails is split and probed again, down to
single records. A probe runs `SET CONSTRAINTS ALL IMMEDIATE` before its
`ROLLBACK`, so a deferred constraint on a target fails in the probe as it does
at `COMMIT`. Blame lands only on the specific key(s) that fail on their own, so
an innocent batch-mate is neither charged nor evicted. If no single key reproduces it, the page is
applied with each transform's share alone: every transform whose share fails alone, with the page's
error, is paused ([T0247](../errors.md#t0247-definitionfailsalone)), once the page applies without
them, and the page commits for the rest. Otherwise the error is surfaced, not blamed. Bisection finds a failing key in about `2·log2(n)` probes
rather than `n`, and a per-call probe cap bounds the rest.

Blame also names the **transform**: a key that fails alone is probed again
with the transforms reading its table left out but one, to find the one(s)
whose apply it fails in. One that fails with no reader alone fails only when
several apply it together: with two, both are charged; with more, each is left out in turn, and
every one whose absence lets it apply is charged. When no one is (two separate
failing pairs), nobody is, and the page is a drain holdup
([operations](../operations.md#a-page-that-fails-only-for-several-definitions-together)).
A failure in the source itself (an image that won't decode) fails for every reader,
and is charged once per transform that hits it.

**2. Count deaths per key, off the immutable rows.** Batch rows are immutable and
carry no counter, so the counter lives in its own table keyed by `(transform,
table, key)`. A **clean** drain clears the counters for the keys it applied, for
every transform that applied them, so a transient death does not accumulate
toward a false eviction.

**3. Evict past a threshold, and hold the work.** At `deaths >= N` (default 5; `0`
disables), the key is marked poisoned **for that transform**, its contribution
parked for it, and the batch recomputed **without it in that transform's apply**
and retried. Every other transform reading the key keeps applying it. Survivors
drain, the batch reaches `drained`, the ring keeps moving. A transform whose
poisoned keys reach the same threshold is quarantined; the count is its own, never
a sibling's.

**4. The parked work — not the marker — is the source of truth.** The marker is
*per transform and key*, and the transform's apply leaves the poisoned key out of
**every** later batch, so a later change to it in a different batch would vanish
for that transform when that batch retired. Therefore **every batch that leaves a
poisoned key out of a transform parks its own folded contribution for that
transform before it marks drained, in the same transaction**. The transform holds
one row per key, keyed `(transform, table, key)`, and each batch merges its
contribution into it, so a key held for good doesn't gain a row per batch:

```sql
-- inside the Phase-3 transaction, before the drained mark, in key order
INSERT INTO poison_held AS h (transform_id, src_table, key, seg_seq, old_image, origin_lsn, ...)
SELECT ... -- this batch's fold, restricted to keys poisoned for the transform
ON CONFLICT (transform_id, src_table, key) DO UPDATE SET
    seg_seq = least(h.seg_seq, excluded.seg_seq),  -- and the earlier batch's old_image
    origin_lsn = ...,  -- the earliest, or NULL once either is NULL
    ...;               -- earliest src_changed, deepest hop_gen, unions, greatest lsn
```

The row keeps exactly what the release reads (below), so merging loses nothing it
would need. Two pages parking the same key queue on its one row; they take the rows
in key order, so pages parking several keys never deadlock.

A batch parks for a transform only while the transform still holds the key: a
release or resume that deleted the key's rows after the batch was computed has
the key re-derived from its live row, and a row parked after it would be held
for a key nothing holds, blocking every later read.

The fold itself runs once per key per batch. A change every reader holds is
dropped from the batch.

It is deliberately **not** bucket-scoped: it parks the whole batch's contribution,
and a merge of the same contribution again changes nothing, so a co-worker on
another bucket parking the same rows waits on the key's row and leaves it as it
was.

**Release is operator-driven, one transaction** (`Trellis::release_key`): stage one
`Recompute` of the key into the active batch, then delete the transform's held row,
its marker, and its death counter for the key. Its first lock is a bump of the key's
table's version fence, which waits for every page holding the fence: a page that parks
a change for the key commits first and the release finds it merged into the row, one that
computed before the release misses its fence and computes again, and one that read
the key as held but the fence after the release parks nothing, since a page parks
only while the key's `poison` row is there. The
parked changes are not replayed: a replayed row would carry the releaser's `row_txid`,
not its source commit's, so a replay could regress a 1-1 ledger entry a later
Re-derive already moved past. The `Recompute` is a Re-derive of the key from its
current row on every target that reads it
([05](05-apply-and-exactly-once-deltas.md#the-ledger)): idempotent for a transform
that applied the key all along, and parked again for one that still holds it. It
keeps the held row's earliest origin position, so the key's band stays blocked
until the release actually drains — the key is never in neither place, which
would make the read-your-writes predicate lie ([07](07-convergence-and-await.md)).
The release's writes run under a savepoint taken after its definition-row lock.
On a group-basis aggregate and an aggregate over a `JOIN`, a recompute of the
key's groups that fails for the key's data rolls back to it and stamps the key's
marker as an eviction would, under the fence and row locks taken before it, so
no page parks for the key or evicts it before the commit
([ADR-0003](../decisions/0003-quarantine-storage-and-api.md#releasing-held-keys)).
A resume of the transform releases every key it holds: it deletes its held rows,
marker and death counters, and its rebuild re-derives the keys from the source.

**A held key blocks its own transform's band, not a sibling's.** The
cluster-wide await counts every transform's held rows, since it waits on
everything. A wait scoped to one transform (the self-check auditor's) counts only
that transform's, because a sibling applies the key as usual. A new transform's
capture gate (`table_changes_pending_through`) counts none: a held row is never
replayed with its images, and the new transform holds no key.

**What must never be quarantined.** The halting errors are deterministic yet
caused by the *declared schema*, not the data — a source key the drain can't use
(`NoPrimaryKey`, `UnsupportedPrimaryKeyType`), a tripped hop bound (a real value
cycle), an aggregate the group basis can't apply (`GroupBasisUnsupported`), and Postgres
refusing the drain's role a read or write (`42501`, row-level security or a
missing privilege). Every key
reproduces them, so quarantining would blame one key for nobody's fault and turn
a loud, actionable error into a key that blocks reads forever. Instead the drain
pauses the closure the failure reaches — left `paused` with a `capture_failures`
row of `kind` `halt` — and drains the batch without it, so the ring keeps
retiring and every other definition keeps converging
([05](05-apply-and-exactly-once-deltas.md#failure-classification)).

## The one sanctioned exception to immutability

A staged row naming a **dropped** table can never be applied: the apply raises a
definition-changed error before writing, so the batch never drains — leaking a
ring slot *and* blocking reads for its band forever.

The escape hatch is a targeted purge — delete that table's rows from every ring
table and the quarantine track — invoked only when a drain's live query finds no
table at the staged name. The same transaction pauses every reader of the table
not paused yet, with the capture pass's gone-table reason: the table may come
back under its name before any pass sees it gone, and `RESUME` rebuilds what the
purge dropped. It is the **only** sanctioned write to rows a batch has
still to apply while their definitions run, and worth marking as such in code
so nothing else grows into the exception.

Two other writes delete ring rows, neither while a definition could apply
them:

- **A logical restore.** When a `pg_restore` of the database is detected,
  one transaction pauses every definition and deletes every ring row, drained
  or not, with the segment registry, and marks every slot but the pointer's
  `retiring` with no `rot_xid`, so rotation recovery takes one of this
  cluster's before any retires (`capture::restore`). It locks the slot tables
  before the registry rows
  ([lock order](05-apply-and-exactly-once-deltas.md#lock-ordering-because-parallel-workers-will-overlap)).
  The rows carry the original cluster's positions and transaction ids, and
  the restored sources already hold their changes, which every definition
  rebuilds from on `RESUME`. That `RESUME` first resets the ordering state the dump carried: a
  1-1 ledger's `__applied_lsn` and `__basis`, and the truncate floors, and it
  recreates the hidden tables of a group-basis aggregate and a `JOIN`. An
  ordinary rebuild keeps `__applied_lsn`.
- **An enum relabel's `RESUME`.** The `RESUME` of a definition paused for an
  enum relabel deletes its tables' rows that every definition has already
  drained and that were staged before the relabel, which still hold the old
  label. Nothing applies a drained row again, but a group-basis or `JOIN`
  rebuild names groups from the images of every row left in a slot, and
  would fail to cast the old label
  ([capture drift — An enum value relabelled](capture-drift.md#an-enum-value-relabelled)).

## Failure matrix

| Crash point | Left behind | Recovery |
|---|---|---|
| worker during Phase 2 | batch stays `draining`; **that worker's** bucket claims go stale | the sweep deletes the stale claims and, if none remain, returns the batch to `sealed`. A co-worker's claims are untouched — a dead worker costs the fleet its own share, not the batch |
| worker errors (not a crash) at any phase | nothing applied — a fold error precedes every write, an apply error rolls back | the function that *took* the claim releases it on the spot, re-claimable in milliseconds, no TTL wait |
| worker mid-Phase-3 before commit | whole transaction rolls back | as above — exactly once, because apply and mark share one commit |
| worker after Phase-3 commit | its buckets' bits are set; batch is `drained` only once the mask fills | the batch is drained once every bucket lands, and its slot retires by the rule above |
| worker dies holding a claim already reclaimed | a second worker may claim the reclaimed buckets while the first still computes | the first's completion deletes zero claim rows → errors and rolls back; only the current claimant's apply commits |
| process restart with `draining` batches | every claim is stale by definition | the first idle sweep reclaims them |
| a staged row naming a dropped table | the batch can never drain | the targeted purge above |
| a claim of the instance by another version, mid-drain | the old version's drain and its release are fenced out; its bucket claims stay | the claim deletes them in its takeover work, so the owner re-claims at once ([04](04-claiming-and-the-fold.md#three-ways-a-claim-comes-back)) |
| reclaimer racing a reclaimer | — | the `ACCESS EXCLUSIVE NOWAIT` lock serializes, and the update to `free` is the claim |
