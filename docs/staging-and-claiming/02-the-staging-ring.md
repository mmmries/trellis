# Stage 2 — The staging area: an append-only ring of segments

← [Capture by triggers](01-capture-by-triggers.md) · next → [Sealing and the fence](03-sealing-and-the-fence.md)

**What this stage owns:** the physical shape of the durable worklist — how a
change is written, and why nothing on the hot path is ever updated or deleted.

**The guarantee:** *producers never coordinate with each other or with
consumers.* An append takes no lock beyond its own row insert, and no producer
can block a consumer or a seal.

## What replaced what

The obvious design is *one row per pending key*, merged on write:

```sql
INSERT INTO worklist (table, key, lsn, old_image, new_image) VALUES (...)
ON CONFLICT (table, key) DO UPDATE SET lsn = GREATEST(...), new_image = EXCLUDED.new_image, ...
```

claimed with `SELECT … FOR UPDATE SKIP LOCKED LIMIT n`, deleted on completion. It
does not scale: the claim convoys under drainer count, and every row is inserted,
updated, locked, and deleted — the worst possible workload for MVCC bloat.

The ring inverts it. **Producers append blind; merging happens at read
time.** The hot path never issues an `UPDATE` or `DELETE`. Throughput goes flat in
worker count instead of convoying, and the vacuum burden moves onto four small
metadata tables where autovacuum can keep up.

## The objects

```mermaid
flowchart LR
    P["segment_pointer\n(1 row: active_seq, active_slot)"]
    R["segments registry\n(1 row per live batch)"]
    S0["seg_0"]:::ring
    S1["seg_1"]:::ring
    S2["seg_2"]:::ring
    S3["seg_3"]:::ring

    P -.names.-> S2
    R -.describes.-> S0
    R -.describes.-> S1
    R -.describes.-> S2
    R -.describes.-> S3

    classDef ring fill:#1f6feb22,stroke:#1f6feb
```

**The ring tables** (`seg_0 … seg_{N-1}`, default N = 4, minimum 3) hold the
staged changes, created `WITH (fillfactor = 100, autovacuum_enabled = off)` —
defensible only *because* they are append + `TRUNCATE`, never `UPDATE`: no dead
tuples, no free space to reserve. Consequence, per
[07](07-convergence-and-await.md): disabling autovacuum also disables
**autoANALYZE**, so these tables have no planner statistics unless you write them.

**The `row_txid` index.** Each slot has a btree on `row_txid`, through which a
batch read finds its rows in the slot ([03](03-sealing-and-the-fence.md#the-fence)).
No migration creates it: the staging worker builds it only where no application
writer can reach the slot, so no writer ever waits on it. Retire builds it after
the truncate, under the lock it already holds; the flip builds it on the free
next slot before the pointer moves; and a slot holding rows gets it under
`SHARE NOWAIT`, on a connection of its own, once every writer that could reach
the slot has finished. Until a slot has a valid one (the genesis slot, slots
that held rows when an older release handed over) it is read by sequential
scan: slower, never different. `status` and the `ring_slot_unindexed` gauge
name such slots. It is the ring's only per-row index: a slot's retire drops
the `origin_lsn` index older rings carry, which would cost every append a
second btree and, without statistics, compete with `row_txid` in the
planner.

**The pointer** is a single pinned row (`id bool PRIMARY KEY DEFAULT true CHECK
(id)`) naming which ring slot is `active`. Writers don't read the row itself:
they read **its mirror**, a sequence (`ring_slot_mirror`) rotation sets to the
same slot. They read it inside their writing transaction and do not lock it —
see below.

**The registry** holds one row per batch from the drained prefix up: state,
fence, bucket split, timestamps. `seg_seq` is monotonic and **never reused**; the
physical `ring_slot` is. Every ordering argument is in `seg_seq`, never slot
number — that is what makes slot reuse safe.

**The slot table** (`ring_slots`) holds each slot's reclaim state: `active` (the
pointer's), `retiring` (rotated away, with the `rot_xid` retire waits on) or
`free`.

## The append

```sql
INSERT INTO seg_<active> (src_table, key, op, lsn, old_image, new_image,
                          origin_lsn, src_changed, hop_gen)
VALUES (...), (...), ...;
```

No `ON CONFLICT`, no merge, one row per raw change. Three columns are supplied by
the *table definition* rather than the producer, which makes them free:

| Column | How it is populated | Why not client-side |
|---|---|---|
| `row_txid` | `DEFAULT pg_current_xact_id()` | it must be the writer's real top-level xid at statement time — this is the fence ([03](03-sealing-and-the-fence.md)) |
| `appended_at` | `DEFAULT now()` | the latency origin. Stamping it on the registry row instead would make an in-flight writer hold the row a seal must fence, so every seal would wait on every writer |
| `route` | `GENERATED ALWAYS AS (hash(src_table ‖ 0x1f ‖ key) & 0x7fffffff) STORED` | the partition key ([04](04-claiming-and-the-fold.md)) |

All three ride the insert that is happening anyway: no extra statement, no round
trip, and — decisively — **no extra lock**.

`route` must reach **every producer** ([below](#the-producers)), and they do
not share a code path: capture triggers append server-side via
`INSERT … SELECT`, and the others append client-rendered `VALUES` tuples
(`staging::append::append`). A client-stamped route would be rendered
twice in two languages, and the first divergence lands one key in two
partitions. A generated column is the only shape with a single definition.

It is **stored, not recomputed at read time**. `hashtextextended` is immutable within a
build but not across major versions, so a batch drained partly under one hash and
finished under another would re-apply every row that changed bucket — corruption
on a non-idempotent delta path.

## The producers

Every producer appends into the active segment. Capture triggers insert
server-side; every other producer calls `staging::append::append`:

| Producer | What it appends | Carries images? |
|---|---|---|
| Capture triggers | the source change, in the writer's transaction | yes — `old_image` and/or `new_image`, and `transition_images` where a re-read's images aren't the statement's own ([01](01-capture-by-triggers.md#every-transition-row-counts-once)) |
| Downstream propagation (every target write, a page's, a build's or a release's, through the target-mutation seam, `staging::target_mutations`) | a bare recompute trigger, or the change itself for a target on the seam's image feed | **no**, except on the image feed ([04](04-claiming-and-the-fold.md)) |
| A 1-1 build's keys with a `NULL` part, which no chunk reaches (`staging::build`) | a bare recompute trigger | **no** |
| Releasing a quarantined key (`staging::quarantine::release_key`) | a bare recompute trigger carrying the parked rows' prior-image hint | **no** |

That split matters. An **image-less row** is not a change — it asserts nothing
about the row's state, only "recompute this key." The fold treats the two kinds
differently; the bug from conflating them is in
[04](04-claiming-and-the-fold.md).

Note the second row: **a worker doing downstream propagation appends into the
*active* segment — never the batch it is draining.** That makes a claimed batch
immutable, the foundation of [05](05-apply-and-exactly-once-deltas.md).

## Why the pointer is read but not locked

The instinct is to lock the pointer so a writer cannot read it while rotation
flips it. Do not: that serializes every append against every rotation, and the
pointer is the hottest row in the system.

Instead, **a stale read is expected, and the fence accounts for it.** A row
that lands in the slot rotation just moved away from is still read: a batch is
the rows its fence shows first, in any slot
([03](03-sealing-and-the-fence.md#the-fence)). What a stale read costs is
reclaim's: the old slot can't be truncated until that writer ends. Writers read
the [mirror](03-sealing-and-the-fence.md#the-pointer-writers-read-is-a-mirror)
after taking their xid, so retire can tell which ones might still land in a
slot.

The central trade: *pay for stale reads once, in a read-time fence, instead of
paying for coordination on every append.*

## What is mutable, and why that is the whole point

| Table | Written how | Vacuum posture |
|---|---|---|
| ring tables | INSERT + TRUNCATE only | `autovacuum_enabled = off`, `fillfactor = 100` |
| pointer | UPDATE once per seal and per rotation | aggressive autovacuum, `fillfactor = 90` |
| registry | UPDATE per state transition | aggressive autovacuum, `fillfactor = 70` |
| slot table | UPDATE per rotation and retire | aggressive autovacuum, `fillfactor = 70` |
| claims | INSERT per claim, DELETE per completion | aggressive autovacuum, `fillfactor = 70` |

Bloat lives on four small tables where vacuum is effective, while nothing holds
the vacuum horizon back: a long snapshot (a `pg_dump`), a replication slot's
`xmin`, or a standby with `hot_standby_feedback` and an open query keeps their
dead rows, and those of hot ledger and group rows, until it ends. A
high-volume table that is also the hot-update table needs constant vacuum
tuning forever.

## Ring size and growth

The ring is finite (default 4 slots). Rotation into a slot that is not `free` is
**deferred**, never forced: it would truncate un-applied work. Seals and drains
go on, and writers stay on the active slot, which grows until retire frees the
next one in the transaction that truncates it
([06](06-cleanup-and-reclaim.md#retiring-a-batch)).

The slots bound their number, not their bytes, so the ring grows while reclaim
waits; [recommendations — Ring sizing](../recommendations.md#ring-sizing) sizes
the disk for it.
