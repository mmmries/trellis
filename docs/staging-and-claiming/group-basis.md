# The group basis: keeping an aggregate exact from deltas

← [Applying](05-apply-and-exactly-once-deltas.md) · up → [Staging and claiming](README.md)

How an aggregate target (and a `JOIN`'s `P` and `M` cells) is kept from signed
deltas with no per-row record. The rules R1 to R9 and Rx1 to Rx8, and why, are
in [ADR-0002](../decisions/0002-async-data-flow.md#aggregates-a-basis-per-group-kept-by-deltas);
column and statement detail is on the items of `staging::group_basis`.

## Where a group's state lives

The visible target holds the declared columns and the
`UNIQUE NULLS NOT DISTINCT` group identity, nothing else. A hidden table in the
catalog schema, `agg_<id>`, holds per group the row count `__n`, per distinct
argument its non-null count and its sum (`numeric` whatever the argument type),
the basis and stamp, and with `MIN`/`MAX` each extreme at the argument's type
under its own `__xbasis` and `__xstamp`. Readers get no grant on it and its
shape is internal; a drop removes it by definition id, and a resume drops and
recreates it. A write updates the hidden row, then the visible row (computed
from the partials and extremes), and skips the visible write when no value
changed.

## A page

1. **Stage.** One statement splits each ring row into sides (old image negated,
   new image; never folded per key, R2), evaluates the group and each argument
   on each (an expression over the image as the source's row type), and sums
   them per (group, `row_txid`, statement) into a temporary table, insertion
   sides' extremes apart from retraction sides' (Rx3). No lock is held yet.
2. **Lock (R1, I5).** One sorted statement inserts every group the sides and
   any image-less change name, and locks the ones that exist.
3. **Apply (R2, Rx2).** One later statement, whose `READ COMMITTED` snapshot
   sees every committed basis, adds each (group, transaction) sum to the
   partials if `__basis` doesn't see the transaction, to the extremes by
   `least`/`greatest` if `__xbasis` doesn't, both only above the truncate
   floor; upserts the visible row while `__n > 0` or deletes it; and returns
   per group the change it applied.
4. **Probe (Rx4, Rx5).** For each group whose retraction reached an extreme
   (or whose `NULL` extreme met a non-`NULL` retraction), one statement takes
   the snapshot and the stamp, reads each extreme as one index endpoint
   (`arg is not null`; a `NULL` group key matched as `NULL`, as the identity
   does), and stores them with `__xbasis` and `__xstamp`. It takes the
   source's `ACCESS SHARE` under `lock_timeout`; a timeout retries the page
   (I6, I7).
5. **Recompute.** An image-less change's groups (its key's current row's and
   its prior-image hint's) were locked in step 2 and are rewritten as below.

Each changed visible row reaches the target-mutation seam with its prior image.

## A `WHERE`

A plain aggregate's `WHERE`, and a `JOIN` side's own conjuncts of it
([join aggregate](../transforms.md#join-aggregate)), filter every side the
stage evaluates and every source read below: partials count member rows only,
so `J.matches` counts the joined rows `M` keeps. An image without a column
the predicate reads fails the stage, which holds its key, rather than reading
the column as `NULL`. Group naming stays unfiltered (the groups step 2 locks,
a recompute's groups, a build's enumeration), since an image may hold only the
group columns: a group whose rows all fail keeps a hidden row of zeros and no
visible row.

## Absolute writes

One sorted lock statement, then one statement that takes the snapshot and
the stamp, runs the source's `GROUP BY` over the groups and replaces their
partials, extremes, bases, stamps and visible rows (R1, R5, R6, Rx6). The
stamp is one past the newest segment, read in that statement
(`staging::seal::STAMP_SQL`). A build
updates the hidden rows in the order they are stored
([W2](../decisions/0028-locking-and-writing.md#w2-a-bulk-write-writes-in-the-destinations-order)).
Pages keep applying, against the new bases once it commits.

**The page's own transaction.** A page that recomputes or probes a group can
also write the group's source, when that is another definition's target. The
basis it stores counts the page's own transaction exactly when the page has
already settled that target, its truncate clear included: only then did the
read see the page's change, and a later page weighs the change's seam row
against the basis. Postgres's snapshot can't say: it counts the page's own
transaction exactly when a later one has completed. Each side of a `JOIN` keeps
its own basis, so its upstreams may settle on both sides of its step. A write
outside a page writes none of its sources.

A plain aggregate's fresh build or resume writes each group once
([ADR-0002](../decisions/0002-async-data-flow.md#an-aggregates-build-is-one-absolute-write-per-structure)):
its first statement takes the snapshot and copies the source's `GROUP BY` into
a temporary table, locking nothing. The ring statement follows. Then one
statement, in key order, covers the read's groups and the enumeration below:
it inserts each group with no hidden row with its values from the read, the
read's snapshot as its basis, and locks each that has one. The locked groups
are then rewritten by the replace above from a new snapshot, reading the
source by an index probe per group when they are few and the source has an
index on the group columns, else by one `GROUP BY`.

Over a partitioned source, each leaf of a tree as recorded is written this
way: the `GROUP BY` reads the leaf and the enumeration is routed to it. Those
two statements route and read under one set of settings, the pinned ones with the
session's path after them (`pg_catalog, pg_temp, "<schema>"`), which resolves
each name of the routing as the pinned settings do and each name of the read
as the session's do. The argument, and the conditions it checks before each
leaf, are on `group_basis::set_leaf_settings`; where they fail, the leaf takes
the three statements above, as the remainder and a leaf read through the root
always do.

What each covers (R8):

- **Build or rebuild**, the plan job's whole build
  ([builds](builds.md#an-aggregates-or-a-joins-build)): the target's
  groups, the source's, and those undrained ring changes' images name, old and
  new (a same-type rewrite fires no trigger, so a row can leave the group its
  insert's new image names with no change naming it again); over a partitioned
  source, one transaction per leaf and one for the rest. Every build reads
  the ring's images, with every hidden row that has no basis, in a statement
  after the one that reads the source, inside a savepoint it rolls back so
  no slot stays locked (`group_basis::read_ring_groups`).
- **Release** of a held key, in its own transaction: the groups
  `poison_held.agg_groups` names (all its parked images') and its current row's.
- **A page's `Recompute`**: step 5's groups, under the page's locks.
- **Partition correction**: the groups routed to the partition, including those
  an undrained page from before the DDL can create.

## `numeric` sums

The sum covers finite values; a `jsonb` map beside it counts the values off the
reference scale, per display scale (0 to 16383; none is negative), and each
`NaN`, `Infinity` and `-Infinity`, with no zero entries and `NULL` when empty.
The reference scale is the column's declared `s` (a negative `s` as 0) when the
hidden table is created, stored as the map column's comment, so a later retype
never changes a stored map's meaning; with no declared scale the map counts
every value. The count at the reference scale is the non-null count less the
map's counts. A `JOIN` product multiplies the counts by the match count
(`max(n, 1)` for `LEFT`). The visible `SUM` is `NULL` with no non-null value,
`NaN` or the infinity as Postgres's would be, else the finite sum at the largest
scale with a non-zero count; `AVG` divides it by the non-null count, as
`numeric_div` does. While a
`numeric(p,s)` argument's values are finite, no statement writes its map; a
build's shortcut for that case falls back under a savepoint on an off-scale
value, so it never changes a result.

A float or `interval` argument keeps the same partials, each value converted
exactly to one `numeric` (`staging::group_basis::exact_sums`). A float is its
exact decimal value at scale 1074, decoded from `float8send`; an `interval`'s
fields pack into one integer, `months × 10^120 + days × 10^60 + microseconds`,
which sums stay decodable from. Its reference scale is its kind's (1074, or 0),
so the map counts only the special values. The visible `SUM` casts the exact
sum to the float type or rebuilds the `interval` from its fields, raising when
out of range; the `AVG` divides the exact sum, truncated far past any rounding
boundary, or for an `interval` has the server divide it (`interval / float8`).

## Zero groups (R4, Rx7)

An all-zero group has no visible row, but its hidden row stays until the
contiguous drained prefix reaches its stamp and `__xstamp`: a change its basis
or a probe saw may not have drained. The prefix's fence must also see every
transaction they count, since [the page's own](#absolute-writes) can land in a
batch past the stamp. The maintenance loop's tombstone pass
(`staging::retire::collect_tombstones`) collects such rows `for update skip
locked`, so it never waits on a page; a page that meets one being deleted waits
and inserts it afresh. It skips an aggregate under a fresh build or a resume,
from the build's start to its commit
([ADR-0002](../decisions/0002-async-data-flow.md#an-aggregates-build-is-one-absolute-write-per-structure)).
While the ring is idle, a zero group stamped one past the empty active
segment lives until the next two seals.
A source `TRUNCATE` removes each group whose basis doesn't see it, extremes
included (Rx8; [05](05-apply-and-exactly-once-deltas.md#aggregate-groups-the-group-basis)).
