# Upgrading and rolling back

How to move a Trellis instance to another release, and back. Trellis's state
(its catalog, the staging ring, the hidden tables beside each target) lives in
your database, so a release changes that state.
[Version handover](decisions/0023-version-handover.md) keeps two releases from
running side by side, and
[ADR-0024](decisions/0024-compatibility-floors-and-rollback.md) records the
rollback design.

## Upgrading

The same steps work for the `trellis` CLI and for an application that embeds
Trellis:

1. **Run `migrate` with the new release** where the deploy runs its
   migrations (`trellis migrate`, `bin/rails trellis:migrate`, an Elixir
   release task that calls `Trellis.migrate!`). It claims the instance at
   once, whatever is running: it runs the release's migrations and its
   takeover work (pausing what the release can't run, converting stored
   layouts, a queued restore) and records the new release as the owner.
   Capture never stops: the triggers keep staging changes in your
   application's own transactions.
2. **Roll out the new release.** Its first background process (a
   `trellis run`, or an embedded handle with `staging` or `drain_threads`)
   drains what was staged meanwhile; until it starts, targets don't update
   ([the quiet window](#the-quiet-window)).
   Each process of the old release stands by within a poll (5 seconds): it
   stages, drains and builds nothing, and its state-changing calls (`apply`
   with a define, `ALTER`, `PAUSE`, `RESUME` or `DROP`, `request_backfill`,
   `release_key`, `detect_capture_disruptions`, `self_check`) refuse with the
   `version_handover` error code.

A deploy with no `migrate` step needs none: the first background process of
the new release claims the instance by itself, since it is newer than the
owner, runs the migrations as it claims, and logs which ran. Run Trellis as
[one role](recommendations.md#one-trellis-role): a claim whose role can't
alter Trellis's tables fails. The process logs why, `status()` carries it in
`migrations_pending.cannot_run`, `trellis run` stays up, and the process tries
again every 5 seconds.

`migrate`, and the first capture pass under the new release, re-create any
capture function the release generates differently, as the one Trellis role
that owns the sources. If a role that doesn't own them ran it, every
definition, new ones included, runs on the older release's functions, and
`migrate`'s output and the staging worker's log show
[T0255](errors.md#t0255-capturerefreshrefused).

A state-changing call an old-release process is in the middle of when the new
release claims, or when `migrate` raises the [catalog
floor](#the-catalog-floor), refuses at its next write with the
`version_handover` or `version_floor` code, and keeps the steps it had already
committed; making the call again under the new release finishes it.

While a release isn't the owner, `status()` carries `version_handover`, naming
this binary's version, the owner, whether an explicit rollback set it, the
owner's live processes by worker id, and when this release claims by itself,
if it will ([observability](observability.md#another-version-owns-the-instance));
`trellis status` prints it as a `Standing by:` line above the definitions, and
`trellis run` logs it to stderr. The definitions keep the statuses the owner
gives them. While the new release's migrations are pending,
`status()` carries `migrations_pending`, naming them; where the catalog can't
be read until they run, `status()` and `definitions()` refuse with the
`version_handover` code and the same names instead, and `trellis status`
prints them on a `Migrations pending:` line.

After the claim, a definition whose stored text the new grammar can't parse
pauses, with a `capture_failure` naming the refusal and the remedy: `DROP
TRANSFORM`, then define it again in the current grammar. A definition that
parses but fails one of the new release's define-time checks is left as the old
release left it at the claim, which does not run those checks again; rows
that arrive afterwards follow the new release's rules. Each release's notes list
both kinds of case, and every other change the claim makes to a definition
(one it pauses because it keys a table differently, or rebuilds because it
stores it differently), with the remedy. Every other definition carries on.

For an embedded fleet, [Rolling deploys](embedding.md#rolling-deploys) covers
the claim in detail, and
[Migrations and transactions](embedding.md#migrations-and-transactions) the
order of migrations and defines.

### From a release before 0.4.0

Releases before 0.4.0 don't check the owner, so the first claim by 0.4.0 or
later takes the instance from them once, inside its `migrate` (or a
background process's claim):

1. It raises the [catalog floor](#the-catalog-floor) to 0.4.0. The old
   release's processes stand by at their next poll, and its calls refuse
   with `version_floor`.
2. It waits until their registry rows age out (about 30 seconds: they don't
   say they stand by), the drains they had started finish (their claims go
   quiet), and every transaction they had in flight has ended.
3. It migrates and claims.

So that deploy's migration step takes about half a minute longer, more if
the old release was draining a large batch. One old build chunk can still
commit after the claim
([gap](known-correctness-gaps.md#an-old-releases-build-chunk-after-the-claim)). `migrate`
waits up to 60 seconds, apart from its call budget; past that it fails with
[T0256](errors.md#t0256-takeovertimeout) having raised only the floor, and
running it again finishes. A background process of the new release that
claims by itself waits as long as it takes.

Raising the floor is the point of no return: from then on the old release
drains nothing, and the floor stays at 0.4.0. If the deploy stops after it,
finish it forward: run `migrate`, then start a process of the new release.
Bump Trellis in a deploy of its own, so nothing else in that deploy can stop
it there.

### The quiet window

Between a claim and the owner's first background process nothing stages,
drains or builds: the old release's processes stand by, and the new one's
haven't started. Writes are unaffected: capture triggers keep recording
them, and targets are exact once the owner's worker catches up. When the owner's
processes are gone and no `migrate` hands the instance on (a rollback with no
`migrate` step, say), the window lasts until the grace period runs out and a
standing-by process claims.

Statuses don't change in the window: a `live` transform stays `live`, since
the status describes the transform, not the delay. `await_converged` on a
write made in the window waits it out, or times out
([T0189](errors.md#t0189-convergencetimeout)) first, and
`ring_oldest_undrained_age_seconds` climbs: the processes standing by keep
reporting the ring's gauges
([observability](observability.md#metrics)). Alert on the ring's age, not on
a status.

## Rolling back

Roll back the same way, with the older release's `migrate`, when it meets the
[catalog floor](#the-catalog-floor) (otherwise see [below the catalog
floor](#below-the-catalog-floor)): it claims the
instance from the newer one, and the claim sticks. A newer release's process
started meanwhile (a container that restarts) stands by instead of claiming
the instance back; the next `migrate` of a newer release ends it. A rollback
with no `migrate` step stands the older release's processes by until the
newer release has had no live process for the grace period
(`claim_grace_period`, 10 minutes by default; `trellis run --claim-grace-period
<seconds>`); then the first of them claims. `trellis run` runs no `migrate`,
so its start is never an explicit claim.

An application defines its transforms in its own migrations, and rolling its
code back doesn't roll those back: the definitions the newer release made, and
the catalog state it wrote, stay in the database, and the rolled-back
application's Trellis meets them.

Rolling a define migration back doesn't undo an upgrade either. The
`Trellis::Migration` and `Trellis.Migration` helpers can't reverse a statement
by themselves, so a migration written with them undoes its define in a `down`
that runs `PAUSE TRANSFORM` and `DROP TRANSFORM`: `bin/rails db:rollback` or
`mix ecto.rollback` of it drops the transform and its target table with the
target's data, and defining it again builds the target from empty.

### The catalog floor

The catalog floor is the oldest Trellis release that can read the instance's
catalog. 0.2.0 records it at 0.2.0, and a later release raises it only when it
changes the catalog in a way an earlier release can't read; its release notes
say so. Read it with:

```sql
select version from trellis.catalog_floor;  -- the instance's catalog schema
```

Every handle checks it, not only one that runs `migrate`: `migrate` before
it runs anything, and a handle that only connects (a worker the application
starts at boot, while a deploy step runs `migrate`) before it starts any
background work and before each state-changing call. A release below the
floor changes nothing:

- `migrate` and the state-changing calls (the same calls as in
  [Upgrading](#upgrading)) refuse with the `version_floor` error code, naming
  the floor and its own version:

  ```
  T0229: refused: the catalog floor is 0.5.0, the oldest Trellis version that can read this catalog, and this binary is version 0.4.0, so it changes nothing; run Trellis 0.5.0 or later
  ```

- Its background processes connect and stand by: they stage, drain and
  build nothing, register nowhere, and check again every 5 seconds, so an
  orchestrator doesn't restart them in a loop. `trellis run` stands by the
  same way, logging why to stderr.
- `status()` and the listings keep working. `status()` carries
  `below_catalog_floor`, naming the floor and this binary's version
  ([observability](observability.md#below-the-catalog-floor)), and
  `trellis status` prints it as a `Standing by:` line.

Roll forward to the floor or later. Nothing changed, and the newer release
attaches as before. To stay on the older release, leave the newer one with
[`rollback`](#below-the-catalog-floor) first.

A release at or above the floor attaches to a catalog a later release
migrated. It runs none of the later release's migrations and none of its own
again, and logs once which migrations it doesn't carry. It still refuses
(with the `internal` code) a catalog whose history doesn't fit its own
migrations: one it carries that ran with another name or checksum, or a gap
below its newest migration. A handle that connects without migrating
doesn't check the history: `migrate` does.

### Reading the floors

Each definition records its **floor**: the oldest Trellis release that can
run it, the latest release any construct, key space, option or hidden-table
layout it uses arrived in, or any argument value, type rule or key type
define's validation admitted it by
([ADR-0024](decisions/0024-compatibility-floors-and-rollback.md#recording-definition-floors)). `status()` reports it as `floor`
(`"major.minor.patch"`, in the Elixir and Ruby bindings too), and
`trellis status` prints it on each definition's line as `floor=`. Trellis
records it when a definition is defined, altered or rebuilt by a resume;
every definition that exists when floors are introduced has floor 0.2.0.

The release notes name the features each release introduces with a new
floor.

### Before rolling back

Under the newer release, before you deploy the older one:

1. Read each definition's `floor` from `status()` (or `trellis status`).
2. Pause and drop, still under the newer release, every definition whose
   floor is above the release you roll back to. Only a release that meets a
   definition's floor knows everything the definition owns, so only it can
   drop the definition completely
   ([ADR-0024](decisions/0024-compatibility-floors-and-rollback.md#rolling-back)).

Dropping a definition removes its target and the target's data, and rolling
forward again doesn't bring it back: the application migration that defined
it has already run, so define it again by hand, or roll that migration back
and forward.

If you skip this step, the older release pauses those definitions and runs
the rest. It never reads a definition above its own release, so one such
definition never stops the others or the process. When it attaches (`migrate`),
when its background process claims, and before each state-changing call,
it pauses each definition whose floor is above it, keeping any reason it was
already paused for. `status()` reports it `paused`, with its `floor` and a
`capture_failure` of kind `capture` naming the floor, the running release and
the remedy, and `trellis status` prints both:

```
  target=public.by_region status=paused floor=0.3.0 created_at=…
    paused reading public.orders since …: error="this release can't run transform public.by_region: its floor, the oldest Trellis release that can run it, is 0.3.0, and this binary runs release 0.2.0; roll forward to 0.3.0 or later, then RESUME it or DROP it there"
```

A definition stored under a grammar newer than the older release reads
([ADR-0018](decisions/0018-grammar-versioning.md)) pauses the same way, naming
its grammar version; when the older release meets its floor, it drops as
usual. A definition for which a newer release stored a value the older one
doesn't know (its status, its build, a build chunk's kind or cursor tag, a
partition correction's phase, a capture failure's kind) pauses the same way,
naming the value, and so does every definition reading a partitioned source
whose recorded partition tree the newer release stored in a shape the older
one can't read.

While it is paused, its target keeps its rows and stops updating, and a
definition reading that target reads it as it would any paused upstream: it
reports `catching_up`. The older release refuses to act on it, with the
`version_floor` error code, changing nothing:

- `RESUME TRANSFORM`, `ALTER TRANSFORM` and `self_check` of it refuse with
  the reason above while what the older release can't run is still stored.
  The pause itself replaces an unknown status or capture failure kind, so
  such a definition resumes under the older release.
- `DROP TRANSFORM` of it refuses whether it is paused or not. Only a release
  that meets its floor knows everything it owns, so only that release can
  drop it completely:

  ```
  cannot drop 'by_region': its floor is 0.3.0, the oldest Trellis release that can run it, and this binary runs release 0.2.0; only a release at or above the floor knows everything the definition owns, so roll forward to Trellis 0.3.0 or later and drop it there
  ```

- An `ALTER TRANSFORM ... DROP` of a field of a target it reads refuses too,
  since which columns it reads can't be known.

Roll forward to the floor or later, then `RESUME` it, which rebuilds it from
its sources, or drop it there. Rolling forward alone leaves it paused: it
resumes only when you resume it, like every other pause. A definition whose
floor the older release meets runs and drops as usual.

### Below the catalog floor

Every target is a deterministic transform of its sources, so the newer
release's state can be thrown away and rebuilt by the older one. Two steps:

1. Stop every process of the newer release, and keep them stopped. Then run
   its `rollback`: `trellis rollback --to <release>`, `mix trellis.rollback
   --to <release>`, `bin/rails trellis:rollback TO=<release>`, or
   `Trellis::rollback` with `rollback_plan` to list first. It lists what it
   drops and empties and asks you to type `rollback` (`--yes`, or
   `CONFIRM=yes` for Rails, without a terminal). It
   drops Trellis's schema, the capture triggers and the ledgers, empties every
   target (indexes, grants and triggers stay), and leaves a restore queue of
   the definitions ([schema dumps](embedding.md#schema-dumps)) and a version
   hold. It names each definition whose floor is above the release you roll
   back to.
2. Run the older release's `migrate` (a CLI before 0.4.0 has none: its
   `trellis run` migrates), then its workers. It creates its catalog, restores
   the queue and rebuilds every target from the source rows. A definition
   above its floor is stored paused, and its target stays empty.

The hold stops background processes of the release that ran `rollback`, and
of later releases, from creating, migrating or claiming the instance by
themselves, or raising its floor: they stand by and say why. An older release's processes claim as
usual. Any explicit `migrate` takes the instance and clears the hold, so a
newer container that runs `migrate` as it boots undoes the rollback.

What it costs:

- Targets are empty, then partial, until the rebuild ends (about 1 minute for
  1M source rows). Readers get wrong answers, not errors.
- Runtime state is gone: pauses, quarantined and held keys, pending
  backfills, `self_check` history, watermark tokens.
- Each source table is locked `ACCESS EXCLUSIVE` while its triggers drop, and
  each target while it is emptied. A long-open application transaction on a
  source makes the drop wait and retry, stalling that table's writers one
  lock timeout (50 ms) per try.
- After rolling forward, `RESUME` each definition the older release stored
  paused. A 1-1 one can't be resumed: drop it and define it again.

### To a release before 0.2.0

Restore a backup of the whole database taken before the upgrade. The restore
also discards every write your application made since the upgrade, not only
Trellis's.

Without it, the older release's `migrate` refuses the database: 0.2.0 marks
the catalog with an instance format version the older release doesn't know
(`refusing to attach: schema "trellis" was written by a newer Trellis
(instance format version 2)`). `trellis run`, `trellis apply`,
`bin/rails trellis:migrate`, the `Trellis::Migration` and `Trellis.Migration`
helpers and a release task that calls `Trellis.migrate!` all migrate first, so
each one stops with that error. A handle of such a release that connects
without migrating, such as a worker the application starts at boot, checks
nothing and runs on the newer database.
A rollback deploy's `bin/rails db:migrate` or `mix ecto.migrate` doesn't stop
it: every migration of the rolled-back application has already run, so no
helper runs. When a rollback to a release before 0.2.0 is possible, keep an
explicit Trellis `migrate` step in your deploy, as in
[Upgrading](#upgrading), so that a rollback deploy stops at it, and restore the
backup before starting the older release. From 0.2.0 on, the
[catalog floor](#the-catalog-floor) guards every handle, a worker that never
migrates included.
