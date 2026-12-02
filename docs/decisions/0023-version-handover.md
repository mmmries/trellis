---
status: accepted
date: 2026-11-02
deciders: Michael Ries
---

# Version Handover

An instance's background processes (the staging worker and the drain threads,
in any number of processes) share one catalog, one staging ring and one claim
model. Two releases of Trellis may read the catalog differently, generate
different capture functions, or build and drain a definition differently, and
nothing in the claim model keeps them apart: claims are per segment bucket, not
per definition, and one staging leader generates the capture functions. A
deploy that starts the new release beside the old one, which is what
[Rolling deploys](../embedding.md#rolling-deploys) describes, would run two
engines over one instance.

This ADR settles which release runs an instance: the one that last claimed it. Every other release stands by, and the calls of its binary that change the instance's state refuse. Two versions never stage, drain or change state side by side.

## The rules

1. **The instance has an owner.** The catalog records the version of the binary that last claimed the instance (the crate version, the exact string), when it claimed, and whether the claim was an explicit rollback. A claim writes them in the transaction of its takeover work, so a kill leaves all of it or none.
2. **Every background process registers its version.** `worker_registry` holds one row per background process with its version, its roles and whether it stands by. It writes the row when it starts and on every pass (one per standby poll, 5 seconds), and removes it on a clean shutdown. A row is live while its heartbeat is within the reclaim TTL (30 seconds). The registry says who is alive; it doesn't decide who runs the instance.
3. **An explicit `migrate` claims the instance, at once, in either direction.** It doesn't wait for other processes and doesn't look for them. Under the handover lock, taken exclusive, it checks the catalog floor ([ADR-0024](0024-compatibility-floors-and-rollback.md)), runs the migrations it carries, runs the takeover work (the grammar-version and floor pauses, stored-layout conversions, a queued restore) and records itself as owner. A version below the catalog floor refuses and changes nothing. A `migrate` of the owner's own version finds nothing to run.
4. **An explicit rollback sticks.** A `migrate` that takes the instance from a newer owner, and the `rollback` command (ADR-0024), are explicit rollbacks. Only an explicit `migrate` undoes one. The `rollback` command's hold stops every background process at or above the release that ran it from creating, migrating or claiming the instance, rule 6's claim included. Any explicit `migrate` takes the instance and clears the hold.
5. **A background process newer than the owner claims by itself as it finds out, unless the owner was set by an explicit rollback.** So a deployment with no `migrate` step upgrades with none. A handle that runs no background work never claims.
6. **Any standing-by background process claims once the owner's version has been silent for the grace period,** older or newer, behind an explicit rollback or not. Silent means no live registry row of the owner's version and no claim by it; the time runs from the later of the two and restarts only when the owner changes. Such a claim is not an explicit rollback. The grace period is a setting, 10 minutes by default; it has to exceed the gap between a deploy's `migrate` and its first background process. A process below the catalog floor never claims.
7. **A process that isn't the owner stands by.** It stages nothing, drains nothing, dispatches no builds and runs no `self_check` job, and a leader releases the staging-worker lock. It checks again every standby poll. It waits rather than exiting, so an orchestrator doesn't crash-loop it.
8. **Every write is fenced.** Each write transaction of a background process or a state-changing call takes the handover lock shared, then checks the owner and the catalog floor ([ADR-0024](0024-compatibility-floors-and-rollback.md)) before it commits, so a claim stopped after a floor-raising migration leaves the old owner's writes refused. A claim holds the lock exclusive, so it waits for the writes in flight, and no write of another version commits after it. The handover lock's key is part of the cross-version protocol and never changes.
9. **Exact version match only.** Any difference in the version string is another version. There are no compatibility ranges or lists: they would again mix two versions' behaviour in ways that are hard to reason about.
10. **State-changing calls refuse from a version that isn't the owner,** from any handle: `apply` (define, `ALTER`, `PAUSE`, `RESUME`, `DROP`), `request_backfill`, `release_key`, `detect_capture_disruptions` and `self_check`. The error's code is `version_handover`, and its message names this binary's version, the owner and the remedy. Read-only calls keep working. A call of several transactions that a claim overtakes refuses on the next one with the earlier ones committed; each step is idempotent, so a retry under the owner finishes it.
11. **A release from before the claim is taken over through the catalog floor.** Such a release checks no owner, but stands by below the floor. A claim that finds one as the owner raises the floor to the first release with the claim first, waits until that release's processes have stood by and its transactions in flight have ended, and only then migrates and claims. `migrate` waits within a budget and fails if it runs out, leaving only the raised floor; a retry finishes. `migrate` never succeeds without owning the instance.
12. **Visible.** `status()` names the owner while this binary isn't it, and says which rule holds this binary back and what ends it. A background process logs when it starts standing by, why, and when it claims, naming the rule and the migrations it ran.

A schema that has never been migrated has no owner: `migrate` creates it, and a background process started first creates it the same way.

## A cross-version deploy

Run `migrate` with the new version where the deploy runs its migrations: the new version owns the instance from then on, and the old version's processes stand by within one standby poll. Capture never stops: the triggers keep staging changes in the application's own transactions. The first background process of the new version drains what was staged meanwhile; until it starts, targets don't update.

A deployment with no `migrate` step needs none: the first background process of the new version claims.

A rollback is the same deploy with the older version's `migrate`, and it sticks. Where a rollback runs no `migrate`, the older version's processes claim after the grace period.

An application that runs `migrate` at every process start, not once per deploy, makes every such start a claim: a process of the old version that restarts during a deploy takes the instance back until a process of the new version starts.

## Rejected

* **Document only.** [Rolling deploys](../embedding.md#rolling-deploys)
  promises a new worker can start beside the old one with no operator step, so
  the default deploy path would mix versions unguarded.
* **Refuse and exit.** An orchestrator crash-loops the process; standing by
  gives the same safety and lets the documented rolling deploy work.
* **Pause definitions.** It pauses the whole instance for a process-level
  condition and needs a false-positive study
  ([ADR-0027](0027-operating-principles.md), rule 3). Standing by and refusing
  calls pause nothing.
* **Each version drains what it knows.** A release's behaviour toward
  definitions it can't parse is fixed (it pauses them at attach), claims are
  per segment bucket rather than per definition, one staging leader generates
  the capture functions, and definitions both versions know would be written
  by two engines. It needs an epic-sized change to the claim and progress
  model, for a benefit only long-lived mixed fleets see.
* **The new version stands by until the old one is gone.** Deploy tools run migrations before the rollout and have no step after it, so the new version's `migrate` and its defines refuse exactly where a deploy runs them.
* **An older version's `migrate` waits for the newer one to go quiet, with a flag to force it.** A deliberate rollback is the common case and would wait out the grace period; the flag is one more thing to know mid-incident.
* **Every rollback sticks, the unprompted ones included.** A deploy slower than the grace period leaves the new version's processes standing by behind a claim nobody asked for.
* **A finalize step once every process is upgraded** (CockroachDB, MongoDB, Kafka). Each release would carry the previous one's behaviour, and the step has no place in an embedded deploy.
* **Each release tolerating the previous one's schema and behaviour** (GoodJob, River). It needs two code paths per change; standing by needs one check.

## Consequences

* Migration V9 is the first since 0.1.0: the migration set is no longer
  byte-identical to 0.1.0's (its V1 to V8 are), and 0.1.0 can't attach to a
  database migrated past it.
* Between a claim and the first background process of the owner's version, nothing drains: targets go stale by the length of the rollout and catch up after it, and the ring grows meanwhile. A wait for convergence that falls in that window times out.
* Where nothing explicit moves the instance (a rollback with no `migrate`, a deploy that failed after its `migrate`), nothing drains for one grace period.
* One role runs everything Trellis does: it alters Trellis's tables and owns the source tables.
* Every write transaction takes the handover lock shared and reads the owner. A claim waits for the longest write in flight.
* An owner whose processes are alive but can't do the work holds the instance: the registry says alive, not working.
* Two versions' `migrate` at the same moment both succeed, and the later one owns the instance.
* A call that a claim overtakes part way refuses with its earlier transactions committed.
