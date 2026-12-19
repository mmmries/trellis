-- Each ring slot's reclaim state (ADR-0002; docs/staging-and-claiming/06-cleanup-and-reclaim.md).
--
-- A slot is `active` (the pointer's), `retiring` (rotated away, waiting to be
-- truncated) or `free` (truncated, ready for the next flip). `rot_xid` is a
-- transaction id assigned after the rotation's mirror set, so every writer
-- that landed in the slot has an xid below it; it is written once, and a
-- `retiring` slot without it never retires. `rotated_at` is when the slot
-- went `retiring`.
--
-- Seeded from the registry as the claim derives it: the pointer's slot is
-- `active`, a slot a registry row owns is `retiring`, any other is `free`. A
-- retiring slot whose owner has a published fence takes that fence's `xmax`
-- as `rot_xid`: the owner's seal bumped an xid after its mirror set and
-- before the fence, so `xmax` is above every writer of the slot. One whose
-- owner has no fence yet gets its `rot_xid` from the seal's recovery.
--
-- Runs again harmlessly (a test re-runs the migrations after V15): a slot
-- already recorded keeps its row.
--
-- Raises the catalog floor to 0.5.0: from here a registry row outlives its
-- slot's truncation, and an older release's retire would truncate a slot
-- by a drained registry row that no longer owns it.
create table if not exists ring_slots (
    slot smallint primary key check (slot between 0 and 3),
    state text not null check (state in ('free', 'active', 'retiring')),
    rot_xid xid8,
    rotated_at timestamptz,
    constraint ring_slots_rot_xid_retiring check (state = 'retiring' or rot_xid is null)
) with (
    fillfactor = 70,
    autovacuum_vacuum_scale_factor = 0.0,
    autovacuum_vacuum_threshold = 10,
    autovacuum_analyze_scale_factor = 0.0,
    autovacuum_analyze_threshold = 10
);

insert into ring_slots (slot, state, rot_xid, rotated_at)
select s.slot,
       case when s.slot = p.ring_slot then 'active'
            when o.owned then 'retiring'
            else 'free' end,
       case when s.slot <> p.ring_slot and o.owned and o.all_fenced then o.xmax end,
       case when s.slot <> p.ring_slot and o.owned then coalesce(o.sealed_at, now()) end
from generate_series(0, 3) s (slot)
cross join segment_pointer p
cross join lateral (
    select count(*) > 0 as owned,
           bool_and(g.fence_snapshot is not null) as all_fenced,
           max(pg_snapshot_xmax(g.fence_snapshot)) as xmax,
           min(g.sealed_at) as sealed_at
    from segments g where g.ring_slot = s.slot
) o
on conflict (slot) do nothing;

-- Only the registry-row retire rule read these.
alter table segments drop column if exists seal_step2;
alter table segments drop column if exists late_rows;

update catalog_floor set version = '0.5.0'
 where string_to_array(version, '.')::int[] < '{0,5,0}';
