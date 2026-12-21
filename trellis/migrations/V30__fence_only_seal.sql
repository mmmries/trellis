-- Fence-only seals (ADR-0002; docs/staging-and-claiming/03-sealing-and-the-fence.md).
--
-- A seal now records a fence and nothing else, so the registry row it
-- inserts owns no ring slot: `ring_slot` is null on every row this release
-- creates. A row with `ring_slot` set was created by a two-phase seal and
-- owns that slot; the window reads it with that tag.
--
-- `ring_slots.rotated_at` of the `active` slot is when it became active,
-- which rotation's age test reads; of a `retiring` slot, when it rotated
-- away.
--
-- `ring_slots.retired_rot_xid` is the `rot_xid` of the slot's last retired
-- lifetime: every row it truncated came from a writer below it. Self-check
-- reads it to tell whether a held key's parked rows may be gone, now that a
-- batch names no slot.
--
-- Declares no catalog floor: V28 already raised it to 0.5.0, so no older
-- release reads a registry row without a slot.
alter table segments alter column ring_slot drop not null;
alter table ring_slots add column if not exists retired_rot_xid xid8;
