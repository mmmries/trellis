-- The transaction that started a definition's build, rebuild or resume
-- (ADR-0002, "A build is Re-derive over chunks"). A 1-1 page re-derives the
-- keys of a definition whose start the fence below its oldest batch does not
-- show (`staging::ledger::page_may_predate_build`).
--
-- Null for a start an older release recorded: its `build_seg` stands in.
-- Declares no catalog floor: V28 already raised it to 0.5.0, so no older
-- release reads a start that records only this.
alter table transform_definitions add column if not exists build_xid xid8;
