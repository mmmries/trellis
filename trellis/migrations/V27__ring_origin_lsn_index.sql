-- The ring's only per-row index is the one on `row_txid` (ADR-0002); V2's
-- `origin_lsn` index is a second btree on every captured row's insert, and
-- without statistics the planner can pick it over `row_txid`'s.
--
-- Dropped here only while no source has capture triggers: then no writer
-- appends to the ring, so the drop's `ACCESS EXCLUSIVE` lock queues nobody.
-- On a ring that writers reach, each slot's retire drops it after its
-- truncate, under the lock retire already holds.
--
-- Declares no catalog floor: an index changes nothing an older release reads
-- or writes.
do $drop$
declare
    n integer;
begin
    if not exists (select 1 from capture_triggers) then
        for n in 0..3 loop
            execute format('drop index if exists seg_%s_origin_lsn_idx', n);
        end loop;
    end if;
end
$drop$;
