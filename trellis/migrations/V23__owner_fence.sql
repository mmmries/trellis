-- The instance's owner and the write fence (ADR-0023, epic #2299).
--
-- `trellis_instance.attached_version` is the owner: the exact version of
-- the binary that last claimed the instance. A claim also records when it
-- changed the owner, and whether it was an explicit rollback (a `migrate`
-- taking the instance from a newer owner). Both are written with the owner,
-- in the claim's takeover transaction, under the handover lock taken
-- exclusive.
--
-- `trellis_fence` is the fence every write transaction of a background
-- process sends first (`crate::fence`): it takes the handover lock shared,
-- then reads the owner, and raises `TRVFR` when the owner isn't
-- `expected_owner`. A claim holds the lock exclusive, so a fence waiting on
-- it reads the claim's owner once it commits. That needs a fresh snapshot
-- after the lock is granted, which a `VOLATILE` function takes for each of
-- its statements under READ COMMITTED: it must never be marked `STABLE`,
-- which would reuse the caller's snapshot from before the wait. Under
-- REPEATABLE READ no snapshot after the lock exists, so the function
-- refuses (`TRVFI`). No `SECURITY DEFINER`: the caller's role reads the
-- marker as it does everything else.
--
-- `search_path` is pinned to this schema, the one the migration runs in,
-- so the function reads this instance's marker whatever the caller's path.
--
-- Runs again harmlessly (a test re-runs the migrations after V15).
--
-- Declares no catalog floor: columns and a function an older release never
-- reads.
alter table trellis_instance add column if not exists claimed_at timestamptz;
alter table trellis_instance
    add column if not exists claimed_by_rollback boolean not null default false;

create or replace function trellis_fence(handover_key bigint, expected_owner text)
returns void
language plpgsql
volatile
set search_path from current
as $fence$
declare
    owner text;
begin
    if pg_catalog.current_setting('transaction_isolation') <> 'read committed' then
        raise exception using
            errcode = 'TRVFI',
            message = pg_catalog.format(
                'a fenced Trellis transaction runs at READ COMMITTED, not %s',
                pg_catalog.current_setting('transaction_isolation'));
    end if;
    perform pg_catalog.pg_advisory_xact_lock_shared(handover_key);
    -- A statement of its own, after the lock: its snapshot sees a claim
    -- that committed while the lock waited.
    select attached_version into owner from trellis_instance;
    if owner is distinct from expected_owner then
        raise exception using
            errcode = 'TRVFR',
            message = pg_catalog.format(
                'this binary (%s) is not the owner of this Trellis instance (%s)',
                expected_owner, coalesce(owner, 'none'));
    end if;
end
$fence$;
