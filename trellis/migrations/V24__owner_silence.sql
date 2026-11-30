-- When the owner's version was last heard from (ADR-0023, rule 6).
--
-- A standing-by process claims once the owner's version has been silent for
-- the grace period: no live registry row of that version and no claim by it,
-- measured from the later of the two. A clean shutdown deletes its registry
-- row, so it records the row's last heartbeat here first when its version
-- owns the instance (`owner_seen_at`). The registry keeps the heartbeats of
-- processes still running or killed; this keeps the last one of a process
-- that shut down.
--
-- An owner recorded before V23 has no claim time: it reads as claimed now,
-- so its silence starts when this migration runs.
--
-- Runs again harmlessly (a test re-runs the migrations after V15).
--
-- Declares no catalog floor: a nullable column an older release never reads.
alter table trellis_instance add column if not exists owner_seen_at timestamptz;
update trellis_instance set claimed_at = now()
    where claimed_at is null and attached_version is not null;

-- The fence's refusal carries the owner in its detail (empty when none), so
-- a refused call names it without reading the marker again.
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
                expected_owner, coalesce(owner, 'none')),
            detail = coalesce(owner, '');
    end if;
end
$fence$;
