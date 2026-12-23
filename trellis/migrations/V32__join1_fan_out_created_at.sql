-- When a pending 1-1 JOIN fan-out marker was first written, for the age of
-- the oldest one `status` and the `trellis_join1_fan_out_oldest_age_seconds`
-- gauge report (docs/observability.md). A marker written again keeps its
-- first time: the work has waited since then.
--
-- Declares no catalog floor: an older release's inserts take the default.
-- Markers already pending take the migration's time.
alter table join1_fan_out
    add column if not exists created_at timestamptz not null default now();
