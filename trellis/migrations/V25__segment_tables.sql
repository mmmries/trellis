-- The source tables a fenced batch holds, and the ones it truncates (R9 per
-- table, ADR-0002 "Truncate, DDL, drop").
--
-- The seal records both with the fence, over the fenced window. `NULL` means
-- every table: a batch an older release sealed holds and truncates every
-- table, so the drain barrier treats it as the global barrier did.
--
-- Declares no catalog floor: nullable columns an older release never reads.
alter table segments add column if not exists src_tables text[];
alter table segments add column if not exists truncated_tables text[];
