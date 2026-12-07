-- Each fence's `xmax`, indexed, to find the first fence that sees a ring row
-- (the batch that owns it). Fences are taken in `seg_seq` order, so `xmax`
-- never decreases along `seg_seq`.
--
-- Declares no catalog floor: an index changes nothing an older release reads
-- or writes. `segments` is off the application's write path.
create index if not exists segments_fence_xmax_idx
    on segments (pg_snapshot_xmax(fence_snapshot));
