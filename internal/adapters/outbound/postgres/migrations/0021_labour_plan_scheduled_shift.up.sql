-- 0021_labour_plan_scheduled_shift.up.sql: a labour plan may name the
-- workforce-scheduling shift it is for (docs/adr/0029). Purely additive: both
-- columns are NULL on every stored plan, which keeps its meaning (the caller's
-- shift_start and hours, no scheduled shift).
--
-- * scheduled_shift_id: the id of the scheduled shift, NEXT TO shift_id, which
--   keeps its legacy meaning. COLLATE "C": an opaque id compared byte for byte.
--   Not a foreign key: scheduled_shifts is a local COPY fed by events, and the
--   plan names the id before or after the copy knows it.
-- * window_source: where shift_start and hours came from, set exactly when the
--   plan names a scheduled shift.
ALTER TABLE labour_plans
    ADD COLUMN scheduled_shift_id TEXT COLLATE "C" CHECK (scheduled_shift_id <> ''),
    ADD COLUMN window_source      TEXT CHECK (window_source IN ('caller', 'scheduled-shift')),
    ADD CONSTRAINT labour_plans_window_source_with_shift CHECK ((scheduled_shift_id IS NULL) = (window_source IS NULL));
