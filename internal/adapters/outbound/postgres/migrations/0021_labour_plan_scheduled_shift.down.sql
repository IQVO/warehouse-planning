-- 0021_labour_plan_scheduled_shift.down.sql: a plan forgets the scheduled shift
-- it named; its window (shift_start, hours) stays as the plan stored it.
ALTER TABLE labour_plans
    DROP CONSTRAINT IF EXISTS labour_plans_window_source_with_shift,
    DROP COLUMN IF EXISTS window_source,
    DROP COLUMN IF EXISTS scheduled_shift_id;
