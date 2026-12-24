-- 0020_scheduled_shifts.up.sql: the local copy of workforce-scheduling's
-- scheduled shifts (docs/adr/0029). Purely additive.
--
-- scheduled_shifts: ONE row per scheduled shift id, fed only by its
-- ShiftScheduled and ShiftCancelled integration events
-- (warehouse.workforce-scheduling.events). Every event carries the shift's
-- monotonic version, so a row is replaced only by a message with a HIGHER
-- version (the guard is in the UPSERT's WHERE): a redelivery, a re-armed parked
-- row and a reordered older message change nothing. A ShiftCancelled that
-- arrives before any ShiftScheduled is stored as a cancelled row at its version
-- (the tombstone the producer's contract asks for) and refuses every
-- ShiftScheduled of a lower or equal version.
--
-- * the text keys are COLLATE "C": ids, site and shift code are opaque and are
--   compared byte for byte, like the labour plan's keys.
-- * starts_at / ends_at: the window as instants (timestamptz keeps microseconds,
--   the precision the domain holds); NULL on a cancelled row, which holds no
--   window.
-- * as_of: the CloudEvents `time` of the event that carried the state.
CREATE TABLE scheduled_shifts (
    scheduled_shift_id TEXT COLLATE "C" PRIMARY KEY CHECK (scheduled_shift_id <> ''),
    site               TEXT COLLATE "C" NOT NULL CHECK (site <> ''),
    shift_date         DATE        NOT NULL,
    shift_code         TEXT COLLATE "C" NOT NULL CHECK (shift_code <> ''),
    starts_at          TIMESTAMPTZ,
    ends_at            TIMESTAMPTZ,
    cancelled          BOOLEAN     NOT NULL,
    reason_code        TEXT COLLATE "C" NOT NULL DEFAULT '',
    version            BIGINT      NOT NULL CHECK (version >= 1),
    as_of              TIMESTAMPTZ NOT NULL,
    CONSTRAINT scheduled_shifts_window CHECK (
        (cancelled AND starts_at IS NULL AND ends_at IS NULL)
        OR (NOT cancelled AND starts_at IS NOT NULL AND ends_at IS NOT NULL AND ends_at > starts_at)
    )
);
