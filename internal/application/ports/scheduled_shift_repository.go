package ports

import (
	"context"

	"github.com/claudioed/warehouse-planning/internal/domain/scheduledshift"
)

// ScheduledShiftRepository is the local copy of workforce-scheduling's
// scheduled shifts, fed only by its ShiftScheduled and ShiftCancelled
// integration events (docs/adr/0029). One row per scheduled shift id; a
// cancel is a row too (a tombstone when no schedule was seen first). Nothing
// is ever read from workforce-scheduling directly.
//
// Inside a UnitOfWork the repository joins the transaction carried in ctx, so
// the consumer's processed-event claim and the Record commit together.
type ScheduledShiftRepository interface {
	// Record stores s under its id ONLY when s.Supersedes the stored version
	// (a shift not stored yet counts as version 0) and says what it did:
	// scheduledshift.Applied, Stale for an equal or lower version (nothing
	// changed) or Tombstoned for a cancel of a shift never seen.
	Record(ctx context.Context, s scheduledshift.Shift) (scheduledshift.Outcome, error)

	// Get returns the stored shift, a cancelled one included, or
	// (nil, false, nil) when the copy has never heard of id.
	Get(ctx context.Context, id string) (*scheduledshift.Shift, bool, error)
}

// ScheduledShiftMetrics counts what the scheduled shift consumer did with each
// message, by outcome (applied, duplicate, stale, tombstoned or poison). A nil
// value is a no-op.
type ScheduledShiftMetrics interface {
	ScheduledShiftMessage(ctx context.Context, outcome string)
}

// Outcome values recorded by ScheduledShiftMetrics.ScheduledShiftMessage; the
// first, stale and tombstoned ones are scheduledshift.Outcome values.
const (
	ScheduledShiftApplied    = "applied"
	ScheduledShiftDuplicate  = "duplicate"
	ScheduledShiftStale      = "stale"
	ScheduledShiftTombstoned = "tombstoned"
	ScheduledShiftPoison     = "poison"
)

// WindowMetrics counts the labour plan commits whose caller-supplied
// shift_start or hours disagreed with the scheduled shift the plan names (the
// caller wins; docs/adr/0029). A nil value is a no-op.
type WindowMetrics interface {
	WindowDisagreement(ctx context.Context)
}
