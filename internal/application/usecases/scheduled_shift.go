package usecases

import (
	"context"

	"github.com/claudioed/warehouse-planning/internal/application/ports"
	"github.com/claudioed/warehouse-planning/internal/domain/scheduledshift"
)

// RecordScheduledShift writes one workforce-scheduling ShiftScheduled or
// ShiftCancelled event into the local copy of the scheduled shifts
// (docs/adr/0029 decision 1). The processed-event claim and the write are ONE
// ports.UnitOfWork.Do, so a failure after the claim rolls the claim back and
// the redelivery is processed instead of skipped. The copy raises no event of
// its own.
type RecordScheduledShift struct {
	UoW             ports.UnitOfWork
	ProcessedEvents ports.ProcessedEventRepository
	Shifts          ports.ScheduledShiftRepository
}

// Handle claims (consumer, eventID) and records s atomically. The result is
// one of ports.ScheduledShiftDuplicate (the CloudEvents id was already
// processed, nothing was written), or the repository's scheduledshift.Outcome:
// Applied (the shift was stored: first sight or a higher version), Stale (the
// stored version is equal or higher: nothing changed) or Tombstoned (a cancel
// of a shift never seen was stored). It returns a non-nil error ONLY for
// infrastructure failures; everything deterministic was rejected before s was
// built.
func (uc *RecordScheduledShift) Handle(ctx context.Context, consumer, eventID string, s scheduledshift.Shift) (string, error) {
	outcome := ports.ScheduledShiftDuplicate
	err := uc.UoW.Do(ctx, func(ctx context.Context) error {
		claimed, err := uc.ProcessedEvents.Claim(ctx, consumer, eventID)
		if err != nil || !claimed {
			return err
		}
		recorded, err := uc.Shifts.Record(ctx, s)
		if err != nil {
			return err
		}
		outcome = string(recorded)
		return nil
	})
	if err != nil {
		return "", err
	}
	return outcome, nil
}
