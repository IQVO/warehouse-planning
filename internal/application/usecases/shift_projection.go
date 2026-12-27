package usecases

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/claudioed/warehouse-planning/internal/application/ports"
	"github.com/claudioed/warehouse-planning/internal/domain/shiftprojection"
)

// RecordPathBacklog applies one PathBacklogObserved to the local copy.
type RecordPathBacklog struct {
	UoW             ports.UnitOfWork
	ProcessedEvents ports.ProcessedEventRepository
	Store           ports.ShiftProjectionStore
}

// Handle claims the event and saves the snapshot in one unit of work.
func (uc *RecordPathBacklog) Handle(ctx context.Context, consumer, eventID string, b shiftprojection.Backlog) (RecordOutcome, error) {
	return recordSnapshot(ctx, uc.UoW, uc.ProcessedEvents, consumer, eventID, func(ctx context.Context) (bool, error) {
		return uc.Store.SaveBacklog(ctx, b)
	})
}

// RecordPathHeadcount applies one PathHeadcountSampled to the local copy.
type RecordPathHeadcount struct {
	UoW             ports.UnitOfWork
	ProcessedEvents ports.ProcessedEventRepository
	Store           ports.ShiftProjectionStore
}

// Handle claims the event and appends the sample in one unit of work.
func (uc *RecordPathHeadcount) Handle(ctx context.Context, consumer, eventID string, h shiftprojection.Headcount) (RecordOutcome, error) {
	return recordSnapshot(ctx, uc.UoW, uc.ProcessedEvents, consumer, eventID, func(ctx context.Context) (bool, error) {
		return uc.Store.SaveHeadcount(ctx, h)
	})
}

func recordSnapshot(ctx context.Context, uow ports.UnitOfWork, processed ports.ProcessedEventRepository,
	consumer, eventID string, save func(context.Context) (bool, error),
) (RecordOutcome, error) {
	outcome := OutcomeDuplicate
	err := uow.Do(ctx, func(ctx context.Context) error {
		claimed, err := processed.Claim(ctx, consumer, eventID)
		if err != nil || !claimed {
			return err
		}
		applied, err := save(ctx)
		if err != nil {
			return err
		}
		outcome = OutcomeStale
		if applied {
			outcome = OutcomeApplied
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	return outcome, nil
}

// ProjectShiftPass is what one pass did.
type ProjectShiftPass struct{ Published, Skipped, Failed int }

// ProjectShift evaluates every known path and publishes what changed
// (docs/adr/0031). Per path the lock, the reads, the outbox insert and the
// state save are one unit of work.
type ProjectShift struct {
	Store      ports.ShiftProjectionStore
	Plans      ports.CoveringLabourPlanFinder
	Outbox     ports.OutboxRepository
	Encoder    ports.ShiftProjectionEncoder
	UnitOfWork ports.UnitOfWork
	Params     shiftprojection.Params
	// MinGap skips a path evaluated less than this ago, so replicas do not
	// multiply passes (and the hysteresis counts real passes).
	MinGap time.Duration
	// Now is the clock; nil = time.Now.
	Now func() time.Time
}

// Execute runs one pass. A failing path does not stop the others.
func (uc *ProjectShift) Execute(ctx context.Context) (ProjectShiftPass, error) {
	var pass ProjectShiftPass
	keys, err := uc.Store.Keys(ctx)
	if err != nil {
		return pass, fmt.Errorf("list projection keys: %w", err)
	}
	var errs []error
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return pass, errors.Join(append(errs, err)...)
		}
		published, err := uc.projectKey(ctx, key)
		switch {
		case err != nil:
			pass.Failed++
			errs = append(errs, fmt.Errorf("project path: %w", err))
		case published:
			pass.Published++
		default:
			pass.Skipped++
		}
	}
	return pass, errors.Join(errs...)
}

func (uc *ProjectShift) projectKey(ctx context.Context, key shiftprojection.Key) (bool, error) {
	published := false
	err := uc.UnitOfWork.Do(ctx, func(ctx context.Context) error {
		var err error
		published, err = uc.projectClaimed(ctx, key)
		return err
	})
	return published && err == nil, err
}

func (uc *ProjectShift) projectClaimed(ctx context.Context, key shiftprojection.Key) (bool, error) {
	state, claimed, err := uc.Store.Claim(ctx, key)
	if err != nil || !claimed {
		return false, err
	}
	now := uc.now()
	if state.Projection != nil && now.Sub(state.Projection.EvaluatedAt) < uc.MinGap {
		return false, nil
	}
	in, err := uc.inputs(ctx, key, now)
	if err != nil {
		return false, err
	}
	out := shiftprojection.Evaluate(now, uc.Params, key, in, state.Latches)
	publish := len(out.Raised)+len(out.Cleared) > 0 || out.Projection.Worth(state.Published)
	if state.Published != nil {
		out.Projection.Version = state.Published.Version
	}
	if publish {
		out.Projection.Version++
		if err := uc.publish(ctx, out); err != nil {
			return false, err
		}
		state.Published = &out.Projection
	}
	state.Projection, state.Latches = &out.Projection, out.Latches
	return publish, uc.Store.SaveState(ctx, key, state)
}

func (uc *ProjectShift) inputs(ctx context.Context, key shiftprojection.Key, now time.Time) (shiftprojection.Inputs, error) {
	in, err := uc.Store.Inputs(ctx, key)
	if err != nil {
		return in, err
	}
	plan, found, err := uc.Plans.CoveringPlan(ctx, key.SiteID, key.PathID, now)
	if err != nil || !found {
		return in, err
	}
	spec := plan.Spec()
	in.Plan = &shiftprojection.Plan{RateUnitsPerHour: spec.RateUnitsPerHour, InstalledStations: spec.InstalledStations}
	return in, nil
}

func (uc *ProjectShift) publish(ctx context.Context, out shiftprojection.Outcome) error {
	messages, err := uc.Encoder.EncodeShiftProjectionEvents(out.Events()...)
	if err != nil {
		return err
	}
	return uc.Outbox.Insert(ctx, messages...)
}

func (uc *ProjectShift) now() time.Time {
	if uc.Now != nil {
		return uc.Now().UTC()
	}
	return time.Now().UTC().Truncate(time.Microsecond)
}

// GetShiftProjection reads the last evaluation of a site's paths.
type GetShiftProjection struct{ Store ports.ShiftProjectionStore }

// Execute returns the site's projections, empty when nothing is known.
func (uc *GetShiftProjection) Execute(ctx context.Context, siteID string) ([]shiftprojection.Projection, error) {
	return uc.Store.Projections(ctx, siteID)
}
