package usecases_test

import (
	"context"
	"errors"
	"testing"
	"time"

	outboundkafka "github.com/claudioed/warehouse-planning/internal/adapters/outbound/kafka"
	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/warehouse-planning/internal/application/outbox"
	"github.com/claudioed/warehouse-planning/internal/application/usecases"
	"github.com/claudioed/warehouse-planning/internal/domain/labourplan"
	"github.com/claudioed/warehouse-planning/internal/domain/shiftprojection"
)

var errEncode = errors.New("encode")

type failingProjectionEncoder struct{}

func (failingProjectionEncoder) EncodeShiftProjectionEvents(...shiftprojection.Event) ([]outbox.Message, error) {
	return nil, errEncode
}

type projectionFixture struct {
	store   *memory.ShiftProjectionStore
	plans   *memory.LabourPlanRepo
	outbox  *memory.OutboxRepo
	project *usecases.ProjectShift
	backlog *usecases.RecordPathBacklog
	heads   *usecases.RecordPathHeadcount
	now     time.Time
}

func newProjectionFixture() *projectionFixture {
	store, plans, box, processed := memory.NewShiftProjectionStore(), memory.NewLabourPlanRepo(), memory.NewOutboxRepo(), memory.NewProcessedEventRepo()
	uow := memory.NewUnitOfWork(store, box, processed)
	f := &projectionFixture{store: store, plans: plans, outbox: box, now: time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)}
	f.project = &usecases.ProjectShift{
		Store: store, Plans: plans, Outbox: box, Encoder: outboundkafka.NewEncoder(), UnitOfWork: uow,
		Params: shiftprojection.DefaultParams(), MinGap: 30 * time.Second, Now: func() time.Time { return f.now },
	}
	f.backlog = &usecases.RecordPathBacklog{UoW: uow, ProcessedEvents: processed, Store: store}
	f.heads = &usecases.RecordPathHeadcount{UoW: uow, ProcessedEvents: processed, Store: store}
	return f
}

func (f *projectionFixture) snapshot(version int64, units int) shiftprojection.Backlog {
	return shiftprojection.Backlog{
		SiteID: "SIM1", SourcePathID: "pick", ObservedAt: f.now, Version: version, Window: 30 * time.Minute, CompletedUnits: 40,
		Buckets: []shiftprojection.Bucket{{CutoffAt: f.now.Add(time.Hour), PendingUnits: units}},
	}
}

func TestRecordPathSnapshotsOutcomes(t *testing.T) {
	f, ctx := newProjectionFixture(), context.Background()
	for _, tc := range []struct {
		event   string
		version int64
		want    usecases.RecordOutcome
	}{{"e1", 2, usecases.OutcomeApplied}, {"e1", 3, usecases.OutcomeDuplicate}, {"e2", 2, usecases.OutcomeStale}, {"e3", 3, usecases.OutcomeApplied}} {
		got, err := f.backlog.Handle(ctx, "c", tc.event, f.snapshot(tc.version, 1))
		if err != nil || got != tc.want {
			t.Fatalf("backlog %s: %v %v", tc.event, got, err)
		}
		got, err = f.heads.Handle(ctx, "h", tc.event, shiftprojection.Headcount{SiteID: "SIM1", PathID: "PICK", ObservedAt: f.now, Version: tc.version})
		if err != nil || got != tc.want {
			t.Fatalf("headcount %s: %v %v", tc.event, got, err)
		}
	}
}

func TestProjectShiftPublishesAndSkips(t *testing.T) {
	f, ctx := newProjectionFixture(), context.Background()
	if _, err := f.backlog.Handle(ctx, "c", "e1", f.snapshot(1, 0)); err != nil {
		t.Fatal(err)
	}
	pass, err := f.project.Execute(ctx)
	if err != nil || pass.Published != 1 {
		t.Fatalf("first pass = %+v %v", pass, err)
	}
	// Within MinGap: not evaluated again.
	f.now = f.now.Add(10 * time.Second)
	if pass, err = f.project.Execute(ctx); err != nil || pass.Skipped != 1 {
		t.Fatalf("second pass = %+v %v", pass, err)
	}
	// Still idle and unchanged: evaluated, not published.
	f.now = f.now.Add(time.Minute)
	if pass, err = f.project.Execute(ctx); err != nil || pass.Skipped != 1 {
		t.Fatalf("third pass = %+v %v", pass, err)
	}
	got, err := (&usecases.GetShiftProjection{Store: f.store}).Execute(ctx, "SIM1")
	if err != nil || len(got) != 1 || got[0].Version != 1 || !got[0].EvaluatedAt.Equal(f.now) {
		t.Fatalf("projections = %+v %v", got, err)
	}
	if n := len(f.outbox.Messages()); n != 1 {
		t.Fatalf("outbox = %d", n)
	}
}

func TestProjectShiftUsesTheCoveringPlanStations(t *testing.T) {
	f, ctx := newProjectionFixture(), context.Background()
	start := f.now.Add(-time.Hour)
	plan, _, err := labourplan.New(labourplan.Spec{
		SiteID: "SIM1", ShiftID: "am", PathID: "pick", PlannedHeads: 1, RateUnitsPerHour: 10, Hours: 8,
		InstalledStations: 3, ShiftStart: &start, HeadsSource: labourplan.HeadsFromRequest,
	}, f.now)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.plans.Save(ctx, plan); err != nil {
		t.Fatal(err)
	}
	for m := -30; m <= 0; m += 2 {
		h := shiftprojection.Headcount{SiteID: "SIM1", PathID: "PICK", WorkingHeads: 2, ObservedAt: f.now.Add(time.Duration(m) * time.Minute), Version: int64(m + 31)}
		if _, err := f.heads.Handle(ctx, "h", h.ObservedAt.String(), h); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := f.backlog.Handle(ctx, "c", "e1", f.snapshot(1, 500)); err != nil {
		t.Fatal(err)
	}
	if _, err := f.project.Execute(ctx); err != nil {
		t.Fatal(err)
	}
	got, _ := f.store.Projections(ctx, "SIM1")
	if got[0].State != shiftprojection.StateAtRisk || *got[0].InstalledStations != 3 || *got[0].RequiredHeads != 3 {
		t.Fatalf("projection = %+v", got[0])
	}
	if n := len(f.outbox.Messages()); n != 2 {
		t.Fatalf("want CutoffAtRisk and PathProjectionUpdated, got %d", n)
	}
}

func TestProjectShiftFailureLeavesNoState(t *testing.T) {
	f, ctx := newProjectionFixture(), context.Background()
	f.project.Encoder = failingProjectionEncoder{}
	if _, err := f.backlog.Handle(ctx, "c", "e1", f.snapshot(1, 5)); err != nil {
		t.Fatal(err)
	}
	pass, err := f.project.Execute(ctx)
	if !errors.Is(err, errEncode) || pass.Failed != 1 {
		t.Fatalf("pass = %+v %v", pass, err)
	}
	if got, _ := f.store.Projections(ctx, "SIM1"); len(got) != 0 {
		t.Fatalf("state saved although the event was not: %+v", got)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := f.project.Execute(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled pass = %v", err)
	}
}
