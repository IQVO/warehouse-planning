package kafka_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/warehouse-planning/internal/application/usecases"
	"github.com/claudioed/warehouse-planning/internal/domain/labourplan"
	"github.com/claudioed/warehouse-planning/internal/domain/scheduledshift"
)

var (
	shiftWindowFrom = time.Date(2026, 11, 19, 22, 0, 0, 0, time.FixedZone("-03", -3*3600))
	shiftWindowTo   = time.Date(2026, 11, 20, 6, 0, 0, 0, time.FixedZone("-03", -3*3600))
)

// windowHarness is the drift harness with the scheduled shift copy wired into
// the consumer's window reader (docs/adr/0029 decision 6).
type windowHarness struct {
	laborDriftHarness
	shifts *memory.ScheduledShiftRepo
}

func newWindowHarness() windowHarness {
	h := newLaborDriftHarness()
	shifts := memory.NewScheduledShiftRepo()
	h.consumer.Windows = &usecases.ScheduledShiftWindow{Plans: h.plans, Shifts: shifts}
	return windowHarness{laborDriftHarness: h, shifts: shifts}
}

func (h windowHarness) schedule(t *testing.T, id string, version int64) {
	t.Helper()
	s, err := scheduledshift.New(scheduledshift.Params{
		ID: id, Site: "WH1", ShiftDate: "2026-11-19", Code: "SHIFT-1", StartsAt: shiftWindowFrom, EndsAt: shiftWindowTo, Version: version, AsOf: driftEventAt,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.shifts.Record(context.Background(), s); err != nil {
		t.Fatal(err)
	}
}

func (h windowHarness) cancel(t *testing.T, id string, version int64) {
	t.Helper()
	s, err := scheduledshift.New(scheduledshift.Params{
		ID: id, Site: "WH1", ShiftDate: "2026-11-19", Code: "SHIFT-1", Cancelled: true, Version: version, AsOf: driftEventAt,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.shifts.Record(context.Background(), s); err != nil {
		t.Fatal(err)
	}
}

// planNaming stores the WH1/SHIFT-1/PICK plan naming a scheduled shift.
func (h windowHarness) planNaming(t *testing.T, scheduledShiftID string) {
	t.Helper()
	p, _, err := labourplan.New(labourplan.Spec{
		SiteID: "WH1", ShiftID: "SHIFT-1", PathID: "pick", PlannedHeads: 7, RateUnitsPerHour: 40, Hours: 8, InstalledStations: 20,
		HeadsSource: labourplan.HeadsFromRequest, ScheduledShiftID: scheduledShiftID, WindowSource: labourplan.WindowFromScheduledShift,
	}, driftEventAt)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.plans.Save(context.Background(), p); err != nil {
		t.Fatal(err)
	}
}

// planNamingWithOwnWindow stores the plan whose caller typed the window
// [start, start+hours) next to the scheduled shift it names.
func (h windowHarness) planNamingWithOwnWindow(t *testing.T, scheduledShiftID string, start time.Time, hours float64) {
	t.Helper()
	p, _, err := labourplan.New(labourplan.Spec{
		SiteID: "WH1", ShiftID: "SHIFT-1", PathID: "pick", PlannedHeads: 7, RateUnitsPerHour: 40, Hours: hours, InstalledStations: 20,
		ShiftStart: &start, HeadsSource: labourplan.HeadsFromRequest, ScheduledShiftID: scheduledShiftID, WindowSource: labourplan.WindowFromCaller,
	}, driftEventAt)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.plans.Save(context.Background(), p); err != nil {
		t.Fatal(err)
	}
}

func (h windowHarness) registeredOver(t *testing.T, from, to time.Time) bool {
	t.Helper()
	pc, err := h.pcs.FindByProcessLocationWindow(context.Background(), "PICK", "WH1", from, to)
	if err != nil {
		t.Fatal(err)
	}
	return pc != nil
}

func TestLaborConsumerWindow_APlanNamingAScheduledShiftGivesTheConstraintTheShiftsWindow(t *testing.T) {
	h := newWindowHarness()
	h.schedule(t, "shift-1", 1)
	h.planNaming(t, "shift-1")
	if err := h.deliver(t, "evt-1", 10); err != nil {
		t.Fatal(err)
	}
	if !h.registeredOver(t, shiftWindowFrom, shiftWindowTo) {
		t.Fatal("the LABOR constraint is not over the scheduled shift's window")
	}
	if h.laborRegistered(t) {
		t.Fatal("the LABOR constraint is ALSO over the event-time window: the shift's window replaces it")
	}
}

func TestLaborConsumerWindow_TheLiveCopyIsReadSoARescheduleMovesTheWindow(t *testing.T) {
	h := newWindowHarness()
	h.schedule(t, "shift-1", 1)
	h.planNaming(t, "shift-1")
	h.schedule(t, "shift-1", 2) // same window again, a no-op for the copy
	if err := h.deliver(t, "evt-1", 10); err != nil {
		t.Fatal(err)
	}
	s, err := scheduledshift.New(scheduledshift.Params{
		ID: "shift-1", Site: "WH1", ShiftDate: "2026-11-19", Code: "SHIFT-1", StartsAt: shiftWindowFrom.Add(time.Hour), EndsAt: shiftWindowTo.Add(time.Hour),
		Version: 3, AsOf: driftEventAt,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.shifts.Record(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	if err := h.deliver(t, "evt-2", 11); err != nil {
		t.Fatal(err)
	}
	if !h.registeredOver(t, shiftWindowFrom.Add(time.Hour), shiftWindowTo.Add(time.Hour)) {
		t.Fatal("the rescheduled window was not used")
	}
}

// Every case where no scheduled shift can give a window keeps the event-time
// window exactly as it was (the old behaviour is the fallback).
func TestLaborConsumerWindow_WithoutAUsableScheduledShiftTheEventTimeWindowStays(t *testing.T) {
	for name, setup := range map[string]func(*testing.T, windowHarness){
		"no labour plan":                   func(*testing.T, windowHarness) {},
		"a plan that names no shift":       func(t *testing.T, h windowHarness) { h.plan(t, 7) },
		"a plan naming an unknown shift":   func(t *testing.T, h windowHarness) { h.planNaming(t, "never-heard-of") },
		"a plan naming a cancelled shift":  func(t *testing.T, h windowHarness) { h.cancel(t, "gone", 3); h.planNaming(t, "gone") },
		"a plan naming a tombstoned shift": func(t *testing.T, h windowHarness) { h.cancel(t, "gone", 9); h.planNaming(t, "gone") },
	} {
		t.Run(name, func(t *testing.T) {
			h := newWindowHarness()
			setup(t, h)
			if err := h.deliver(t, "evt-1", 10); err != nil {
				t.Fatal(err)
			}
			if !h.laborRegistered(t) {
				t.Fatal("the event-time LABOR constraint is missing")
			}
			if h.registeredOver(t, shiftWindowFrom, shiftWindowTo) {
				t.Fatal("a window nobody gave the line was used")
			}
		})
	}
}

func TestLaborConsumerWindow_ALineWithoutAShiftIDKeepsTheEventTimeWindow(t *testing.T) {
	h := newWindowHarness()
	h.schedule(t, "shift-1", 1)
	h.planNaming(t, "shift-1")
	if err := h.deliver(t, "evt-1", 10, func(d map[string]any) { d["shift_id"] = "" }); err != nil {
		t.Fatal(err)
	}
	if !h.laborRegistered(t) || h.registeredOver(t, shiftWindowFrom, shiftWindowTo) {
		t.Fatal("a line with no shift_id must keep its event-time window")
	}
}

// A line without a shift_id has no plan to look up: the copy is not even read
// (a store that fails every read must not fail the message).
func TestLaborConsumerWindow_ALineWithoutAShiftIDReadsNothing(t *testing.T) {
	h := newWindowHarness()
	h.consumer.Windows = &usecases.ScheduledShiftWindow{Plans: failingPlans{h.plans, errors.New("must not be read")}, Shifts: h.shifts}
	if err := h.deliver(t, "evt-1", 10, func(d map[string]any) { d["shift_id"] = "" }); err != nil {
		t.Fatalf("a line with no shift id read the store: %v", err)
	}
	if !h.laborRegistered(t) {
		t.Fatal("the event-time LABOR constraint is missing")
	}
}

func TestLaborConsumerWindow_NoWindowReaderWiredIsTheEventTimeWindow(t *testing.T) {
	h := newWindowHarness()
	h.consumer.Windows = nil
	h.schedule(t, "shift-1", 1)
	h.planNaming(t, "shift-1")
	if err := h.deliver(t, "evt-1", 10); err != nil {
		t.Fatal(err)
	}
	if !h.laborRegistered(t) {
		t.Fatal("the event-time LABOR constraint is missing")
	}
}

// A failing read of the copy is transient: nothing is registered, nothing is
// claimed, and the same message succeeds when the store is back.
func TestLaborConsumerWindow_AFailingReadIsRetriedNotSwallowed(t *testing.T) {
	h := newWindowHarness()
	boom := errors.New("shift store down")
	h.consumer.Windows = &usecases.ScheduledShiftWindow{Plans: failingPlans{h.plans, boom}, Shifts: h.shifts}
	err := h.deliver(t, "evt-1", 10)
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want the store failure so the loop retries", err)
	}
	if h.laborRegistered(t) || h.processed.Has("labor-capacity-consumer", "evt-1") {
		t.Fatal("a failed message left a constraint or a claim behind")
	}
	h.consumer.Windows = &usecases.ScheduledShiftWindow{Plans: h.plans, Shifts: h.shifts}
	if err := h.deliver(t, "evt-1", 10); err != nil || !h.laborRegistered(t) {
		t.Fatalf("retry: %v", err)
	}
}

type failingPlans struct {
	*memory.LabourPlanRepo
	err error
}

func (f failingPlans) Get(context.Context, string, string, string) (*labourplan.Plan, bool, error) {
	return nil, false, f.err
}

// Caller wins everywhere: a plan whose caller typed the window gives the LABOR
// constraint that window, not the shift's, and the shift moving on or being
// cancelled does not move it.
func TestLaborConsumerWindow_ACallersOwnWindowIsTheConstraintsWindow(t *testing.T) {
	h := newWindowHarness()
	h.schedule(t, "shift-1", 1)
	own := shiftWindowFrom.Add(2 * time.Hour)
	h.planNamingWithOwnWindow(t, "shift-1", own, 6)
	if err := h.deliver(t, "evt-1", 10); err != nil {
		t.Fatal(err)
	}
	if !h.registeredOver(t, own, own.Add(6*time.Hour)) {
		t.Fatal("the LABOR constraint is not over the caller's own window")
	}
	if h.registeredOver(t, shiftWindowFrom, shiftWindowTo) || h.laborRegistered(t) {
		t.Fatal("the constraint also took the shift's or the event-time window")
	}
}

// A plan stored before the site check may name a shift of another site: its
// window is not another site's to take, the event-time window stays.
func TestLaborConsumerWindow_AShiftOfAnotherSiteIsNotUsed(t *testing.T) {
	h := newWindowHarness()
	s, err := scheduledshift.New(scheduledshift.Params{
		ID: "elsewhere", Site: "WH-OTHER", ShiftDate: "2026-11-19", Code: "SHIFT-1", StartsAt: shiftWindowFrom, EndsAt: shiftWindowTo, Version: 1, AsOf: driftEventAt,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.shifts.Record(context.Background(), s); err != nil {
		t.Fatal(err)
	}
	h.planNaming(t, "elsewhere")
	if err := h.deliver(t, "evt-1", 10); err != nil {
		t.Fatal(err)
	}
	if !h.laborRegistered(t) || h.registeredOver(t, shiftWindowFrom, shiftWindowTo) {
		t.Fatal("another site's window was used")
	}
}
