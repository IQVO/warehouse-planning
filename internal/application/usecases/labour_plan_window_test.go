package usecases

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/warehouse-planning/internal/domain/labourplan"
	"github.com/claudioed/warehouse-planning/internal/domain/scheduledshift"
)

var (
	nightZone = time.FixedZone("-03", -3*3600)
	nightFrom = time.Date(2026, 12, 21, 22, 0, 0, 0, nightZone)
	nightTo   = time.Date(2026, 12, 22, 6, 0, 0, 0, nightZone)
)

type countingWindowMetrics struct {
	mu sync.Mutex
	n  int
}

func (m *countingWindowMetrics) WindowDisagreement(context.Context) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.n++
}

func (m *countingWindowMetrics) count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.n
}

// windowFixture is the labour fixture with the scheduled shift copy wired.
type windowFixture struct {
	*labourFixture
	shifts  *memory.ScheduledShiftRepo
	metrics *countingWindowMetrics
}

func newWindowFixture() *windowFixture {
	f := &windowFixture{labourFixture: newLabourFixture(), shifts: memory.NewScheduledShiftRepo(), metrics: &countingWindowMetrics{}}
	f.commit.ScheduledShifts = f.shifts
	f.commit.Metrics = f.metrics
	return f
}

func (f *windowFixture) schedule(t *testing.T, id string, version int64, from, to time.Time) {
	t.Helper()
	s, err := scheduledshift.New(scheduledshift.Params{
		ID: id, Site: "SIM1", ShiftDate: "2026-12-21", Code: "NIGHT", StartsAt: from, EndsAt: to, Version: version, AsOf: planCommitAt,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.shifts.Record(context.Background(), s); err != nil {
		t.Fatal(err)
	}
}

func (f *windowFixture) cancel(t *testing.T, id string, version int64) {
	t.Helper()
	s, err := scheduledshift.New(scheduledshift.Params{
		ID: id, Site: "SIM1", ShiftDate: "2026-12-21", Code: "NIGHT", Cancelled: true, ReasonCode: "SITE_CLOSED", Version: version, AsOf: planCommitAt,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.shifts.Record(context.Background(), s); err != nil {
		t.Fatal(err)
	}
}

// onlyTheShift is a commit that names the scheduled shift and sends neither
// shift_start nor hours.
func onlyTheShift(id string) CommitLabourPlanCommand {
	cmd := planCmd(heads(7))
	cmd.ShiftStart, cmd.Hours, cmd.ScheduledShiftID = nil, nil, id
	return cmd
}

func TestCommitLabourPlan_FillsAnOmittedWindowFromTheScheduledShift(t *testing.T) {
	f := newWindowFixture()
	f.schedule(t, "shift-1", 1, nightFrom, nightTo)
	res, err := f.commit.Handle(context.Background(), onlyTheShift("shift-1"))
	if err != nil {
		t.Fatal(err)
	}
	spec := res.Plan.Spec()
	if spec.ShiftStart == nil || !spec.ShiftStart.Equal(nightFrom) || spec.Hours != 8 {
		t.Fatalf("window = %v + %v h, want the shift's %v + 8 h", spec.ShiftStart, spec.Hours, nightFrom)
	}
	if spec.ScheduledShiftID != "shift-1" || spec.WindowSource != labourplan.WindowFromScheduledShift || res.WindowDisagreement {
		t.Fatalf("spec = %+v disagreement=%v, want source scheduled-shift", spec, res.WindowDisagreement)
	}
	if spec.ShiftID != "S1" {
		t.Fatalf("shift_id = %q, the legacy shift_id keeps its meaning", spec.ShiftID)
	}
	if f.metrics.count() != 0 {
		t.Fatal("no disagreement to count")
	}
}

func TestCommitLabourPlan_TheCallersWindowAlwaysWins(t *testing.T) {
	later := nightFrom.Add(2 * time.Hour)
	for name, tc := range map[string]struct {
		start        *time.Time
		hours        *float64
		wantStart    time.Time
		wantHours    float64
		wantSource   labourplan.WindowSource
		disagreement bool
	}{
		"both sent and equal to the shift": {&nightFrom, hoursOf(8), nightFrom, 8, labourplan.WindowFromCaller, false},
		"both sent, start differs":         {&later, hoursOf(8), later, 8, labourplan.WindowFromCaller, true},
		"both sent, hours differ":          {&nightFrom, hoursOf(7.5), nightFrom, 7.5, labourplan.WindowFromCaller, true},
		"both sent, both differ":           {&later, hoursOf(6), later, 6, labourplan.WindowFromCaller, true},
		"only the start sent, it differs":  {&later, nil, later, 8, labourplan.WindowFromCaller, true},
		"only the start sent, it agrees":   {&nightFrom, nil, nightFrom, 8, labourplan.WindowFromCaller, false},
		"only the hours sent, they differ": {nil, hoursOf(6), nightFrom, 6, labourplan.WindowFromCaller, true},
		"only the hours sent, they agree":  {nil, hoursOf(8), nightFrom, 8, labourplan.WindowFromCaller, false},
	} {
		t.Run(name, func(t *testing.T) {
			f := newWindowFixture()
			f.schedule(t, "shift-1", 1, nightFrom, nightTo)
			cmd := onlyTheShift("shift-1")
			cmd.ShiftStart, cmd.Hours = tc.start, tc.hours
			res, err := f.commit.Handle(context.Background(), cmd)
			if err != nil {
				t.Fatal(err)
			}
			spec := res.Plan.Spec()
			if !spec.ShiftStart.Equal(tc.wantStart) || spec.Hours != tc.wantHours || spec.WindowSource != tc.wantSource || res.WindowDisagreement != tc.disagreement {
				t.Fatalf("window = %v + %v h source %q disagreement %v; want %v + %v h %q %v",
					spec.ShiftStart, spec.Hours, spec.WindowSource, res.WindowDisagreement, tc.wantStart, tc.wantHours, tc.wantSource, tc.disagreement)
			}
			if want := map[bool]int{true: 1, false: 0}[tc.disagreement]; f.metrics.count() != want {
				t.Fatalf("disagreement counter = %d, want %d", f.metrics.count(), want)
			}
		})
	}
}

func TestCommitLabourPlan_ADisagreementIsCountedOncePerCommitNotPerRetry(t *testing.T) {
	f := newWindowFixture()
	f.schedule(t, "shift-1", 1, nightFrom, nightTo)
	plans := &conflictingPlans{LabourPlanRepo: f.plans, conflicts: 1}
	f.commit.Plans = plans
	f.commit.UnitOfWork = memory.NewUnitOfWork(f.plans, f.forecasts, f.outbox)
	cmd := onlyTheShift("shift-1")
	cmd.Hours = hoursOf(6)
	if _, err := f.commit.Handle(context.Background(), cmd); err != nil {
		t.Fatal(err)
	}
	if plans.saves != 2 || f.metrics.count() != 1 {
		t.Fatalf("saves = %d, counter = %d; want the version-conflict retry and ONE count", plans.saves, f.metrics.count())
	}
}

func TestCommitLabourPlan_ADaylightSavingNightShiftIsItsRealLength(t *testing.T) {
	west := time.FixedZone("WEST", 3600)
	wet := time.FixedZone("WET", 0)
	f := newWindowFixture()
	f.schedule(t, "spring", 1, time.Date(2027, 3, 27, 22, 0, 0, 0, wet), time.Date(2027, 3, 28, 6, 0, 0, 0, west))
	res, err := f.commit.Handle(context.Background(), onlyTheShift("spring"))
	if err != nil || res.Plan.Spec().Hours != 7 {
		t.Fatalf("hours = %v, %v; want the 7 real hours of the night the clocks went forward", res.Plan.Spec().Hours, err)
	}
}

func TestCommitLabourPlan_AHalfHourAndAnEightHourTenMinuteWindow(t *testing.T) {
	for name, tc := range map[string]struct {
		d    time.Duration
		want float64
	}{
		"half an hour":     {30 * time.Minute, 0.5},
		"seven and a half": {7*time.Hour + 30*time.Minute, 7.5},
		"eight hours ten":  {8*time.Hour + 10*time.Minute, 29400.0 / 3600.0},
		"sixteen hours":    {16 * time.Hour, 16},
	} {
		t.Run(name, func(t *testing.T) {
			f := newWindowFixture()
			f.schedule(t, "s", 1, nightFrom, nightFrom.Add(tc.d))
			res, err := f.commit.Handle(context.Background(), onlyTheShift("s"))
			if err != nil {
				t.Fatal(err)
			}
			spec := res.Plan.Spec()
			if !labourplan.ShiftEnd(*spec.ShiftStart, spec.Hours).Equal(nightFrom.Add(tc.d)) {
				t.Fatalf("hours %v do not reach the shift's end exactly", spec.Hours)
			}
			if name != "eight hours ten" && spec.Hours != tc.want {
				t.Fatalf("hours = %v, want %v", spec.Hours, tc.want)
			}
		})
	}
}

func TestCommitLabourPlan_AWindowNoDoubleCanHoldIsRefusedNotRounded(t *testing.T) {
	f := newWindowFixture()
	f.schedule(t, "long", 1, nightFrom, nightFrom.Add(1000*24*time.Hour+time.Microsecond))
	_, err := f.commit.Handle(context.Background(), onlyTheShift("long"))
	if !errors.Is(err, labourplan.ErrWindowUnrepresentable) {
		t.Fatalf("err = %v, want ErrWindowUnrepresentable", err)
	}
	if _, found, _ := f.plans.Get(context.Background(), "SIM1", "S1", "PICK"); found {
		t.Fatal("a refused commit stored a plan")
	}
	// The caller can still send the window itself: caller wins.
	cmd := onlyTheShift("long")
	cmd.Hours = hoursOf(8)
	if _, err := f.commit.Handle(context.Background(), cmd); err != nil {
		t.Fatalf("with hours sent the shift's window is not read: %v", err)
	}
}

func TestCommitLabourPlan_AnUnknownScheduledShiftIsRefusedWhateverTheCallerSent(t *testing.T) {
	f := newWindowFixture()
	for name, cmd := range map[string]CommitLabourPlanCommand{
		"nothing sent":    onlyTheShift("nope"),
		"the window sent": func() CommitLabourPlanCommand { c := planCmd(heads(7)); c.ScheduledShiftID = "nope"; return c }(),
	} {
		if _, err := f.commit.Handle(context.Background(), cmd); !errors.Is(err, ErrScheduledShiftUnknown) {
			t.Fatalf("%s: err = %v, want ErrScheduledShiftUnknown", name, err)
		}
	}
	if len(f.outbox.Messages()) != 0 {
		t.Fatal("a refused commit queued an event")
	}
	// The copy catches up: the same request now succeeds (a retry executes again).
	f.schedule(t, "nope", 1, nightFrom, nightTo)
	if _, err := f.commit.Handle(context.Background(), onlyTheShift("nope")); err != nil {
		t.Fatalf("after the event arrived: %v", err)
	}
}

func TestCommitLabourPlan_ANamedShiftWithNoCopyWiredIsUnknown(t *testing.T) {
	f := newWindowFixture()
	f.commit.ScheduledShifts = nil
	if _, err := f.commit.Handle(context.Background(), onlyTheShift("s")); !errors.Is(err, ErrScheduledShiftUnknown) {
		t.Fatalf("err = %v, want ErrScheduledShiftUnknown", err)
	}
}

func TestCommitLabourPlan_ACancelledScheduledShiftIsRefusedEvenWithAWindowSent(t *testing.T) {
	f := newWindowFixture()
	f.cancel(t, "gone", 3) // a tombstone: the cancel arrived first
	for name, cmd := range map[string]CommitLabourPlanCommand{
		"nothing sent": onlyTheShift("gone"),
		"window sent":  func() CommitLabourPlanCommand { c := planCmd(heads(7)); c.ScheduledShiftID = "gone"; return c }(),
	} {
		if _, err := f.commit.Handle(context.Background(), cmd); !errors.Is(err, ErrScheduledShiftCancelled) {
			t.Fatalf("%s: err = %v, want ErrScheduledShiftCancelled", name, err)
		}
	}
	f.schedule(t, "later", 1, nightFrom, nightTo)
	f.cancel(t, "later", 2)
	if _, err := f.commit.Handle(context.Background(), onlyTheShift("later")); !errors.Is(err, ErrScheduledShiftCancelled) {
		t.Fatalf("cancel after the schedule: err = %v", err)
	}
}

func TestCommitLabourPlan_NoScheduledShiftIsExactlyTheLegacyBehaviour(t *testing.T) {
	f := newWindowFixture()
	res, err := f.commit.Handle(context.Background(), planCmd(heads(7)))
	if err != nil {
		t.Fatal(err)
	}
	spec := res.Plan.Spec()
	if spec.ScheduledShiftID != "" || spec.WindowSource != "" || spec.Hours != 8 || !spec.ShiftStart.Equal(shiftStart) || res.WindowDisagreement {
		t.Fatalf("spec = %+v", spec)
	}
	// An omitted hours without a scheduled shift is refused as ever.
	cmd := planCmd(heads(7))
	cmd.Hours = nil
	if _, err := f.commit.Handle(context.Background(), cmd); !errors.Is(err, labourplan.ErrInvalidHours) {
		t.Fatalf("omitted hours: err = %v, want ErrInvalidHours", err)
	}
	// A wired copy that does not know a shift is never read.
	if f.metrics.count() != 0 {
		t.Fatal("no scheduled shift, no disagreement")
	}
}

// The window the plan holds is a snapshot: the same request after a reschedule
// is a revision with the new window; a repeat with the shift unchanged changes
// nothing and queues no second event.
func TestCommitLabourPlan_ARescheduleIsPickedUpByTheNextCommitAndARepeatChangesNothing(t *testing.T) {
	f := newWindowFixture()
	f.schedule(t, "shift-1", 1, nightFrom, nightTo)
	first, err := f.commit.Handle(context.Background(), onlyTheShift("shift-1"))
	if err != nil || !first.Created {
		t.Fatalf("first = %+v %v", first, err)
	}
	again, err := f.commit.Handle(context.Background(), onlyTheShift("shift-1"))
	if err != nil || again.Changed || again.Plan.Version() != 1 || len(f.outbox.Messages()) != 1 {
		t.Fatalf("repeat = changed %v v%d, %d events; want nothing", again.Changed, again.Plan.Version(), len(f.outbox.Messages()))
	}
	f.schedule(t, "shift-1", 2, nightFrom.Add(time.Hour), nightTo.Add(2*time.Hour))
	moved, err := f.commit.Handle(context.Background(), onlyTheShift("shift-1"))
	spec := moved.Plan.Spec()
	if err != nil || !moved.Changed || moved.Plan.Version() != 2 || !spec.ShiftStart.Equal(nightFrom.Add(time.Hour)) || spec.Hours != 9 {
		t.Fatalf("moved = %+v %v", spec, err)
	}
	if msgs := f.outbox.Messages(); len(msgs) != 2 {
		t.Fatalf("%d events, want one per change", len(msgs))
	}
}

func TestCommitLabourPlan_TheScheduledShiftFeedsTheForecastDerivation(t *testing.T) {
	f := newWindowFixture()
	f.seedForecast(t) // 300 at 06:00, 500 at 13:59, 999 at 14:00 (the end)
	f.schedule(t, "day", 1, shiftStart, shiftStart.Add(8*time.Hour))
	cmd := onlyTheShift("day")
	cmd.PlannedHeads = nil
	res, err := f.commit.Handle(context.Background(), cmd)
	if err != nil {
		t.Fatal(err)
	}
	// ceil(800 / (10 x 8)) = 10 heads, read over the SHIFT's window.
	if spec := res.Plan.Spec(); spec.PlannedHeads != 10 || spec.HeadsSource != labourplan.HeadsFromForecast {
		t.Fatalf("spec = %+v, want 10 heads from the forecast", spec)
	}
}

func TestScheduledShiftWindow_ReadsTheShiftTheStoredPlanNames(t *testing.T) {
	f := newWindowFixture()
	f.schedule(t, "shift-1", 1, nightFrom, nightTo)
	reader := &ScheduledShiftWindow{Plans: f.plans, Shifts: f.shifts}
	ctx := context.Background()
	if _, _, found, err := reader.For(ctx, "SIM1", "S1", "pick"); found || err != nil {
		t.Fatalf("no plan yet: found=%v err=%v", found, err)
	}
	if _, err := f.commit.Handle(ctx, planCmd(heads(7))); err != nil {
		t.Fatal(err)
	}
	if _, _, found, err := reader.For(ctx, "SIM1", "S1", "PICK"); found || err != nil {
		t.Fatalf("a plan that names no shift: found=%v err=%v", found, err)
	}
	if _, err := f.commit.Handle(ctx, onlyTheShift("shift-1")); err != nil {
		t.Fatal(err)
	}
	start, end, found, err := reader.For(ctx, "SIM1", "S1", " pick ")
	if err != nil || !found || !start.Equal(nightFrom) || !end.Equal(nightTo) {
		t.Fatalf("For = %v %v %v %v; want the shift's window under any spelling of the path", start, end, found, err)
	}
	f.schedule(t, "shift-1", 2, nightFrom.Add(time.Hour), nightTo.Add(time.Hour))
	if start, _, _, _ := reader.For(ctx, "SIM1", "S1", "PICK"); !start.Equal(nightFrom.Add(time.Hour)) {
		t.Fatalf("start = %v, the consumer reads the LIVE copy, not the plan's snapshot", start)
	}
	f.cancel(t, "shift-1", 3)
	if _, _, found, err := reader.For(ctx, "SIM1", "S1", "PICK"); found || err != nil {
		t.Fatalf("cancelled: found=%v err=%v, want the fallback", found, err)
	}
}

func TestScheduledShiftWindow_ANilOrUnwiredReaderFindsNothing(t *testing.T) {
	ctx := context.Background()
	var none *ScheduledShiftWindow
	if _, _, found, err := none.For(ctx, "SIM1", "S1", "PICK"); found || err != nil {
		t.Fatal("a nil reader finds nothing")
	}
	if _, _, found, _ := (&ScheduledShiftWindow{}).For(ctx, "SIM1", "S1", "PICK"); found {
		t.Fatal("an unwired reader finds nothing")
	}
}

func TestScheduledShiftWindow_PropagatesStoreFailures(t *testing.T) {
	f := newWindowFixture()
	if _, _, _, err := (&ScheduledShiftWindow{Plans: failingPlanStore{f.plans}, Shifts: f.shifts}).For(context.Background(), "SIM1", "S1", "PICK"); !errors.Is(err, errLabourBoom) {
		t.Fatalf("err = %v, want the plan store's failure", err)
	}
}

func (f *windowFixture) scheduleAt(t *testing.T, id, site string, version int64) {
	t.Helper()
	s, err := scheduledshift.New(scheduledshift.Params{
		ID: id, Site: site, ShiftDate: "2026-12-21", Code: "NIGHT", StartsAt: nightFrom, EndsAt: nightTo, Version: version, AsOf: planCommitAt,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.shifts.Record(context.Background(), s); err != nil {
		t.Fatal(err)
	}
}

// A plan takes the window of a shift of its own site only, whatever else the
// caller sent; nothing is stored or published.
func TestCommitLabourPlan_AShiftOfAnotherSiteIsRefused(t *testing.T) {
	f := newWindowFixture()
	f.scheduleAt(t, "other", "WH-OTHER", 1)
	for name, cmd := range map[string]CommitLabourPlanCommand{
		"only the id":   onlyTheShift("other"),
		"a full window": func() CommitLabourPlanCommand { c := planCmd(heads(7)); c.ScheduledShiftID = "other"; return c }(),
	} {
		if _, err := f.commit.Handle(context.Background(), cmd); !errors.Is(err, ErrScheduledShiftSiteMismatch) {
			t.Fatalf("%s: err = %v, want ErrScheduledShiftSiteMismatch", name, err)
		}
	}
	if len(f.outbox.Messages()) != 0 {
		t.Fatal("a refused commit queued an event")
	}
	// A cancelled shift of another site is the site's problem first: the shift
	// is not this site's to cancel or to plan over.
	f.cancelAt(t, "other-gone", "WH-OTHER", 2)
	if _, err := f.commit.Handle(context.Background(), onlyTheShift("other-gone")); !errors.Is(err, ErrScheduledShiftSiteMismatch) {
		t.Fatalf("err = %v, want ErrScheduledShiftSiteMismatch before cancelled", err)
	}
}

func (f *windowFixture) cancelAt(t *testing.T, id, site string, version int64) {
	t.Helper()
	s, err := scheduledshift.New(scheduledshift.Params{ID: id, Site: site, ShiftDate: "2026-12-21", Code: "NIGHT", Cancelled: true, Version: version, AsOf: planCommitAt})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.shifts.Record(context.Background(), s); err != nil {
		t.Fatal(err)
	}
}

// Plans stored before the site check can name another site's shift: the reader
// the labor consumer uses finds nothing for them (the event-time fallback).
func TestScheduledShiftWindow_ADifferentSiteIsNotFound(t *testing.T) {
	f := newWindowFixture()
	f.schedule(t, "shift-1", 1, nightFrom, nightTo)
	if _, err := f.commit.Handle(context.Background(), onlyTheShift("shift-1")); err != nil {
		t.Fatal(err)
	}
	f.scheduleAt(t, "shift-1", "WH-OTHER", 2) // the copy now says another site (a producer that moved the shift)
	reader := &ScheduledShiftWindow{Plans: f.plans, Shifts: f.shifts}
	if _, _, found, err := reader.For(context.Background(), "SIM1", "S1", "PICK"); found || err != nil {
		t.Fatalf("found=%v err=%v for a shift of another site, want the fallback", found, err)
	}
}

// Caller wins everywhere: a plan whose window the caller typed gives the
// constraint that window, whatever the shift says or becomes.
func TestScheduledShiftWindow_ACallersWindowIsTheConstraintsWindow(t *testing.T) {
	f := newWindowFixture()
	f.schedule(t, "shift-1", 1, nightFrom, nightTo)
	start := nightFrom.Add(2 * time.Hour)
	cmd := planCmd(heads(7))
	cmd.ScheduledShiftID, cmd.ShiftStart, cmd.Hours = "shift-1", &start, hoursOf(6)
	if _, err := f.commit.Handle(context.Background(), cmd); err != nil {
		t.Fatal(err)
	}
	reader := &ScheduledShiftWindow{Plans: f.plans, Shifts: f.shifts}
	for _, step := range []string{"the shift as it was", "the shift rescheduled", "the shift cancelled"} {
		switch step {
		case "the shift rescheduled":
			f.schedule(t, "shift-1", 2, nightFrom.Add(5*time.Hour), nightTo.Add(5*time.Hour))
		case "the shift cancelled":
			f.cancel(t, "shift-1", 3)
		}
		from, to, found, err := reader.For(context.Background(), "SIM1", "S1", "PICK")
		if err != nil || !found || !from.Equal(start) || !to.Equal(start.Add(6*time.Hour)) {
			t.Fatalf("%s: For = %v %v %v %v, want the plan's own window %v-%v", step, from, to, found, err, start, start.Add(6*time.Hour))
		}
	}
}
