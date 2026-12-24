package labourplan

import (
	"errors"
	"math"
	"reflect"
	"testing"
	"time"

	"pgregory.net/rapid"
)

// labourModel is the oracle for one LabourPlan: the stored figures, the shift start and
// the version (+1 per revision that changed anything). Equality of two revisions is the
// model's own field-by-field comparison, not the aggregate's Spec.equal.
type labourModel struct {
	heads, stations int
	rate, hours     float64
	start           *time.Time
	source          HeadsSource
	version         int64
}

func (m labourModel) same(o labourModel) bool {
	sameStart := (m.start == nil && o.start == nil) || (m.start != nil && o.start != nil && m.start.Equal(*o.start))
	return sameStart && m.heads == o.heads && m.stations == o.stations && m.rate == o.rate && m.hours == o.hours && m.source == o.source
}

func (m labourModel) spec(path string) Spec {
	return Spec{
		SiteID: "S1", ShiftID: "morning", PathID: path, PlannedHeads: m.heads, InstalledStations: m.stations,
		RateUnitsPerHour: m.rate, Hours: m.hours, ShiftStart: m.start, HeadsSource: m.source,
	}
}

type labourHarness struct {
	plan *Plan
	m    labourModel
	tick int
	cov  *modelCoverage
}

// labourPaths are spellings of the one path the plan is for: CanonicalPathID makes them
// all "PICK".
var labourPaths = []string{"PICK", "pick", " Pick ", "\tPICK"}

func (h *labourHarness) at() time.Time {
	h.tick++
	return propAt.Add(time.Duration(h.tick) * time.Minute)
}

// drawLabour draws a valid next state: stations never below heads, both inside 0..MaxCount
// (the bounds included), whole multiples for the rate and hours.
func drawLabour(t *rapid.T) labourModel {
	next := labourModel{
		heads:  rapid.SampledFrom([]int{0, 1, 2, 3, 4, MaxCount}).Draw(t, "heads"),
		rate:   float64(rapid.IntRange(1, 3).Draw(t, "rate")) * 2.5,
		hours:  float64(rapid.IntRange(1, 3).Draw(t, "hours")) * 4,
		source: rapid.SampledFrom([]HeadsSource{HeadsFromRequest, HeadsFromForecast}).Draw(t, "source"),
	}
	next.stations = next.heads
	if next.heads < MaxCount {
		next.stations += rapid.IntRange(0, 2).Draw(t, "spareStations")
	}
	if rapid.Bool().Draw(t, "hasStart") {
		s := propAt.Add(time.Duration(rapid.IntRange(0, 2).Draw(t, "startHour")) * time.Hour)
		next.start = &s
	}
	return next
}

// expectCommitted is the event a change to m at at must raise: every field of the plan,
// the canonical path id and the new version.
func expectCommitted(m labourModel, at time.Time) Committed {
	return Committed{
		SiteID: "S1", ShiftID: "morning", PathID: "PICK", PlannedHeads: m.heads, RateUnitsPerHour: m.rate, Hours: m.hours,
		InstalledStations: m.stations, ShiftStart: m.start, HeadsSource: m.source, Version: m.version, At: at,
	}
}

// revise applies a valid revision drawn at random; it changes the plan exactly when the
// model says it differs from the stored one.
func (h *labourHarness) revise(t *rapid.T) {
	next := drawLabour(t)
	if rapid.Bool().Draw(t, "restate") {
		next = h.m
	}
	at := h.at()
	ev, changed, err := h.plan.Revise(next.spec(rapid.SampledFrom(labourPaths).Draw(t, "path")), at)
	if err != nil {
		t.Fatalf("Revise of a valid spec %+v: %v", next, err)
	}
	if h.m.same(next) {
		if changed || ev != (Committed{}) {
			t.Fatalf("an equal re-statement changed=%v raised %+v", changed, ev)
		}
		h.cov.mark("unchanged")
		return
	}
	next.version = h.m.version + 1
	if !changed || !reflect.DeepEqual(ev, expectCommitted(next, at)) {
		t.Fatalf("Revise = changed %v %+v, model %+v", changed, ev, expectCommitted(next, at))
	}
	h.m = next
	h.cov.mark("changed")
}

// labourDefect breaks exactly one rule of a valid spec and names the error it must give.
func labourDefect(t *rapid.T, s Spec) (Spec, string, error) {
	kind := rapid.SampledFrom([]string{"blank-site", "blank-shift", "blank-path", "negative-count", "count-above-max", "excess", "rate", "hours", "not-finite", "source", "identity"}).Draw(t, "defect")
	switch kind {
	case "blank-site":
		s.SiteID = ""
		return s, kind, ErrRequiredField
	case "blank-shift":
		s.ShiftID = ""
		return s, kind, ErrRequiredField
	case "blank-path":
		s.PathID = rapid.SampledFrom([]string{"", " ", "\t "}).Draw(t, "blank")
		return s, kind, ErrRequiredField
	case "negative-count":
		s.PlannedHeads = -1
		return s, kind, ErrInvalidCount
	case "count-above-max":
		s.InstalledStations = MaxCount + 1
		return s, kind, ErrInvalidCount
	case "excess":
		s.PlannedHeads = s.InstalledStations + 1
		if s.InstalledStations == MaxCount {
			s.InstalledStations--
			s.PlannedHeads = MaxCount
		}
		return s, kind, ErrHeadsExceedStations
	case "rate":
		s.RateUnitsPerHour = rapid.SampledFrom([]float64{0, -1, math.NaN(), math.Inf(-1)}).Draw(t, "badRate")
		return s, kind, ErrInvalidRate
	case "hours":
		s.Hours = rapid.SampledFrom([]float64{0, -2, math.NaN()}).Draw(t, "badHours")
		return s, kind, ErrInvalidHours
	case "not-finite":
		s.PlannedHeads, s.InstalledStations, s.RateUnitsPerHour = 2, 2, math.MaxFloat64
		return s, kind, ErrThroughputNotFinite
	case "source":
		s.HeadsSource = rapid.SampledFrom([]HeadsSource{"", "guess", "REQUEST"}).Draw(t, "badSource")
		return s, kind, ErrUnknownHeadsSource
	}
	s.ShiftID = "night"
	return s, kind, ErrIdentityMismatch
}

// reviseDefective is the illegal command: the documented error, changed=false, no event
// and (checked by the invariant) nothing changed.
func (h *labourHarness) reviseDefective(t *rapid.T) {
	spec, kind, want := labourDefect(t, drawLabour(t).spec(rapid.SampledFrom(labourPaths).Draw(t, "path")))
	ev, changed, err := h.plan.Revise(spec, h.at())
	if !errors.Is(err, want) || changed || ev != (Committed{}) {
		t.Fatalf("Revise(%s %+v) = changed %v %+v %v, want %v", kind, spec, changed, ev, err, want)
	}
	h.cov.mark("refused-" + kind)
}

func (h *labourHarness) check(t *rapid.T) {
	m := h.m
	got := h.plan.Spec()
	if !reflect.DeepEqual(got, m.spec("PICK")) || h.plan.Version() != m.version {
		t.Fatalf("plan %+v v%d, model %+v v%d", got, h.plan.Version(), m.spec("PICK"), m.version)
	}
	if want := m.rate * float64(m.heads) * m.hours; h.plan.PlannedThroughput() != want || math.IsInf(want, 0) {
		t.Fatalf("throughput %v, model %v", h.plan.PlannedThroughput(), want)
	}
	end, ok := h.plan.ShiftEnd()
	if ok != (m.start != nil) || (ok && !end.Equal(m.start.Add(time.Duration(m.hours)*time.Hour))) {
		t.Fatalf("ShiftEnd = %v %v, model start %v + %vh", end, ok, m.start, m.hours)
	}
	// The spec handed out is a copy.
	if got.ShiftStart != nil {
		*got.ShiftStart = got.ShiftStart.Add(time.Hour)
		if s := h.plan.Spec(); s.ShiftStart.Equal(*got.ShiftStart) {
			t.Fatal("Spec() exposes the plan's own shift start")
		}
	}
	// Restore(Snapshot(x)) == x; a stored version below 1 is refused.
	back, err := Rehydrate(h.plan.Spec(), h.plan.Version())
	if err != nil || !reflect.DeepEqual(back.Spec(), h.plan.Spec()) || back.Version() != h.plan.Version() {
		t.Fatalf("Rehydrate round trip = %+v %v", back, err)
	}
	if _, err := Rehydrate(h.plan.Spec(), 0); !errors.Is(err, ErrInvalidVersion) {
		t.Fatalf("Rehydrate at version 0: %v, want ErrInvalidVersion", err)
	}
}

func (h *labourHarness) state() string {
	if h.m.version == 1 {
		return "FIRST"
	}
	return "REVISED"
}

func runLabourModel(t *rapid.T, cov *modelCoverage) {
	first := drawLabour(t)
	first.version = 1
	at := propAt
	plan, ev, err := New(first.spec(rapid.SampledFrom(labourPaths).Draw(t, "path")), at)
	if err != nil || !reflect.DeepEqual(ev, expectCommitted(first, at)) {
		t.Fatalf("New = %+v %v, model %+v", ev, err, expectCommitted(first, at))
	}
	h := &labourHarness{plan: plan, m: first, cov: cov}
	cov.repeat(t, map[string]func(*rapid.T){"revise": h.revise, "reviseDefective": h.reviseDefective}, h.check, h.state)
}

// TestLabourPlanReviseModelProp: any sequence of revisions (changed, an equal re-statement
// in any spelling of the path, or breaking exactly one rule, including a revision for
// another shift) keeps the model's figures and version (+1 only for a change), raises the
// full LabourPlanCommitted the model predicts only for a change, refuses each defect with
// its documented error and no change, and every reached state survives Rehydrate.
func TestLabourPlanReviseModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) { runLabourModel(t, nil) })
}

func TestLabourPlanReviseModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	rapid.Check(t, func(t *rapid.T) { runLabourModel(t, cov) })
	cov.require(t, "REVISED", "changed", "unchanged", "refused-blank-site", "refused-blank-shift", "refused-blank-path",
		"refused-negative-count", "refused-count-above-max", "refused-excess", "refused-rate", "refused-hours",
		"refused-not-finite", "refused-source", "refused-identity")
}
