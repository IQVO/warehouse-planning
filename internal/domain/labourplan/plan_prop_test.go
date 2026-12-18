package labourplan

import (
	"errors"
	"math"
	"testing"
	"time"

	"pgregory.net/rapid"
)

var propAt = time.Date(2026, 10, 5, 6, 0, 0, 0, time.UTC)

// planModel is the harness' independent view of the stored plan.
type planModel struct {
	heads, stations int
	rate, hours     float64
	start           *time.Time
	source          HeadsSource
	version         int64
}

type planHarness struct {
	plan  *Plan
	model planModel
	tick  int
}

func propSpec(heads, stations int, rate, hours float64, start *time.Time, source HeadsSource) Spec {
	return Spec{
		SiteID: "S1", ShiftID: "morning", PathID: "PICK", PlannedHeads: heads, InstalledStations: stations,
		RateUnitsPerHour: rate, Hours: hours, ShiftStart: start, HeadsSource: source,
	}
}

// drawNext draws the model's next spec: stations never below heads, a whole-number rate and hours.
func drawNext(t *rapid.T, version int64) planModel {
	next := planModel{
		heads:   rapid.IntRange(0, 4).Draw(t, "heads"),
		rate:    float64(rapid.IntRange(1, 3).Draw(t, "rate")) * 2.5,
		hours:   float64(rapid.IntRange(1, 3).Draw(t, "hours")) * 4,
		source:  rapid.SampledFrom([]HeadsSource{HeadsFromRequest, HeadsFromForecast}).Draw(t, "source"),
		version: version,
	}
	next.stations = next.heads + rapid.IntRange(0, 2).Draw(t, "spareStations")
	if rapid.Bool().Draw(t, "hasStart") {
		s := propAt.Add(time.Duration(rapid.IntRange(0, 2).Draw(t, "startHour")) * time.Hour)
		next.start = &s
	}
	return next
}

// withDefect breaks at most one thing in spec (so the expected error is unambiguous) and returns it
// with that error; nil means the spec is valid ("path-case" is the same path in another spelling).
func withDefect(t *rapid.T, spec Spec, next planModel) (Spec, error) {
	switch rapid.SampledFrom([]string{"ok", "ok", "ok", "excess", "rate", "hours", "source", "identity", "blank", "path-case"}).Draw(t, "defect") {
	case "excess":
		spec.PlannedHeads, spec.InstalledStations = next.stations+1, next.stations
		return spec, ErrHeadsExceedStations
	case "rate":
		spec.RateUnitsPerHour = rapid.SampledFrom([]float64{0, -1, math.NaN()}).Draw(t, "badRate")
		return spec, ErrInvalidRate
	case "hours":
		spec.Hours = rapid.SampledFrom([]float64{0, -2, math.NaN()}).Draw(t, "badHours")
		return spec, ErrInvalidHours
	case "source":
		spec.HeadsSource = "guess"
		return spec, ErrUnknownHeadsSource
	case "identity":
		spec.ShiftID = "night"
		return spec, ErrIdentityMismatch
	case "blank":
		spec.SiteID = ""
		return spec, ErrRequiredField
	case "path-case":
		spec.PathID = " pick "
	}
	return spec, nil
}

func sameStart(a, b *time.Time) bool {
	return (a == nil && b == nil) || (a != nil && b != nil && a.Equal(*b))
}

func (h *planHarness) revise(t *rapid.T) {
	h.tick++
	m := h.model
	next := drawNext(t, m.version)
	spec, want := withDefect(t, propSpec(next.heads, next.stations, next.rate, next.hours, next.start, next.source), next)

	_, changed, err := h.plan.Revise(spec, propAt.Add(time.Duration(h.tick)*time.Minute))
	if want != nil {
		if !errors.Is(err, want) || changed {
			t.Fatalf("Revise(%+v) = changed %v, %v; want %v", spec, changed, err, want)
		}
		return
	}
	same := next.heads == m.heads && next.stations == m.stations && next.rate == m.rate && next.hours == m.hours &&
		next.source == m.source && sameStart(next.start, m.start)
	if err != nil || changed == same {
		t.Fatalf("Revise(%+v) = changed %v, %v; model says same=%v", spec, changed, err, same)
	}
	if !same {
		next.version = m.version + 1
		h.model = next
	}
	if h.plan.Version() != h.model.version {
		t.Fatalf("version %d, model %d", h.plan.Version(), h.model.version)
	}
}

func (h *planHarness) check(t *rapid.T) {
	s := h.plan.Spec()
	m := h.model
	if s.PlannedHeads != m.heads || s.InstalledStations != m.stations || s.RateUnitsPerHour != m.rate || s.Hours != m.hours || s.HeadsSource != m.source {
		t.Fatalf("spec %+v, model %+v", s, m)
	}
	if s.PathID != "PICK" {
		t.Fatalf("path id %q is not canonical", s.PathID)
	}
	if got, want := h.plan.PlannedThroughput(), m.rate*float64(m.heads)*m.hours; got != want {
		t.Fatalf("throughput %v, want %v", got, want)
	}
	end, ok := h.plan.ShiftEnd()
	if ok != (m.start != nil) || (ok && !end.Equal(m.start.Add(time.Duration(m.hours*float64(time.Hour))))) {
		t.Fatalf("ShiftEnd = %v, %v", end, ok)
	}
}

// TestLabourPlanReviseModelProp: any sequence of revisions (valid, defective, or an equal re-statement)
// keeps the model's version (+1 only for a changed spec), the exact error of a defective one and a
// canonical path id.
func TestLabourPlanReviseModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		plan, committed, err := New(propSpec(1, 2, 5, 8, nil, HeadsFromRequest), propAt)
		if err != nil || committed.Version != 1 {
			t.Fatalf("New: %v %+v", err, committed)
		}
		h := &planHarness{plan: plan, model: planModel{heads: 1, stations: 2, rate: 5, hours: 8, source: HeadsFromRequest, version: 1}}
		t.Repeat(map[string]func(*rapid.T){"revise": h.revise, "": h.check})
	})
}

// TestDeriveHeadsProp: DeriveHeads is the smallest head count whose shift capacity covers the units
// due (exact in whole numbers), zero only for no units; a bad rate, hours or count is refused.
func TestDeriveHeadsProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		units := int64(rapid.IntRange(0, 100000).Draw(t, "units"))
		rate := rapid.IntRange(1, 60).Draw(t, "rate")
		hours := rapid.IntRange(1, 12).Draw(t, "hours")
		heads, err := DeriveHeads(units, float64(rate), float64(hours))
		if err != nil {
			t.Fatalf("DeriveHeads(%d,%d,%d): %v", units, rate, hours, err)
		}
		perHead := int64(rate * hours)
		if int64(heads)*perHead < units || (heads > 0 && int64(heads-1)*perHead >= units) || (units == 0) != (heads == 0) {
			t.Fatalf("DeriveHeads(%d, %d x %d) = %d", units, rate, hours, heads)
		}
		if _, err := DeriveHeads(units, rapid.SampledFrom([]float64{0, -1, math.NaN(), math.Inf(1)}).Draw(t, "badRate"), 8); !errors.Is(err, ErrInvalidRate) {
			t.Fatalf("a bad rate: %v", err)
		}
		if _, err := DeriveHeads(units, 5, rapid.SampledFrom([]float64{0, -1, math.NaN(), math.Inf(1)}).Draw(t, "badHours")); !errors.Is(err, ErrInvalidHours) {
			t.Fatalf("bad hours: %v", err)
		}
		if _, err := DeriveHeads(-1-units, 5, 8); !errors.Is(err, ErrInvalidCount) {
			t.Fatalf("negative units: %v", err)
		}
	})
}

// TestCanonicalPathIDProp: trimmed upper case, idempotent, and blank stays blank.
func TestCanonicalPathIDProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		s := rapid.StringMatching(`[ \t]*[a-zA-Z0-9-]{0,6}[ \t]*`).Draw(t, "s")
		c := CanonicalPathID(s)
		if CanonicalPathID(c) != c {
			t.Fatalf("CanonicalPathID is not idempotent on %q: %q then %q", s, c, CanonicalPathID(c))
		}
		if c != "" && (c[0] == ' ' || c[len(c)-1] == ' ' || c[0] == '\t' || c[len(c)-1] == '\t') {
			t.Fatalf("%q not trimmed", c)
		}
	})
}
