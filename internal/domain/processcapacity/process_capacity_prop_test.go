package processcapacity

import (
	"errors"
	"math/rand"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/warehouse-planning/internal/domain/processpath"
)

var (
	propNow  = time.Date(2026, 10, 5, 8, 0, 0, 0, time.UTC)
	propHour = time.Hour

	propConstraintTypes = []ConstraintType{
		ConstraintLabor, ConstraintLocation, ConstraintEquipment, ConstraintStation,
		ConstraintConveyor, ConstraintBuffer, ConstraintReplenishment,
	}
	propUnits = []CapacityUnit{UnitUnit, UnitOrder, UnitPackage}
)

func propWindow(t *rapid.T) CapacityWindow {
	w, err := NewCapacityWindow(propNow, propNow.Add(8*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	return w
}

// propModelRate is the model's constraint: a whole quantity per hour.
type propModelRate struct{ qty int }

// capacityHarness drives AddConstraint against an independent model: the registration order,
// the upsert of an existing type, the native unit fixed by the first constraint, the effective
// rate as the minimum (earliest wins a tie) and the events each registration must raise.
type capacityHarness struct {
	pc    *ProcessCapacity
	order []ConstraintType
	rates map[ConstraintType]propModelRate
	unit  CapacityUnit
}

func (h *capacityHarness) effective() (propModelRate, ConstraintType) {
	best := h.order[0]
	for _, c := range h.order[1:] {
		if h.rates[c].qty < h.rates[best].qty {
			best = c
		}
	}
	return h.rates[best], best
}

// expectUnitMismatch: a constraint in another unit than the native one is refused, silently.
func (h *capacityHarness) expectUnitMismatch(t *rapid.T, ct ConstraintType, rate CapacityRate) {
	if err := h.pc.AddConstraint(ct, rate, propNow); !errors.Is(err, ErrUnitMismatch) {
		t.Fatalf("a %s constraint on a %s capacity: got %v, want ErrUnitMismatch", rate.Unit(), h.unit, err)
	}
	if ev := h.pc.PullEvents(); len(ev) != 0 {
		t.Fatalf("a refused constraint raised %d events", len(ev))
	}
}

// expectEvents checks the events one accepted registration raised against the model's effective rate
// before (first: there was none) and after.
func (h *capacityHarness) expectEvents(t *rapid.T, first bool, prevRate propModelRate, prevBinding ConstraintType) {
	events := h.pc.PullEvents()
	newRate, newBinding := h.effective()
	switch {
	case first:
		if len(events) != 1 || events[0].EventName() != EventProcessCapacityRegistered {
			t.Fatalf("first constraint raised %v, want one %s", events, EventProcessCapacityRegistered)
		}
	case newRate != prevRate || newBinding != prevBinding:
		if len(events) != 1 || events[0].EventName() != EventProcessCapacityChanged {
			t.Fatalf("effective %v/%s -> %v/%s raised %v, want one %s", prevRate, prevBinding, newRate, newBinding, events, EventProcessCapacityChanged)
		}
	default:
		if len(events) != 0 {
			t.Fatalf("an unchanged effective rate raised %v", events)
		}
	}
	if again := h.pc.PullEvents(); len(again) != 0 {
		t.Fatalf("PullEvents handed over %d events twice", len(again))
	}
}

func (h *capacityHarness) add(t *rapid.T) {
	ct := rapid.SampledFrom(propConstraintTypes).Draw(t, "type")
	unit := rapid.SampledFrom(propUnits).Draw(t, "unit")
	qty := rapid.IntRange(0, 12).Draw(t, "qty")
	rate, err := NewCapacityRate(float64(qty), unit, propHour)
	if err != nil {
		t.Fatalf("NewCapacityRate(%d): %v", qty, err)
	}
	if h.unit != "" && unit != h.unit {
		h.expectUnitMismatch(t, ct, rate)
		return
	}

	var prevRate propModelRate
	var prevBinding ConstraintType
	first := len(h.order) == 0
	if !first {
		prevRate, prevBinding = h.effective()
	}
	if err := h.pc.AddConstraint(ct, rate, propNow); err != nil {
		t.Fatalf("AddConstraint: %v", err)
	}
	if _, known := h.rates[ct]; !known {
		h.order = append(h.order, ct)
	}
	h.rates[ct] = propModelRate{qty: qty}
	h.unit = unit
	h.expectEvents(t, first, prevRate, prevBinding)
}

// checkRehydrated: a rebuilt aggregate answers the same and stays silent.
func (h *capacityHarness) checkRehydrated(t *rapid.T, rate CapacityRate, binding ConstraintType) {
	again, err := Rehydrate(h.pc.ProcessType(), h.pc.Location(), h.pc.Window(), h.pc.Constraints())
	if err != nil {
		t.Fatalf("Rehydrate of a valid aggregate: %v", err)
	}
	r2, b2, _ := again.EffectiveRate()
	if r2 != rate || b2 != binding || len(again.PullEvents()) != 0 {
		t.Fatalf("Rehydrate changed the effective rate or raised events")
	}
}

func (h *capacityHarness) check(t *rapid.T) {
	entries := h.pc.Constraints()
	if len(entries) != len(h.order) {
		t.Fatalf("%d constraints, model %d", len(entries), len(h.order))
	}
	for i, e := range entries {
		if e.Type != h.order[i] || int(e.Rate.Quantity()) != h.rates[e.Type].qty {
			t.Fatalf("constraint %d is %s=%v, model %s=%v", i, e.Type, e.Rate.Quantity(), h.order[i], h.rates[h.order[i]])
		}
	}
	rate, binding, err := h.pc.EffectiveRate()
	if len(h.order) == 0 {
		if !errors.Is(err, ErrNoConstraints) {
			t.Fatalf("an empty capacity: got %v, want ErrNoConstraints", err)
		}
		return
	}
	want, wantBinding := h.effective()
	if err != nil || int(rate.Quantity()) != want.qty || binding != wantBinding || rate.Unit() != h.unit {
		t.Fatalf("EffectiveRate = %v %s %v, model %v %s %s", rate, binding, err, want, wantBinding, h.unit)
	}
	if h.pc.NativeUnit() != h.unit {
		t.Fatalf("NativeUnit %q, model %q", h.pc.NativeUnit(), h.unit)
	}
	h.checkRehydrated(t, rate, binding)
}

// TestProcessCapacityModelProp: any sequence of AddConstraint calls (any type, any unit, upserts
// included) keeps registration order, the native unit, the minimum-with-earliest-tie effective
// rate and exactly the events the model predicts.
func TestProcessCapacityModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		h := &capacityHarness{
			pc:    NewProcessCapacity("PICK", "FC01", propWindow(t)),
			rates: map[ConstraintType]propModelRate{},
		}
		t.Repeat(map[string]func(*rapid.T){"add": h.add, "": h.check})
	})
}

// TestEffectiveRateMixedPeriodsProp: with constraints over different periods the effective rate
// is the smallest per-second throughput (compared by cross-multiplication, exact in integers).
func TestEffectiveRateMixedPeriodsProp(t *testing.T) {
	periods := []time.Duration{time.Minute, 30 * time.Minute, time.Hour, 2 * time.Hour}
	rapid.Check(t, func(t *rapid.T) {
		pc := NewProcessCapacity("PICK", "FC01", propWindow(t))
		n := rapid.IntRange(1, 7).Draw(t, "n")
		type in struct {
			qty    int
			period time.Duration
		}
		var ins []in
		for i := range n {
			x := in{qty: rapid.IntRange(0, 500).Draw(t, "qty"), period: rapid.SampledFrom(periods).Draw(t, "period")}
			ins = append(ins, x)
			rate, err := NewCapacityRate(float64(x.qty), UnitOrder, x.period)
			if err != nil {
				t.Fatal(err)
			}
			if err := pc.AddConstraint(propConstraintTypes[i], rate, propNow); err != nil {
				t.Fatal(err)
			}
		}
		best := 0
		for i, x := range ins {
			// x.qty/x.period < best.qty/best.period
			if int64(x.qty)*int64(ins[best].period) < int64(ins[best].qty)*int64(x.period) {
				best = i
			}
		}
		rate, binding, err := pc.EffectiveRate()
		if err != nil || binding != propConstraintTypes[best] || int(rate.Quantity()) != ins[best].qty || rate.Period() != ins[best].period {
			t.Fatalf("EffectiveRate = %v %s %v, want constraint #%d %+v", rate, binding, err, best, ins[best])
		}
	})
}

func propProfile(t *rapid.T, f float64) WorkloadProfile {
	p, err := NewWorkloadProfile(&f, &f)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// TestNormalizeToOrderRateProp: ORDER passes through, UNIT and PACKAGE divide by their factor over
// the same period (a larger factor never raises the result), LINE and an unset factor are refused.
func TestNormalizeToOrderRateProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		qty := float64(rapid.IntRange(0, 100000).Draw(t, "qty"))
		period := time.Duration(rapid.IntRange(1, 7200).Draw(t, "seconds")) * time.Second
		unit := rapid.SampledFrom([]CapacityUnit{UnitUnit, UnitPackage, UnitOrder, UnitLine}).Draw(t, "unit")
		f1 := float64(rapid.IntRange(1, 1000).Draw(t, "f1")) / 4
		f2 := f1 + float64(rapid.IntRange(0, 1000).Draw(t, "df"))/4
		rate, err := NewCapacityRate(qty, unit, period)
		if err != nil {
			t.Fatal(err)
		}
		n1, err1 := propProfile(t, f1).NormalizeToOrderRate(rate)
		n2, err2 := propProfile(t, f2).NormalizeToOrderRate(rate)
		if unit == UnitLine {
			if !errors.Is(err1, ErrUnsupportedNormalizationUnit) || !errors.Is(err2, ErrUnsupportedNormalizationUnit) {
				t.Fatalf("LINE normalised: %v %v", err1, err2)
			}
			return
		}
		if err1 != nil || err2 != nil {
			t.Fatalf("normalise %s: %v %v", unit, err1, err2)
		}
		propCheckNormalised(t, rate, n1, n2, f1, f2)
		propCheckEmptyProfile(t, rate)
	})
}

// propCheckNormalised: n1 and n2 are rate divided by the factors f1 <= f2 (ORDER passes through), in
// ORDER and over the rate's own period.
func propCheckNormalised(t *rapid.T, rate, n1, n2 CapacityRate, f1, f2 float64) {
	if n1.Unit() != UnitOrder || n1.Period() != rate.Period() || n2.Period() != rate.Period() {
		t.Fatalf("result %v keeps neither ORDER nor the period %v", n1, rate.Period())
	}
	if rate.Unit() == UnitOrder {
		if n1 != rate || n2 != rate {
			t.Fatalf("an ORDER rate changed: %v -> %v", rate, n1)
		}
		return
	}
	if n1.Quantity() != rate.Quantity()/f1 || n2.Quantity() > n1.Quantity() {
		t.Fatalf("%v/%v = %v, and factor %v gave %v", rate.Quantity(), f1, n1.Quantity(), f2, n2.Quantity())
	}
}

// propCheckEmptyProfile: a profile without the factor refuses a UNIT/PACKAGE rate and passes ORDER.
func propCheckEmptyProfile(t *rapid.T, rate CapacityRate) {
	empty, _ := NewWorkloadProfile(nil, nil)
	_, err := empty.NormalizeToOrderRate(rate)
	if rate.Unit() == UnitOrder {
		if err != nil {
			t.Fatalf("an empty profile on ORDER: %v", err)
		}
		return
	}
	if !errors.Is(err, ErrMissingConversionFactor) {
		t.Fatalf("an empty profile on %s: %v", rate.Unit(), err)
	}
}

// TestWorkloadProfileFactorsProp: a factor is accepted exactly when it is strictly positive.
func TestWorkloadProfileFactorsProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		f := rapid.Float64Range(-5, 5).Draw(t, "f")
		_, err := NewWorkloadProfile(&f, nil)
		if (err == nil) != (f > 0) || (err != nil && !errors.Is(err, ErrNonPositiveConversionFactor)) {
			t.Fatalf("NewWorkloadProfile(%v) = %v", f, err)
		}
	})
}

func propInstant(t *rapid.T, label string) time.Time {
	return propNow.Add(time.Duration(rapid.IntRange(0, 6).Draw(t, label)) * time.Hour)
}

func propDrawWindow(t *rapid.T, label string) (CapacityWindow, bool) {
	s, e := propInstant(t, label+"s"), propInstant(t, label+"e")
	w, err := NewCapacityWindow(s, e)
	if (err == nil) != e.After(s) || (err != nil && !errors.Is(err, ErrInvalidWindow)) {
		t.Fatalf("NewCapacityWindow(%v,%v) = %v", s, e, err)
	}
	return w, err == nil
}

// TestCapacityWindowProp: a window needs end > start; Covers is containment (reflexive,
// transitive, antisymmetric on the instants).
func TestCapacityWindowProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		a, okA := propDrawWindow(t, "a")
		b, okB := propDrawWindow(t, "b")
		c, okC := propDrawWindow(t, "c")
		if !okA || !okB || !okC {
			return
		}
		if !a.Covers(a) {
			t.Fatal("a window does not cover itself")
		}
		if a.Covers(b) != (!a.Start().After(b.Start()) && !a.End().Before(b.End())) {
			t.Fatalf("Covers(%v,%v) is not containment", a, b)
		}
		if a.Covers(b) && b.Covers(c) && !a.Covers(c) {
			t.Fatal("Covers is not transitive")
		}
		if a.Covers(b) && b.Covers(a) && (!a.Start().Equal(b.Start()) || !a.End().Equal(b.End())) {
			t.Fatal("mutual cover of different windows")
		}
	})
}

// TestSortNewestFirstProp: the order is later start first, then the narrower window, whatever the
// input order, and the sort is a permutation.
func TestSortNewestFirstProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		n := rapid.IntRange(0, 8).Draw(t, "n")
		var pcs []*ProcessCapacity
		for i := range n {
			s := propInstant(t, "s")
			w, err := NewCapacityWindow(s, s.Add(time.Duration(rapid.IntRange(1, 5).Draw(t, "len"))*time.Hour))
			if err != nil {
				t.Fatal(err)
			}
			pcs = append(pcs, NewProcessCapacity(ProcessType(propConstraintTypes[i%7]), "FC01", w))
		}
		shuffled := append([]*ProcessCapacity(nil), pcs...)
		rand.New(rand.NewSource(rapid.Int64().Draw(t, "seed"))).Shuffle(n, func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
		SortNewestFirst(shuffled)
		if len(shuffled) != n {
			t.Fatalf("sorted %d of %d", len(shuffled), n)
		}
		for i := 1; i < len(shuffled); i++ {
			prev, cur := shuffled[i-1].Window(), shuffled[i].Window()
			if cur.Start().After(prev.Start()) || (cur.Start().Equal(prev.Start()) && cur.End().Before(prev.End())) {
				t.Fatalf("window %d (%v-%v) sorts after %d (%v-%v)", i, cur.Start(), cur.End(), i-1, prev.Start(), prev.End())
			}
		}
	})
}

// propPath draws a path of n steps with a whole ORDER/hour capacity each, except step `missing`
// (-1 for none), which has none registered.
func propPath(t *rapid.T) (processpath.ProcessPath, map[ProcessType]*ProcessCapacity, []int, int) {
	stepNames := []processpath.ProcessType{"PICK", "REBIN", "PACK", "SHIP", "STOW"}
	n := rapid.IntRange(1, len(stepNames)).Draw(t, "n")
	steps := stepNames[:n]
	path, err := processpath.NewProcessPath("p", "p", steps)
	if err != nil {
		t.Fatal(err)
	}
	caps := map[ProcessType]*ProcessCapacity{}
	qtys := make([]int, n)
	missing := rapid.IntRange(-1, n-1).Draw(t, "missing")
	for i, s := range steps {
		qtys[i] = rapid.IntRange(0, 50).Draw(t, "qty")
		if i == missing {
			continue
		}
		pc := NewProcessCapacity(ProcessType(s), "FC01", propWindow(t))
		rate, _ := NewCapacityRate(float64(qtys[i]), UnitOrder, propHour)
		if err := pc.AddConstraint(ConstraintLabor, rate, propNow); err != nil {
			t.Fatal(err)
		}
		caps[ProcessType(s)] = pc
	}
	return path, caps, qtys, missing
}

// TestComposeProcessPathCapacityProp: the path rate is the minimum step rate and the bottleneck
// the earliest step producing it; a step without capacity is ErrMissingStepCapacity.
func TestComposeProcessPathCapacityProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		path, caps, qtys, missing := propPath(t)
		profile, _ := NewWorkloadProfile(nil, nil)
		rate, bottleneck, err := ComputeProcessPathCapacity(path, caps, profile)
		if missing >= 0 {
			if !errors.Is(err, ErrMissingStepCapacity) {
				t.Fatalf("a path with no capacity for step %d: got %v", missing, err)
			}
			return
		}
		best := 0
		for i, q := range qtys {
			if q < qtys[best] {
				best = i
			}
		}
		if err != nil || int(rate.Quantity()) != qtys[best] || bottleneck != ProcessType(path.Steps()[best]) {
			t.Fatalf("path %v = %v via %s (%v), want %d via step %d", qtys, rate, bottleneck, err, qtys[best], best)
		}
	})
}

// TestStationStandardCapacityForProp: n stations deliver n times the per-station rate in the same
// unit and period; a negative count is refused.
func TestStationStandardCapacityForProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		per, _ := NewCapacityRate(float64(rapid.IntRange(1, 500).Draw(t, "per")), UnitUnit, propHour)
		std, err := NewStationStandard("FC01", "PICK", per)
		if err != nil {
			t.Fatal(err)
		}
		n := rapid.IntRange(-3, 50).Draw(t, "stations")
		got, err := std.CapacityFor(n)
		if n < 0 {
			if !errors.Is(err, ErrNegativeQuantity) {
				t.Fatalf("CapacityFor(%d) = %v", n, err)
			}
			return
		}
		if err != nil || got.Quantity() != per.Quantity()*float64(n) || got.Unit() != per.Unit() || got.Period() != per.Period() {
			t.Fatalf("CapacityFor(%d) = %v %v", n, got, err)
		}
	})
}
