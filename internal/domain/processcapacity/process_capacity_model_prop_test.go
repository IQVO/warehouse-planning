package processcapacity

import (
	"errors"
	"testing"
	"time"

	"pgregory.net/rapid"
)

// capacityModel is the oracle for one ProcessCapacity: the constraint types in the order
// they were first registered, each one's whole quantity per hour, the native unit (empty
// until the first constraint) and the events the aggregate holds that nobody pulled yet.
// The effective rate is the smallest quantity, the earliest registered winning a tie: a
// linear scan over the model's slice, not the aggregate's own LessThan.
type capacityModel struct {
	order   []ConstraintType
	qty     map[ConstraintType]int
	unit    CapacityUnit
	pending []Event
}

func (m *capacityModel) effective() (int, ConstraintType) {
	best := m.order[0]
	for _, c := range m.order[1:] {
		if m.qty[c] < m.qty[best] {
			best = c
		}
	}
	return m.qty[best], best
}

type capacityModelHarness struct {
	pc   *ProcessCapacity
	m    capacityModel
	w    CapacityWindow
	tick int
	cov  *modelCoverage
}

var modelCapacityTypes = []ConstraintType{
	ConstraintLabor, ConstraintLocation, ConstraintEquipment, ConstraintStation,
	ConstraintConveyor, ConstraintBuffer, ConstraintReplenishment,
}

func (h *capacityModelHarness) now() time.Time {
	h.tick++
	return propNow.Add(time.Duration(h.tick) * time.Minute)
}

func modelHourRate(t *rapid.T, qty int, unit CapacityUnit) CapacityRate {
	r, err := NewCapacityRate(float64(qty), unit, time.Hour)
	if err != nil {
		t.Fatalf("NewCapacityRate(%d, %s): %v", qty, unit, err)
	}
	return r
}

// drawQty draws around the edges of the current effective rate: zero, the binding
// quantity itself (a tie), one below and one above, or anything small.
func (h *capacityModelHarness) drawQty(t *rapid.T) int {
	edges := []int{0, 1, 12}
	if len(h.m.order) > 0 {
		q, _ := h.m.effective()
		edges = append(edges, q, q+1)
		if q > 0 {
			edges = append(edges, q-1)
		}
	}
	return rapid.OneOf(rapid.SampledFrom(edges), rapid.IntRange(0, 12)).Draw(t, "qty")
}

func (h *capacityModelHarness) header(at time.Time) Header {
	return Header{ProcessType: h.pc.ProcessType(), Location: h.pc.Location(), WindowStart: h.w.Start(), WindowEnd: h.w.End(), At: at}
}

// apply registers ct at qty in unit on the aggregate and predicts the error, the new state
// and the event from the model alone.
func (h *capacityModelHarness) apply(t *rapid.T, ct ConstraintType, qty int, unit CapacityUnit) {
	rate := modelHourRate(t, qty, unit)
	at := h.now()
	err := h.pc.AddConstraint(ct, rate, at)
	if h.m.unit != "" && unit != h.m.unit {
		if !errors.Is(err, ErrUnitMismatch) {
			t.Fatalf("a %s constraint on a %s capacity: got %v, want ErrUnitMismatch", unit, h.m.unit, err)
		}
		h.cov.mark("refused-unit-mismatch")
		return
	}
	if err != nil {
		t.Fatalf("AddConstraint(%s, %d %s): %v", ct, qty, unit, err)
	}
	if len(h.m.order) == 0 {
		h.m.order, h.m.unit = []ConstraintType{ct}, unit
		h.m.qty[ct] = qty
		h.m.pending = append(h.m.pending, ProcessCapacityRegistered{Header: h.header(at), ConstraintType: ct, Rate: rate})
		h.cov.mark("raised-registered")
		return
	}
	prevQty, prevBinding := h.m.effective()
	if _, known := h.m.qty[ct]; known {
		h.cov.mark("upsert")
	} else {
		h.m.order = append(h.m.order, ct)
	}
	h.m.qty[ct] = qty
	newQty, newBinding := h.m.effective()
	if newQty == prevQty && newBinding == prevBinding {
		h.cov.mark("silent")
		return
	}
	h.m.pending = append(h.m.pending, ProcessCapacityChanged{
		Header: h.header(at), ConstraintType: ct,
		PreviousRate: modelHourRate(t, prevQty, unit), PreviousBinding: prevBinding,
		NewRate: modelHourRate(t, newQty, unit), NewBinding: newBinding,
	})
	h.cov.mark("raised-changed")
}

// add is a legal registration: the native unit (any unit for the first one), any type,
// upserts included.
func (h *capacityModelHarness) add(t *rapid.T) {
	unit := h.m.unit
	if unit == "" {
		unit = rapid.SampledFrom([]CapacityUnit{UnitUnit, UnitOrder, UnitPackage, UnitLine}).Draw(t, "unit")
	}
	h.apply(t, rapid.SampledFrom(modelCapacityTypes).Draw(t, "type"), h.drawQty(t), unit)
}

// addOtherUnit registers in a unit other than the native one: illegal once a unit is set
// (ErrUnitMismatch, nothing changes, nothing is raised), the first registration otherwise.
func (h *capacityModelHarness) addOtherUnit(t *rapid.T) {
	var units []CapacityUnit
	for _, u := range []CapacityUnit{UnitUnit, UnitOrder, UnitPackage, UnitLine} {
		if u != h.m.unit {
			units = append(units, u)
		}
	}
	h.apply(t, rapid.SampledFrom(modelCapacityTypes).Draw(t, "type"), h.drawQty(t), rapid.SampledFrom(units).Draw(t, "otherUnit"))
}

// pull hands over exactly the events the model holds, once.
func (h *capacityModelHarness) pull(t *rapid.T) {
	got := h.pc.PullEvents()
	if len(got) != len(h.m.pending) {
		t.Fatalf("PullEvents = %d events %+v, model %d %+v", len(got), got, len(h.m.pending), h.m.pending)
	}
	for i := range got {
		if got[i] != h.m.pending[i] {
			t.Fatalf("event %d = %+v, model %+v", i, got[i], h.m.pending[i])
		}
		if got[i].AggregateID() != h.pc.ID() || !got[i].OccurredAt().Equal(h.m.pending[i].OccurredAt()) {
			t.Fatalf("event %d subject %q at %v, aggregate %q", i, got[i].AggregateID(), got[i].OccurredAt(), h.pc.ID())
		}
	}
	h.m.pending = nil
	if again := h.pc.PullEvents(); len(again) != 0 {
		t.Fatalf("PullEvents handed over %d events twice", len(again))
	}
}

// view is everything the getters say about a ProcessCapacity.
type capacityView struct {
	id      string
	unit    CapacityUnit
	entries []ConstraintEntry
	rate    CapacityRate
	binding ConstraintType
	err     error
}

func viewOf(pc *ProcessCapacity) capacityView {
	r, b, err := pc.EffectiveRate()
	return capacityView{id: pc.ID(), unit: pc.NativeUnit(), entries: pc.Constraints(), rate: r, binding: b, err: err}
}

func sameView(a, b capacityView) bool {
	if a.id != b.id || a.unit != b.unit || a.rate != b.rate || a.binding != b.binding || !errors.Is(a.err, b.err) || len(a.entries) != len(b.entries) {
		return false
	}
	for i := range a.entries {
		if a.entries[i] != b.entries[i] {
			return false
		}
	}
	return true
}

func (h *capacityModelHarness) check(t *rapid.T) {
	v := viewOf(h.pc)
	if want := "PICK/FC01/2026-10-05T08:00:00Z/2026-10-05T16:00:00Z"; v.id != want {
		t.Fatalf("ID %q, want %q", v.id, want)
	}
	if v.unit != h.m.unit || len(v.entries) != len(h.m.order) {
		t.Fatalf("unit %q with %d constraints, model %q with %d", v.unit, len(v.entries), h.m.unit, len(h.m.order))
	}
	for i, e := range v.entries {
		if e.Type != h.m.order[i] || e.Rate != modelHourRate(t, h.m.qty[e.Type], h.m.unit) {
			t.Fatalf("constraint %d = %s %v, model %s %d", i, e.Type, e.Rate, h.m.order[i], h.m.qty[h.m.order[i]])
		}
	}
	if len(h.m.order) == 0 {
		if !errors.Is(v.err, ErrNoConstraints) {
			t.Fatalf("an empty capacity: EffectiveRate error %v, want ErrNoConstraints", v.err)
		}
	} else {
		q, b := h.m.effective()
		if v.err != nil || v.rate != modelHourRate(t, q, h.m.unit) || v.binding != b {
			t.Fatalf("EffectiveRate = %v %s %v, model %d %s", v.rate, v.binding, v.err, q, b)
		}
	}
	// Restore(Snapshot(x)) == x, and a rebuilt aggregate raises nothing.
	again, err := Rehydrate(h.pc.ProcessType(), h.pc.Location(), h.pc.Window(), v.entries)
	if err != nil {
		t.Fatalf("Rehydrate of a state AddConstraint accepted: %v", err)
	}
	if !sameView(viewOf(again), v) || len(again.PullEvents()) != 0 {
		t.Fatalf("Rehydrate round trip %+v, want %+v (and no events)", viewOf(again), v)
	}
}

func (h *capacityModelHarness) state() string {
	switch n := len(h.m.order); {
	case n == 0:
		return "EMPTY"
	case n == 1:
		return "ONE"
	case n == len(modelCapacityTypes):
		return "ALL"
	default:
		return "SEVERAL"
	}
}

func runCapacityModel(t *rapid.T, cov *modelCoverage) {
	w, err := NewCapacityWindow(propNow, propNow.Add(8*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	h := &capacityModelHarness{pc: NewProcessCapacity("PICK", "FC01", w), m: capacityModel{qty: map[ConstraintType]int{}}, w: w, cov: cov}
	cov.repeat(t, map[string]func(*rapid.T){"add": h.add, "addOtherUnit": h.addOtherUnit, "pull": h.pull}, h.check, h.state)
}

// TestProcessCapacityModelProp: any sequence of AddConstraint calls (any type, any unit,
// upserts, ties and a unit other than the native one) keeps the model's registration order,
// native unit and minimum-with-earliest-tie effective rate; a refused registration changes
// nothing; PullEvents hands over exactly the events the model predicts (payload included),
// once; and Rehydrate of every reached state gives the same aggregate back.
func TestProcessCapacityModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) { runCapacityModel(t, nil) })
}

func TestProcessCapacityModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	rapid.Check(t, func(t *rapid.T) { runCapacityModel(t, cov) })
	cov.require(t, "EMPTY", "ONE", "SEVERAL", "raised-registered", "raised-changed", "silent", "upsert", "refused-unit-mismatch")
}
