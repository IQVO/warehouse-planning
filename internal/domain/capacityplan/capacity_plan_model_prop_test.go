package capacityplan

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/warehouse-planning/internal/domain/processcapacity"
)

// lifecycleModel is the oracle for one CapacityPlan: the one-way state enum
// (DRAFT -> PUBLISHED -> SUPERSEDED), published_at (set once), superseded_by, the
// shortage computed from whole numbers (demand - rate x hours, never below zero) and the
// events the plan holds that nobody pulled yet.
type lifecycleModel struct {
	status      Status
	publishedAt time.Time
	by          string
	shortage    float64
	over        float64
	perHour     float64
	pending     []Event
}

type lifecycleHarness struct {
	plan *CapacityPlan
	p    CreateParams
	m    lifecycleModel
	tick int
	cov  *modelCoverage
}

func (h *lifecycleHarness) next() time.Time {
	h.tick++
	return propNow.Add(time.Duration(h.tick) * time.Minute)
}

// publishedEvents is what a publish at at must raise, built from the create parameters
// and the model's figures, never from the plan's getters.
func (h *lifecycleHarness) publishedEvents(at time.Time) []Event {
	p, m := h.p, h.m
	head := Header{PlanID: p.ID, At: at}
	ws, we := p.Window.Start(), p.Window.End()
	out := []Event{CapacityPlanPublished{
		Header: head, WarehouseID: p.WarehouseID, SiteID: p.SiteID, Location: p.Location, PathID: p.ProcessPathID,
		WindowStart: ws, WindowEnd: we, AssignedDemand: p.AssignedDemand, PathCapacity: m.perHour,
		CapacityOverWindow: m.over, Shortage: m.shortage, BottleneckStep: p.BottleneckStep, BottleneckConstraint: p.BottleneckConstraint,
	}}
	if m.shortage > 0 {
		out = append(out,
			CapacityShortageDetected{
				Header: head, WarehouseID: p.WarehouseID, Location: p.Location, PathID: p.ProcessPathID, WindowStart: ws, WindowEnd: we,
				AssignedDemand: p.AssignedDemand, CapacityOverWindow: m.over, Shortage: m.shortage, BottleneckStep: p.BottleneckStep,
			},
			BottleneckDetected{
				Header: head, WarehouseID: p.WarehouseID, Location: p.Location, PathID: p.ProcessPathID, WindowStart: ws, WindowEnd: we,
				BottleneckStep: p.BottleneckStep, PathCapacity: m.perHour,
			})
	}
	return out
}

func (h *lifecycleHarness) publish(t *rapid.T) {
	at := h.next()
	err := h.plan.Publish(at)
	switch h.m.status {
	case StatusPublished:
		if !errors.Is(err, ErrAlreadyPublished) {
			t.Fatalf("Publish of a PUBLISHED plan: %v, want ErrAlreadyPublished", err)
		}
		h.cov.mark("refused-already-published")
	case StatusSuperseded:
		if !errors.Is(err, ErrSuperseded) {
			t.Fatalf("Publish of a SUPERSEDED plan: %v, want ErrSuperseded", err)
		}
		h.cov.mark("refused-publish-superseded")
	default:
		if err != nil {
			t.Fatalf("Publish of a DRAFT: %v", err)
		}
		h.m.status, h.m.publishedAt = StatusPublished, at
		h.m.pending = append(h.m.pending, h.publishedEvents(at)...)
		if h.m.shortage > 0 {
			h.cov.mark("published-with-shortage")
		} else {
			h.cov.mark("published-without-shortage")
		}
	}
}

func (h *lifecycleHarness) supersede(t *rapid.T) {
	by := rapid.SampledFrom([]string{"", h.p.ID, "plan-2", "plan-3"}).Draw(t, "by")
	at := h.next()
	err := h.plan.Supersede(by, at)
	switch {
	case h.m.status == StatusSuperseded:
		if !errors.Is(err, ErrSuperseded) {
			t.Fatalf("Supersede(%q) of a SUPERSEDED plan: %v, want ErrSuperseded", by, err)
		}
		h.cov.mark("refused-supersede-superseded")
	case h.m.status == StatusDraft || by == "" || by == h.p.ID:
		if !errors.Is(err, ErrNotSupersedable) {
			t.Fatalf("Supersede(%q) of a %s plan: %v, want ErrNotSupersedable", by, h.m.status, err)
		}
		h.cov.mark("refused-not-supersedable")
	default:
		if err != nil {
			t.Fatalf("Supersede(%q) of a PUBLISHED plan: %v", by, err)
		}
		h.m.status, h.m.by = StatusSuperseded, by
		h.m.pending = append(h.m.pending, CapacityPlanSuperseded{
			Header: Header{PlanID: h.p.ID, At: at}, SupersededBy: by, WarehouseID: h.p.WarehouseID, SiteID: h.p.SiteID,
			Location: h.p.Location, PathID: h.p.ProcessPathID, WindowStart: h.p.Window.Start(), WindowEnd: h.p.Window.End(),
		})
		h.cov.mark("superseded")
	}
}

// pull hands over exactly the model's pending events (payload included), once.
func (h *lifecycleHarness) pull(t *rapid.T) {
	got := h.plan.PullEvents()
	if len(got) != len(h.m.pending) {
		t.Fatalf("PullEvents = %+v, model %+v", got, h.m.pending)
	}
	for i := range got {
		if !reflect.DeepEqual(got[i], h.m.pending[i]) || got[i].AggregateID() != h.p.ID {
			t.Fatalf("event %d = %+v, model %+v", i, got[i], h.m.pending[i])
		}
	}
	h.m.pending = nil
	if again := h.plan.PullEvents(); len(again) != 0 {
		t.Fatalf("PullEvents handed over %d events twice", len(again))
	}
}

// snapshot is what a repository stores of a plan, read through its getters only.
func snapshot(c *CapacityPlan) RehydrateParams {
	return RehydrateParams{
		ID: c.ID(), WarehouseID: c.WarehouseID(), SiteID: c.SiteID(), Location: c.Location(), Window: c.Window(),
		ProcessPathID: c.ProcessPathID(), AssignedDemand: c.AssignedDemand(), PathCapacity: c.PathCapacity(),
		BottleneckStep: c.BottleneckStep(), CapacityOverWindow: c.CapacityOverWindow(), Shortage: c.Shortage(),
		Status: c.Status(), CreatedAt: c.CreatedAt(), PublishedAt: c.PublishedAt(), SupersededBy: c.SupersededBy(),
		DemandSource: c.DemandSource(), ForecastPathID: c.ForecastPathID(), Scenario: c.Scenario(),
		BottleneckConstraint: c.BottleneckConstraint(), Warnings: c.Warnings(), Inbound: c.Inbound(),
		LabourRequirement: c.LabourRequirement(),
	}
}

func (h *lifecycleHarness) check(t *rapid.T) {
	c, m := h.plan, h.m
	if c.Status() != m.status || c.SupersededBy() != m.by || !c.PublishedAt().Equal(m.publishedAt) {
		t.Fatalf("status %s superseded_by %q published_at %v, model %s %q %v", c.Status(), c.SupersededBy(), c.PublishedAt(), m.status, m.by, m.publishedAt)
	}
	if c.Shortage() != m.shortage || c.CapacityOverWindow() != m.over || c.PathCapacity() != m.perHour || c.Shortage() < 0 {
		t.Fatalf("figures %v/%v/%v, model %v/%v/%v (a transition must never touch them)", c.PathCapacity(), c.CapacityOverWindow(), c.Shortage(), m.perHour, m.over, m.shortage)
	}
	if !h.p.Window.Covers(c.Window()) || !c.Window().Covers(h.p.Window) || !c.CreatedAt().Equal(propNow) {
		t.Fatalf("window %v / created_at %v changed", c.Window(), c.CreatedAt())
	}
	// Restore(Snapshot(x)) == x: a stored plan reads back the same and raises nothing.
	snap := snapshot(c)
	back := Rehydrate(snap)
	if !reflect.DeepEqual(snapshot(back), snap) || len(back.PullEvents()) != 0 {
		t.Fatalf("Rehydrate round trip %+v, want %+v (and no events)", snapshot(back), snap)
	}
}

func (h *lifecycleHarness) state() string { return string(h.m.status) }

// drawLifecycleParams draws a valid plan whose demand sits on, just below or just above
// its capacity over the window (rate x hours, whole numbers), so the shortage boundary is
// exercised on every run.
func drawLifecycleParams(t *rapid.T) (CreateParams, lifecycleModel) {
	hours := rapid.IntRange(1, 12).Draw(t, "hours")
	perHour := rapid.IntRange(0, 2000).Draw(t, "perHour")
	window, err := processcapacity.NewCapacityWindow(propNow, propNow.Add(time.Duration(hours)*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	rate, err := processcapacity.NewCapacityRate(float64(perHour), processcapacity.UnitOrder, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	over := perHour * hours
	demand := rapid.OneOf(rapid.SampledFrom([]int{0, over, over + 1, max(over-1, 0)}), rapid.IntRange(0, 30000)).Draw(t, "demand")
	p := CreateParams{
		ID: "plan-1", WarehouseID: "WH", SiteID: "S1", Location: "FC01", Window: window, ProcessPathID: "P",
		AssignedDemand: float64(demand), PathRate: rate, BottleneckStep: "PACK", BottleneckConstraint: processcapacity.ConstraintLabor,
		Warnings: []string{"w"}, Inbound: InboundDemand{Appointments: 2, LabourMinutes: 30},
	}
	return p, lifecycleModel{status: StatusDraft, perHour: float64(perHour), over: float64(over), shortage: float64(max(demand-over, 0))}
}

func runLifecycleModel(t *rapid.T, cov *modelCoverage) {
	p, m := drawLifecycleParams(t)
	plan, err := Create(p, propNow)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	created := plan.PullEvents()
	if len(created) != 1 || created[0].EventName() != EventCapacityPlanCreated || created[0].AggregateID() != p.ID || !created[0].OccurredAt().Equal(propNow) {
		t.Fatalf("Create raised %+v", created)
	}
	h := &lifecycleHarness{plan: plan, p: p, m: m, cov: cov}
	cov.repeat(t, map[string]func(*rapid.T){"publish": h.publish, "supersede": h.supersede, "pull": h.pull}, h.check, h.state)
}

// TestCapacityPlanLifecycleModelProp: any Publish / Supersede sequence (legal and illegal
// for the current state, a blank or self supersede included) follows the one-way model
// lifecycle with its exact errors; a refusal changes nothing and raises nothing; PullEvents
// hands over exactly the model's events with every payload field; the figures, published_at
// and the window never move after creation; and a stored plan reads back the same.
func TestCapacityPlanLifecycleModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) { runLifecycleModel(t, nil) })
}

func TestCapacityPlanLifecycleModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	rapid.Check(t, func(t *rapid.T) { runLifecycleModel(t, cov) })
	cov.require(t, "PUBLISHED", "SUPERSEDED", "published-with-shortage", "published-without-shortage", "superseded",
		"refused-already-published", "refused-publish-superseded", "refused-supersede-superseded", "refused-not-supersedable")
}
