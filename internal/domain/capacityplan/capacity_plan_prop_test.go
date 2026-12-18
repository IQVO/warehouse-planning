package capacityplan

import (
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"

	"github.com/claudioed/warehouse-planning/internal/domain/processcapacity"
)

var propNow = time.Date(2026, 10, 5, 8, 0, 0, 0, time.UTC)

// propParams draws a valid CreateParams: a whole ORDER-per-period path rate over a whole-hour window.
func propParams(t *rapid.T) CreateParams {
	hours := rapid.IntRange(1, 24).Draw(t, "hours")
	window, err := processcapacity.NewCapacityWindow(propNow, propNow.Add(time.Duration(hours)*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	period := rapid.SampledFrom([]time.Duration{30 * time.Minute, time.Hour, 2 * time.Hour}).Draw(t, "period")
	rate, err := processcapacity.NewCapacityRate(float64(rapid.IntRange(0, 4000).Draw(t, "qty")), processcapacity.UnitOrder, period)
	if err != nil {
		t.Fatal(err)
	}
	return CreateParams{
		ID: "plan-1", WarehouseID: "WH", SiteID: "S1", Location: "FC01", Window: window, ProcessPathID: "P",
		AssignedDemand: float64(rapid.IntRange(0, 100000).Draw(t, "demand")),
		PathRate:       rate, BottleneckStep: "PACK",
	}
}

// TestCreateDerivedFiguresProp: pathCapacity is the rate per hour, capacityOverWindow that times the
// window hours, shortage max(0, demand - capacity) and never negative; the plan starts as a DRAFT
// that announced exactly CapacityPlanCreated.
func TestCreateDerivedFiguresProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		p := propParams(t)
		plan, err := Create(p, propNow)
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		perHour := p.PathRate.Quantity() * float64(time.Hour) / float64(p.PathRate.Period())
		over := perHour * p.Window.Duration().Hours()
		if math.Abs(plan.PathCapacity()-perHour) > 1e-9*(1+perHour) || math.Abs(plan.CapacityOverWindow()-over) > 1e-9*(1+over) {
			t.Fatalf("pathCapacity %v over %v, want %v %v", plan.PathCapacity(), plan.CapacityOverWindow(), perHour, over)
		}
		wantShortage := math.Max(0, p.AssignedDemand-plan.CapacityOverWindow())
		if plan.Shortage() != wantShortage || plan.Shortage() < 0 {
			t.Fatalf("shortage %v, want %v", plan.Shortage(), wantShortage)
		}
		if plan.Status() != StatusDraft {
			t.Fatalf("a new plan is %s, want DRAFT", plan.Status())
		}
		if ev := plan.PullEvents(); len(ev) != 1 || ev[0].EventName() != EventCapacityPlanCreated {
			t.Fatalf("Create raised %v", ev)
		}
	})
}

// TestCreateRefusalsProp: each invalid input is refused with its own error and no plan.
func TestCreateRefusalsProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		p := propParams(t)
		var want error
		switch rapid.IntRange(0, 6).Draw(t, "break") {
		case 0:
			p.AssignedDemand, want = -1-float64(rapid.IntRange(0, 100).Draw(t, "neg")), ErrNegativeDemand
		case 1:
			p.PathRate, _ = processcapacity.NewCapacityRate(1, processcapacity.UnitUnit, time.Hour)
			want = ErrPathRateNotOrder
		case 2:
			p.Inbound.Appointments, want = -1, ErrNegativeInbound
		case 3:
			p.Inbound.LabourMinutes, want = -0.5, ErrNegativeInbound
		case 4:
			switch rapid.IntRange(0, 4).Draw(t, "blank") {
			case 0:
				p.ID = ""
			case 1:
				p.WarehouseID = ""
			case 2:
				p.SiteID = ""
			case 3:
				p.Location = ""
			default:
				p.ProcessPathID = ""
			}
			want = ErrRequiredField
		case 5:
			p.Scenario, want = strings.Repeat("x", 65), ErrInvalidScenario
		default:
			// a valid, labelled plan is accepted
			p.Scenario = strings.Repeat("x", rapid.IntRange(1, 64).Draw(t, "label"))
		}
		plan, err := Create(p, propNow)
		if !errors.Is(err, want) || (want != nil) != (plan == nil) {
			t.Fatalf("Create = %v, %v; want %v", plan, err, want)
		}
	})
}

// planHarness drives Publish and Supersede against a DRAFT -> PUBLISHED -> SUPERSEDED model.
type planHarness struct {
	plan   *CapacityPlan
	status Status
	by     string
	at     time.Time
	tick   int
}

func (h *planHarness) next() time.Time {
	h.tick++
	return propNow.Add(time.Duration(h.tick) * time.Minute)
}

func propEventNames(evs []Event) []string {
	names := make([]string, len(evs))
	for i, e := range evs {
		names[i] = e.EventName()
	}
	return names
}

func (h *planHarness) publish(t *rapid.T) {
	at := h.next()
	err := h.plan.Publish(at)
	events := propEventNames(h.plan.PullEvents())
	switch h.status {
	case StatusDraft:
		want := []string{EventCapacityPlanPublished}
		if h.plan.Shortage() > 0 {
			want = append(want, EventCapacityShortageDetected, EventBottleneckDetected)
		}
		if err != nil || strings.Join(events, ",") != strings.Join(want, ",") {
			t.Fatalf("Publish of a DRAFT: %v, events %v, want %v", err, events, want)
		}
		h.status, h.at = StatusPublished, at
	case StatusPublished:
		if !errors.Is(err, ErrAlreadyPublished) || len(events) != 0 {
			t.Fatalf("Publish of a PUBLISHED plan: %v, events %v", err, events)
		}
	default:
		if !errors.Is(err, ErrSuperseded) || len(events) != 0 {
			t.Fatalf("Publish of a SUPERSEDED plan: %v, events %v", err, events)
		}
	}
}

func (h *planHarness) supersede(t *rapid.T) {
	by := rapid.SampledFrom([]string{"", h.plan.ID(), "plan-2", "plan-3"}).Draw(t, "by")
	err := h.plan.Supersede(by, h.next())
	events := propEventNames(h.plan.PullEvents())
	switch {
	case h.status == StatusSuperseded:
		if !errors.Is(err, ErrSuperseded) || len(events) != 0 {
			t.Fatalf("Supersede of a SUPERSEDED plan: %v, events %v", err, events)
		}
	case h.status != StatusPublished || by == "" || by == h.plan.ID():
		if !errors.Is(err, ErrNotSupersedable) || len(events) != 0 {
			t.Fatalf("Supersede(%q) of a %s plan: %v, events %v", by, h.status, err, events)
		}
	default:
		if err != nil || len(events) != 1 || events[0] != EventCapacityPlanSuperseded {
			t.Fatalf("Supersede(%q) of a PUBLISHED plan: %v, events %v", by, err, events)
		}
		h.status, h.by = StatusSuperseded, by
	}
}

func (h *planHarness) check(t *rapid.T) {
	if h.plan.Status() != h.status || h.plan.SupersededBy() != h.by {
		t.Fatalf("status %s superseded_by %q, model %s %q", h.plan.Status(), h.plan.SupersededBy(), h.status, h.by)
	}
	if h.status == StatusDraft && !h.plan.PublishedAt().IsZero() {
		t.Fatalf("a DRAFT carries published_at %v", h.plan.PublishedAt())
	}
	if h.status != StatusDraft && !h.plan.PublishedAt().Equal(h.at) {
		t.Fatalf("published_at %v, model %v (a supersede must keep it)", h.plan.PublishedAt(), h.at)
	}
}

// TestCapacityPlanLifecycleModelProp: any Publish/Supersede sequence follows the one-way lifecycle
// with the model's errors, events, superseded_by and a published_at set once.
func TestCapacityPlanLifecycleModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		plan, err := Create(propParams(t), propNow)
		if err != nil {
			t.Fatal(err)
		}
		plan.PullEvents()
		h := &planHarness{plan: plan, status: StatusDraft}
		t.Repeat(map[string]func(*rapid.T){"publish": h.publish, "supersede": h.supersede, "": h.check})
	})
}

// TestSupersedeKeyMatchesProp: Matches is an equivalence on (site, location, path, window instants):
// a plan matches its own key, and changing any one component breaks it.
func TestSupersedeKeyMatchesProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) {
		a, err := Create(propParams(t), propNow)
		if err != nil {
			t.Fatal(err)
		}
		if !a.SupersedeKey().Matches(a) {
			t.Fatal("a plan does not match its own key")
		}
		key := a.SupersedeKey()
		switch rapid.IntRange(0, 4).Draw(t, "component") {
		case 0:
			key.SiteID += "x"
		case 1:
			key.Location += "x"
		case 2:
			key.PathID += "x"
		case 3:
			key.WindowStart = key.WindowStart.Add(time.Minute)
		default:
			key.WindowEnd = key.WindowEnd.Add(time.Minute)
		}
		if key.Matches(a) {
			t.Fatalf("a changed key %+v still matches", key)
		}
	})
}
