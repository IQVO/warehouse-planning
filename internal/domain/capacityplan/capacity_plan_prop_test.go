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
