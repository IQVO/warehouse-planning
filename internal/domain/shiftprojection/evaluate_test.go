package shiftprojection

import (
	"errors"
	"slices"
	"testing"
	"time"
)

var t0 = time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)

var key = Key{SiteID: "SIM1", PathID: "PICK"}

func in(min int) time.Time { return t0.Add(time.Duration(min) * time.Minute) }

func bucket(min, units int) Bucket { return Bucket{CutoffAt: in(min), PendingUnits: units} }

// inputs: heads people over the whole 30 min window and completed units in it,
// so the observed rate is completed / (heads x 0.5 h).
func inputs(heads, completed int, buckets ...Bucket) Inputs {
	var samples []Headcount
	for m := -30; m <= 0; m++ {
		samples = append(samples, Headcount{SiteID: "SIM1", PathID: "PICK", WorkingHeads: heads, ObservedAt: in(m), Version: int64(m + 31)})
	}
	return Inputs{
		Backlogs: []Backlog{{SiteID: "SIM1", SourcePathID: "pick", ObservedAt: t0, Version: 1,
			Window: 30 * time.Minute, CompletedUnits: completed, Buckets: buckets}},
		SiteBacklogSeenAt: t0, Headcounts: samples, SiteHeadcountSeenAt: t0,
	}
}

func eval(i Inputs, latches ...Latch) Outcome { return Evaluate(t0, DefaultParams(), key, i, latches) }

func val(p *int) int {
	if p == nil {
		return -1
	}
	return *p
}

// rate 40 (40 completed, 2 heads, half an hour), 2 heads.
func TestCumulativeCutoffs(t *testing.T) {
	// 80 by +70 (deadline +60, done +60: just in time); 40 more by +100
	// (cumulative 120, deadline +90, done +90).
	out := eval(inputs(2, 40, bucket(100, 40), bucket(70, 80)))
	p := out.Projection
	if p.State != StateOK || *p.Rate != 40 || p.RateSource != RateObserved || p.BacklogUnits != 120 {
		t.Fatalf("projection = %+v", p)
	}
	if len(p.Cutoffs) != 2 || p.Cutoffs[0].BacklogUnits != 80 || p.Cutoffs[1].BacklogUnits != 120 {
		t.Fatalf("cutoffs = %+v", p.Cutoffs)
	}
	if !p.Cutoffs[0].ProjectedCompletionAt.Equal(in(60)) || p.Cutoffs[0].AtRisk || val(p.Cutoffs[0].RequiredHeads) != 2 || val(p.RequiredHeads) != 2 {
		t.Fatalf("first cutoff = %+v", p.Cutoffs[0])
	}
}

// One more unit at the first cutoff puts both at risk, although the second
// bucket alone would fit.
func TestEarlierBacklogDelaysLaterCutoffs(t *testing.T) {
	out := eval(inputs(2, 40, bucket(70, 81), bucket(100, 40)))
	if out.Projection.State != StateAtRisk || len(out.Raised) != 2 || !out.Projection.EarliestAtRiskCutoff.Equal(in(70)) {
		t.Fatalf("outcome = %+v", out)
	}
	if val(out.Projection.RequiredHeads) != 3 {
		t.Fatalf("required = %d", val(out.Projection.RequiredHeads))
	}
}

func TestPendingAndReleasedBothCount(t *testing.T) {
	out := eval(inputs(2, 40, Bucket{CutoffAt: in(70), PendingUnits: 50, ReleasedUnits: 31}))
	if out.Projection.BacklogUnits != 81 || out.Projection.State != StateAtRisk {
		t.Fatalf("projection = %+v", out.Projection)
	}
}

func TestNoHeadsWithBacklogIsAtRisk(t *testing.T) {
	i := inputs(2, 40, bucket(300, 10))
	i.Headcounts = append(i.Headcounts, Headcount{SiteID: "SIM1", PathID: "PICK", ObservedAt: t0, Version: 99})
	out := eval(i)
	c := out.Projection.Cutoffs[0]
	if out.Projection.State != StateAtRisk || !c.AtRisk || c.ProjectedCompletionAt != nil || val(out.Projection.WorkingHeads) != 0 {
		t.Fatalf("outcome = %+v", out.Projection)
	}
}

func TestLateCutoffIsLeftOutOfRequired(t *testing.T) {
	// +10 less the 10 min buffer is now: late.
	out := eval(inputs(2, 40, bucket(10, 5)))
	c := out.Projection.Cutoffs[0]
	if !c.Late || c.RequiredHeads != nil || out.Projection.RequiredHeads != nil || !c.AtRisk {
		t.Fatalf("cutoff = %+v required %v", c, out.Projection.RequiredHeads)
	}
	out = eval(inputs(2, 40, bucket(10, 5), bucket(70, 80)))
	if val(out.Projection.RequiredHeads) != 3 { // 85 units in 1 h at 40
		t.Fatalf("required = %d", val(out.Projection.RequiredHeads))
	}
	if eval(inputs(2, 40, bucket(11, 1))).Projection.Cutoffs[0].Late {
		t.Fatal("one minute of slack is not late")
	}
}

func TestOverdueUnitsJoinTheFirstCutoff(t *testing.T) {
	p := eval(inputs(2, 40, bucket(-5, 7), bucket(70, 3))).Projection
	if len(p.Cutoffs) != 1 || p.Cutoffs[0].BacklogUnits != 10 {
		t.Fatalf("cutoffs = %+v", p.Cutoffs)
	}
	// Only overdue work: the latest overdue cutoff stands, and is at risk.
	p = eval(inputs(2, 40, bucket(-30, 1), bucket(0, 2))).Projection
	if len(p.Cutoffs) != 1 || !p.Cutoffs[0].CutoffAt.Equal(t0) || p.Cutoffs[0].BacklogUnits != 3 || !p.Cutoffs[0].Late || p.State != StateAtRisk {
		t.Fatalf("projection = %+v", p)
	}
}

func TestHorizon(t *testing.T) {
	p := eval(inputs(2, 40, bucket(12*60, 1), bucket(12*60+1, 1))).Projection
	if len(p.Cutoffs) != 1 || !p.Cutoffs[0].CutoffAt.Equal(in(720)) {
		t.Fatalf("cutoffs = %+v", p.Cutoffs)
	}
	p = eval(inputs(2, 40, bucket(13*60, 1))).Projection
	if p.State != StateOK || len(p.Cutoffs) != 0 || val(p.RequiredHeads) != 0 {
		t.Fatalf("beyond the horizon only: %+v", p)
	}
}

func TestInstalledStationsCapRequired(t *testing.T) {
	i := inputs(2, 40, bucket(70, 400))
	i.Plan = &Plan{RateUnitsPerHour: 5, InstalledStations: 6}
	out := eval(i)
	if val(out.Projection.RequiredHeads) != 6 || val(out.Projection.InstalledStations) != 6 {
		t.Fatalf("projection = %+v", out.Projection)
	}
	events := out.Events()
	alert, ok := events[0].(CutoffAtRisk)
	if !ok || val(alert.Cutoff.RequiredHeads) != 6 || alert.WorkingHeads != 2 {
		t.Fatalf("events = %+v", events)
	}
}

func TestMinimumSampleAndPlanFallback(t *testing.T) {
	plan := &Plan{RateUnitsPerHour: 25, InstalledStations: 9}
	tests := map[string]struct {
		mutate func(*Inputs, *Params)
		want   RateSource // "" means UNKNOWN
	}{
		"ten units and exactly the head hours": {func(i *Inputs, p *Params) { i.Backlogs[0].CompletedUnits = 10; p.MinHeadHours = 0.5 }, RateObserved},
		"nine units are not enough":            {func(i *Inputs, _ *Params) { i.Backlogs[0].CompletedUnits = 9 }, ""},
		"too few head hours":                   {func(_ *Inputs, p *Params) { p.MinHeadHours = 0.51 }, ""},
		"nothing completed is never a rate":    {func(i *Inputs, p *Params) { i.Backlogs[0].CompletedUnits = 0; p.MinCompletedUnits = 0 }, ""},
		"no head hours is never a rate": {func(i *Inputs, p *Params) {
			i.Headcounts = []Headcount{{ObservedAt: in(-30)}}
			p.MinHeadHours = 0
		}, ""},
		"plan ignored unless enabled": {func(i *Inputs, _ *Params) { i.Backlogs[0].CompletedUnits = 0; i.Plan = plan }, ""},
		"plan rate when enabled": {func(i *Inputs, p *Params) {
			i.Backlogs[0].CompletedUnits = 0
			i.Plan, p.PlanRateFallback = plan, true
		}, RateLabourPlan},
		"enabled with no plan": {func(i *Inputs, p *Params) { i.Backlogs[0].CompletedUnits = 0; p.PlanRateFallback = true }, ""},
		"enabled with a plan without rate": {func(i *Inputs, p *Params) {
			i.Backlogs[0].CompletedUnits = 0
			i.Plan, p.PlanRateFallback = &Plan{}, true
		}, ""},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			// 1 head for half an hour = 0.5 head hours.
			i, params := inputs(1, 40, bucket(300, 20)), DefaultParams()
			tc.mutate(&i, &params)
			p := Evaluate(t0, params, key, i, nil).Projection
			if p.RateSource != tc.want {
				t.Fatalf("source = %q, want %q (%+v)", p.RateSource, tc.want, p)
			}
			if tc.want == "" && (p.State != StateUnknown || p.Rate != nil || p.RequiredHeads != nil || len(p.Cutoffs) != 0) {
				t.Fatalf("want UNKNOWN, got %+v", p)
			}
		})
	}
}

func TestEmptyBacklogNeedsNoRate(t *testing.T) {
	out := eval(inputs(2, 0), Latch{CutoffAt: in(60)})
	p := out.Projection
	if p.State != StateOK || p.Rate != nil || val(p.RequiredHeads) != 0 || !slices.Equal(out.Cleared, []time.Time{in(60)}) || len(out.Latches) != 0 {
		t.Fatalf("outcome = %+v", out)
	}
}

func TestHeadHours(t *testing.T) {
	gap := 3 * time.Minute
	s := func(min, working, onBreak int) Headcount {
		return Headcount{WorkingHeads: working, OnBreakHeads: onBreak, ObservedAt: in(min)}
	}
	tests := map[string]struct {
		samples []Headcount
		hours   float64
		covered bool
	}{
		"none":                        {nil, 0, false},
		"nothing at the start":        {[]Headcount{s(-5, 2, 0)}, 0, false},
		"empty since before":          {[]Headcount{s(-6, 0, 0)}, 0, true},
		"sample exactly at from":      {[]Headcount{s(-6, 2, 0), s(-3, 4, 0)}, (2*3 + 4*3) / 60.0, true},
		"carried in from before":      {[]Headcount{s(-8, 2, 0), s(-5, 1, 0), s(-2, 1, 0), s(0, 9, 0)}, (2*1 + 1*3 + 1*2) / 60.0, true},
		"exactly the gap is fine":     {[]Headcount{s(-6, 1, 0), s(-3, 1, 0)}, 6 / 60.0, true},
		"silence in the middle":       {[]Headcount{s(-6, 1, 0), s(-2, 1, 0)}, 0, false},
		"silence at the end":          {[]Headcount{s(-6, 1, 0), s(-4, 1, 0)}, 0, false},
		"on break people count too":   {[]Headcount{s(-6, 0, 1), s(-2, 1, 0)}, 0, false},
		"an empty path may be silent": {[]Headcount{s(-60, 0, 0), s(-2, 3, 0)}, 3 * 2 / 60.0, true},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			hours, covered := headHours(tc.samples, in(-6), t0, gap)
			if covered != tc.covered || hours-tc.hours > 1e-9 || tc.hours-hours > 1e-9 {
				t.Fatalf("got %v %v, want %v %v", hours, covered, tc.hours, tc.covered)
			}
		})
	}
}

func TestInputStates(t *testing.T) {
	old := in(-4)
	tests := map[string]struct {
		mutate func(*Inputs)
		want   State
	}{
		"no backlog ever":   {func(i *Inputs) { i.Backlogs = nil }, StateUnknown},
		"no headcount ever": {func(i *Inputs) { i.Headcounts = nil }, StateUnknown},
		"old backlog":       {func(i *Inputs) { i.Backlogs[0].ObservedAt = old }, StateStale},
		"old headcount":     {func(i *Inputs) { i.Headcounts = i.Headcounts[:27] }, StateStale},
		"old empty backlog, producer silent": {func(i *Inputs) {
			i.Backlogs[0].ObservedAt, i.Backlogs[0].Buckets, i.SiteBacklogSeenAt = old, nil, old
		}, StateStale},
		"old zero headcount, producer silent": {func(i *Inputs) {
			i.Headcounts, i.SiteHeadcountSeenAt = []Headcount{{ObservedAt: old}}, old
		}, StateStale},
		"old on-break headcount is not empty": {func(i *Inputs) {
			i.Headcounts = []Headcount{{ObservedAt: old, OnBreakHeads: 1}}
		}, StateStale},
		"exactly three intervals is current": {func(i *Inputs) {
			i.Backlogs[0].ObservedAt = in(-3)
			i.Headcounts = i.Headcounts[:28]
		}, ""},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			i := inputs(2, 40, bucket(70, 800))
			tc.mutate(&i)
			out := eval(i, Latch{CutoffAt: in(70), ClearPasses: 1})
			if tc.want == "" {
				if out.Projection.State == StateStale {
					t.Fatalf("state = %s", out.Projection.State)
				}
				return
			}
			if out.Projection.State != tc.want || len(out.Raised)+len(out.Cleared) != 0 {
				t.Fatalf("outcome = %+v", out)
			}
			if len(out.Latches) != 1 || out.Latches[0].ClearPasses != 0 {
				t.Fatalf("latches = %+v", out.Latches)
			}
		})
	}
}

func TestEmptySnapshotsStayCurrentWhileTheProducerIsHeard(t *testing.T) {
	i := inputs(2, 40)
	i.Backlogs[0].ObservedAt = in(-60)
	i.Headcounts = []Headcount{{ObservedAt: in(-60), Version: 1}}
	i.SiteBacklogSeenAt, i.SiteHeadcountSeenAt = in(-3), in(-3)
	out := eval(i, Latch{CutoffAt: in(60)})
	if out.Projection.State != StateOK || len(out.Cleared) != 1 {
		t.Fatalf("outcome = %+v", out)
	}
}

// A second source of the path is summed; an old drained one adds neither
// completed units nor its window.
func TestSourcesOfOneCanonicalPathAreSummed(t *testing.T) {
	i := inputs(2, 30, bucket(70, 50))
	i.Backlogs = append(i.Backlogs,
		Backlog{SourcePathID: "PICK ", ObservedAt: in(-1), Window: time.Hour, CompletedUnits: 10, Buckets: []Bucket{bucket(70, 30)}},
		Backlog{SourcePathID: "Pick", ObservedAt: in(-60), Window: time.Hour, CompletedUnits: 1000})
	p := eval(i).Projection
	if p.BacklogUnits != 80 || *p.Rate != 40 || len(p.Cutoffs) != 1 || p.Cutoffs[0].BacklogUnits != 80 {
		t.Fatalf("projection = %+v", p)
	}
}

func TestHysteresis(t *testing.T) {
	// rate 40, 2 heads, 80 units = done +60. Cutoff +80: deadline +70, margin 10.
	comfortableIn := inputs(2, 40, bucket(80, 80))
	first := eval(comfortableIn, Latch{CutoffAt: in(80)})
	if first.Projection.State != StateAtRisk || len(first.Latches) != 1 || first.Latches[0].ClearPasses != 1 || len(first.Cleared) != 0 {
		t.Fatalf("first = %+v", first)
	}
	second := eval(comfortableIn, first.Latches...)
	if second.Projection.State != StateOK || len(second.Cleared) != 1 || len(second.Latches) != 0 || second.Projection.EarliestAtRiskCutoff != nil {
		t.Fatalf("second = %+v", second)
	}
	// Nine minutes of margin breaks the row, without raising again.
	tight := eval(inputs(2, 40, bucket(79, 80)), Latch{CutoffAt: in(79), ClearPasses: 1})
	if len(tight.Raised)+len(tight.Cleared) != 0 || tight.Latches[0].ClearPasses != 0 {
		t.Fatalf("tight = %+v", tight)
	}
	// No heads is never comfortable.
	none := inputs(2, 40, bucket(300, 80))
	none.Headcounts = append(none.Headcounts, Headcount{ObservedAt: t0})
	if out := eval(none, Latch{CutoffAt: in(300), ClearPasses: 1}); out.Latches[0].ClearPasses != 0 {
		t.Fatalf("no heads = %+v", out)
	}
}

func TestLatchedCutoffOutlivesItsBucket(t *testing.T) {
	// The +70 bucket is done and nothing earlier remains: cleared at once.
	out := eval(inputs(2, 40, bucket(100, 10)), Latch{CutoffAt: in(70)})
	if !slices.Equal(out.Cleared, []time.Time{in(70)}) || len(out.Projection.Cutoffs) != 2 {
		t.Fatalf("outcome = %+v", out)
	}
	// A passed cutoff stays latched while its units are open.
	out = eval(inputs(2, 40, bucket(-20, 1), bucket(100, 10)), Latch{CutoffAt: in(-20), ClearPasses: 1})
	if len(out.Cleared) != 0 || out.Projection.State != StateAtRisk || !out.Projection.EarliestAtRiskCutoff.Equal(in(-20)) {
		t.Fatalf("outcome = %+v", out)
	}
}

func TestEventsOrderAndIdentity(t *testing.T) {
	out := eval(inputs(2, 40, bucket(70, 81)), Latch{CutoffAt: in(-10)})
	events := out.Events()
	want := []string{"CutoffRiskCleared", "CutoffAtRisk", "PathProjectionUpdated"}
	if len(events) != len(want) {
		t.Fatalf("events = %+v", events)
	}
	for i, ev := range events {
		if ev.EventName() != want[i] || ev.AggregateID() != "SIM1/PICK" || !ev.OccurredAt().Equal(t0) {
			t.Fatalf("event %d = %+v", i, ev)
		}
	}
}

func TestWorth(t *testing.T) {
	two, zero := 2, 0
	busy := Projection{State: StateOK, BacklogUnits: 1, WorkingHeads: &zero}
	staffed := Projection{State: StateOK, WorkingHeads: &two}
	idle := Projection{State: StateOK, WorkingHeads: &zero}
	unknown := Projection{State: StateOK}
	stale := Projection{State: StateStale, BacklogUnits: 1}
	for name, tc := range map[string]struct {
		now  Projection
		last *Projection
		want bool
	}{
		"never published": {idle, nil, true},
		"busy again":      {busy, &busy, true},
		"staffed again":   {staffed, &staffed, true},
		"idle again":      {idle, &idle, false},
		"no sample idle":  {unknown, &unknown, false},
		"turns idle":      {idle, &busy, true},
		"leaves idle":     {busy, &idle, true},
		"turns stale":     {stale, &busy, true},
		"stale again":     {stale, &stale, false},
		"state changes":   {stale, &idle, true},
	} {
		if got := tc.now.Worth(tc.last); got != tc.want {
			t.Errorf("%s: Worth = %v", name, got)
		}
	}
}

func TestValidate(t *testing.T) {
	good := Backlog{SiteID: "S", SourcePathID: "p", ObservedAt: t0, Version: 1, Window: MaxWindow,
		Buckets: []Bucket{{CutoffAt: t0, PendingUnits: MaxCount}}}
	if err := good.Validate(); err != nil || good.Key() != (Key{SiteID: "S", PathID: "P"}) {
		t.Fatalf("good backlog: %v %v", err, good.Key())
	}
	for name, mutate := range map[string]func(*Backlog){
		"site": func(b *Backlog) { b.SiteID = "" }, "path": func(b *Backlog) { b.SourcePathID = " " },
		"time": func(b *Backlog) { b.ObservedAt = time.Time{} }, "version": func(b *Backlog) { b.Version = 0 },
		"no window": func(b *Backlog) { b.Window = 0 }, "long window": func(b *Backlog) { b.Window = MaxWindow + 1 },
		"completed": func(b *Backlog) { b.CompletedUnits = -1 },
		"cutoff":    func(b *Backlog) { b.Buckets = []Bucket{{}} },
		"pending":   func(b *Backlog) { b.Buckets = []Bucket{{CutoffAt: t0, PendingUnits: -1}} },
		"released":  func(b *Backlog) { b.Buckets = []Bucket{{CutoffAt: t0, ReleasedUnits: MaxCount + 1}} },
	} {
		b := good
		mutate(&b)
		if err := b.Validate(); !errors.Is(err, ErrInvalidSnapshot) {
			t.Errorf("backlog %s: %v", name, err)
		}
	}
	h := Headcount{SiteID: "S", PathID: "p", ObservedAt: t0, Version: 1}
	if err := h.Validate(); err != nil {
		t.Fatal(err)
	}
	for name, mutate := range map[string]func(*Headcount){
		"site": func(h *Headcount) { h.SiteID = "" }, "path": func(h *Headcount) { h.PathID = "" },
		"time": func(h *Headcount) { h.ObservedAt = time.Time{} }, "version": func(h *Headcount) { h.Version = 0 },
		"working": func(h *Headcount) { h.WorkingHeads = -1 }, "break": func(h *Headcount) { h.OnBreakHeads = -1 },
	} {
		bad := h
		mutate(&bad)
		if err := bad.Validate(); !errors.Is(err, ErrInvalidSnapshot) {
			t.Errorf("headcount %s: %v", name, err)
		}
	}
}

// Heads other than two keep the worked hours away from one, so the rate is a
// quotient; a snapshot exactly at the stale limit still supplies it, and a
// bucket with no units is no cutoff.
func TestObservedRateAndEmptyBuckets(t *testing.T) {
	p := eval(inputs(1, 40, bucket(70, 0), bucket(100, 10))).Projection
	if *p.Rate != 80 || len(p.Cutoffs) != 1 {
		t.Fatalf("projection = %+v", p)
	}
	i := inputs(1, 40, bucket(100, 10))
	i.Backlogs[0].ObservedAt = in(-3)
	i.Headcounts = append([]Headcount{{ObservedAt: in(-35)}}, i.Headcounts...)
	if p := eval(i).Projection; p.Rate == nil {
		t.Fatalf("a snapshot at the limit supplies the rate: %+v", p)
	}
}
