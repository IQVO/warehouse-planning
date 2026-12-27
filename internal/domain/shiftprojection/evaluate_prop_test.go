package shiftprojection

import (
	"slices"
	"testing"
	"time"

	"pgregory.net/rapid"
)

// Over any sequence of passes: an alert is raised only for an unlatched
// cutoff, cleared only for a latched one, a known state is AT_RISK exactly when
// a latch is open, cumulative backlog never decreases with the cutoff and
// required heads are never negative.
func TestPropEvaluateInvariants(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		var latches []Latch
		for range rapid.IntRange(1, 8).Draw(rt, "passes") {
			out := Evaluate(t0, DefaultParams(), key, drawInputs(rt), latches)
			checkAlerts(rt, latches, out)
			checkProjection(rt, out)
			latches = out.Latches
		}
	})
}

func drawInputs(rt *rapid.T) Inputs {
	var buckets []Bucket
	for range rapid.IntRange(0, 5).Draw(rt, "buckets") {
		buckets = append(buckets, bucket(rapid.IntRange(-60, 800).Draw(rt, "cutoff"), rapid.IntRange(0, 500).Draw(rt, "units")))
	}
	return inputs(rapid.IntRange(0, 8).Draw(rt, "heads"), rapid.IntRange(0, 100).Draw(rt, "completed"), buckets...)
}

func held(latches []Latch, at time.Time) bool {
	return slices.ContainsFunc(latches, func(l Latch) bool { return l.CutoffAt.Equal(at) })
}

func checkAlerts(rt *rapid.T, before []Latch, out Outcome) {
	for _, c := range out.Raised {
		if held(before, c.CutoffAt) || !held(out.Latches, c.CutoffAt) || !c.AtRisk {
			rt.Fatalf("raised %+v with latches %+v -> %+v", c, before, out.Latches)
		}
	}
	for _, at := range out.Cleared {
		if !held(before, at) || held(out.Latches, at) {
			rt.Fatalf("cleared %v with latches %+v -> %+v", at, before, out.Latches)
		}
	}
}

func checkProjection(rt *rapid.T, out Outcome) {
	p := out.Projection
	if p.State != StateUnknown && (p.State == StateAtRisk) != (len(out.Latches) > 0) {
		rt.Fatalf("state %s with latches %+v", p.State, out.Latches)
	}
	units := 0
	for _, c := range p.Cutoffs {
		if c.BacklogUnits < units || val(c.RequiredHeads) < -1 {
			rt.Fatalf("cutoffs %+v", p.Cutoffs)
		}
		units = c.BacklogUnits
	}
}
