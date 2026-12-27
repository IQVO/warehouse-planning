package shiftprojection

import (
	"math"
	"slices"
	"time"
)

// Params are the tunables of docs/adr/0031.
type Params struct {
	// Buffer is how long before its cutoff a path must be done.
	Buffer time.Duration
	// Horizon bounds how far ahead cutoffs are projected.
	Horizon time.Duration
	// ClearMargin and ClearPasses are the hysteresis of a raised alert.
	ClearMargin time.Duration
	ClearPasses int
	// BacklogStaleAfter and HeadcountStaleAfter are three producer intervals.
	BacklogStaleAfter   time.Duration
	HeadcountStaleAfter time.Duration
	// MinCompletedUnits and MinHeadHours are the smallest observed sample.
	MinCompletedUnits int
	MinHeadHours      float64
	// PlanRateFallback lets a labour plan's rate stand in for the observed
	// one (docs/adr/0031: off until the forecast unit is confirmed to be a
	// work unit).
	PlanRateFallback bool
}

// DefaultParams are the defaults of docs/adr/0031.
func DefaultParams() Params {
	return Params{
		Buffer: 10 * time.Minute, Horizon: 12 * time.Hour,
		ClearMargin: 10 * time.Minute, ClearPasses: 2,
		BacklogStaleAfter: 3 * time.Minute, HeadcountStaleAfter: 3 * time.Minute,
		MinCompletedUnits: 10, MinHeadHours: 0.25,
	}
}

// Outcome is one evaluation of a path: the projection, the latches to keep,
// and the alerts raised and cleared by this pass.
type Outcome struct {
	Projection Projection
	Latches    []Latch
	Raised     []Cutoff
	Cleared    []time.Time
}

// maxProjectionHours caps a projected completion so the time stays
// representable (about eleven years).
const maxProjectionHours = 100_000

// Evaluate projects one path at now. latches are the alerts still raised.
func Evaluate(now time.Time, params Params, key Key, in Inputs, latches []Latch) Outcome {
	m := merge(in.Backlogs, now, params.BacklogStaleAfter)
	p := Projection{SiteID: key.SiteID, PathID: key.PathID, BacklogUnits: m.total, EvaluatedAt: now}
	if in.Plan != nil {
		stations := in.Plan.InstalledStations
		p.InstalledStations = &stations
	}
	if n := len(in.Headcounts); n > 0 {
		heads := in.Headcounts[n-1].WorkingHeads
		p.WorkingHeads = &heads
	}
	if state := inputState(now, params, in); state != "" {
		p.State = state
		return Outcome{Projection: p, Latches: unproven(latches)}
	}
	r, source := rate(params, in, m)
	if r > 0 {
		p.Rate, p.RateSource = &r, source
	}
	if r == 0 && m.total > 0 {
		p.State = StateUnknown
		return Outcome{Projection: p, Latches: unproven(latches)}
	}
	at := points(m, now, params.Horizon, latches)
	for _, cutoff := range at {
		p.Cutoffs = append(p.Cutoffs, project(now, params, cutoff, m.upTo(cutoff), *p.WorkingHeads, r))
	}
	p.RequiredHeads = required(p.Cutoffs, p.InstalledStations)
	out := latch(params, p.Cutoffs, latches)
	out.Projection = p
	out.Projection.State = StateOK
	if len(out.Latches) > 0 {
		out.Projection.State = StateAtRisk
		earliest := out.Latches[0].CutoffAt
		out.Projection.EarliestAtRiskCutoff = &earliest
	}
	return out
}

// inputState is UNKNOWN when an input was never observed, STALE when one is
// too old, and empty when both are current. An empty snapshot (a drained
// path, an emptied path) is published once and then not again, so it stays
// current while its producer is heard from for another path of the site.
func inputState(now time.Time, params Params, in Inputs) State {
	if len(in.Backlogs) == 0 || len(in.Headcounts) == 0 {
		return StateUnknown
	}
	for _, b := range in.Backlogs {
		if !current(now, params.BacklogStaleAfter, b.ObservedAt, len(b.Buckets) == 0, in.SiteBacklogSeenAt) {
			return StateStale
		}
	}
	last := in.Headcounts[len(in.Headcounts)-1]
	if !current(now, params.HeadcountStaleAfter, last.ObservedAt, !last.staffed(), in.SiteHeadcountSeenAt) {
		return StateStale
	}
	return ""
}

func current(now time.Time, limit time.Duration, observedAt time.Time, empty bool, siteSeenAt time.Time) bool {
	return now.Sub(observedAt) <= limit || (empty && now.Sub(siteSeenAt) <= limit)
}

// unproven keeps the latches and restarts their clear count: a pass that
// could not evaluate is not one of the consecutive passes.
func unproven(latches []Latch) []Latch {
	out := slices.Clone(latches)
	for i := range out {
		out[i].ClearPasses = 0
	}
	return out
}

// project is the cumulative formula for one cutoff. rate is above zero
// whenever units is.
func project(now time.Time, params Params, cutoff time.Time, units, heads int, rate float64) Cutoff {
	deadline := cutoff.Add(-params.Buffer)
	c := Cutoff{CutoffAt: cutoff, BacklogUnits: units, Late: !deadline.After(now)}
	if units == 0 {
		return c
	}
	if !c.Late {
		req := ceilCount(float64(units) / (rate * deadline.Sub(now).Hours()))
		c.RequiredHeads = &req
	}
	if heads == 0 {
		c.AtRisk = true
		return c
	}
	hours := math.Min(float64(units)/(rate*float64(heads)), maxProjectionHours)
	done := now.Add(time.Duration(hours * float64(time.Hour)))
	c.ProjectedCompletionAt = &done
	c.AtRisk = done.After(deadline)
	return c
}

func ceilCount(v float64) int { return int(math.Min(math.Ceil(v), MaxCount)) }

// required is the largest requirement over the cutoffs, capped at the
// installed stations. Late cutoffs are left out; with backlog only on late
// cutoffs it is unknown.
func required(cutoffs []Cutoff, stations *int) *int {
	req, open, late := 0, false, false
	for _, c := range cutoffs {
		if c.RequiredHeads != nil {
			req, open = max(req, *c.RequiredHeads), true
		} else if c.BacklogUnits > 0 {
			late = true
		}
	}
	if late && !open {
		return nil
	}
	if stations != nil {
		req = min(req, *stations)
	}
	return &req
}

// latch applies the hysteresis: raise on the first at-risk evaluation; clear
// after ClearPasses passes in a row with ClearMargin to spare, or at once when
// nothing is left for the cutoff.
func latch(params Params, cutoffs []Cutoff, latches []Latch) Outcome {
	var out Outcome
	for _, c := range cutoffs {
		i := slices.IndexFunc(latches, func(l Latch) bool { return l.CutoffAt.Equal(c.CutoffAt) })
		if i < 0 {
			if c.AtRisk {
				out.Raised = append(out.Raised, c)
				out.Latches = append(out.Latches, Latch{CutoffAt: c.CutoffAt})
			}
			continue
		}
		passes := 0
		if comfortable(params, c) {
			passes = latches[i].ClearPasses + 1
		}
		if c.BacklogUnits == 0 || passes >= params.ClearPasses {
			out.Cleared = append(out.Cleared, c.CutoffAt)
			continue
		}
		out.Latches = append(out.Latches, Latch{CutoffAt: c.CutoffAt, ClearPasses: passes})
	}
	return out
}

// comfortable: done at least ClearMargin before the cutoff less the buffer.
// With no heads there is no projected completion.
func comfortable(params Params, c Cutoff) bool {
	return c.ProjectedCompletionAt != nil &&
		c.CutoffAt.Add(-params.Buffer).Sub(*c.ProjectedCompletionAt) >= params.ClearMargin
}
