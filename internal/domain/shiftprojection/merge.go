package shiftprojection

import (
	"slices"
	"time"
)

// cutoffUnits is the open units of one cutoff, all sources summed.
type cutoffUnits struct {
	at    time.Time
	units int
}

// merged is the backlog of a canonical path: the current source snapshots
// summed.
type merged struct {
	observedAt time.Time
	window     time.Duration
	completed  int
	total      int
	// cutoffs hold units > 0 only, ascending.
	cutoffs []cutoffUnits
}

// upTo is every open unit due at or before at.
func (m merged) upTo(at time.Time) int {
	n := 0
	for _, c := range m.cutoffs {
		if !c.at.After(at) {
			n += c.units
		}
	}
	return n
}

// merge sums the snapshots. The completed units and their window come from
// the snapshots still inside staleAfter; an older drained one adds nothing.
func merge(backlogs []Backlog, now time.Time, staleAfter time.Duration) merged {
	var m merged
	units := map[int64]int{}
	for _, b := range backlogs {
		for _, bucket := range b.Buckets {
			n := bucket.PendingUnits + bucket.ReleasedUnits
			units[bucket.CutoffAt.UnixNano()] += n
			m.total += n
		}
		if now.Sub(b.ObservedAt) > staleAfter {
			continue
		}
		m.completed += b.CompletedUnits
		if b.ObservedAt.After(m.observedAt) {
			m.observedAt, m.window = b.ObservedAt, b.Window
		}
	}
	for nanos, n := range units {
		if n > 0 {
			m.cutoffs = append(m.cutoffs, cutoffUnits{at: time.Unix(0, nanos).UTC(), units: n})
		}
	}
	slices.SortFunc(m.cutoffs, func(a, b cutoffUnits) int { return a.at.Compare(b.at) })
	return m
}

// points are the cutoffs to evaluate: the future ones within the horizon
// (overdue units are inside their cumulative backlog), or the latest overdue
// one when there is none, plus every latched cutoff. Ascending.
func points(m merged, now time.Time, horizon time.Duration, latches []Latch) []time.Time {
	var out []time.Time
	var overdue time.Time
	for _, c := range m.cutoffs {
		switch {
		case !c.at.After(now):
			overdue = c.at
		case !c.at.After(now.Add(horizon)):
			out = append(out, c.at)
		}
	}
	if len(out) == 0 && !overdue.IsZero() {
		out = append(out, overdue)
	}
	for _, l := range latches {
		if !slices.ContainsFunc(out, l.CutoffAt.Equal) {
			out = append(out, l.CutoffAt)
		}
	}
	slices.SortFunc(out, time.Time.Compare)
	return out
}
