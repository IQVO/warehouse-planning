package shiftprojection

import "time"

// headHours is the time-weighted integral of working heads over [from, to),
// in hours. A sample holds until the next one. covered is false when no
// sample is known at or before from, or when a sample with people on the path
// was followed by more than maxGap of silence (the sampler was off or down,
// so the heads of that stretch are not known).
func headHours(samples []Headcount, from, to time.Time, maxGap time.Duration) (float64, bool) {
	start := -1
	for i, s := range samples {
		if !s.ObservedAt.After(from) {
			start = i
		}
	}
	if start < 0 {
		return 0, false
	}
	// Summed in head-nanoseconds and divided once, so whole numbers stay exact.
	var headTime float64
	current, cursor := samples[start], from
	for _, next := range samples[start+1:] {
		if !next.ObservedAt.Before(to) {
			break
		}
		if current.staffed() && next.ObservedAt.Sub(current.ObservedAt) > maxGap {
			return 0, false
		}
		headTime += float64(current.WorkingHeads) * float64(next.ObservedAt.Sub(cursor))
		current, cursor = next, next.ObservedAt
	}
	if current.staffed() && to.Sub(current.ObservedAt) > maxGap {
		return 0, false
	}
	headTime += float64(current.WorkingHeads) * float64(to.Sub(cursor))
	return headTime / float64(time.Hour), true
}

// rate picks the rate of docs/adr/0031: observed when the sample is large
// enough, else the labour plan's when allowed, else unknown (0).
func rate(params Params, in Inputs, backlog merged) (float64, RateSource) {
	hours, covered := headHours(in.Headcounts, backlog.observedAt.Add(-backlog.window), backlog.observedAt, params.HeadcountStaleAfter)
	if covered && backlog.completed >= max(params.MinCompletedUnits, 1) && hours >= params.MinHeadHours && hours > 0 {
		return float64(backlog.completed) / hours, RateObserved
	}
	// A rate of zero is no rate: the caller uses it only when above zero.
	if params.PlanRateFallback && in.Plan != nil {
		return in.Plan.RateUnitsPerHour, RateLabourPlan
	}
	return 0, ""
}
