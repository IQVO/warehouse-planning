package shiftprojection

import "time"

// State says what the projection could establish for a path.
type State string

const (
	// StateOK: projected, no cutoff is latched at risk.
	StateOK State = "OK"
	// StateAtRisk: at least one cutoff is latched at risk.
	StateAtRisk State = "AT_RISK"
	// StateUnknown: an input or the rate is missing. It never alerts.
	StateUnknown State = "UNKNOWN"
	// StateStale: an input is too old. It neither alerts nor clears.
	StateStale State = "STALE"
)

// RateSource says where the rate came from.
type RateSource string

const (
	// RateObserved: completed units over worked head hours.
	RateObserved RateSource = "observed"
	// RateLabourPlan: the rate of the labour plan covering now.
	RateLabourPlan RateSource = "labour_plan"
)

// Cutoff is the projection of one cutoff. BacklogUnits is cumulative: every
// open unit due at or before it, overdue ones included.
type Cutoff struct {
	CutoffAt     time.Time
	BacklogUnits int
	// RequiredHeads is absent when the cutoff is late or the rate unknown.
	RequiredHeads *int
	// ProjectedCompletionAt is absent with no heads or no rate.
	ProjectedCompletionAt *time.Time
	AtRisk                bool
	// Late: the cutoff less the buffer has already passed.
	Late bool
}

// Projection is one path's projection at EvaluatedAt. Every optional member
// is nil or empty when it is not known.
type Projection struct {
	SiteID               string
	PathID               string
	State                State
	WorkingHeads         *int
	RequiredHeads        *int
	InstalledStations    *int
	BacklogUnits         int
	EarliestAtRiskCutoff *time.Time
	Rate                 *float64
	RateSource           RateSource
	EvaluatedAt          time.Time
	Version              int64
	Cutoffs              []Cutoff
}

// Latch is one raised, not yet cleared, at-risk alert of a cutoff.
type Latch struct {
	CutoffAt time.Time
	// ClearPasses counts the consecutive passes with enough margin.
	ClearPasses int
}

// quiet: nothing a consumer can act on, so an unchanged quiet projection is
// not published again.
func (p Projection) quiet() bool {
	return p.State == StateStale || (p.BacklogUnits == 0 && (p.WorkingHeads == nil || *p.WorkingHeads == 0))
}

// Worth reports whether p is worth publishing after last (nil = never
// published).
func (p Projection) Worth(last *Projection) bool {
	return last == nil || last.State != p.State || !p.quiet() || !last.quiet()
}

// PathState is what is kept for one path between passes.
type PathState struct {
	// Projection is the last evaluation, nil before the first one.
	Projection *Projection
	// Published is the last published snapshot, nil before the first one.
	Published *Projection
	// Latches are the alerts still raised, by cutoff.
	Latches []Latch
}

// HeadcountRetention is how long head-count samples are kept behind the
// newest one.
const HeadcountRetention time.Duration = 90_000_000_000_000 // 25 h
