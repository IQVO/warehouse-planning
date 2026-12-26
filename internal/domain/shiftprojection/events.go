package shiftprojection

import "time"

// Event is a domain event of the shift projection. Its aggregate id is
// "<site>/<path>", the Kafka key and CloudEvents subject.
type Event interface {
	EventName() string
	AggregateID() string
	OccurredAt() time.Time
}

// PathProjectionUpdated is one path's projection, a full snapshot: a consumer
// applies only a greater Version.
type PathProjectionUpdated struct{ Projection Projection }

// EventName implements Event.
func (PathProjectionUpdated) EventName() string { return "PathProjectionUpdated" }

// AggregateID implements Event.
func (e PathProjectionUpdated) AggregateID() string {
	return e.Projection.SiteID + "/" + e.Projection.PathID
}

// OccurredAt implements Event.
func (e PathProjectionUpdated) OccurredAt() time.Time { return e.Projection.EvaluatedAt }

// CutoffAtRisk is raised once when a cutoff is first projected to be missed.
type CutoffAtRisk struct {
	SiteID       string
	PathID       string
	Cutoff       Cutoff
	WorkingHeads int
	EvaluatedAt  time.Time
}

// EventName implements Event.
func (CutoffAtRisk) EventName() string { return "CutoffAtRisk" }

// AggregateID implements Event.
func (e CutoffAtRisk) AggregateID() string { return e.SiteID + "/" + e.PathID }

// OccurredAt implements Event.
func (e CutoffAtRisk) OccurredAt() time.Time { return e.EvaluatedAt }

// CutoffRiskCleared ends the alert of one cutoff.
type CutoffRiskCleared struct {
	SiteID      string
	PathID      string
	CutoffAt    time.Time
	EvaluatedAt time.Time
}

// EventName implements Event.
func (CutoffRiskCleared) EventName() string { return "CutoffRiskCleared" }

// AggregateID implements Event.
func (e CutoffRiskCleared) AggregateID() string { return e.SiteID + "/" + e.PathID }

// OccurredAt implements Event.
func (e CutoffRiskCleared) OccurredAt() time.Time { return e.EvaluatedAt }

// Events are the events of one published evaluation: the alerts first
// cleared, then raised, then the path's snapshot.
func (o Outcome) Events() []Event {
	p := o.Projection
	var out []Event
	for _, cutoff := range o.Cleared {
		out = append(out, CutoffRiskCleared{SiteID: p.SiteID, PathID: p.PathID, CutoffAt: cutoff, EvaluatedAt: p.EvaluatedAt})
	}
	for _, c := range o.Raised {
		if c.RequiredHeads != nil && p.InstalledStations != nil {
			capped := min(*c.RequiredHeads, *p.InstalledStations)
			c.RequiredHeads = &capped
		}
		out = append(out, CutoffAtRisk{SiteID: p.SiteID, PathID: p.PathID, Cutoff: c, WorkingHeads: *p.WorkingHeads, EvaluatedAt: p.EvaluatedAt})
	}
	return append(out, PathProjectionUpdated{Projection: p})
}
