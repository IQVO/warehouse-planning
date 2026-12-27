package kafka

import (
	"fmt"
	"time"

	"github.com/claudioed/warehouse-planning/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/warehouse-planning/internal/application/outbox"
	"github.com/claudioed/warehouse-planning/internal/application/ports"
	"github.com/claudioed/warehouse-planning/internal/domain/shiftprojection"
)

// ShiftProjectionEntity is the entity segment of the shift projection events
// (docs/adr/0031): com.warehouse.wes.warehouse-planning.shiftprojection.<EventName>.
const ShiftProjectionEntity = "shiftprojection"

type pathProjectionData struct {
	SiteID               string     `json:"site_id"`
	PathID               string     `json:"path_id"`
	State                string     `json:"state"`
	WorkingHeads         *int       `json:"working_heads,omitempty"`
	RequiredHeads        *int       `json:"required_heads,omitempty"`
	InstalledStations    *int       `json:"installed_stations,omitempty"`
	BacklogUnits         int        `json:"backlog_units"`
	EarliestAtRiskCutoff *time.Time `json:"earliest_at_risk_cutoff,omitempty"`
	Rate                 *float64   `json:"rate,omitempty"`
	RateSource           string     `json:"rate_source,omitempty"`
	EvaluatedAt          time.Time  `json:"evaluated_at"`
	Version              int64      `json:"version"`
}

type cutoffAtRiskData struct {
	SiteID                string     `json:"site_id"`
	PathID                string     `json:"path_id"`
	CutoffAt              time.Time  `json:"cutoff_at"`
	BacklogUnits          int        `json:"backlog_units"`
	WorkingHeads          int        `json:"working_heads"`
	RequiredHeads         *int       `json:"required_heads,omitempty"`
	ProjectedCompletionAt *time.Time `json:"projected_completion_at,omitempty"`
	EvaluatedAt           time.Time  `json:"evaluated_at"`
}

type cutoffRiskClearedData struct {
	SiteID      string    `json:"site_id"`
	PathID      string    `json:"path_id"`
	CutoffAt    time.Time `json:"cutoff_at"`
	EvaluatedAt time.Time `json:"evaluated_at"`
}

var _ ports.ShiftProjectionEncoder = (*Encoder)(nil)

// EncodeShiftProjectionEvents implements ports.ShiftProjectionEncoder:
// integration topic only, keyed and subjected <site>/<path>.
func (e *Encoder) EncodeShiftProjectionEvents(events ...shiftprojection.Event) ([]outbox.Message, error) {
	out := make([]outbox.Message, 0, len(events))
	for _, ev := range events {
		data, err := shiftProjectionPayload(ev)
		if err != nil {
			return nil, err
		}
		msg, err := buildMessage(ShiftProjectionEntity, ev, e.id()(), e.topic(), cloudevents.StreamEvents, data)
		if err != nil {
			return nil, err
		}
		out = append(out, msg)
	}
	return out, nil
}

func shiftProjectionPayload(ev shiftprojection.Event) (any, error) {
	switch e := ev.(type) {
	case shiftprojection.PathProjectionUpdated:
		p := e.Projection
		return pathProjectionData{
			SiteID: p.SiteID, PathID: p.PathID, State: string(p.State), WorkingHeads: p.WorkingHeads,
			RequiredHeads: p.RequiredHeads, InstalledStations: p.InstalledStations, BacklogUnits: p.BacklogUnits,
			EarliestAtRiskCutoff: p.EarliestAtRiskCutoff, Rate: p.Rate, RateSource: string(p.RateSource),
			EvaluatedAt: p.EvaluatedAt.UTC(), Version: p.Version,
		}, nil
	case shiftprojection.CutoffAtRisk:
		return cutoffAtRiskData{
			SiteID: e.SiteID, PathID: e.PathID, CutoffAt: e.Cutoff.CutoffAt.UTC(), BacklogUnits: e.Cutoff.BacklogUnits,
			WorkingHeads: e.WorkingHeads, RequiredHeads: e.Cutoff.RequiredHeads,
			ProjectedCompletionAt: e.Cutoff.ProjectedCompletionAt, EvaluatedAt: e.EvaluatedAt.UTC(),
		}, nil
	case shiftprojection.CutoffRiskCleared:
		return cutoffRiskClearedData{SiteID: e.SiteID, PathID: e.PathID, CutoffAt: e.CutoffAt.UTC(), EvaluatedAt: e.EvaluatedAt.UTC()}, nil
	default:
		return nil, fmt.Errorf("kafka encoder: %s is not a published event", ev.EventName())
	}
}
