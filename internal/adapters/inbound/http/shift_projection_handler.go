package http

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/claudioed/warehouse-planning/internal/application/errdesc"
	"github.com/claudioed/warehouse-planning/internal/domain/shiftprojection"
)

type shiftProjectionResponse struct {
	SiteID string                   `json:"site_id"`
	Paths  []pathProjectionResponse `json:"paths"`
}

type pathProjectionResponse struct {
	PathID               string                     `json:"path_id"`
	State                string                     `json:"state"`
	WorkingHeads         *int                       `json:"working_heads,omitempty"`
	RequiredHeads        *int                       `json:"required_heads,omitempty"`
	InstalledStations    *int                       `json:"installed_stations,omitempty"`
	BacklogUnits         int                        `json:"backlog_units"`
	EarliestAtRiskCutoff *time.Time                 `json:"earliest_at_risk_cutoff,omitempty"`
	Rate                 *float64                   `json:"rate,omitempty"`
	RateSource           string                     `json:"rate_source,omitempty"`
	EvaluatedAt          time.Time                  `json:"evaluated_at"`
	Cutoffs              []cutoffProjectionResponse `json:"cutoffs"`
}

type cutoffProjectionResponse struct {
	CutoffAt              time.Time  `json:"cutoff_at"`
	BacklogUnits          int        `json:"backlog_units"`
	RequiredHeads         *int       `json:"required_heads,omitempty"`
	ProjectedCompletionAt *time.Time `json:"projected_completion_at,omitempty"`
	AtRisk                bool       `json:"at_risk"`
	Late                  bool       `json:"late"`
}

// handleGetShiftProjection backs GET /sites/{siteId}/shift-projection
// (docs/adr/0031): the last evaluation of each path, `paths: []` when nothing
// is known.
func (s *Server) handleGetShiftProjection(w http.ResponseWriter, r *http.Request) {
	siteID := chi.URLParam(r, "siteId")
	projections, err := s.GetShiftProjection.Execute(r.Context(), siteID)
	if err != nil {
		slog.ErrorContext(r.Context(), "read shift projection", "error", errdesc.Safe(err))
		writeProblem(w, http.StatusServiceUnavailable, problemShiftProjectionUnavailable, "the shift projection cannot be read right now", r.URL.Path)
		return
	}
	out := shiftProjectionResponse{SiteID: siteID, Paths: make([]pathProjectionResponse, 0, len(projections))}
	for _, p := range projections {
		out.Paths = append(out.Paths, toPathProjectionResponse(p))
	}
	writeJSON(w, http.StatusOK, out)
}

func toPathProjectionResponse(p shiftprojection.Projection) pathProjectionResponse {
	cutoffs := make([]cutoffProjectionResponse, 0, len(p.Cutoffs))
	for _, c := range p.Cutoffs {
		cutoffs = append(cutoffs, cutoffProjectionResponse(c))
	}
	return pathProjectionResponse{
		PathID: p.PathID, State: string(p.State), WorkingHeads: p.WorkingHeads, RequiredHeads: p.RequiredHeads,
		InstalledStations: p.InstalledStations, BacklogUnits: p.BacklogUnits, EarliestAtRiskCutoff: p.EarliestAtRiskCutoff,
		Rate: p.Rate, RateSource: string(p.RateSource), EvaluatedAt: p.EvaluatedAt, Cutoffs: cutoffs,
	}
}
