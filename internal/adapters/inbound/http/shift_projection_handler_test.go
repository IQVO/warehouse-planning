package http_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	inboundhttp "github.com/claudioed/warehouse-planning/internal/adapters/inbound/http"
	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/warehouse-planning/internal/application/usecases"
	"github.com/claudioed/warehouse-planning/internal/domain/shiftprojection"
)

type brokenProjections struct{ *memory.ShiftProjectionStore }

func (brokenProjections) Projections(context.Context, string) ([]shiftprojection.Projection, error) {
	return nil, errors.New("secret dsn")
}

func getProjection(t *testing.T, get *usecases.GetShiftProjection) (int, string) {
	t.Helper()
	server := httptest.NewServer(inboundhttp.NewRouter(&inboundhttp.Server{GetShiftProjection: get}))
	defer server.Close()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, server.URL+"/sites/SIM1/shift-projection", http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, strings.TrimSpace(string(body))
}

func TestGetShiftProjection(t *testing.T) {
	store := memory.NewShiftProjectionStore()
	get := &usecases.GetShiftProjection{Store: store}
	if status, body := getProjection(t, get); status != http.StatusOK || body != `{"site_id":"SIM1","paths":[]}` {
		t.Fatalf("empty: %d %s", status, body)
	}
	at := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	p := shiftprojection.Projection{SiteID: "SIM1", PathID: "PICK", State: shiftprojection.StateAtRisk, BacklogUnits: 3, EvaluatedAt: at,
		Cutoffs: []shiftprojection.Cutoff{{CutoffAt: at, BacklogUnits: 3, AtRisk: true, Late: true}}}
	if err := store.SaveState(context.Background(), shiftprojection.Key{SiteID: "SIM1", PathID: "PICK"}, shiftprojection.PathState{Projection: &p}); err != nil {
		t.Fatal(err)
	}
	want := `{"site_id":"SIM1","paths":[{"path_id":"PICK","state":"AT_RISK","backlog_units":3,"evaluated_at":"2026-12-26T12:00:00Z",` +
		`"cutoffs":[{"cutoff_at":"2026-12-26T12:00:00Z","backlog_units":3,"at_risk":true,"late":true}]}]}`
	if status, body := getProjection(t, get); status != http.StatusOK || body != want {
		t.Fatalf("one path: %d %s", status, body)
	}
	status, body := getProjection(t, &usecases.GetShiftProjection{Store: brokenProjections{store}})
	if status != http.StatusServiceUnavailable || !strings.Contains(body, "shift-projection-unavailable") || strings.Contains(body, "secret") {
		t.Fatalf("broken store: %d %s", status, body)
	}
}
