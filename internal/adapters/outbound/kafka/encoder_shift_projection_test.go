package kafka

import (
	"testing"
	"time"

	"github.com/claudioed/warehouse-planning/internal/domain/shiftprojection"
)

func TestGolden_ShiftProjectionEvents(t *testing.T) {
	at := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	cutoff := at.Add(time.Hour)
	two, four, six, rate := 2, 4, 6, 40.0
	encoder := &Encoder{NewID: func() string { return "11111111-1111-4111-8111-111111111111" }}
	msgs, err := encoder.EncodeShiftProjectionEvents(
		shiftprojection.PathProjectionUpdated{Projection: shiftprojection.Projection{
			SiteID: "SIM1", PathID: "PICK", State: shiftprojection.StateAtRisk, WorkingHeads: &two, RequiredHeads: &four,
			InstalledStations: &six, BacklogUnits: 120, EarliestAtRiskCutoff: &cutoff, Rate: &rate,
			RateSource: shiftprojection.RateObserved, EvaluatedAt: at, Version: 3,
		}},
		shiftprojection.CutoffAtRisk{SiteID: "SIM1", PathID: "PICK", WorkingHeads: 2, EvaluatedAt: at,
			Cutoff: shiftprojection.Cutoff{CutoffAt: cutoff, BacklogUnits: 120, RequiredHeads: &four, ProjectedCompletionAt: &cutoff}},
		shiftprojection.CutoffRiskCleared{SiteID: "SIM1", PathID: "PICK", CutoffAt: cutoff, EvaluatedAt: at},
		shiftprojection.PathProjectionUpdated{Projection: shiftprojection.Projection{
			SiteID: "SIM1", PathID: "PICK", State: shiftprojection.StateUnknown, EvaluatedAt: at, Version: 4,
		}},
	)
	if err != nil {
		t.Fatal(err)
	}
	envelope := func(name, data string) string {
		return `{"specversion":"1.0","id":"11111111-1111-4111-8111-111111111111","source":"/warehouse/warehouse-planning",` +
			`"type":"com.warehouse.wes.warehouse-planning.shiftprojection.` + name + `","subject":"SIM1/PICK",` +
			`"datacontenttype":"application/json","dataschema":"urn:warehouse:warehouse-planning:events:` + name + `:v1",` +
			`"time":"2026-12-26T12:00:00Z","data":` + data + `}`
	}
	want := []string{
		envelope("PathProjectionUpdated", `{"site_id":"SIM1","path_id":"PICK","state":"AT_RISK","working_heads":2,"required_heads":4,`+
			`"installed_stations":6,"backlog_units":120,"earliest_at_risk_cutoff":"2026-12-26T13:00:00Z","rate":40,"rate_source":"observed",`+
			`"evaluated_at":"2026-12-26T12:00:00Z","version":3}`),
		envelope("CutoffAtRisk", `{"site_id":"SIM1","path_id":"PICK","cutoff_at":"2026-12-26T13:00:00Z","backlog_units":120,`+
			`"working_heads":2,"required_heads":4,"projected_completion_at":"2026-12-26T13:00:00Z","evaluated_at":"2026-12-26T12:00:00Z"}`),
		envelope("CutoffRiskCleared", `{"site_id":"SIM1","path_id":"PICK","cutoff_at":"2026-12-26T13:00:00Z","evaluated_at":"2026-12-26T12:00:00Z"}`),
		envelope("PathProjectionUpdated", `{"site_id":"SIM1","path_id":"PICK","state":"UNKNOWN","backlog_units":0,`+
			`"evaluated_at":"2026-12-26T12:00:00Z","version":4}`),
	}
	if len(msgs) != len(want) {
		t.Fatalf("messages = %d", len(msgs))
	}
	for i, m := range msgs {
		if string(m.Value) != want[i] {
			t.Errorf("message %d:\n got %s\nwant %s", i, m.Value, want[i])
		}
		if m.Topic != Topic || string(m.Key) != "SIM1/PICK" || len(m.Headers) == 0 {
			t.Errorf("message %d routing: %+v", i, m)
		}
	}
}
