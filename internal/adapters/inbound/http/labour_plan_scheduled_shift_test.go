package http_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	inboundhttp "github.com/claudioed/warehouse-planning/internal/adapters/inbound/http"
	outboundkafka "github.com/claudioed/warehouse-planning/internal/adapters/outbound/kafka"
	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/warehouse-planning/internal/application/usecases"
	"github.com/claudioed/warehouse-planning/internal/domain/scheduledshift"
)

// scheduledShiftServer is the labour plan routes with the local copy of
// workforce-scheduling's shifts wired (docs/adr/0029).
type scheduledShiftServer struct {
	*httptest.Server
	shifts *memory.ScheduledShiftRepo
	outbox *memory.OutboxRepo
	counts *disagreementCounter
}

type disagreementCounter struct{ n int }

func (c *disagreementCounter) WindowDisagreement(context.Context) { c.n++ }

func newScheduledShiftServer(t *testing.T) *scheduledShiftServer {
	t.Helper()
	forecasts, plans, ob, shifts := memory.NewWorkloadForecastRepo(), memory.NewLabourPlanRepo(), memory.NewOutboxRepo(), memory.NewScheduledShiftRepo()
	uow, enc, counts := memory.NewUnitOfWork(forecasts, plans, ob), outboundkafka.NewFanoutEncoder(), &disagreementCounter{}
	srv := httptest.NewServer(inboundhttp.NewRouter(&inboundhttp.Server{
		CommitLabourPlan: &usecases.CommitLabourPlan{
			Plans: plans, Forecasts: forecasts, Outbox: ob, Encoder: enc, UnitOfWork: uow,
			ScheduledShifts: shifts, Metrics: counts,
		},
		GetLabourPlan:   &usecases.GetLabourPlan{Plans: plans},
		ListLabourPlans: &usecases.ListLabourPlans{Plans: plans},
	}))
	t.Cleanup(srv.Close)
	return &scheduledShiftServer{Server: srv, shifts: shifts, outbox: ob, counts: counts}
}

func (s *scheduledShiftServer) schedule(t *testing.T, id string, version int64, from, to time.Time) {
	t.Helper()
	sh, err := scheduledshift.New(scheduledshift.Params{
		ID: id, Site: "SIM1", ShiftDate: "2026-12-21", Code: "NIGHT", StartsAt: from, EndsAt: to,
		Version: version, AsOf: time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.shifts.Record(context.Background(), sh); err != nil {
		t.Fatal(err)
	}
}

func (s *scheduledShiftServer) cancel(t *testing.T, id string, version int64) {
	t.Helper()
	sh, err := scheduledshift.New(scheduledshift.Params{
		ID: id, Site: "SIM1", ShiftDate: "2026-12-21", Code: "NIGHT", Cancelled: true, ReasonCode: "SITE_CLOSED",
		Version: version, AsOf: time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.shifts.Record(context.Background(), sh); err != nil {
		t.Fatal(err)
	}
}

// scheduleAt records a shift of any site and code (the suite's schedule helper
// is SIM1's NIGHT).
func (s *scheduledShiftServer) scheduleAt(t *testing.T, id, site, code string, version int64, from, to time.Time) {
	t.Helper()
	sh, err := scheduledshift.New(scheduledshift.Params{
		ID: id, Site: site, ShiftDate: "2026-12-21", Code: code, StartsAt: from, EndsAt: to,
		Version: version, AsOf: time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.shifts.Record(context.Background(), sh); err != nil {
		t.Fatal(err)
	}
}

var (
	nightFrom = time.Date(2026, 12, 21, 22, 0, 0, 0, time.FixedZone("-03", -3*3600))
	nightTo   = time.Date(2026, 12, 22, 6, 0, 0, 0, time.FixedZone("-03", -3*3600))
)

// onlyScheduledShift is the minimal PUT the feature exists for: the shift id,
// no shift_start and no hours.
func onlyScheduledShift(id string) map[string]any {
	return labourBody("planned_heads", 7, "hours", nil, "scheduled_shift_id", id)
}

func TestHandler_LabourPlan_OnlyTheScheduledShiftIDFillsTheWindow(t *testing.T) {
	srv := newScheduledShiftServer(t)
	srv.schedule(t, "shift-1", 1, nightFrom, nightTo)

	status, hdr, body := putJSON(t, srv.Server, labourPlanPath, onlyScheduledShift("shift-1"))
	if status != http.StatusCreated {
		t.Fatalf("PUT = %d %s", status, body)
	}
	got := decodeMap(t, body)
	if got["shift_start"] != "2026-12-22T01:00:00Z" || got["hours"] != float64(8) ||
		got["scheduled_shift_id"] != "shift-1" || got["window_source"] != "scheduled-shift" || got["shift_id"] != "S1" {
		t.Fatalf("PUT = %s, want the shift's window in UTC, 8 hours, the shift named and the legacy shift_id kept", body)
	}
	if hdr.Get("Window-Source") != "scheduled-shift" {
		t.Fatalf("Window-Source = %q", hdr.Get("Window-Source"))
	}
	status, _, body = getPath(t, srv.Server, labourPlanPath)
	read := decodeMap(t, body)
	if status != http.StatusOK || read["scheduled_shift_id"] != "shift-1" || read["window_source"] != "scheduled-shift" || read["hours"] != float64(8) {
		t.Fatalf("GET = %d %s, want the stored fields back", status, body)
	}
	if srv.counts.n != 0 {
		t.Fatal("no disagreement to count")
	}
}

func TestHandler_LabourPlan_TheCallersWindowWinsAndTheDisagreementIsRecorded(t *testing.T) {
	srv := newScheduledShiftServer(t)
	srv.schedule(t, "shift-1", 1, nightFrom, nightTo)

	body := labourBody("planned_heads", 7, "hours", 6, "shift_start", "2026-12-22T02:00:00Z", "scheduled_shift_id", "shift-1")
	status, hdr, raw := putJSON(t, srv.Server, labourPlanPath, body)
	got := decodeMap(t, raw)
	if status != http.StatusCreated || got["shift_start"] != "2026-12-22T02:00:00Z" || got["hours"] != float64(6) || got["window_source"] != "caller" {
		t.Fatalf("PUT = %d %s, want the caller's window with source caller", status, raw)
	}
	if hdr.Get("Window-Source") != "caller" {
		t.Fatalf("Window-Source = %q, want caller", hdr.Get("Window-Source"))
	}
	if srv.counts.n != 1 {
		t.Fatalf("disagreement counter = %d, want 1", srv.counts.n)
	}
}

func TestHandler_LabourPlan_AgreeingCallerValuesAreTheCallersToo(t *testing.T) {
	srv := newScheduledShiftServer(t)
	srv.schedule(t, "shift-1", 1, nightFrom, nightTo)
	body := labourBody("planned_heads", 7, "hours", 8, "shift_start", "2026-12-21T22:00:00-03:00", "scheduled_shift_id", "shift-1")
	status, hdr, raw := putJSON(t, srv.Server, labourPlanPath, body)
	got := decodeMap(t, raw)
	if status != http.StatusCreated || got["window_source"] != "caller" || hdr.Get("Window-Source") != "caller" || srv.counts.n != 0 {
		t.Fatalf("PUT = %d %s window-source %q counter %d, want caller and no disagreement", status, raw, hdr.Get("Window-Source"), srv.counts.n)
	}
}

func TestHandler_LabourPlan_UnknownCancelledAndUnrepresentableScheduledShifts(t *testing.T) {
	srv := newScheduledShiftServer(t)
	srv.cancel(t, "gone", 3)
	srv.schedule(t, "long", 1, nightFrom, nightFrom.Add(1000*24*time.Hour+time.Microsecond))
	for name, tc := range map[string]struct {
		id     string
		status int
		slug   string
	}{
		"unknown":         {"nope", http.StatusUnprocessableEntity, "scheduled-shift-unknown"},
		"cancelled":       {"gone", http.StatusConflict, "scheduled-shift-cancelled"},
		"unrepresentable": {"long", http.StatusUnprocessableEntity, "scheduled-shift-window-unrepresentable"},
	} {
		t.Run(name, func(t *testing.T) {
			status, hdr, raw := putJSON(t, srv.Server, labourPlanPath, onlyScheduledShift(tc.id))
			if status != tc.status || hdr.Get("Content-Type") != "application/problem+json" || problemType(t, raw) != tc.slug {
				t.Fatalf("PUT = %d %s %s, want %d %s", status, hdr.Get("Content-Type"), raw, tc.status, tc.slug)
			}
		})
	}
	if n := len(srv.outbox.Messages()); n != 0 {
		t.Fatalf("outbox = %d rows after refusals, want none", n)
	}
	// A cancelled shift is refused even with the window in hand; an unknown one too.
	body := labourBody("planned_heads", 7, "shift_start", "2026-12-22T01:00:00Z", "scheduled_shift_id", "gone")
	if status, _, raw := putJSON(t, srv.Server, labourPlanPath, body); status != http.StatusConflict {
		t.Fatalf("PUT cancelled with a window = %d %s, want 409", status, raw)
	}
	// Read-your-own-writes: the copy catches up and the very same request passes.
	srv.schedule(t, "nope", 1, nightFrom, nightTo)
	if status, _, raw := putJSON(t, srv.Server, labourPlanPath, onlyScheduledShift("nope")); status != http.StatusCreated {
		t.Fatalf("PUT after the event arrived = %d %s, want 201", status, raw)
	}
}

// Without a scheduled_shift_id nothing about a plan changes: no new key in the
// answer, the window is the caller's and an omitted hours is refused as ever.
func TestHandler_LabourPlan_NoScheduledShiftIsTheLegacyContract(t *testing.T) {
	srv := newScheduledShiftServer(t)
	srv.schedule(t, "shift-1", 1, nightFrom, nightTo)
	status, hdr, raw := putJSON(t, srv.Server, labourPlanPath, labourBody("planned_heads", 7, "shift_start", "2026-12-22T02:00:00Z"))
	got := decodeMap(t, raw)
	if status != http.StatusCreated || got["hours"] != float64(8) || got["shift_start"] != "2026-12-22T02:00:00Z" {
		t.Fatalf("PUT = %d %s", status, raw)
	}
	for _, key := range []string{"scheduled_shift_id", "window_source"} {
		if _, present := got[key]; present {
			t.Fatalf("%s is present on a plan that names no scheduled shift: %s", key, raw)
		}
	}
	if hdr.Get("Window-Source") != "" {
		t.Fatalf("Window-Source = %q on a plan that names no scheduled shift", hdr.Get("Window-Source"))
	}
	status, _, raw = putJSON(t, srv.Server, "/labour-plans/SIM1/S2/PICK", labourBody("planned_heads", 7, "hours", nil))
	if status != http.StatusUnprocessableEntity || problemType(t, raw) != "non-positive-hours" {
		t.Fatalf("PUT without hours = %d %s, want 422 non-positive-hours", status, raw)
	}
	status, _, raw = putJSON(t, srv.Server, "/labour-plans/SIM1/S2/PICK", labourBody("planned_heads", 7, "hours", 0))
	if status != http.StatusUnprocessableEntity || problemType(t, raw) != "non-positive-hours" {
		t.Fatalf("PUT with hours 0 = %d %s, want 422 non-positive-hours", status, raw)
	}
}

// The list read shows the same optional fields on every plan.
func TestHandler_LabourPlan_TheListCarriesTheScheduledShiftToo(t *testing.T) {
	srv := newScheduledShiftServer(t)
	srv.schedule(t, "shift-1", 1, nightFrom, nightTo)
	if status, _, raw := putJSON(t, srv.Server, labourPlanPath, onlyScheduledShift("shift-1")); status != http.StatusCreated {
		t.Fatalf("PUT = %d %s", status, raw)
	}
	status, _, raw := getPath(t, srv.Server, "/labour-plans?site_id=SIM1&shift_id=S1")
	var list struct {
		Items []map[string]any `json:"items"`
	}
	if err := json.Unmarshal(raw, &list); err != nil || status != http.StatusOK || len(list.Items) != 1 ||
		list.Items[0]["scheduled_shift_id"] != "shift-1" || list.Items[0]["window_source"] != "scheduled-shift" {
		t.Fatalf("GET list = %d %s", status, raw)
	}
}

// A plan takes the window of a shift of ITS OWN site only: a shift of another
// site is a reference that resolves and still must not be planned over.
func TestHandler_LabourPlan_AShiftOfAnotherSiteIsRefused(t *testing.T) {
	srv := newScheduledShiftServer(t)
	srv.scheduleAt(t, "other-site", "WH-OTHER", "DAY", 1, nightFrom, nightTo)
	status, hdr, raw := putJSON(t, srv.Server, "/labour-plans/SIM1/S1/PICK", labourBody("planned_heads", 7, "scheduled_shift_id", "other-site"))
	if status != http.StatusUnprocessableEntity || problemType(t, raw) != "scheduled-shift-site-mismatch" || hdr.Get("Content-Type") != "application/problem+json" {
		t.Fatalf("PUT = %d %s, want 422 scheduled-shift-site-mismatch", status, raw)
	}
	// Even with the whole window in hand, and nothing was stored or published.
	body := labourBody("planned_heads", 7, "hours", 8, "shift_start", "2026-12-22T01:00:00Z", "scheduled_shift_id", "other-site")
	if status, _, raw := putJSON(t, srv.Server, "/labour-plans/SIM1/S1/PICK", body); status != http.StatusUnprocessableEntity || problemType(t, raw) != "scheduled-shift-site-mismatch" {
		t.Fatalf("PUT with a window = %d %s, want 422 scheduled-shift-site-mismatch", status, raw)
	}
	if status, _, _ := getPath(t, srv.Server, "/labour-plans/SIM1/S1/PICK"); status != http.StatusNotFound {
		t.Fatalf("GET = %d, want 404: nothing stored", status)
	}
	if n := len(srv.outbox.Messages()); n != 0 {
		t.Fatalf("outbox = %d rows, want none", n)
	}
	// The legacy shift_id is independent of the shift code: S1 names a NIGHT shift of the site.
	srv.scheduleAt(t, "same-site", "SIM1", "DAY", 1, nightFrom, nightTo)
	if status, _, raw := putJSON(t, srv.Server, "/labour-plans/SIM1/NOT-THE-CODE/PICK", labourBody("planned_heads", 7, "scheduled_shift_id", "same-site")); status != http.StatusCreated {
		t.Fatalf("PUT naming a shift of the site under another legacy shift_id = %d %s, want 201", status, raw)
	}
}

// The same window typed explicitly is not a revision: no new version, no event.
func TestHandler_LabourPlan_ReplayingTheShiftsOwnWindowTypedExplicitlyChangesNothing(t *testing.T) {
	srv := newScheduledShiftServer(t)
	srv.schedule(t, "shift-1", 1, nightFrom, nightTo)
	if status, _, raw := putJSON(t, srv.Server, labourPlanPath, onlyScheduledShift("shift-1")); status != http.StatusCreated {
		t.Fatalf("PUT = %d %s", status, raw)
	}
	events := len(srv.outbox.Messages())
	body := labourBody("planned_heads", 7, "hours", 8, "shift_start", "2026-12-21T22:00:00-03:00", "scheduled_shift_id", "shift-1")
	status, _, raw := putJSON(t, srv.Server, labourPlanPath, body)
	got := decodeMap(t, raw)
	if status != http.StatusOK || got["version"] != float64(1) || got["window_source"] != "scheduled-shift" {
		t.Fatalf("replay = %d %s, want 200, version 1 and the stored provenance", status, raw)
	}
	if n := len(srv.outbox.Messages()); n != events {
		t.Fatalf("outbox rows %d -> %d: the replay raised an event", events, n)
	}
}

// An empty scheduled_shift_id is absent (the legacy path): hours is then
// required as ever, and with hours the plan names no shift.
func TestHandler_LabourPlan_AnEmptyScheduledShiftIDIsAbsent(t *testing.T) {
	srv := newScheduledShiftServer(t)
	srv.schedule(t, "shift-1", 1, nightFrom, nightTo)
	status, _, raw := putJSON(t, srv.Server, labourPlanPath, labourBody("planned_heads", 7, "hours", nil, "scheduled_shift_id", ""))
	if status != http.StatusUnprocessableEntity || problemType(t, raw) != "non-positive-hours" {
		t.Fatalf("PUT = %d %s, want 422 non-positive-hours", status, raw)
	}
	status, hdr, raw := putJSON(t, srv.Server, labourPlanPath, labourBody("planned_heads", 7, "scheduled_shift_id", ""))
	got := decodeMap(t, raw)
	if status != http.StatusCreated || got["hours"] != float64(8) || hdr.Get("Window-Source") != "" {
		t.Fatalf("PUT = %d %s", status, raw)
	}
	for _, key := range []string{"scheduled_shift_id", "window_source"} {
		if _, present := got[key]; present {
			t.Fatalf("%s present on a plan whose id was empty: %s", key, raw)
		}
	}
}
