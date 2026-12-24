package http_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"pgregory.net/rapid"

	inboundhttp "github.com/claudioed/warehouse-planning/internal/adapters/inbound/http"
	"github.com/claudioed/warehouse-planning/internal/adapters/kafka/cloudevents"
	outboundkafka "github.com/claudioed/warehouse-planning/internal/adapters/outbound/kafka"
	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/warehouse-planning/internal/application/usecases"
	"github.com/claudioed/warehouse-planning/internal/domain/capacityplan"
	"github.com/claudioed/warehouse-planning/internal/domain/processflow"
)

// The service model test drives the capacity-plan service (CreateCapacityPlan and
// PublishCapacityPlan behind the real Idempotency-Key middleware, the real CloudEvents
// encoder and the in-memory repositories, unit of work and outbox) through the router
// with httptest.NewRecorder: no listener. The seeded path makes 1000 ORDER/h, so an 8h
// plan has a capacity of exactly 8000 orders and a shortage of max(0, demand - 8000).

const svcCapacityOverWindow = 8000

// svcPlan is the model of one stored plan.
type svcPlan struct {
	status   string
	shortage float64
}

// svcAnswer is what the model expects a retry under the same key to get back.
type svcAnswer struct {
	method, path string
	body         []byte
	status       int
	response     string
}

// svcEvent is one outbox row the model predicts: the full CloudEvents type and subject.
type svcEvent struct{ typ, subject string }

type svcHarness struct {
	router    http.Handler
	plans     *memory.CapacityPlanRepo
	outbox    *memory.OutboxRepo
	model     map[string]*svcPlan
	ids       []string
	published string
	events    []svcEvent
	answers   map[string]svcAnswer
	keys      []string
	nextKey   int
	cov       *modelCoverage
}

func newSvcHarness(t *rapid.T, cov *modelCoverage) *svcHarness {
	pcs, flows, plans, ob := memory.NewProcessCapacityRepo(), memory.NewProcessFlowRepo(), memory.NewCapacityPlanRepo(), memory.NewOutboxRepo()
	uow := memory.NewUnitOfWork(pcs, plans, ob)
	enc := outboundkafka.NewEncoder()
	tick := 0
	clock := func() time.Time {
		tick++
		return time.Date(2026, 10, 1, 0, 0, tick, 0, time.UTC)
	}
	minted := 0
	newID := func() string {
		minted++
		return fmt.Sprintf("plan-%03d", minted)
	}
	pathCapacity := func() *usecases.GetProcessPathCapacity {
		return &usecases.GetProcessPathCapacity{ProcessPaths: &usecases.FlowPathFinder{Flows: flows}, ProcessCapacities: pcs, StationStandards: memory.NewStationStandardRepo(), Tally: memory.NewStorageTallyRepo()}
	}
	s := &inboundhttp.Server{
		RegisterProcessCapacityConstraint: &usecases.RegisterProcessCapacityConstraint{Repo: pcs},
		ProcessCapacities:                 pcs,
		GetProcessPathCapacity:            pathCapacity(),
		CreateCapacityPlan:                &usecases.CreateCapacityPlan{PathCapacity: pathCapacity(), Plans: plans, Outbox: ob, Encoder: enc, UnitOfWork: uow, NewID: newID, Now: clock},
		PublishCapacityPlan:               &usecases.PublishCapacityPlan{Plans: plans, Outbox: ob, Encoder: enc, UnitOfWork: uow, Now: clock},
		CapacityPlans:                     plans,
		UnitOfWork:                        uow,
		Idempotency:                       memory.NewIdempotencyStore(),
	}
	h := &svcHarness{router: inboundhttp.NewRouter(s), plans: plans, outbox: ob, model: map[string]*svcPlan{}, answers: map[string]svcAnswer{}, cov: cov}
	for i, reg := range []struct {
		process, unit string
		qty           float64
	}{{"PICK", "UNIT", 4000}, {"REBIN", "UNIT", 2500}, {"PACK", "PACKAGE", 1800}} {
		body := svcJSON(t, map[string]any{
			"process_type": reg.process, "location": "PATH-ZONE-A", "window_start": planStart, "window_end": planEnd,
			"constraint_type": "LABOR", "quantity": reg.qty, "unit": reg.unit, "period_seconds": 3600,
		})
		if status, _, resp := h.send(http.MethodPost, "/process-capacities", fmt.Sprintf("seed-%d", i), body); status != http.StatusCreated {
			t.Fatalf("seed %s: %d %s", reg.process, status, resp)
		}
	}
	svcSeedFlow(t, flows)
	return h
}

func svcSeedFlow(t *rapid.T, flows *memory.ProcessFlowRepo) {
	var stages []processflow.Stage
	for _, step := range []processflow.ProcessType{processflow.Pick, processflow.Rebin, processflow.Pack} {
		stages = append(stages, processflow.Stage{PathID: string(step), ProcessType: step})
	}
	f, err := processflow.New(processflow.Params{FlowID: "pick-rebin-pack", Name: "Pick-Rebin-Pack", Stages: stages, Status: processflow.StatusActive, Version: 1, UpdatedAt: time.Unix(0, 0).UTC()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := flows.Record(context.Background(), f); err != nil {
		t.Fatal(err)
	}
}

func svcJSON(t *rapid.T, v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func (h *svcHarness) send(method, path, key string, body []byte) (int, http.Header, string) {
	req := httptest.NewRequest(method, path, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	rec := httptest.NewRecorder()
	h.router.ServeHTTP(rec, req)
	return rec.Code, rec.Header(), rec.Body.String()
}

func (h *svcHarness) freshKey() string {
	h.nextKey++
	return fmt.Sprintf("key-%d", h.nextKey)
}

// keyed sends a first request under a fresh key and remembers the answer the model
// expects every retry to get back byte for byte.
func (h *svcHarness) keyed(t *rapid.T, method, path string, body []byte, wantStatus int) string {
	key := h.freshKey()
	status, hdr, resp := h.send(method, path, key, body)
	if status != wantStatus || hdr.Get("Idempotency-Replayed") != "" {
		t.Fatalf("%s %s = %d (replayed %q) %s, model %d", method, path, status, hdr.Get("Idempotency-Replayed"), resp, wantStatus)
	}
	h.answers[key] = svcAnswer{method: method, path: path, body: body, status: status, response: resp}
	h.keys = append(h.keys, key)
	return resp
}

func svcProblem(t *rapid.T, resp string) string {
	var p struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal([]byte(resp), &p); err != nil {
		t.Fatalf("problem body %q: %v", resp, err)
	}
	return p.Type[strings.LastIndex(p.Type, "/")+1:]
}

func planType(name string) string { return "com.warehouse.wes.warehouse-planning.capacityplan." + name }

func (h *svcHarness) create(t *rapid.T) {
	demand := rapid.SampledFrom([]float64{-1, 0, svcCapacityOverWindow - 1, svcCapacityOverWindow, svcCapacityOverWindow + 1, 12000}).Draw(t, "demand")
	body := planBody(demand)
	if demand < 0 {
		resp := h.keyed(t, http.MethodPost, "/capacity-plans", svcJSON(t, body), http.StatusUnprocessableEntity)
		if svcProblem(t, resp) != "negative-assigned-demand" {
			t.Fatalf("a negative demand answered %s", resp)
		}
		h.cov.mark("refused-negative-demand")
		return
	}
	resp := h.keyed(t, http.MethodPost, "/capacity-plans", svcJSON(t, body), http.StatusCreated)
	var p planJSON
	if err := json.Unmarshal([]byte(resp), &p); err != nil {
		t.Fatal(err)
	}
	shortage := max(demand-svcCapacityOverWindow, 0)
	if _, seen := h.model[p.ID]; seen || p.ID == "" || p.Status != "DRAFT" || p.Shortage != shortage || p.CapacityOverWindow != svcCapacityOverWindow || p.AssignedDemand != demand {
		t.Fatalf("create(%v) = %+v, model a fresh DRAFT with shortage %v", demand, p, shortage)
	}
	h.model[p.ID] = &svcPlan{status: "DRAFT", shortage: shortage}
	h.ids = append(h.ids, p.ID)
	h.events = append(h.events, svcEvent{planType("CapacityPlanCreated"), p.ID})
	h.cov.mark("created")
}

func (h *svcHarness) publish(t *rapid.T) {
	id := rapid.SampledFrom(append([]string{"plan-unknown"}, h.ids...)).Draw(t, "id")
	path := "/capacity-plans/" + id + "/publications"
	plan := h.model[id]
	switch {
	case plan == nil:
		if resp := h.keyed(t, http.MethodPost, path, nil, http.StatusNotFound); svcProblem(t, resp) != "capacity-plan-not-found" {
			t.Fatalf("publish of an unknown plan answered %s", resp)
		}
		h.cov.mark("refused-not-found")
	case plan.status == "PUBLISHED":
		if resp := h.keyed(t, http.MethodPost, path, nil, http.StatusConflict); svcProblem(t, resp) != "capacity-plan-already-published" {
			t.Fatalf("publish of a PUBLISHED plan answered %s", resp)
		}
		h.cov.mark("refused-already-published")
	case plan.status == "SUPERSEDED":
		if resp := h.keyed(t, http.MethodPost, path, nil, http.StatusConflict); svcProblem(t, resp) != "capacity-plan-superseded" {
			t.Fatalf("publish of a SUPERSEDED plan answered %s", resp)
		}
		h.cov.mark("refused-superseded")
	default:
		resp := h.keyed(t, http.MethodPost, path, nil, http.StatusOK)
		var p planJSON
		if err := json.Unmarshal([]byte(resp), &p); err != nil || p.ID != id || p.Status != "PUBLISHED" || p.PublishedAt == nil {
			t.Fatalf("publish %s = %+v %v", id, p, err)
		}
		if h.published != "" {
			h.model[h.published].status = "SUPERSEDED"
			h.events = append(h.events, svcEvent{planType("CapacityPlanSuperseded"), h.published})
			h.cov.mark("published-superseding")
		} else {
			h.cov.mark("published-first")
		}
		plan.status, h.published = "PUBLISHED", id
		h.events = append(h.events, svcEvent{planType("CapacityPlanPublished"), id})
		if plan.shortage > 0 {
			h.events = append(h.events, svcEvent{planType("CapacityShortageDetected"), id}, svcEvent{planType("BottleneckDetected"), id})
			h.cov.mark("published-with-shortage")
		}
	}
}

// replay resends a request under a key already used: the first answer comes back byte for
// byte, marked as a replay, and nothing else happens (the invariant checks the outbox).
func (h *svcHarness) replay(t *rapid.T) {
	if len(h.keys) == 0 {
		t.Skip("no key used yet")
	}
	key := rapid.SampledFrom(h.keys).Draw(t, "key")
	a := h.answers[key]
	status, hdr, resp := h.send(a.method, a.path, key, a.body)
	if status != a.status || resp != a.response || hdr.Get("Idempotency-Replayed") != "true" {
		t.Fatalf("replay of %s %s = %d %q (replayed %q), first answer %d %q", a.method, a.path, status, resp, hdr.Get("Idempotency-Replayed"), a.status, a.response)
	}
	h.cov.mark("replayed")
}

// reuse sends another request under a used key: 409 idempotency-key-reused, nothing runs.
func (h *svcHarness) reuse(t *rapid.T) {
	if len(h.keys) == 0 {
		t.Skip("no key used yet")
	}
	key := rapid.SampledFrom(h.keys).Draw(t, "key")
	a := h.answers[key]
	other := svcJSON(t, planBody(float64(rapid.IntRange(0, 5).Draw(t, "otherDemand"))))
	if bytes.Equal(other, a.body) {
		other = append(other, ' ')
	}
	status, _, resp := h.send(http.MethodPost, "/capacity-plans", key, other)
	if status != http.StatusConflict || svcProblem(t, resp) != "idempotency-key-reused" {
		t.Fatalf("a reused key answered %d %s", status, resp)
	}
	h.cov.mark("reused")
}

func (h *svcHarness) get(t *rapid.T) {
	if len(h.ids) == 0 {
		t.Skip("no plan yet")
	}
	id := rapid.SampledFrom(h.ids).Draw(t, "id")
	status, _, resp := h.send(http.MethodGet, "/capacity-plans/"+id, "", nil)
	var p planJSON
	if status != http.StatusOK || json.Unmarshal([]byte(resp), &p) != nil || p.Status != h.model[id].status {
		t.Fatalf("GET %s = %d %s, model %s", id, status, resp, h.model[id].status)
	}
}

// check: the repository holds the model's statuses, at most one plan is PUBLISHED, and
// the outbox holds exactly the model's CloudEvents (type, subject, count, order), each a
// valid CloudEvents 1.0 envelope whose attributes match its outbox row.
func (h *svcHarness) check(t *rapid.T) {
	published := 0
	for id, m := range h.model {
		p, err := h.plans.FindByID(context.Background(), id)
		if err != nil || p == nil || string(p.Status()) != m.status {
			t.Fatalf("stored plan %s = %v %v, model %s", id, p, err, m.status)
		}
		if p.Status() == capacityplan.StatusPublished {
			published++
		}
	}
	if published > 1 {
		t.Fatalf("%d plans PUBLISHED under one key", published)
	}
	h.checkOutbox(t)
}

// checkOutbox compares every outbox row with the model's events.
func (h *svcHarness) checkOutbox(t *rapid.T) {
	msgs := h.outbox.Messages()
	if len(msgs) != len(h.events) {
		t.Fatalf("outbox holds %d events, model %d (%v)", len(msgs), len(h.events), h.events)
	}
	for i, m := range msgs {
		ev, err := cloudevents.Decode(m.Value)
		if err != nil {
			t.Fatalf("outbox row %d is not a CloudEvents 1.0 event: %v", i, err)
		}
		if m.EventType != h.events[i].typ || m.Subject != h.events[i].subject || ev.Type() != m.EventType || ev.Subject() != m.Subject || ev.ID() != m.EventID || string(m.Key) != m.Subject {
			t.Fatalf("outbox row %d = %s/%s (ce %s/%s), model %+v", i, m.EventType, m.Subject, ev.Type(), ev.Subject(), h.events[i])
		}
	}
}

func (h *svcHarness) state() string {
	if h.published == "" {
		return "NONE-PUBLISHED"
	}
	for _, m := range h.model {
		if m.status == "SUPERSEDED" {
			return "SOME-SUPERSEDED"
		}
	}
	return "ONE-PUBLISHED"
}

func runSvcModel(t *rapid.T, cov *modelCoverage) {
	h := newSvcHarness(t, cov)
	cov.repeat(t, map[string]func(*rapid.T){
		"create": h.create, "publish": h.publish, "replay": h.replay, "reuse": h.reuse, "get": h.get,
	}, h.check, h.state)
}

// TestCapacityPlanServiceModelProp: any sequence of keyed create / publish requests
// (boundary demands around the 8000-order capacity, a refused negative demand, unknown,
// DRAFT, PUBLISHED and SUPERSEDED targets), retries under a used key and a used key with
// another request matches the model: each first answer has the model's status and
// problem type; a retry replays it byte for byte and queues no second event; a reused key
// is 409 idempotency-key-reused; publishing supersedes the plan published before it; and
// the outbox holds exactly the model's CloudEvents 1.0 events (type, subject, count).
func TestCapacityPlanServiceModelProp(t *testing.T) {
	rapid.Check(t, func(t *rapid.T) { runSvcModel(t, nil) })
}

func TestCapacityPlanServiceModelPropCoverage(t *testing.T) {
	cov := newModelCoverage()
	rapid.Check(t, func(t *rapid.T) { runSvcModel(t, cov) })
	cov.require(t, "ONE-PUBLISHED", "SOME-SUPERSEDED", "created", "refused-negative-demand", "published-first", "published-superseding",
		"published-with-shortage", "refused-not-found", "refused-already-published", "refused-superseded", "replayed", "reused")
}
