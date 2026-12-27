package kafka

import (
	"context"
	"encoding/json"
	"sort"
	"testing"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/warehouse-planning/internal/analytics/report"
	"github.com/claudioed/warehouse-planning/internal/application/usecases"
)

// The consumers run against the real in-memory repositories and unit of work
// (they never fail), so EVERY outcome of a handler is deterministic. The consumer
// contract is: the handler returns nil (logged and skipped) or an error wrapping
// errPoison (dead-lettered at once). Any other error would make the run loop retry
// a poison message until it is dead-lettered after domainMaxHandlerAttempts, and a
// panic would kill the process.

// fuzzDLQ is a dead-letter writer that always succeeds.
type fuzzDLQ struct{}

func (fuzzDLQ) WriteMessages(context.Context, ...kafkago.Message) error { return nil }
func (fuzzDLQ) Close() error                                            { return nil }

// fuzzProjection accepts every plan event.
type fuzzProjection struct{}

func (fuzzProjection) Apply(context.Context, report.PlanEvent) (bool, error) { return true, nil }

type fuzzedConsumer struct {
	name   string
	handle func(context.Context, []byte) error
}

func fuzzedConsumers() []fuzzedConsumer {
	lg := contractLogger()

	apptRepo, apptSeen := memory.NewInboundAppointmentRepo(), memory.NewProcessedEventRepo()
	dock := &DockAppointmentConsumer{
		Record: &usecases.RecordInboundAppointment{
			UoW: memory.NewUnitOfWork(apptRepo, apptSeen), ProcessedEvents: apptSeen, Appointments: apptRepo,
		},
		Logger: lg,
	}

	pcs, laborSeen := memory.NewProcessCapacityRepo(), memory.NewProcessedEventRepo()
	labor := &LaborCapacityConsumer{
		Register:        &usecases.RegisterProcessCapacityConstraint{Repo: pcs},
		ProcessedEvents: laborSeen,
		UoW:             memory.NewUnitOfWork(pcs, laborSeen),
		Logger:          lg,
	}

	stdRepo, stdSeen := memory.NewLaborStandardRepo(), memory.NewProcessedEventRepo()
	standard := &LaborStandardConsumer{
		Record: &usecases.RecordLaborStandard{
			UoW: memory.NewUnitOfWork(stdRepo, stdSeen), ProcessedEvents: stdSeen, Standards: stdRepo,
		},
		Logger: lg,
	}

	obsRepo, obsSeen := memory.NewObservedCapacityRepo(), memory.NewProcessedEventRepo()
	observed := &ObservedCapacityConsumer{
		Record: &usecases.RecordObservedCompletion{
			UoW: memory.NewUnitOfWork(obsRepo, obsSeen), ProcessedEvents: obsSeen, Observed: obsRepo,
		},
		Location: contractTestObservedLocation,
		Logger:   lg,
	}

	ordRepo, ordSeen := memory.NewOrderDemandRepo(), memory.NewProcessedEventRepo()
	order := &OrderDemandConsumer{
		Record: &usecases.RecordOrderDemand{
			UoW: memory.NewUnitOfWork(ordRepo, ordSeen), ProcessedEvents: ordSeen, Demand: ordRepo,
		},
		Location: contractTestDemandSite,
		Logger:   lg,
	}

	flowRepo, flowSeen := memory.NewProcessFlowRepo(), memory.NewProcessedEventRepo()
	flow := &ProcessFlowConsumer{
		Record: &usecases.RecordProcessFlow{
			UoW: memory.NewUnitOfWork(flowRepo, flowSeen), ProcessedEvents: flowSeen, Flows: flowRepo,
		},
		Logger: lg,
	}

	tallyRepo, tallySeen := memory.NewStorageTallyRepo(), memory.NewProcessedEventRepo()
	storage := &StorageCapacityConsumer{
		Tally: tallyRepo, ProcessedEvents: tallySeen, UoW: memory.NewUnitOfWork(tallyRepo, tallySeen), Logger: lg,
	}

	snapshots, snapshotSeen := memory.NewShiftProjectionStore(), memory.NewProcessedEventRepo()
	snapshotUoW := memory.NewUnitOfWork(snapshots, snapshotSeen)
	backlog := &PathBacklogConsumer{Record: &usecases.RecordPathBacklog{UoW: snapshotUoW, ProcessedEvents: snapshotSeen, Store: snapshots}}
	heads := &PathHeadcountConsumer{Record: &usecases.RecordPathHeadcount{UoW: snapshotUoW, ProcessedEvents: snapshotSeen, Store: snapshots}}

	analytics := &AnalyticsConsumer{Projection: fuzzProjection{}, DLQ: fuzzDLQ{}, DLQTopic: "fuzz.dlq", Logger: lg}

	return []fuzzedConsumer{
		{"dock-appointment", dock.HandleMessage},
		{"labor-capacity", labor.HandleMessage},
		{"labor-standard", standard.HandleMessage},
		{"observed-capacity", observed.HandleMessage},
		{"order-demand", order.HandleMessage},
		{"path-backlog", backlog.HandleMessage},
		{"path-headcount", heads.HandleMessage},
		{"process-flow", flow.HandleMessage},
		{"storage-capacity", storage.HandleMessage},
		{"analytics", func(ctx context.Context, v []byte) error {
			return analytics.HandleMessage(ctx, kafkago.Message{Value: v})
		}},
	}
}

// fuzzedEventTypes are every CloudEvents type the consumers dispatch on, plus one
// they must ignore. The fuzzer picks one by index so a mutated payload reaches every
// decode path, not only the "unknown type" early return.
func fuzzedEventTypes() []string {
	types := []string{
		typeDockAppointmentBooked, typeDockAppointmentRescheduled, typeDockAppointmentCancelled, typeDockAppointmentNoShow,
		typeShiftPlanCommitted,
		typeLaborStandardDefined, typeLaborStandardRevised,
		typeOrderAllocated, typeOrderPartiallyAllocated,
		typeProcessFlowDefined, typeProcessFlowRevised, typeProcessFlowRetired,
		typeLocationSlotRegistered, typeLocationSlotDecommissioned,
		"com.warehouse.wes.somebody.else.Unrelated",
		typeTaskCompleted,
		typePathBacklogObserved, typePathHeadcountSampled,
	}
	analytics := make([]string, 0, len(analyticsKinds))
	for typ := range analyticsKinds {
		analytics = append(analytics, typ)
	}
	sort.Strings(analytics) // map order is random; the seed corpus indexes this list
	return append(types, analytics...)
}

// subjectKeys are the payload fields each consumer requires to equal the CloudEvents
// subject; the fuzzer can derive the subject from them so a payload gets past that
// guard and into the aggregate constructors.
var subjectKeys = []string{
	"appointment_id", "order_id", "flow_id", "plan_id", "locationCode", "standard_id", "task_id", "shift_id",
}

func subjectFrom(data []byte) string {
	var m map[string]any
	if json.Unmarshal(data, &m) != nil {
		return ""
	}
	for _, k := range subjectKeys {
		if s, ok := m[k].(string); ok {
			return s
		}
	}
	return ""
}

func fuzzEnvelope(id, typ, subject string, data []byte) []byte {
	env := map[string]any{
		"specversion": "1.0", "id": id, "source": "/fuzz", "type": typ,
		"time": "2026-10-08T14:00:00Z", "datacontenttype": "application/json",
	}
	if subject != "" {
		env["subject"] = subject
	}
	if json.Valid(data) {
		env["data"] = json.RawMessage(data)
	} else {
		env["data"] = string(data)
	}
	b, err := json.Marshal(env)
	if err != nil {
		return nil
	}
	return b
}

// fuzzOutcomeOK reports whether err is an allowed consumer outcome: nil or poison.
func fuzzOutcomeOK(err error) bool { return err == nil || isPoison(err) }

// FuzzConsumersHandleEventData: a well-formed CloudEvents 1.0 envelope around ANY data
// payload never panics a consumer, and the outcome is nil or classified poison (never
// a transient error, which would be retried).
func FuzzConsumersHandleEventData(f *testing.F) {
	f.Add(uint8(0), "ev-1", false, []byte(`{"appointment_id":"A1","site_id":"S","direction":"INBOUND","window_start":"2026-10-08T14:00:00Z","window_end":"2026-10-08T15:00:00Z","asn_numbers":["ASN1"],"version":1}`))
	f.Add(uint8(4), "ev-2", true, []byte(`{"site_code":"S","building_id":"B","shift_id":"SH","path_id":"P","planned_heads":-3,"planned_rate":1e308,"planned_hours":-1}`))
	f.Add(uint8(5), "ev-3", true, []byte(`{"standard_id":"X","task_type":"PICK","expected_seconds":0,"travel_component_seconds":99999999999,"effective_from":"0001-01-01T00:00:00Z"}`))
	f.Add(uint8(7), "ev-4", true, []byte(`{"order_id":"O1","promise_date":"2026-10-09T00:00:00Z","lines":[{"line_no":1}],"site_id":" S "}`))
	f.Add(uint8(9), "ev-5", true, []byte(`{"flow_id":"F","name":"n","stages":[{"path_id":"P","process_type":"PICK"}],"status":"ACTIVE","version":2}`))
	f.Add(uint8(12), "ev-6", true, []byte(`{"locationCode":"L1","zoneId":"Z","locationType":"RACK","role":"STORAGE","activities":["PICK"]}`))
	f.Add(uint8(16), "ev-7", true, []byte(`{"plan_id":"P","warehouse_id":"W","location":"S","shortage":-1}`))
	f.Add(uint8(15), "ev-9", true, []byte(`{"task_id":"T1","site_id":"S","task_type":"PICK","duration_seconds":42}`))
	f.Add(uint8(3), "", false, []byte(`null`))
	f.Add(uint8(8), "ev-8", false, []byte(`[]`))
	consumers := fuzzedConsumers()
	types := fuzzedEventTypes()
	f.Fuzz(func(t *testing.T, typeIdx uint8, id string, deriveSubject bool, data []byte) {
		typ := types[int(typeIdx)%len(types)]
		subject := ""
		if deriveSubject {
			subject = subjectFrom(data)
		}
		raw := fuzzEnvelope(id, typ, subject, data)
		if raw == nil {
			t.Skip()
		}
		for _, c := range consumers {
			if err := c.handle(context.Background(), raw); !fuzzOutcomeOK(err) {
				t.Fatalf("%s consumer returned non-poison error %v (type %s, subject %q, data %q)", c.name, err, typ, subject, data)
			}
		}
	})
}

// FuzzConsumersHandleRawMessage: any bytes on the topic never panic a consumer, and the
// outcome is nil or classified poison.
func FuzzConsumersHandleRawMessage(f *testing.F) {
	f.Add([]byte(`{}`))
	f.Add([]byte(`not json`))
	f.Add([]byte(`{"specversion":"1.0","id":"1","source":"/s","type":"` + typeOrderAllocated + `"}`))
	f.Add([]byte(`{"order_id":"O","lines":[]}`))
	f.Add([]byte{0x00, 0xff, '{'})
	consumers := fuzzedConsumers()
	f.Fuzz(func(t *testing.T, raw []byte) {
		for _, c := range consumers {
			if err := c.handle(context.Background(), raw); !fuzzOutcomeOK(err) {
				t.Fatalf("%s consumer returned non-poison error %v for raw %q", c.name, err, raw)
			}
		}
	})
}
