package kafka

// Unit and consumer contract tests (E1-E4) of the two shift projection
// consumers (docs/adr/0031), against the producers' pinned specs.
//
// The wes-work-planning copy (testdata/wes-work-planning.asyncapi.yaml,
// registered in contracts/pinned.json; the pinned-contracts CI job fails when
// it drifts from IQVO/wes-work-planning@develop) was refreshed after the
// producer documented the inventory-storage count channel it consumes
// (warehouse.inventory.events: CountTaskRaised, CountTaskCompleted) and an
// optional `count` block on the WorkReleased payload: PathBacklogObserved, the
// only type read from WorkPlanningTopic, is byte for byte unchanged, and the
// new messages are not on that topic.

import (
	"context"
	"errors"
	"testing"

	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/warehouse-planning/internal/application/usecases"
	"github.com/claudioed/warehouse-planning/internal/domain/shiftprojection"
)

const pinnedWorkPlanningSpec = "testdata/wes-work-planning.asyncapi.yaml"

type snapshotCase struct {
	spec, topic, message, typ, source, schema string
	newConsumer                               func() (func(context.Context, []byte) error, *memory.ShiftProjectionStore)
}

func snapshotCases() []snapshotCase {
	return []snapshotCase{
		{
			spec: pinnedWorkPlanningSpec, topic: WorkPlanningTopic, message: "PathBacklogObserved", typ: typePathBacklogObserved,
			source: "/warehouse/wes-work-planning", schema: "urn:warehouse:wes-work-planning:events:PathBacklogObserved:v1",
			newConsumer: func() (func(context.Context, []byte) error, *memory.ShiftProjectionStore) {
				store, seen := memory.NewShiftProjectionStore(), memory.NewProcessedEventRepo()
				record := &usecases.RecordPathBacklog{UoW: memory.NewUnitOfWork(store, seen), ProcessedEvents: seen, Store: store}
				c := &PathBacklogConsumer{snapshotConsumer: snapshotConsumer{Logger: contractLogger()}, Record: record}
				return c.HandleMessage, store
			},
		},
		{
			spec: pinnedWorkforceSpec, topic: LaborTopic, message: "PathHeadcountSampled", typ: typePathHeadcountSampled,
			source: "/warehouse/workforce-management", schema: "urn:warehouse:workforce-management:events:PathHeadcountSampled:v1",
			newConsumer: func() (func(context.Context, []byte) error, *memory.ShiftProjectionStore) {
				store, seen := memory.NewShiftProjectionStore(), memory.NewProcessedEventRepo()
				record := &usecases.RecordPathHeadcount{UoW: memory.NewUnitOfWork(store, seen), ProcessedEvents: seen, Store: store}
				c := &PathHeadcountConsumer{snapshotConsumer: snapshotConsumer{Logger: contractLogger()}, Record: record}
				return c.HandleMessage, store
			},
		},
	}
}

func TestSnapshotConsumers_Contract(t *testing.T) {
	for _, tc := range snapshotCases() {
		t.Run(tc.message, func(t *testing.T) { runSnapshotContract(t, tc) })
	}
}

func runSnapshotContract(t *testing.T, tc snapshotCase) {
	t.Helper()
	ctx := context.Background()
	doc := loadPinnedAsyncAPI(t, tc.spec)
	documented := map[string]bool{}
	for _, name := range doc.channelMessageRefs(t, tc.topic, "subscribe") {
		documented[doc.documentedConst(t, doc.message(t, name), "type")] = true
	}
	if !documented[tc.typ] {
		t.Errorf("pinned spec does not document %s on %s", tc.typ, tc.topic)
	}
	for _, ex := range doc.goldenMessage(t, tc.message).Examples {
		assertCloudEventsEnvelope(t, ex.Name, decodeGolden(t, ex), tc.source, tc.schema)
		handle, store := tc.newConsumer()
		tolerant := clonePayload(ex.Payload)
		tolerant["data"].(map[string]any)["future_additive_field"] = true
		for range 2 { // the replay is a no-op
			if err := handle(ctx, goldenJSON(t, tolerant)); err != nil {
				t.Fatalf("golden %s: %v", ex.Name, err)
			}
		}
		keys, err := store.Keys(ctx)
		if err != nil || len(keys) != 1 {
			t.Fatalf("golden %s stored %v %v", ex.Name, keys, err)
		}
		other := clonePayload(ex.Payload)
		other["type"], other["id"] = tc.typ+".v2", "another"
		if err := handle(ctx, goldenJSON(t, other)); err != nil {
			t.Errorf("unknown type: %v", err)
		}
	}
	assertEnvelopeRequired(t, doc, tc.message)
}

func TestSnapshotConsumers_UnusableMessagesArePoison(t *testing.T) {
	bad := map[string][]map[string]any{
		"PathBacklogObserved": {
			{"version": 0}, {"version": "x"}, {"site_id": ""}, {"path_id": " "}, {"observed_at": "soon"},
			{"window_seconds": 0}, {"window_seconds": 86401}, {"completed_units": -1},
			{"buckets": []any{map[string]any{"cutoff_at": "x"}}},
			{"buckets": []any{map[string]any{"cutoff_at": "2026-12-26T12:00:00Z", "pending_units": -1}}},
		},
		"PathHeadcountSampled": {
			{"version": 0}, {"version": "x"}, {"site_code": ""}, {"path_id": " "}, {"observed_at": "0000-01-01T00:00:00+01:00"},
			{"working_heads": nil}, {"working_heads": -1}, {"on_break_heads": -1},
		},
	}
	ctx := context.Background()
	for _, tc := range snapshotCases() {
		golden := loadPinnedAsyncAPI(t, tc.spec).goldenMessage(t, tc.message).Examples[0].Payload
		handle, store := tc.newConsumer()
		if err := handle(ctx, []byte("{}")); !errors.Is(err, errPoison) {
			t.Errorf("%s: not CloudEvents: %v", tc.message, err)
		}
		for _, change := range bad[tc.message] {
			payload := clonePayload(golden)
			data := payload["data"].(map[string]any)
			for k, v := range change {
				data[k] = v
			}
			if err := handle(ctx, goldenJSON(t, payload)); !errors.Is(err, errPoison) {
				t.Errorf("%s %v: %v", tc.message, change, err)
			}
		}
		if keys, _ := store.Keys(ctx); len(keys) != 0 {
			t.Errorf("%s stored %v from poison", tc.message, keys)
		}
	}
}

type failingSnapshotStore struct{ *memory.ShiftProjectionStore }

var errStoreDown = errors.New("store down")

func (failingSnapshotStore) SaveBacklog(context.Context, shiftprojection.Backlog) (bool, error) {
	return false, errStoreDown
}

func (failingSnapshotStore) SaveHeadcount(context.Context, shiftprojection.Headcount) (bool, error) {
	return false, errStoreDown
}

// A store failure is transient (retried), never poison.
func TestSnapshotConsumers_StoreFailureIsTransient(t *testing.T) {
	store := failingSnapshotStore{memory.NewShiftProjectionStore()}
	seen := memory.NewProcessedEventRepo()
	uow := memory.NewUnitOfWork(seen)
	backlog := &PathBacklogConsumer{Record: &usecases.RecordPathBacklog{UoW: uow, ProcessedEvents: seen, Store: store}}
	heads := &PathHeadcountConsumer{Record: &usecases.RecordPathHeadcount{UoW: uow, ProcessedEvents: seen, Store: store}}
	for i, handle := range []func(context.Context, []byte) error{backlog.HandleMessage, heads.HandleMessage} {
		tc := snapshotCases()[i]
		golden := loadPinnedAsyncAPI(t, tc.spec).goldenMessage(t, tc.message).Examples[0].Payload
		if err := handle(context.Background(), goldenJSON(t, golden)); !errors.Is(err, errStoreDown) || errors.Is(err, errPoison) {
			t.Errorf("%s: %v", tc.message, err)
		}
	}
}
