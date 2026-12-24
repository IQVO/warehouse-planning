package kafka

// Event consumer contract tests (E1-E4) for the workforce-scheduling edge
// (docs/adr/0029): ScheduledShiftConsumer subscribes to WorkforceSchedulingTopic
// (warehouse.workforce-scheduling.events, workforce-scheduling's INTEGRATION
// topic, wired in NewScheduledShiftConsumer) and dispatches on the full
// CloudEvents types typeShiftScheduled and typeShiftCancelled; the associate
// events on the same topic (QualificationGranted, QualificationRevoked) and the
// work rule event (work-rule-policy.WorkRulePolicyChanged, workforce-scheduling's
// ADR 0012, aimed at workforce-management) are ignored. The contract is the
// PINNED copy of workforce-scheduling's own
// apis/asyncapi.yaml (testdata/workforce-scheduling.asyncapi.yaml, registered
// in contracts/pinned.json; the pinned-contracts CI job fails when the copy
// drifts from IQVO/workforce-scheduling@develop). Unlike the other pins this
// file is AsyncAPI 3.0: the topic is the channel's `address`.
//
// Golden fixtures are the producer spec's OWN examples (scheduled, rescheduled,
// cancelled): the producer's golden envelopes equal them byte for byte.

import (
	"context"
	"testing"
	"time"

	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/warehouse-planning/internal/application/usecases"
)

const (
	shiftScheduledMsg   = "ShiftScheduled"
	shiftCancelledMsg   = "ShiftCancelled"
	qualificationGrant  = "QualificationGranted"
	qualificationRevoke = "QualificationRevoked"
	workRulePolicyMsg   = "WorkRulePolicyChanged"
)

// newShiftContractHarness wires the REAL ScheduledShiftConsumer over the memory
// repositories (the same shape the external unit tests use).
func newShiftContractHarness() (*ScheduledShiftConsumer, *memory.ScheduledShiftRepo) {
	repo, processed := memory.NewScheduledShiftRepo(), memory.NewProcessedEventRepo()
	return &ScheduledShiftConsumer{
		Record: &usecases.RecordScheduledShift{
			UoW:             memory.NewUnitOfWork(repo, processed),
			ProcessedEvents: processed,
			Shifts:          repo,
		},
		Logger: contractLogger(),
	}, repo
}

func workforceSchedulingExamples(t *testing.T, message string) []pinnedExample {
	t.Helper()
	return loadPinnedAsyncAPI(t, pinnedSchedulingSpec).goldenMessage(t, message).Examples
}

// E1: the topic this repo's reader subscribes to is documented by the
// producer's pinned spec, and the channel documents the two types HandleMessage
// acts on. The associate types and the work rule type stay
// documented-but-not-routed on the same channel.
func TestPinnedAsyncAPICoversSubscriptions_WorkforceScheduling(t *testing.T) {
	doc := loadPinnedAsyncAPI(t, pinnedSchedulingSpec)
	if doc.AsyncAPI != "3.0.0" {
		t.Fatalf("pinned workforce-scheduling spec is AsyncAPI %s; the channel lookup reads the 3.0 shape (address + messages)", doc.AsyncAPI)
	}
	documented := map[string]bool{}
	for _, name := range doc.channelMessageRefsV3(t, WorkforceSchedulingTopic) {
		documented[doc.documentedConst(t, doc.message(t, name), "type")] = true
	}
	for _, want := range []string{typeShiftScheduled, typeShiftCancelled} {
		if !documented[want] {
			t.Errorf("pinned workforce-scheduling spec does not document %s on %s (documented: %v)", want, WorkforceSchedulingTopic, documented)
		}
	}
	for _, ignored := range []string{
		"com.warehouse.wms.workforce-scheduling.associate.QualificationGranted",
		"com.warehouse.wms.workforce-scheduling.associate.QualificationRevoked",
		"com.warehouse.wms.workforce-scheduling.work-rule-policy.WorkRulePolicyChanged",
	} {
		if !documented[ignored] {
			t.Errorf("pinned spec no longer documents %s on %s; revisit the ignore list", ignored, WorkforceSchedulingTopic)
		}
	}
}

// E2: every shift example decodes through the REAL cloudevents.Decode and routes
// through the REAL ScheduledShiftConsumer.HandleMessage into the local copy:
// exactly one shift per example, at the example's own version, and the replayed
// CloudEvents id records nothing more.
func TestGoldenEventsDecode_WorkforceScheduling(t *testing.T) {
	for _, message := range []string{shiftScheduledMsg, shiftCancelledMsg} {
		for _, ex := range workforceSchedulingExamples(t, message) {
			t.Run(message+"/"+ex.Name, func(t *testing.T) { assertGoldenShiftRecordedOnce(t, ex) })
		}
	}
}

func assertGoldenShiftRecordedOnce(t *testing.T, ex pinnedExample) {
	t.Helper()
	consumer, repo := newShiftContractHarness()
	ctx := context.Background()
	for range 2 {
		if err := consumer.HandleMessage(ctx, goldenJSON(t, ex.Payload)); err != nil {
			t.Fatalf("handle golden example: %v", err)
		}
		if repo.Len() != 1 {
			t.Fatalf("golden example stored %d shifts, want exactly 1", repo.Len())
		}
	}
	data := ex.Payload["data"].(map[string]any)
	stored, found, err := repo.Get(ctx, data["scheduled_shift_id"].(string))
	if err != nil || !found {
		t.Fatalf("shift %q from the golden example is not in the local copy", data["scheduled_shift_id"])
	}
	if int(stored.Version()) != data["version"].(int) || stored.Site() != data["site"].(string) ||
		stored.ShiftDate() != data["shift_date"].(string) || stored.Code() != data["shift_code"].(string) {
		t.Errorf("stored shift = %+v; example says %v", stored, data)
	}
	start, end, hasWindow := stored.Window()
	if cancelled := ex.Payload["type"] == typeShiftCancelled; stored.Cancelled() != cancelled || hasWindow == cancelled {
		t.Errorf("stored cancelled=%v hasWindow=%v for type %v", stored.Cancelled(), hasWindow, ex.Payload["type"])
	}
	if hasWindow {
		wantStart, _ := time.Parse(time.RFC3339, data["starts_at"].(string))
		wantEnd, _ := time.Parse(time.RFC3339, data["ends_at"].(string))
		if !start.Equal(wantStart) || !end.Equal(wantEnd) {
			t.Errorf("stored window %v..%v, example %v..%v", start, end, wantStart, wantEnd)
		}
	}
}

// E3: every golden fixture carries the fleet-mandatory CloudEvents 1.0 envelope
// with source /warehouse/workforce-scheduling and the INTEGRATION dataschema
// (urn:warehouse:workforce-scheduling:events:<Event>:v1), and the spec requires
// the envelope attributes.
func TestCloudEventsEnvelopeInvariants_WorkforceScheduling(t *testing.T) {
	doc := loadPinnedAsyncAPI(t, pinnedSchedulingSpec)
	for _, message := range []string{shiftScheduledMsg, shiftCancelledMsg} {
		for _, ex := range workforceSchedulingExamples(t, message) {
			assertCloudEventsEnvelope(t, ex.Name, decodeGolden(t, ex), "/warehouse/workforce-scheduling",
				"urn:warehouse:workforce-scheduling:events:"+message+":v1")
		}
		assertEnvelopeRequired(t, doc, message)
	}
}

// E4: unknown ADDITIVE data attributes must not fail decode or handling; the
// producer's own QualificationGranted and WorkRulePolicyChanged examples on the
// shared topic are silently skipped; a non-CloudEvents message is poison; a
// cancel carries no window.
func TestUnknownAttributesTolerated_WorkforceScheduling(t *testing.T) {
	golden := workforceSchedulingExamples(t, shiftScheduledMsg)[0].Payload
	ctx := context.Background()

	tolerant := clonePayload(golden)
	tolerant["data"].(map[string]any)["future_additive_field"] = "unknown-to-this-consumer"
	consumer, repo := newShiftContractHarness()
	if err := consumer.HandleMessage(ctx, goldenJSON(t, tolerant)); err != nil {
		t.Fatalf("handle with unknown data attributes: %v", err)
	}
	if repo.Len() != 1 {
		t.Fatalf("shift with unknown additive attributes stored %d shifts, want 1", repo.Len())
	}
	for _, message := range []string{qualificationGrant, qualificationRevoke, workRulePolicyMsg} {
		for _, ex := range workforceSchedulingExamples(t, message) {
			if err := consumer.HandleMessage(ctx, goldenJSON(t, ex.Payload)); err != nil {
				t.Fatalf("%s/%s must be skipped, not an error: %v", message, ex.Name, err)
			}
		}
	}
	if repo.Len() != 1 {
		t.Errorf("an associate event was acted on (%d shifts)", repo.Len())
	}
	if err := consumer.HandleMessage(ctx, goldenJSON(t, map[string]any{"scheduled_shift_id": "legacy"})); !isPoison(err) {
		t.Errorf("non-CloudEvents message returned %v, want the poison marker (the DLQ trigger)", err)
	}
}

// The producer's three examples in the order the producer raised them and in
// the worst arrival order: the highest version wins whatever the order.
func TestGoldenEventsAnyArrivalOrder_WorkforceScheduling(t *testing.T) {
	scheduled := workforceSchedulingExamples(t, shiftScheduledMsg)
	cancelled := workforceSchedulingExamples(t, shiftCancelledMsg)[0].Payload
	byName := map[string]map[string]any{}
	for _, ex := range scheduled {
		byName[ex.Name] = ex.Payload
	}
	first, rescheduled := byName["scheduled"], byName["rescheduled"]
	orders := map[string][]map[string]any{
		"in order":         {first, rescheduled, cancelled},
		"cancel first":     {cancelled, first, rescheduled},
		"reschedule last":  {cancelled, rescheduled, first},
		"cancel in middle": {first, cancelled, rescheduled},
	}
	for name, order := range orders {
		t.Run(name, func(t *testing.T) {
			consumer, repo := newShiftContractHarness()
			for _, payload := range order {
				if err := consumer.HandleMessage(context.Background(), goldenJSON(t, payload)); err != nil {
					t.Fatal(err)
				}
			}
			id := cancelled["data"].(map[string]any)["scheduled_shift_id"].(string)
			s, found, _ := repo.Get(context.Background(), id)
			if !found || !s.Cancelled() || s.Version() != 3 {
				t.Fatalf("shift = %+v, want the cancel at v3 whatever the arrival order", s)
			}
		})
	}
}
