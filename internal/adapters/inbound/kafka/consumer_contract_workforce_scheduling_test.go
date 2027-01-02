package kafka

// Event consumer contract tests (E1-E4) for the workforce-scheduling edge
// (docs/adr/0029): ScheduledShiftConsumer subscribes to WorkforceSchedulingTopic
// (warehouse.workforce-scheduling.events, workforce-scheduling's INTEGRATION
// topic, wired in NewScheduledShiftConsumer) and dispatches on the full
// CloudEvents types typeShiftScheduled and typeShiftCancelled; the associate
// events on the same topic (QualificationGranted, QualificationRevoked), the
// work rule event (workrulepolicy.WorkRulePolicyChanged, workforce-scheduling's
// ADR 0012, aimed at workforce-management) and the roster events
// (schedule.SchedulePublished, schedule.AssociateScheduled,
// schedule.AssociateUnscheduled, workforce-scheduling's ADR 0013) and the
// coverage event (coverage.CoverageGapDetected, its ADR 0014) and the adherence
// event (adherence.ScheduleAdherenceMissed, its ADR 0016), the evaluated
// coverage event (coverage.CoverageEvaluated, its ADR 0023: coverage is
// workforce-scheduling's concern, not this service's), the time off event and
// the flex offer events are ignored.
// The contract is the PINNED copy of workforce-scheduling's own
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
	shiftScheduledMsg       = "ShiftScheduled"
	shiftCancelledMsg       = "ShiftCancelled"
	qualificationGrant      = "QualificationGranted"
	qualificationRevoke     = "QualificationRevoked"
	workRulePolicyMsg       = "WorkRulePolicyChanged"
	schedulePublished       = "SchedulePublished"
	associateScheduled      = "AssociateScheduled"
	associateUnsched        = "AssociateUnscheduled"
	coverageGapDetected     = "CoverageGapDetected"
	scheduleAdherenceMissed = "ScheduleAdherenceMissed"
	coverageEvaluatedMsg    = "CoverageEvaluated"
)

// workforceSchedulingIgnoredTypes are the types documented on the pinned
// channel that ScheduledShiftConsumer deliberately does not consume: every
// other documented type must be one of the two it dispatches on.
var workforceSchedulingIgnoredTypes = []string{
	"com.warehouse.wms.workforce-scheduling.associate.QualificationGranted",
	"com.warehouse.wms.workforce-scheduling.associate.QualificationRevoked",
	"com.warehouse.wms.workforce-scheduling.workrulepolicy.WorkRulePolicyChanged",
	"com.warehouse.wms.workforce-scheduling.schedule.SchedulePublished",
	"com.warehouse.wms.workforce-scheduling.schedule.AssociateScheduled",
	"com.warehouse.wms.workforce-scheduling.schedule.AssociateUnscheduled",
	"com.warehouse.wms.workforce-scheduling.coverage.CoverageGapDetected",
	"com.warehouse.wms.workforce-scheduling.adherence.ScheduleAdherenceMissed",
	"com.warehouse.wms.workforce-scheduling.timeoff.TimeOffApproved",
	"com.warehouse.wms.workforce-scheduling.flexoffer.FlexOfferOpened",
	"com.warehouse.wms.workforce-scheduling.flexoffer.FlexOfferAccepted",
	"com.warehouse.wms.workforce-scheduling.flexoffer.FlexOfferClosed",
	"com.warehouse.wms.workforce-scheduling.coverage.CoverageEvaluated",
}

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
// acts on. The associate types, the work rule type and the roster types stay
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
	for _, ignored := range workforceSchedulingIgnoredTypes {
		if !documented[ignored] {
			t.Errorf("pinned spec no longer documents %s on %s; revisit the ignore list", ignored, WorkforceSchedulingTopic)
		}
	}
}

// Channel guard: every message the pinned channel documents is either consumed
// by ScheduledShiftConsumer or named above as deliberately ignored, so a type
// the producer adds to the shared topic fails here until someone decides which
// of the two it is.
func TestPinnedChannelEveryMessageConsumedOrIgnored_WorkforceScheduling(t *testing.T) {
	doc := loadPinnedAsyncAPI(t, pinnedSchedulingSpec)
	known := map[string]string{
		typeShiftScheduled: "consumed",
		typeShiftCancelled: "consumed",
	}
	for _, ignored := range workforceSchedulingIgnoredTypes {
		known[ignored] = "ignored"
	}
	documented := map[string]bool{}
	for _, name := range doc.channelMessageRefsV3(t, WorkforceSchedulingTopic) {
		typ := doc.documentedConst(t, doc.message(t, name), "type")
		documented[typ] = true
		if _, ok := known[typ]; !ok {
			t.Errorf("%s (%s) is documented on %s but is neither consumed nor named as deliberately ignored", name, typ, WorkforceSchedulingTopic)
		}
	}
	for typ, how := range known {
		if !documented[typ] {
			t.Errorf("%s type %s is no longer documented on %s", how, typ, WorkforceSchedulingTopic)
		}
	}
}

// The roster events (ADR 0013 of the producer) share the topic and are not
// consumed here: the producer's own examples go through the REAL consumer and
// are skipped, without an error and with nothing stored, each one on a fresh
// consumer and once more after a shift was stored.
func TestRosterEventsIgnored_WorkforceScheduling(t *testing.T) {
	for _, message := range []string{schedulePublished, associateScheduled, associateUnsched, coverageGapDetected, scheduleAdherenceMissed, "TimeOffApproved", "FlexOfferOpened", "FlexOfferAccepted", "FlexOfferClosed",
		coverageEvaluatedMsg, workRulePolicyMsg} {
		examples := workforceSchedulingExamples(t, message)
		if len(examples) == 0 {
			t.Fatalf("pinned spec carries no example for %s", message)
		}
		for _, ex := range examples {
			t.Run(message+"/"+ex.Name, func(t *testing.T) { assertRosterEventSkipped(t, ex) })
		}
	}
}

// WorkRulePolicyChanged carries the OPTIONAL regular_shift_minutes, absent for a
// site that defines none: the producer's own examples with and without it are
// skipped by the real consumer, nothing stored. This service reads neither.
func TestWorkRulePolicyChangedWithAndWithoutRegularShiftIgnored_WorkforceScheduling(t *testing.T) {
	with, without := 0, 0
	for _, ex := range workforceSchedulingExamples(t, workRulePolicyMsg) {
		if _, ok := ex.Payload["data"].(map[string]any)["regular_shift_minutes"]; ok {
			with++
		} else {
			without++
		}
		assertRosterEventSkipped(t, ex)
	}
	if with == 0 || without == 0 {
		t.Fatalf("pinned spec carries %d examples with and %d without regular_shift_minutes, want both", with, without)
	}
}

// A SchedulePublished made by an agent through the producer's MCP server carries
// the optional `initiated_by` attribution; the REST publication never does. The
// producer's own agent example is still a roster event: skipped, nothing stored.
func TestAgentPublishedScheduleIgnored_WorkforceScheduling(t *testing.T) {
	withAttribution := 0
	for _, ex := range workforceSchedulingExamples(t, schedulePublished) {
		if _, ok := ex.Payload["data"].(map[string]any)["initiated_by"]; !ok {
			continue
		}
		withAttribution++
		assertRosterEventSkipped(t, ex)
	}
	if withAttribution == 0 {
		t.Fatal("pinned spec carries no SchedulePublished example with initiated_by")
	}
}

func assertRosterEventSkipped(t *testing.T, ex pinnedExample) {
	t.Helper()
	ctx := context.Background()
	consumer, repo := newShiftContractHarness()
	if err := consumer.HandleMessage(ctx, goldenJSON(t, ex.Payload)); err != nil {
		t.Fatalf("must be skipped, not an error: %v", err)
	}
	if repo.Len() != 0 {
		t.Fatalf("a roster event stored %d shifts, want 0", repo.Len())
	}
	golden := workforceSchedulingExamples(t, shiftScheduledMsg)[0].Payload
	for _, payload := range []map[string]any{golden, ex.Payload} {
		if err := consumer.HandleMessage(ctx, goldenJSON(t, payload)); err != nil {
			t.Fatalf("handle: %v", err)
		}
	}
	if repo.Len() != 1 {
		t.Errorf("%d shifts after a roster event, want the 1 shift stored", repo.Len())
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
// producer's own QualificationGranted, QualificationRevoked and
// WorkRulePolicyChanged examples on the shared topic are silently skipped; a non-CloudEvents message is poison; a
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
