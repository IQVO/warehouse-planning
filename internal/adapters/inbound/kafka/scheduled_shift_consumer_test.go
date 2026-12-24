package kafka_test

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	ce "github.com/cloudevents/sdk-go/v2/event"

	kafkaconsumer "github.com/claudioed/warehouse-planning/internal/adapters/inbound/kafka"
	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/memory"
	"github.com/claudioed/warehouse-planning/internal/application/ports"
	"github.com/claudioed/warehouse-planning/internal/application/usecases"
	"github.com/claudioed/warehouse-planning/internal/domain/scheduledshift"
)

const (
	typeShiftScheduled       = "com.warehouse.wms.workforce-scheduling.shift.ShiftScheduled"
	typeShiftCancelled       = "com.warehouse.wms.workforce-scheduling.shift.ShiftCancelled"
	typeQualificationGranted = "com.warehouse.wms.workforce-scheduling.associate.QualificationGranted"
	scheduledShiftName       = "scheduled-shift-consumer"
)

var (
	shiftAt   = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	shiftZone = time.FixedZone("-03", -3*3600)
)

// shiftWire builds the exact CloudEvents 1.0 structured-mode bytes
// workforce-scheduling publishes on its integration topic (subject = the
// scheduled shift id).
func shiftWire(t *testing.T, id, typ string, at time.Time, data map[string]any) []byte {
	t.Helper()
	e := ce.New(ce.CloudEventsVersionV1)
	e.SetID(id)
	e.SetSource("/warehouse/workforce-scheduling")
	e.SetType(typ)
	e.SetSubject("shift-1")
	if !at.IsZero() {
		e.SetTime(at)
	}
	e.SetDataSchema("urn:warehouse:workforce-scheduling:events:ShiftScheduled:v1")
	if err := e.SetData("application/json", data); err != nil {
		t.Fatalf("SetData: %v", err)
	}
	b, err := json.Marshal(e)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return b
}

func scheduledData(id string, version int, from, to string) map[string]any {
	return map[string]any{
		"scheduled_shift_id": id, "site": "WH1", "shift_date": "2026-12-21", "shift_code": "NIGHT",
		"starts_at": from, "ends_at": to, "breaks": []any{}, "pattern_version": 1, "version": version,
	}
}

func nightData(id string, version int) map[string]any {
	return scheduledData(id, version, "2026-12-21T22:00:00-03:00", "2026-12-22T06:00:00-03:00")
}

func cancelledData(id string, version int) map[string]any {
	return map[string]any{
		"scheduled_shift_id": id, "site": "WH1", "shift_date": "2026-12-21", "shift_code": "NIGHT",
		"reason_code": "SITE_CLOSED", "version": version,
	}
}

type flakyShifts struct {
	*memory.ScheduledShiftRepo
	mu       sync.Mutex
	failures int
	records  int
}

func (f *flakyShifts) Record(ctx context.Context, s scheduledshift.Shift) (scheduledshift.Outcome, error) {
	f.mu.Lock()
	f.records++
	fail := f.failures > 0
	if fail {
		f.failures--
	}
	f.mu.Unlock()
	if fail {
		return "", errInjected
	}
	return f.ScheduledShiftRepo.Record(ctx, s)
}

func (f *flakyShifts) recordCalls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.records
}

type countingShiftMetrics struct {
	mu   sync.Mutex
	seen map[string]int
}

func (m *countingShiftMetrics) ScheduledShiftMessage(_ context.Context, outcome string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.seen == nil {
		m.seen = map[string]int{}
	}
	m.seen[outcome]++
}

func (m *countingShiftMetrics) count(outcome string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.seen[outcome]
}

type shiftHarness struct {
	consumer  *kafkaconsumer.ScheduledShiftConsumer
	repo      *memory.ScheduledShiftRepo
	flaky     *flakyShifts
	processed *memory.ProcessedEventRepo
	uow       *countingUoW
	metrics   *countingShiftMetrics
}

func newShiftHarness() shiftHarness {
	repo, processed := memory.NewScheduledShiftRepo(), memory.NewProcessedEventRepo()
	flaky := &flakyShifts{ScheduledShiftRepo: repo}
	uow := &countingUoW{inner: memory.NewUnitOfWork(repo, processed)}
	metrics := &countingShiftMetrics{}
	return shiftHarness{
		consumer: &kafkaconsumer.ScheduledShiftConsumer{
			Record:  &usecases.RecordScheduledShift{UoW: uow, ProcessedEvents: processed, Shifts: flaky},
			Logger:  testLogger(),
			Retry:   fastRetry,
			Metrics: metrics,
		},
		repo: repo, flaky: flaky, processed: processed, uow: uow, metrics: metrics,
	}
}

func (h shiftHarness) handle(t *testing.T, msgs ...[]byte) {
	t.Helper()
	for _, m := range msgs {
		if err := h.consumer.HandleMessage(context.Background(), m); err != nil {
			t.Fatalf("HandleMessage: %v", err)
		}
	}
}

func (h shiftHarness) shift(t *testing.T, id string) scheduledshift.Shift {
	t.Helper()
	s, found, err := h.repo.Get(context.Background(), id)
	if err != nil || !found {
		t.Fatalf("shift %q: found=%v err=%v", id, found, err)
	}
	return *s
}

func TestScheduledShiftConsumer_SchedulesAndReschedulesWithTheWindowOfTheEvent(t *testing.T) {
	h := newShiftHarness()
	h.handle(t,
		shiftWire(t, "e1", typeShiftScheduled, shiftAt, nightData("shift-1", 1)),
		shiftWire(t, "e2", typeShiftScheduled, shiftAt, scheduledData("shift-1", 2, "2026-12-21T23:00:00-03:00", "2026-12-22T07:00:00-03:00")),
	)
	s := h.shift(t, "shift-1")
	start, end, ok := s.Window()
	if !ok || s.Version() != 2 || !start.Equal(time.Date(2026, 12, 21, 23, 0, 0, 0, shiftZone)) || !end.Equal(time.Date(2026, 12, 22, 7, 0, 0, 0, shiftZone)) {
		t.Fatalf("shift = %+v window %v..%v, want the rescheduled v2 window", s, start, end)
	}
	if s.Site() != "WH1" || s.ShiftDate() != "2026-12-21" || s.Code() != "NIGHT" || !s.AsOf().Equal(shiftAt) {
		t.Fatalf("shift = %+v", s)
	}
	if !h.processed.Has(scheduledShiftName, "e2") {
		t.Fatal("the event id was not claimed under scheduled-shift-consumer")
	}
	if h.metrics.count("applied") != 2 {
		t.Fatalf("applied counter = %d, want 2", h.metrics.count("applied"))
	}
}

// The producer's three rules: the highest version wins whatever the order, a
// cancel that arrives first is a tombstone and refuses a lower schedule.
func TestScheduledShiftConsumer_OnlyAHigherVersionIsApplied(t *testing.T) {
	h := newShiftHarness()
	h.handle(t,
		shiftWire(t, "e2", typeShiftScheduled, shiftAt, scheduledData("shift-1", 2, "2026-12-21T23:00:00-03:00", "2026-12-22T07:00:00-03:00")),
		shiftWire(t, "e1", typeShiftScheduled, shiftAt, nightData("shift-1", 1)),                                                               // late, lower
		shiftWire(t, "e5", typeShiftScheduled, shiftAt, scheduledData("shift-1", 2, "2026-12-21T20:00:00-03:00", "2026-12-22T04:00:00-03:00")), // equal, other id
	)
	s := h.shift(t, "shift-1")
	start, _, _ := s.Window()
	if s.Version() != 2 || !start.Equal(time.Date(2026, 12, 21, 23, 0, 0, 0, shiftZone)) {
		t.Fatalf("shift = %+v, want the v2 state untouched by the lower and equal versions", s)
	}
	if h.metrics.count("applied") != 1 || h.metrics.count("stale") != 2 {
		t.Fatalf("counters applied=%d stale=%d, want 1 and 2", h.metrics.count("applied"), h.metrics.count("stale"))
	}
	if !h.processed.Has(scheduledShiftName, "e5") {
		t.Fatal("a stale message must still be claimed")
	}
}

func TestScheduledShiftConsumer_CancelAfterScheduleReplacesIt(t *testing.T) {
	h := newShiftHarness()
	h.handle(t,
		shiftWire(t, "e1", typeShiftScheduled, shiftAt, nightData("shift-1", 2)),
		shiftWire(t, "e3", typeShiftCancelled, shiftAt, cancelledData("shift-1", 3)),
	)
	s := h.shift(t, "shift-1")
	if _, _, ok := s.Window(); !s.Cancelled() || ok || s.Version() != 3 || s.ReasonCode() != "SITE_CLOSED" {
		t.Fatalf("shift = %+v, want cancelled v3 with no window", s)
	}
	if h.metrics.count("applied") != 2 || h.metrics.count("tombstoned") != 0 {
		t.Fatalf("applied=%d tombstoned=%d, want 2 and 0 (the cancel found its schedule)", h.metrics.count("applied"), h.metrics.count("tombstoned"))
	}
}

func TestScheduledShiftConsumer_CancelFirstIsATombstoneThatRefusesALowerSchedule(t *testing.T) {
	h := newShiftHarness()
	h.handle(t,
		shiftWire(t, "e3", typeShiftCancelled, shiftAt, cancelledData("shift-1", 3)),
		shiftWire(t, "e1", typeShiftScheduled, shiftAt, nightData("shift-1", 1)),
		shiftWire(t, "e2", typeShiftScheduled, shiftAt, nightData("shift-1", 2)),
		shiftWire(t, "e4", typeShiftScheduled, shiftAt, nightData("shift-1", 3)),
	)
	if s := h.shift(t, "shift-1"); !s.Cancelled() || s.Version() != 3 || s.Site() != "WH1" || s.ShiftDate() != "2026-12-21" || s.Code() != "NIGHT" {
		t.Fatalf("shift = %+v, want the tombstone at v3 with the cancel's site, date and code", s)
	}
	if h.metrics.count("tombstoned") != 1 || h.metrics.count("stale") != 3 || h.metrics.count("applied") != 0 {
		t.Fatalf("tombstoned=%d stale=%d applied=%d, want 1, 3, 0", h.metrics.count("tombstoned"), h.metrics.count("stale"), h.metrics.count("applied"))
	}
}

func TestScheduledShiftConsumer_AScheduleAboveTheTombstoneSupersedesIt(t *testing.T) {
	h := newShiftHarness()
	h.handle(t,
		shiftWire(t, "e3", typeShiftCancelled, shiftAt, cancelledData("shift-1", 3)),
		shiftWire(t, "e4", typeShiftScheduled, shiftAt, nightData("shift-1", 4)),
	)
	if s := h.shift(t, "shift-1"); s.Cancelled() || s.Version() != 4 {
		t.Fatalf("shift = %+v, want the schedule at v4", s)
	}
}

func TestScheduledShiftConsumer_SameEventIDIsADuplicate(t *testing.T) {
	h := newShiftHarness()
	h.handle(t,
		shiftWire(t, "e1", typeShiftScheduled, shiftAt, nightData("shift-1", 1)),
		shiftWire(t, "e1", typeShiftScheduled, shiftAt, nightData("shift-1", 9)),
	)
	if h.shift(t, "shift-1").Version() != 1 || h.flaky.recordCalls() != 1 || h.metrics.count("duplicate") != 1 {
		t.Fatalf("version %d, %d Record calls, %d duplicates; want 1, 1, 1 (the replayed event id never reaches Record)",
			h.shift(t, "shift-1").Version(), h.flaky.recordCalls(), h.metrics.count("duplicate"))
	}
}

// Only the two shift types are consumed, matched on the FULL type string; the
// associate events share the topic.
func TestScheduledShiftConsumer_DispatchesOnTheFullTypeAndIgnoresTheRest(t *testing.T) {
	h := newShiftHarness()
	for name, typ := range map[string]string{
		"QualificationGranted (same topic)": typeQualificationGranted,
		"right suffix, wrong owner":         "com.warehouse.wms.someone-else.shift.ShiftScheduled",
		"wrong tier":                        "com.warehouse.wes.workforce-scheduling.shift.ShiftScheduled",
		"short name only":                   "ShiftScheduled",
		"versioned suffix":                  typeShiftScheduled + ".v2",
		"a cancel with a versioned suffix":  typeShiftCancelled + ".v2",
	} {
		if err := h.consumer.HandleMessage(context.Background(), shiftWire(t, "evt-"+name, typ, shiftAt, nightData("shift-1", 1))); err != nil {
			t.Errorf("%s: err = %v, want nil", name, err)
		}
	}
	if h.repo.Len() != 0 || h.uow.calls.Load() != 0 {
		t.Fatalf("an ignored type wrote %d shifts / opened %d units of work", h.repo.Len(), h.uow.calls.Load())
	}
}

// Anything a retry cannot fix is poison: dead-lettered, never retried, never
// applied, validated before the transaction opens, and counted as poison.
func TestScheduledShiftConsumer_UnusableMessagesArePoisonAndNeverTouchTheDatabase(t *testing.T) {
	h := newShiftHarness()
	with := func(mutate func(map[string]any)) map[string]any {
		d := nightData("shift-1", 1)
		mutate(d)
		return d
	}
	cancelWith := func(mutate func(map[string]any)) map[string]any {
		d := cancelledData("shift-1", 3)
		mutate(d)
		return d
	}
	w := func(name, typ string, at time.Time, data map[string]any) []byte {
		return shiftWire(t, "e-"+name, typ, at, data)
	}
	cases := map[string][]byte{
		"not json":                  []byte("this is not json"),
		"empty":                     nil,
		"json but not an event":     []byte(`{"hello":"world"}`),
		"no scheduled_shift_id":     w("a", typeShiftScheduled, shiftAt, with(func(d map[string]any) { delete(d, "scheduled_shift_id") })),
		"no site":                   w("b", typeShiftScheduled, shiftAt, with(func(d map[string]any) { delete(d, "site") })),
		"no shift_code":             w("c", typeShiftScheduled, shiftAt, with(func(d map[string]any) { delete(d, "shift_code") })),
		"no shift_date":             w("d", typeShiftScheduled, shiftAt, with(func(d map[string]any) { delete(d, "shift_date") })),
		"shift_date is not a date":  w("e", typeShiftScheduled, shiftAt, with(func(d map[string]any) { d["shift_date"] = "21/12/2026" })),
		"no starts_at":              w("f", typeShiftScheduled, shiftAt, with(func(d map[string]any) { delete(d, "starts_at") })),
		"no ends_at":                w("g", typeShiftScheduled, shiftAt, with(func(d map[string]any) { delete(d, "ends_at") })),
		"starts_at is not RFC 3339": w("h", typeShiftScheduled, shiftAt, with(func(d map[string]any) { d["starts_at"] = "2026-12-21 22:00" })),
		"ends_at is not RFC 3339":   w("i", typeShiftScheduled, shiftAt, with(func(d map[string]any) { d["ends_at"] = "tomorrow" })),
		"ends before it starts":     w("j", typeShiftScheduled, shiftAt, with(func(d map[string]any) { d["ends_at"] = "2026-12-21T21:00:00-03:00" })),
		"version zero":              w("k", typeShiftScheduled, shiftAt, with(func(d map[string]any) { d["version"] = 0 })),
		"no version":                w("l", typeShiftScheduled, shiftAt, with(func(d map[string]any) { delete(d, "version") })),
		"version is a string":       w("m", typeShiftScheduled, shiftAt, with(func(d map[string]any) { d["version"] = "2" })),
		"fractional version":        w("n", typeShiftScheduled, shiftAt, with(func(d map[string]any) { d["version"] = 1.5 })),
		"no event time":             w("o", typeShiftScheduled, time.Time{}, nightData("shift-1", 1)),
		"data is not an object":     w("p", typeShiftScheduled, shiftAt, map[string]any{"scheduled_shift_id": []string{"x"}}),
		"cancel: no id":             w("q", typeShiftCancelled, shiftAt, cancelWith(func(d map[string]any) { delete(d, "scheduled_shift_id") })),
		"cancel: no site":           w("r", typeShiftCancelled, shiftAt, cancelWith(func(d map[string]any) { delete(d, "site") })),
		"cancel: no shift_code":     w("s", typeShiftCancelled, shiftAt, cancelWith(func(d map[string]any) { delete(d, "shift_code") })),
		"cancel: no shift_date":     w("t", typeShiftCancelled, shiftAt, cancelWith(func(d map[string]any) { delete(d, "shift_date") })),
		"cancel: no version":        w("u", typeShiftCancelled, shiftAt, cancelWith(func(d map[string]any) { delete(d, "version") })),
		"cancel: no event time":     w("v", typeShiftCancelled, time.Time{}, cancelledData("shift-1", 3)),
	}
	for name, msg := range cases {
		err := h.consumer.HandleMessage(context.Background(), msg)
		if err == nil || !kafkaconsumer.IsPoisonForTest(err) {
			t.Errorf("%s: err = %v, want a poison error (dead-letter, never retry)", name, err)
		}
	}
	if h.repo.Len() != 0 || h.uow.calls.Load() != 0 {
		t.Fatalf("poison touched the copy: %d shifts, %d units of work (validation must run before the transaction)", h.repo.Len(), h.uow.calls.Load())
	}
	if got := h.metrics.count("poison"); got != len(cases) {
		t.Fatalf("poison counter = %d, want %d", got, len(cases))
	}
}

// A cancel does not need the window the schedule carries: it carries none.
func TestScheduledShiftConsumer_ACancelNeverNeedsAWindow(t *testing.T) {
	h := newShiftHarness()
	h.handle(t, shiftWire(t, "e3", typeShiftCancelled, shiftAt, cancelledData("shift-1", 3)))
	if h.metrics.count("poison") != 0 || !h.shift(t, "shift-1").Cancelled() {
		t.Fatal("a cancel without starts_at and ends_at must be applied")
	}
}

func TestScheduledShiftConsumer_TransientFailureLeavesNothingAndRetrySucceeds(t *testing.T) {
	h := newShiftHarness()
	ctx := context.Background()
	msg := shiftWire(t, "e1", typeShiftScheduled, shiftAt, nightData("shift-1", 1))

	h.flaky.failures = 1
	err := h.consumer.HandleMessage(ctx, msg)
	if !errors.Is(err, errInjected) || kafkaconsumer.IsPoisonForTest(err) {
		t.Fatalf("err = %v, want the injected infrastructure error (so the loop retries, not dead-letters)", err)
	}
	if h.repo.Len() != 0 || h.processed.Has(scheduledShiftName, "e1") {
		t.Fatal("a failed handling left a shift or a claim behind")
	}
	if err := h.consumer.HandleMessage(ctx, msg); err != nil {
		t.Fatalf("retry: %v", err)
	}
	if _, found, _ := h.repo.Get(ctx, "shift-1"); !found || !h.processed.Has(scheduledShiftName, "e1") {
		t.Fatal("the retried message never landed")
	}
}

func TestScheduledShiftConsumer_RunCommitsAfterSuccessAndDeadLettersPoisonWithoutRetry(t *testing.T) {
	h := newShiftHarness()
	dlq := &fakeDLQWriter{}
	h.consumer.DLQ, h.consumer.DLQTopic = dlq, "warehouse.workforce-scheduling.events.dlq"
	poison := shiftWire(t, "e-bad", typeShiftScheduled, shiftAt, scheduledData("shift-bad", 1, "not a time", "2026-12-22T06:00:00-03:00"))
	reader := newFakeReader(
		shiftWire(t, "e1", typeShiftScheduled, shiftAt, nightData("shift-1", 1)),
		poison,
		shiftWire(t, "e2", typeShiftCancelled, shiftAt, cancelledData("shift-2", 2)),
	)
	h.consumer.Reader = reader
	h.flaky.failures = 1 // the first message fails once, then succeeds

	if err := runUntilCommits(t, reader, 3, h.consumer.Run); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	want := []string{"fetch:0", "commit:0", "fetch:1", "commit:1", "fetch:2", "commit:2"}
	got := reader.log()
	if len(got) != len(want) {
		t.Fatalf("reader events = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("reader events = %v, want %v", got, want)
		}
	}
	published := dlq.published()
	if len(published) != 1 || string(published[0].Value) != string(poison) || published[0].Topic != "warehouse.workforce-scheduling.events.dlq" {
		t.Fatalf("DLQ = %+v, want exactly the unusable message on the .dlq topic", published)
	}
	if h.repo.Len() != 2 {
		t.Fatalf("copy holds %d shifts: the messages around the poison one must still be applied", h.repo.Len())
	}
}

func TestNewScheduledShiftConsumer_ReadsTheIntegrationTopicWithItsDLQ(t *testing.T) {
	c := kafkaconsumer.NewScheduledShiftConsumer([]string{"127.0.0.1:1"}, "g-scheduled-shifts", &usecases.RecordScheduledShift{}, nil, nil)
	defer func() { _ = c.Close() }()
	if kafkaconsumer.WorkforceSchedulingTopic != "warehouse.workforce-scheduling.events" {
		t.Fatalf("topic = %s, want workforce-scheduling's INTEGRATION topic", kafkaconsumer.WorkforceSchedulingTopic)
	}
	if c.DLQTopic != "warehouse.workforce-scheduling.events.dlq" || c.DLQ == nil || c.Logger == nil {
		t.Fatalf("consumer = %+v, want the .dlq writer and a logger", c)
	}
}

// A consumer with no Metrics port is a no-op counter, not a panic.
func TestScheduledShiftConsumer_NilMetricsIsANoOp(t *testing.T) {
	h := newShiftHarness()
	h.consumer.Metrics = nil
	h.handle(t, shiftWire(t, "e1", typeShiftScheduled, shiftAt, nightData("shift-1", 1)))
	var _ ports.ScheduledShiftMetrics = (*countingShiftMetrics)(nil)
	if h.repo.Len() != 1 {
		t.Fatal("the message was not applied")
	}
}
