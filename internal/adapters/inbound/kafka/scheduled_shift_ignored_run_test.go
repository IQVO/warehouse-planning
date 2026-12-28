package kafka_test

import (
	"context"
	"errors"
	"sort"
	"strconv"
	"testing"

	kafkaconsumer "github.com/claudioed/warehouse-planning/internal/adapters/inbound/kafka"
)

// The workforce-scheduling types this service deliberately does not consume go
// through the REAL ScheduledShiftConsumer.Run with the producer's own pinned
// examples: each offset is committed once, nothing is stored, no unit of work
// opens, nothing is counted or dead-lettered.
func TestScheduledShiftConsumer_RunCommitsTheIgnoredPinnedExamplesWithoutStoringOrDeadLettering(t *testing.T) {
	golden := kafkaconsumer.GoldenWorkforceSchedulingForTest(t, "CoverageEvaluated", "WorkRulePolicyChanged")
	names := make([]string, 0, len(golden))
	for name := range golden {
		names = append(names, name)
	}
	sort.Strings(names)
	if len(names) < 5 {
		t.Fatalf("pinned examples = %v, want at least the coverage ones and the three work rule ones", names)
	}
	values := make([][]byte, 0, len(names))
	for _, name := range names {
		values = append(values, golden[name])
	}

	h := newShiftHarness()
	dlq := &fakeDLQWriter{}
	h.consumer.DLQ, h.consumer.DLQTopic = dlq, "warehouse.workforce-scheduling.events.dlq"
	reader := newFakeReader(values...)
	h.consumer.Reader = reader

	if err := runUntilCommits(t, reader, len(values), h.consumer.Run); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run = %v, want context.Canceled", err)
	}
	var want []string
	for i := range values {
		want = append(want, "fetch:"+strconv.Itoa(i), "commit:"+strconv.Itoa(i))
	}
	got := reader.log()
	if len(got) != len(want) {
		t.Fatalf("reader events = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("reader events = %v, want %v", got, want)
		}
	}
	if n := len(dlq.published()); n != 0 {
		t.Errorf("%d messages dead-lettered, want none for %v", n, names)
	}
	if h.repo.Len() != 0 || h.uow.calls.Load() != 0 {
		t.Errorf("stored %d shifts / opened %d units of work, want none", h.repo.Len(), h.uow.calls.Load())
	}
	if h.metrics.count("poison") != 0 || h.metrics.count("applied") != 0 {
		t.Errorf("an ignored type was counted: %v", h.metrics.seen)
	}
}
