//go:build integration

package kafka_test

// Real Kafka and real Postgres, both from testcontainers (the module is
// blank-imported so internal/architecture/fitness_test.go's
// TestKafkaIntegrationTestsUseTestcontainers scan sees it).

import (
	"context"
	"sync"
	"testing"
	"time"

	kafkago "github.com/segmentio/kafka-go"
	_ "github.com/testcontainers/testcontainers-go/modules/kafka"

	kafkaconsumer "github.com/claudioed/warehouse-planning/internal/adapters/inbound/kafka"
	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/postgres"
	"github.com/claudioed/warehouse-planning/internal/application/usecases"
)

// signalShiftMetrics counts the outcomes like countingShiftMetrics and wakes a
// waiter on every message, so a test waits on the consumer's own signal (a
// handled message) and never sleeps for "the loop started".
type signalShiftMetrics struct {
	countingShiftMetrics
	handled chan struct{}
	once    sync.Once
}

func (m *signalShiftMetrics) ScheduledShiftMessage(ctx context.Context, outcome string) {
	m.countingShiftMetrics.ScheduledShiftMessage(ctx, outcome)
	m.once.Do(func() {})
	select {
	case m.handled <- struct{}{}:
	default: // a waiter that is not there yet re-reads the counters when it arrives
	}
}

func (m *signalShiftMetrics) total() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, c := range m.seen {
		n += c
	}
	return n
}

// waitForMessages blocks until the consumer handled n messages, failing after
// the deadline.
func (m *signalShiftMetrics) waitForMessages(t *testing.T, n int) {
	t.Helper()
	deadline := time.After(60 * time.Second)
	for m.total() < n {
		select {
		case <-m.handled:
		case <-time.After(250 * time.Millisecond): // re-check: a wake-up can be dropped when the buffer is full
		case <-deadline:
			t.Fatalf("the consumer handled %d messages, want %d (outcomes %v)", m.total(), n, m.seen)
		}
	}
}

// The producer's OWN golden events (from the pinned AsyncAPI) on a REAL Kafka
// topic land in the REAL Postgres copy (docs/adr/0029): the reschedule arrives
// before the schedule it supersedes, the same event id is redelivered, an
// associate event shares the topic, an unusable message goes to the real .dlq
// topic and the cancel arrives last and wins.
func TestScheduledShiftConsumer_Integration_RealKafkaAndPostgres(t *testing.T) {
	brokers := startKafkaBroker(t)
	topic := uniqueTopic(kafkaconsumer.WorkforceSchedulingTopic)
	createTopic(t, brokers, topic)
	createTopic(t, brokers, topic+kafkaconsumer.DLQSuffix)
	fx := startPgFixture(t)
	repo := postgres.NewScheduledShiftRepo(fx.pool)
	metrics := &signalShiftMetrics{handled: make(chan struct{}, 64)}

	c := &kafkaconsumer.ScheduledShiftConsumer{
		Reader:   kafkago.NewReader(kafkago.ReaderConfig{Brokers: brokers, Topic: topic, GroupID: uniqueGroupID("scheduled-shifts")}),
		Record:   &usecases.RecordScheduledShift{UoW: fx.uow, ProcessedEvents: fx.processed, Shifts: repo},
		Logger:   testLogger(),
		Retry:    itestRetry,
		Metrics:  metrics,
		DLQ:      kafkaconsumer.NewDomainDLQWriterForTest(brokers),
		DLQTopic: topic + kafkaconsumer.DLQSuffix,
	}
	t.Cleanup(func() { _ = c.Close() })
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = c.Run(ctx) }()

	golden := kafkaconsumer.GoldenWorkforceSchedulingForTest(t, "ShiftScheduled", "ShiftCancelled", "QualificationGranted")
	key := []byte("0194f3c2-7b1a-7c3e-8a5d-1234567890ab")
	wire := func(v []byte) kafkago.Message { return kafkago.Message{Key: key, Value: v} }
	poison := []byte(`{"specversion":"1.0","id":"itest-poison","source":"/warehouse/workforce-scheduling","type":"com.warehouse.wms.workforce-scheduling.shift.ShiftScheduled","subject":"x","time":"2026-12-01T12:00:00Z","datacontenttype":"application/json","data":{"scheduled_shift_id":"x"}}`)
	publishMessages(t, brokers, topic,
		wire(golden["ShiftScheduled/rescheduled"]),
		wire(golden["ShiftScheduled/scheduled"]),   // late and lower
		wire(golden["ShiftScheduled/rescheduled"]), // redelivery: same event id
		wire(golden["QualificationGranted/granted"]),
		wire(poison),
		wire(golden["ShiftCancelled/cancelled"]),
	)

	// Five messages reach the use case or the poison counter: the qualification
	// event is ignored before any outcome is counted.
	metrics.waitForMessages(t, 5)
	if dead := readDeadLetters(t, brokers, topic+kafkaconsumer.DLQSuffix, 1); len(dead) != 1 || string(dead[0].Value) != string(poison) {
		t.Fatalf("dead letters = %d, want the unusable message", len(dead))
	}
	for outcome, want := range map[string]int{"applied": 2, "stale": 1, "duplicate": 1, "poison": 1} {
		if got := metrics.count(outcome); got != want {
			t.Errorf("outcome %s = %d, want %d (%v)", outcome, got, want, metrics.seen)
		}
	}
	s, found, err := repo.Get(context.Background(), "0194f3c2-7b1a-7c3e-8a5d-1234567890ab")
	if err != nil || !found || !s.Cancelled() || s.Version() != 3 || s.Site() != "WH1" {
		t.Fatalf("copy = %+v %v %v, want the cancel at v3", s, found, err)
	}
	if n := fx.count(t, "SELECT count(*) FROM scheduled_shifts"); n != 1 {
		t.Fatalf("the copy holds %d rows, want 1 (one per shift id)", n)
	}
	if n := fx.count(t, "SELECT count(*) FROM processed_events WHERE consumer = 'scheduled-shift-consumer'"); n != 3 {
		t.Fatalf("claims = %d, want one per event id that reached the use case (3)", n)
	}
}
