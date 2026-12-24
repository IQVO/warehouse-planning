package kafka

import (
	"context"
	"testing"

	kafkago "github.com/segmentio/kafka-go"
)

// Test-only access for the external kafka_test package: the integration
// test drives the PRODUCTION dead-letter writer and publish path against a
// real broker (a fake DeadLetterWriter can not catch a writer/message
// configuration that kafka-go rejects).

// NewDomainDLQWriterForTest returns the writer the domain consumers use.
func NewDomainDLQWriterForTest(brokers []string) DeadLetterWriter { return newDomainDLQWriter(brokers) }

// PublishDeadLetterForTest is publishDeadLetter.
func PublishDeadLetterForTest(ctx context.Context, w DeadLetterWriter, dlqTopic string, msg kafkago.Message, cause error) error {
	return publishDeadLetter(ctx, w, dlqTopic, msg, cause)
}

// IsPoisonForTest reports whether err is the deterministic-failure marker a
// consumer's HandleMessage returns for a message that must be dead-lettered
// at once (docs/adr/0017 decision 13).
func IsPoisonForTest(err error) bool { return isPoison(err) }

// GoldenWorkforceSchedulingForTest returns, by "<Message>/<example name>", the
// wire bytes of every example workforce-scheduling's PINNED AsyncAPI carries
// for the given messages: the golden CloudEvents the integration tests publish
// to a real broker.
func GoldenWorkforceSchedulingForTest(t *testing.T, messages ...string) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	for _, m := range messages {
		for _, ex := range loadPinnedAsyncAPI(t, pinnedSchedulingSpec).goldenMessage(t, m).Examples {
			out[m+"/"+ex.Name] = goldenJSON(t, ex.Payload)
		}
	}
	return out
}
