package kafka

import (
	"context"
	"errors"
	"log/slog"

	kafkago "github.com/segmentio/kafka-go"
)

// snapshotConsumer is the shared loop of the two shift projection consumers
// (docs/adr/0031): act on one CloudEvents type, dead-letter an unusable
// message at once, retry a transient failure.
type snapshotConsumer struct {
	Reader Reader
	Logger *slog.Logger
	Retry  RetryPolicy

	DLQ      DeadLetterWriter
	DLQTopic string

	sleep sleepFunc // test hook; nil => real, ctx-cancellable sleep
}

func newSnapshotConsumer(brokers []string, topic, groupID string, logger *slog.Logger) snapshotConsumer {
	return snapshotConsumer{
		Reader:   kafkago.NewReader(readerConfig(brokers, topic, groupID)),
		Logger:   defaultLogger(logger),
		DLQ:      newDomainDLQWriter(brokers),
		DLQTopic: topic + DLQSuffix,
	}
}

func (c *snapshotConsumer) run(ctx context.Context, name string, handle func(context.Context, []byte) error) error {
	loop := consumeLoop{
		reader: c.Reader,
		handle: func(ctx context.Context, msg kafkago.Message) error { return handle(ctx, msg.Value) },
		logger: defaultLogger(c.Logger),
		name:   name,
		retry:  c.Retry,
		sleep:  c.sleep,
	}
	if c.DLQ != nil {
		loop.maxAttempts = domainMaxHandlerAttempts
		loop.deadLetter = func(ctx context.Context, msg kafkago.Message, cause error) error {
			return publishDeadLetter(ctx, c.DLQ, c.DLQTopic, msg, cause)
		}
	}
	return loop.run(ctx)
}

// Close releases the underlying Kafka reader and dead-letter writer.
func (c *snapshotConsumer) Close() error {
	err := c.Reader.Close()
	if c.DLQ != nil {
		err = errors.Join(err, c.DLQ.Close())
	}
	return err
}
