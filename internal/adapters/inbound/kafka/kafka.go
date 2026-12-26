// Package kafka holds this service's INBOUND Kafka consumers (Phase 3):
// LaborCapacityConsumer (workforce-management's ShiftPlanCommitted) and
// StorageCapacityConsumer (facility-layout's
// LocationSlotRegistered/LocationSlotDecommissioned). Both decode
// CloudEvents 1.0 only via internal/adapters/kafka/cloudevents and dispatch
// on the FULL `type` string. LaborCapacityConsumer calls the EXISTING
// usecases.RegisterProcessCapacityConstraint to upsert a ProcessCapacity
// constraint (it does not duplicate that aggregate logic).
// StorageCapacityConsumer does NOT: since ADR 0002 it only maintains the
// storage tally (ports.StorageTallyRepository), which feeds the read-side
// storage capacity and station standards. See
// docs/adr/0001-warehouse-planning-bounded-context.md's Addendum and
// .claude/rules/integration-events.md for the confirmed upstream
// contracts.
//
// Delivery guarantee: AT-LEAST-ONCE with an ATOMIC effect. Each message is
// handled inside ONE ports.UnitOfWork (processed-event claim + every
// side effect commit or roll back together) and its offset is committed
// only AFTER HandleMessage returned nil. HandleMessage returns a non-nil
// error ONLY for transient/infrastructure failures; the run loop then
// retries the SAME message with capped exponential backoff and never
// commits past it. Deterministic problems (not CloudEvents, unknown type,
// malformed payload, missing fields, domain validation failure) return nil.
package kafka

import (
	"context"
	"log/slog"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/claudioed/warehouse-planning/internal/adapters/kafka/kafkaspan"
)

// Reader is the subset of *kafkago.Reader a consumer needs, so unit tests
// never need a live broker. FetchMessage/CommitMessages (not ReadMessage)
// because ReadMessage with a GroupID auto-commits the offset the moment it
// returns, i.e. before the message has been handled -- a failed handling
// would then never be redelivered. Offsets are committed explicitly, after
// success only.
type Reader interface {
	FetchMessage(ctx context.Context) (kafkago.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafkago.Message) error
	Close() error
}

// readerConfig builds a kafka-go reader configuration shared by both
// consumers. GroupID always comes from the caller (an env var at the
// composition root -- never a literal here), satisfying
// internal/architecture/fitness_test.go's
// TestKafkaConsumerGroupNeverHardcodedInline.
//
// CommitInterval is deliberately left UNSET: with a GroupID kafka-go then
// commits synchronously inside CommitMessages, which the run loop calls
// only after a message was handled successfully. Setting it would
// batch/async the commit and reintroduce a window where an offset moves
// without the work being durable.
//
// kafkago.NewReader itself does not dial the broker synchronously -- the
// real TCP connection is only established the first time FetchMessage
// runs inside the consumer's own background goroutine (see cmd/api's
// composition root), so constructing a Reader here never blocks process
// startup on Kafka being reachable.
func readerConfig(brokers []string, topic, groupID string) kafkago.ReaderConfig {
	return kafkago.ReaderConfig{
		Brokers: brokers,
		Topic:   topic,
		GroupID: groupID,
	}
}

func defaultLogger(logger *slog.Logger) *slog.Logger {
	if logger == nil {
		return slog.Default()
	}
	return logger
}

// RetryPolicy is the capped exponential backoff the run loop applies while
// the SAME message keeps failing with a transient error. Zero fields fall
// back to DefaultRetryInitial / DefaultRetryMax.
type RetryPolicy struct {
	Initial time.Duration
	Max     time.Duration
}

// Default backoff: 200ms, 400ms, 800ms ... capped at 5s.
const (
	DefaultRetryInitial = 200 * time.Millisecond
	DefaultRetryMax     = 5 * time.Second
)

func (p RetryPolicy) withDefaults() RetryPolicy {
	if p.Initial <= 0 {
		p.Initial = DefaultRetryInitial
	}
	if p.Max <= 0 {
		p.Max = DefaultRetryMax
	}
	return p
}

// next doubles d, capped at p.Max.
func (p RetryPolicy) next(d time.Duration) time.Duration {
	d *= 2
	if d > p.Max {
		return p.Max
	}
	return d
}

// sleepFunc waits d or until ctx is done (returning ctx.Err()). A field so
// tests can record the backoff sequence without really sleeping.
type sleepFunc func(ctx context.Context, d time.Duration) error

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// consumeLoop is the at-least-once run loop shared by both consumers.
type consumeLoop struct {
	reader Reader
	// handle applies one message; non-nil means transient failure => retry.
	handle func(ctx context.Context, msg kafkago.Message) error
	logger *slog.Logger
	name   string
	retry  RetryPolicy
	sleep  sleepFunc

	// maxAttempts and deadLetter bound the handling retry: once handle
	// has failed maxAttempts times for the SAME message, deadLetter is
	// called instead of retrying handle again (see deadletter.go). The
	// zero value (maxAttempts<=0 or deadLetter nil) preserves this
	// loop's original behaviour: retry handle forever, exactly as
	// AnalyticsConsumer still does today.
	maxAttempts int
	deadLetter  func(ctx context.Context, msg kafkago.Message, cause error) error
}

// run fetches one message at a time and does not fetch the next until the
// current one was handled successfully AND its offset committed. It
// returns only when ctx is cancelled or FetchMessage itself fails.
func (l *consumeLoop) run(ctx context.Context) error {
	policy := l.retry.withDefaults()
	sleep := l.sleep
	if sleep == nil {
		sleep = sleepCtx
	}
	for {
		msg, err := l.reader.FetchMessage(ctx)
		if err != nil {
			return err
		}
		if err := l.process(ctx, policy, sleep, msg); err != nil {
			return err
		}
	}
}

// process handles and commits one message inside its consumer span.
func (l *consumeLoop) process(ctx context.Context, policy RetryPolicy, sleep sleepFunc, msg kafkago.Message) error {
	ctx, end := kafkaspan.Consume(ctx, msg)
	defer end()
	if err := l.handleWithDeadLetter(ctx, policy, sleep, msg); err != nil {
		return err
	}
	// Commit ONLY now. A commit that fails is retried too: the work is
	// already durable, and if the process dies first the redelivery is
	// skipped by the processed-event claim.
	return l.retryUntilOK(ctx, policy, sleep, "offset commit", msg, func() error {
		return l.reader.CommitMessages(ctx, msg)
	})
}

// handleWithDeadLetter retries l.handle on msg with capped backoff,
// exactly like retryUntilOK, UNLESS l.maxAttempts/l.deadLetter are set:
// then, once l.maxAttempts handling attempts have all failed, it
// publishes msg to the dead letter sink instead of retrying handle
// again. The dead-letter PUBLISH itself is retried forever (via
// retryUntilOK) -- a message that could not even be dead-lettered must
// never be silently dropped by committing past it anyway.
func (l *consumeLoop) handleWithDeadLetter(ctx context.Context, p RetryPolicy, sleep sleepFunc, msg kafkago.Message) error {
	if l.maxAttempts <= 0 || l.deadLetter == nil {
		return l.retryUntilOK(ctx, p, sleep, "handling", msg, func() error { return l.skipPoison(ctx, msg) })
	}

	delay := p.Initial
	for attempt := 1; attempt <= l.maxAttempts; attempt++ {
		err := l.handle(ctx, msg)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		kafkaspan.Fail(ctx, describeErr(err))
		if isPoison(err) {
			// Deterministic: retrying can never succeed, so the message goes
			// to the dead-letter topic at once (docs/adr/0017 decision 13).
			l.logger.WarnContext(ctx, l.name+" message is unusable; dead-lettering it without retrying",
				"error", describeErr(err), "partition", msg.Partition, "offset", msg.Offset)
			return l.retryUntilOK(ctx, p, sleep, "dead-letter publish", msg, func() error {
				return l.deadLetter(ctx, msg, err)
			})
		}
		if attempt == l.maxAttempts {
			l.logger.ErrorContext(ctx, l.name+" handling failed after the maximum attempts; dead-lettering the message",
				"error", describeErr(err), "partition", msg.Partition, "offset", msg.Offset, "attempts", attempt)
			return l.retryUntilOK(ctx, p, sleep, "dead-letter publish", msg, func() error {
				return l.deadLetter(ctx, msg, err)
			})
		}
		l.logger.ErrorContext(ctx, l.name+" handling failed; retrying the same message",
			"error", describeErr(err), "partition", msg.Partition, "offset", msg.Offset,
			"attempt", attempt, "max_attempts", l.maxAttempts, "retry_in", delay)
		if serr := sleep(ctx, delay); serr != nil {
			return serr
		}
		delay = p.next(delay)
	}
	return nil // unreachable: the loop above always returns
}

// skipPoison is the handling path of a loop with no dead-letter sink: a
// poison error is logged and skipped (the loop commits past it), never retried
// forever.
func (l *consumeLoop) skipPoison(ctx context.Context, msg kafkago.Message) error {
	err := l.handle(ctx, msg)
	if err != nil && isPoison(err) {
		kafkaspan.Fail(ctx, describeErr(err))
		l.logger.WarnContext(ctx, l.name+" skipping an unusable message (no dead-letter sink wired)",
			"error", describeErr(err), "partition", msg.Partition, "offset", msg.Offset)
		return nil
	}
	return err
}

// retryUntilOK runs op until it returns nil, sleeping with capped
// exponential backoff between attempts. It gives up (returning ctx.Err())
// only when ctx is cancelled. It NEVER skips: a message that cannot be
// handled blocks its partition (and is logged at ERROR every attempt)
// rather than being dropped, because a drop is silent data loss.
func (l *consumeLoop) retryUntilOK(ctx context.Context, p RetryPolicy, sleep sleepFunc, what string, msg kafkago.Message, op func() error) error {
	delay := p.Initial
	for attempt := 1; ; attempt++ {
		err := op()
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		kafkaspan.Fail(ctx, describeErr(err))
		l.logger.ErrorContext(ctx, l.name+" "+what+" failed; retrying the same message",
			"error", describeErr(err), "partition", msg.Partition, "offset", msg.Offset,
			"attempt", attempt, "retry_in", delay)
		if err := sleep(ctx, delay); err != nil {
			return err
		}
		delay = p.next(delay)
	}
}
