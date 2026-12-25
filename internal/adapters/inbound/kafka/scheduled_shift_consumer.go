package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	kafkago "github.com/segmentio/kafka-go"

	"github.com/claudioed/warehouse-planning/internal/adapters/kafka/cloudevents"
	"github.com/claudioed/warehouse-planning/internal/adapters/kafka/kafkaspan"
	"github.com/claudioed/warehouse-planning/internal/application/ports"
	"github.com/claudioed/warehouse-planning/internal/application/usecases"
	"github.com/claudioed/warehouse-planning/internal/domain/scheduledshift"
)

// WorkforceSchedulingTopic is workforce-scheduling's INTEGRATION topic. This
// service knows nothing else about that context beyond this topic name and the
// CloudEvents type/payload shape below, pinned by docs/adr/0029 from
// workforce-scheduling's ADR 0005 and ADR 0009 and documented in
// apis/asyncapi.yaml. The producer's analytics topic is never read.
const WorkforceSchedulingTopic = "warehouse.workforce-scheduling.events"

// workforce-scheduling's `type` strings for the shift events. They are the ONLY
// types this consumer acts on; the full string is matched, never a suffix.
// Every other type on the topic (the associate.Qualification* events, and any
// later or `.v2` type) is acknowledged and ignored.
const (
	typeShiftScheduled = "com.warehouse.wms.workforce-scheduling.shift.ShiftScheduled"
	typeShiftCancelled = "com.warehouse.wms.workforce-scheduling.shift.ShiftCancelled"
)

// scheduledShiftConsumerName namespaces this consumer's rows in
// ports.ProcessedEventRepository.
const scheduledShiftConsumerName = "scheduled-shift-consumer"

// shiftEventData mirrors (the subset of) workforce-scheduling's ShiftScheduled
// and ShiftCancelled `data` this service reads -- hand-mirrored, never imported
// from that service's Go types. The breaks, the pattern version and the cancel's
// reason code are not needed by a labour plan's window; the reason code is kept
// on the tombstone.
type shiftEventData struct {
	ScheduledShiftID string `json:"scheduled_shift_id"`
	Site             string `json:"site"`
	ShiftDate        string `json:"shift_date"`
	ShiftCode        string `json:"shift_code"`
	StartsAt         string `json:"starts_at"`
	EndsAt           string `json:"ends_at"`
	ReasonCode       string `json:"reason_code"`
	Version          int64  `json:"version"`
}

// ScheduledShiftConsumer maintains the local copy of workforce-scheduling's
// scheduled shifts (docs/adr/0029): one record per scheduled shift id, replaced
// only by a HIGHER version, a cancel that arrives first kept as a tombstone.
//
// Delivery is at-least-once with an atomic effect: the processed-event claim
// and the shift write are ONE unit of work (usecases.RecordScheduledShift) and
// the offset is committed only after HandleMessage returned nil (or the message
// was dead-lettered). A consumer that applies a sibling's events raises no event
// of its own (no loop). cmd/mcp and cmd/a2a never start this consumer.
type ScheduledShiftConsumer struct {
	Reader Reader
	Record *usecases.RecordScheduledShift
	Logger *slog.Logger
	Retry  RetryPolicy

	// Metrics counts the messages by outcome (applied, duplicate, stale,
	// tombstoned, poison). Nil is a no-op.
	Metrics ports.ScheduledShiftMetrics

	// DLQ is this consumer's dead-letter writer (topic
	// WorkforceSchedulingTopic + DLQSuffix). A deterministic failure is
	// published there at once; a transient failure is retried
	// domainMaxHandlerAttempts times first.
	DLQ      DeadLetterWriter
	DLQTopic string

	sleep sleepFunc // test hook; nil => real, ctx-cancellable sleep
}

// NewScheduledShiftConsumer constructs a ScheduledShiftConsumer reading
// WorkforceSchedulingTopic from brokers under groupID (an env-configured value
// supplied by the composition root -- never a literal, see
// TestKafkaConsumerGroupNeverHardcodedInline). A group without a committed
// offset starts from the earliest retained message, so a fresh deployment
// rebuilds the copy from history.
func NewScheduledShiftConsumer(
	brokers []string,
	groupID string,
	record *usecases.RecordScheduledShift,
	metrics ports.ScheduledShiftMetrics,
	logger *slog.Logger,
) *ScheduledShiftConsumer {
	return &ScheduledShiftConsumer{
		Reader:   kafkago.NewReader(readerConfig(brokers, WorkforceSchedulingTopic, groupID)),
		Record:   record,
		Logger:   defaultLogger(logger),
		Metrics:  metrics,
		DLQ:      newDomainDLQWriter(brokers),
		DLQTopic: WorkforceSchedulingTopic + DLQSuffix,
	}
}

// Run consumes WorkforceSchedulingTopic until ctx is cancelled or the reader
// fails, with the same at-least-once loop as the other consumers: commit only
// after success, retry the SAME message with capped backoff on a transient
// error up to domainMaxHandlerAttempts times, and dead-letter a deterministic
// failure at once.
func (c *ScheduledShiftConsumer) Run(ctx context.Context) error {
	loop := consumeLoop{
		reader: c.Reader,
		handle: func(ctx context.Context, msg kafkago.Message) error { return c.HandleMessage(ctx, msg.Value) },
		logger: defaultLogger(c.Logger),
		name:   "scheduled shift consumer",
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

// HandleMessage decodes one CloudEvents 1.0 message and, if it is a
// ShiftScheduled or a ShiftCancelled with a usable payload, applies it to the
// local copy when its version is higher than the stored one.
//
// It returns nil for an unrecognized `type` (the associate events share the
// topic), for a duplicate event id and for an equal or lower version. It
// returns an error wrapping errPoison for a DETERMINISTIC failure -- not
// CloudEvents 1.0, a malformed payload, a missing scheduled_shift_id, site,
// shift_code or event time, a shift_date that is not a date, a version below 1,
// an instant that is not RFC 3339, a window that does not end after it starts
// -- which the run loop dead-letters without retrying (the message is never
// applied). Any other error is a transient infrastructure failure, after the
// unit of work rolled back (nothing written, claim not recorded), so the same
// message is retried.
func (c *ScheduledShiftConsumer) HandleMessage(ctx context.Context, value []byte) error {
	e, err := cloudevents.Decode(value)
	if err != nil {
		c.count(ctx, ports.ScheduledShiftPoison)
		return poisonError("not a CloudEvents 1.0 message", err)
	}
	cancelled := false
	switch e.Type() {
	case typeShiftScheduled:
	case typeShiftCancelled:
		cancelled = true
	default:
		return nil
	}
	shift, err := shiftFrom(e.Time(), cancelled, safeDataAs(e))
	if err != nil {
		c.count(ctx, ports.ScheduledShiftPoison)
		kafkaspan.Fail(ctx, "rejected workforce-scheduling shift event")
		c.Logger.WarnContext(ctx, "rejected workforce-scheduling shift event", "event_id", sanitizeLog(e.ID()), "type", sanitizeLog(e.Type()), "error", describeErr(err))
		return poisonError(fmt.Sprintf("%s %s", e.Type(), e.ID()), err)
	}

	outcome, err := c.Record.Handle(ctx, scheduledShiftConsumerName, e.ID(), shift)
	if err != nil {
		return fmt.Errorf("record scheduled shift: %w", err)
	}
	c.count(ctx, outcome)
	c.logOutcome(ctx, outcome, e.ID(), shift)
	return nil
}

func (c *ScheduledShiftConsumer) logOutcome(ctx context.Context, outcome, eventID string, s scheduledshift.Shift) {
	switch outcome {
	case ports.ScheduledShiftDuplicate:
		c.Logger.InfoContext(ctx, "skipping already-processed workforce-scheduling event", "event_id", sanitizeLog(eventID))
	case ports.ScheduledShiftStale:
		c.Logger.InfoContext(ctx, "scheduled shift version already in the copy; unchanged", "event_id", sanitizeLog(eventID), "scheduled_shift_id", sanitizeLog(s.ID()), "version", s.Version())
	case ports.ScheduledShiftTombstoned:
		c.Logger.InfoContext(ctx, "scheduled shift cancelled before it was scheduled; tombstone stored", "event_id", sanitizeLog(eventID), "scheduled_shift_id", sanitizeLog(s.ID()), "version", s.Version())
	default:
		c.Logger.InfoContext(ctx, "scheduled shift applied", "event_id", sanitizeLog(eventID), "scheduled_shift_id", sanitizeLog(s.ID()), "version", s.Version(), "cancelled", s.Cancelled())
	}
}

// count records one message outcome (a nil Metrics is a no-op).
func (c *ScheduledShiftConsumer) count(ctx context.Context, outcome string) {
	if c.Metrics != nil {
		c.Metrics.ScheduledShiftMessage(ctx, outcome)
	}
}

// shiftFrom builds the Shift one event carries; every refusal wraps
// scheduledshift.ErrInvalid or says which payload member is unusable.
func shiftFrom(at time.Time, cancelled bool, dataAs func(any) error) (scheduledshift.Shift, error) {
	var data shiftEventData
	if err := dataAs(&data); err != nil {
		return scheduledshift.Shift{}, fmt.Errorf("malformed payload: %w", err)
	}
	p := scheduledshift.Params{
		ID: data.ScheduledShiftID, Site: data.Site, ShiftDate: data.ShiftDate, Code: data.ShiftCode,
		Cancelled: cancelled, ReasonCode: data.ReasonCode, Version: data.Version, AsOf: at,
	}
	if !cancelled {
		var err error
		if p.StartsAt, err = time.Parse(time.RFC3339, data.StartsAt); err != nil {
			return scheduledshift.Shift{}, fmt.Errorf("%w: starts_at is not RFC 3339: %w", scheduledshift.ErrInvalid, err)
		}
		if p.EndsAt, err = time.Parse(time.RFC3339, data.EndsAt); err != nil {
			return scheduledshift.Shift{}, fmt.Errorf("%w: ends_at is not RFC 3339: %w", scheduledshift.ErrInvalid, err)
		}
	}
	return scheduledshift.New(p)
}

// Close releases the underlying Kafka reader and dead-letter writer.
func (c *ScheduledShiftConsumer) Close() error {
	err := c.Reader.Close()
	if c.DLQ != nil {
		err = errors.Join(err, c.DLQ.Close())
	}
	return err
}
