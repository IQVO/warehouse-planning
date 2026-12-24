package telemetry

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"

	"github.com/claudioed/warehouse-planning/internal/application/ports"
)

const (
	// scheduledShiftMessagesCounterName counts the workforce-scheduling shift
	// messages the consumer handled, by outcome (applied, duplicate, stale,
	// tombstoned or poison). <context>.<aggregate>.<verb> (docs/adr/0011).
	scheduledShiftMessagesCounterName = "warehouse_planning.scheduled_shifts.messages"
	// windowDisagreementCounterName counts the labour plan commits whose
	// caller-supplied window disagreed with the scheduled shift they name.
	windowDisagreementCounterName = "warehouse_planning.labour_plans.window_disagreements"
)

// ScheduledShiftMetrics implements ports.ScheduledShiftMetrics and
// ports.WindowMetrics against the global MeterProvider (a no-op until Setup
// installs a real one).
type ScheduledShiftMetrics struct {
	messages      metric.Int64Counter
	disagreements metric.Int64Counter
}

// NewScheduledShiftMetrics registers the two counters. Like NewPlanMetrics it
// only fails on an invalid instrument name, and its methods are nil-safe.
func NewScheduledShiftMetrics() (*ScheduledShiftMetrics, error) {
	meter := otel.Meter(meterName)
	messages, err := meter.Int64Counter(
		scheduledShiftMessagesCounterName,
		metric.WithDescription("workforce-scheduling shift messages handled, by outcome (applied, duplicate, stale, tombstoned or poison)."),
		metric.WithUnit("{message}"),
	)
	if err != nil {
		return nil, err
	}
	disagreements, err := meter.Int64Counter(
		windowDisagreementCounterName,
		metric.WithDescription("labour plan commits whose caller-supplied shift_start or hours disagreed with the scheduled shift (the caller wins)."),
		metric.WithUnit("{commit}"),
	)
	if err != nil {
		return nil, err
	}
	return &ScheduledShiftMetrics{messages: messages, disagreements: disagreements}, nil
}

var (
	_ ports.ScheduledShiftMetrics = (*ScheduledShiftMetrics)(nil)
	_ ports.WindowMetrics         = (*ScheduledShiftMetrics)(nil)
)

// ScheduledShiftMessage implements ports.ScheduledShiftMetrics. Nil-safe.
func (m *ScheduledShiftMetrics) ScheduledShiftMessage(ctx context.Context, outcome string) {
	if m == nil {
		return
	}
	m.messages.Add(ctx, 1, metric.WithAttributes(outcomeKey.String(outcome)))
}

// WindowDisagreement implements ports.WindowMetrics. Nil-safe.
func (m *ScheduledShiftMetrics) WindowDisagreement(ctx context.Context) {
	if m == nil {
		return
	}
	m.disagreements.Add(ctx, 1)
}
