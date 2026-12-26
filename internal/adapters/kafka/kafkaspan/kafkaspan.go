// Package kafkaspan holds the consumer and producer spans of the Kafka
// adapters. The W3C context travels in the message headers.
package kafkaspan

import (
	"context"
	"strings"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
)

const (
	tracerName        = "github.com/claudioed/warehouse-planning/internal/adapters/kafka/kafkaspan"
	traceparentHeader = "traceparent"
	sendFailed        = "kafka write failed"
)

// Consume starts the "kafka.consume <topic>" span of msg, a child of the
// producer context in its headers. The returned context carries the span, so
// log lines and outbox rows written under it join the trace.
func Consume(ctx context.Context, msg kafkago.Message) (context.Context, func()) {
	ctx, span := start(extract(ctx, msg.Headers), "kafka.consume", "process", msg.Topic, trace.SpanKindConsumer)
	return ctx, func() { span.End() }
}

// Fail marks the span in ctx failed. reason must be fixed or value-free text:
// decode, validation and database errors can quote the payload.
func Fail(ctx context.Context, reason string) {
	trace.SpanFromContext(ctx).SetStatus(codes.Error, reason)
}

// Relay starts the producer span of an outbox message, a child of the context
// stored in its headers, and replaces the stored traceparent with the span's.
// A message stored without one keeps its headers. end records the outcome.
func Relay(ctx context.Context, msg *kafkago.Message) (end func(error)) {
	stored := hasHeader(msg.Headers, traceparentHeader)
	spanCtx, span := start(extract(ctx, msg.Headers), "kafka.produce", "send", msg.Topic, trace.SpanKindProducer)
	if stored {
		inject(spanCtx, msg)
	}
	return finish(span)
}

// DeadLetter starts the producer span of a dead-letter publish, a child of the
// failed consume span in ctx, and carries it in the message headers.
func DeadLetter(ctx context.Context, topic string, msg *kafkago.Message) (context.Context, func(error)) {
	ctx, span := start(ctx, "kafka.produce", "send", topic, trace.SpanKindProducer)
	inject(ctx, msg)
	return ctx, finish(span)
}

func start(ctx context.Context, name, operation, topic string, kind trace.SpanKind) (context.Context, trace.Span) {
	return otel.Tracer(tracerName).Start(ctx, name+" "+topic,
		trace.WithSpanKind(kind),
		trace.WithAttributes(
			semconv.MessagingSystemKafka,
			semconv.MessagingDestinationName(topic),
			semconv.MessagingOperationName(operation),
		),
	)
}

func finish(span trace.Span) func(error) {
	return func(err error) {
		if err != nil {
			span.SetStatus(codes.Error, sendFailed)
		}
		span.End()
	}
}

func extract(ctx context.Context, headers []kafkago.Header) context.Context {
	carrier := propagation.MapCarrier{}
	for _, h := range headers {
		carrier[h.Key] = string(h.Value)
	}
	return otel.GetTextMapPropagator().Extract(ctx, carrier)
}

// inject replaces the propagation headers of msg with those of ctx.
func inject(ctx context.Context, msg *kafkago.Message) {
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	if len(carrier) == 0 {
		return
	}
	headers := make([]kafkago.Header, 0, len(msg.Headers)+len(carrier))
	replaced := map[string]bool{}
	for _, h := range msg.Headers {
		key := strings.ToLower(h.Key)
		if v, ok := carrier[key]; ok {
			if !replaced[key] {
				headers = append(headers, kafkago.Header{Key: h.Key, Value: []byte(v)})
				replaced[key] = true
			}
			continue
		}
		headers = append(headers, h)
	}
	for _, key := range carrier.Keys() {
		if !replaced[key] {
			headers = append(headers, kafkago.Header{Key: key, Value: []byte(carrier[key])})
		}
	}
	msg.Headers = headers
}

func hasHeader(headers []kafkago.Header, key string) bool {
	for _, h := range headers {
		if strings.EqualFold(h.Key, key) {
			return true
		}
	}
	return false
}
