package kafkaspan_test

import (
	"context"
	"errors"
	"testing"

	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/claudioed/warehouse-planning/internal/adapters/kafka/kafkaspan"
)

const parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

func record(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() {
		otel.SetTracerProvider(noop.NewTracerProvider())
		otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator())
	})
	return rec
}

func traced() kafkago.Message {
	return kafkago.Message{Topic: "t", Headers: []kafkago.Header{{Key: "traceparent", Value: []byte(parent)}}}
}

func TestConsume_ContinuesTheProducerTraceAndRecordsTheFailure(t *testing.T) {
	rec := record(t)

	ctx, end := kafkaspan.Consume(context.Background(), traced())
	kafkaspan.Fail(ctx, "unusable message")
	end()

	s := rec.Ended()[0]
	if s.Name() != "kafka.consume t" || s.SpanKind() != trace.SpanKindConsumer {
		t.Errorf("span = %s %v", s.Name(), s.SpanKind())
	}
	if s.Parent().SpanID().String() != "00f067aa0ba902b7" {
		t.Errorf("parent = %s", s.Parent().SpanID())
	}
	if s.Status().Code != codes.Error || s.Status().Description != "unusable message" {
		t.Errorf("status = %+v", s.Status())
	}
}

func TestRelay_ReplacesTheStoredContextAndRecordsTheFailure(t *testing.T) {
	rec := record(t)
	msg := traced()

	kafkaspan.Relay(context.Background(), &msg)(errors.New("broker said: secret"))

	s := rec.Ended()[0]
	want := "00-4bf92f3577b34da6a3ce929d0e0e4736-" + s.SpanContext().SpanID().String() + "-01"
	if len(msg.Headers) != 1 || string(msg.Headers[0].Value) != want {
		t.Errorf("headers = %v, want %s", msg.Headers, want)
	}
	if s.SpanKind() != trace.SpanKindProducer || s.Status().Description != "kafka write failed" {
		t.Errorf("span = %v %+v", s.SpanKind(), s.Status())
	}
}

func TestRelay_LeavesAnUntracedRowUnchanged(t *testing.T) {
	rec := record(t)
	msg := kafkago.Message{Topic: "t"}

	kafkaspan.Relay(context.Background(), &msg)(nil)

	if len(msg.Headers) != 0 || len(rec.Ended()) != 1 {
		t.Errorf("headers = %v, spans = %d", msg.Headers, len(rec.Ended()))
	}
}

func TestDeadLetter_CarriesTheProducerSpanUnderTheConsumeSpan(t *testing.T) {
	rec := record(t)
	msg := traced()
	ctx, endConsume := kafkaspan.Consume(context.Background(), msg)

	_, end := kafkaspan.DeadLetter(ctx, "t.dlq", &msg)
	end(nil)
	endConsume()

	produce, consume := rec.Ended()[0], rec.Ended()[1]
	if produce.Parent().SpanID() != consume.SpanContext().SpanID() {
		t.Error("the dead-letter span is not a child of the consume span")
	}
	want := "00-4bf92f3577b34da6a3ce929d0e0e4736-" + produce.SpanContext().SpanID().String() + "-01"
	if len(msg.Headers) != 1 || string(msg.Headers[0].Value) != want {
		t.Errorf("headers = %v, want %s", msg.Headers, want)
	}
}
