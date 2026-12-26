package kafka

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	kafkago "github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/claudioed/warehouse-planning/internal/adapters/kafka/cloudevents"
)

const leak = "payload-value-must-not-leak"

func TestSafeDataAs_NeverQuotesThePayload(t *testing.T) {
	var dst struct {
		At    time.Time `json:"at"`
		Count int       `json:"count"`
	}
	for _, data := range []string{`{"count":"` + leak + `"}`, `{"at":"` + leak + `"}`, `{"count":1.5,"x":"` + leak + `"}`} {
		e, err := cloudevents.Decode([]byte(`{"specversion":"1.0","id":"1","source":"/s","type":"t","datacontenttype":"application/json","data":` + data + `}`))
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		got := safeDataAs(e)(&dst)
		if got == nil {
			t.Fatalf("%s decoded", data)
		}
		if strings.Contains(got.Error(), leak) || strings.Contains(got.Error(), "1.5") {
			t.Errorf("error quotes the payload: %v", got)
		}
	}
}

func TestDescribeErr_DropsQuotedValues(t *testing.T) {
	_, timeErr := time.Parse(time.RFC3339, leak)
	for _, err := range []error{
		timeErr,
		fmt.Errorf("save: %w", &pgconn.PgError{Code: "22P02", Message: `invalid input "` + leak + `"`}),
		fmt.Errorf("%w: %s", cloudevents.ErrNotCloudEvent, leak),
	} {
		if got := describeErr(err); strings.Contains(got, leak) || got == "" {
			t.Errorf("describeErr = %q", got)
		}
	}
}

// Every message the loop handles gets a consumer span that carries a failure
// without the database error text.
func TestConsumeLoop_SpansEachMessageAndRecordsTheFailure(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })

	calls := 0
	loop := consumeLoop{
		reader: &oneMessageReader{},
		handle: func(context.Context, kafkago.Message) error {
			calls++
			if calls == 1 {
				return &pgconn.PgError{Code: "08006", Message: leak}
			}
			return nil
		},
		logger: slog.New(slog.NewJSONHandler(io.Discard, nil)),
		sleep:  func(context.Context, time.Duration) error { return nil },
	}
	_ = loop.run(context.Background())

	spans := rec.Ended()
	if len(spans) != 1 || spans[0].Name() != "kafka.consume t" {
		t.Fatalf("spans = %v", spans)
	}
	if st := spans[0].Status(); st.Code != codes.Error || st.Description != "postgres error SQLSTATE 08006" {
		t.Errorf("status = %+v", st)
	}
}

type oneMessageReader struct{ done bool }

func (r *oneMessageReader) FetchMessage(context.Context) (kafkago.Message, error) {
	if r.done {
		return kafkago.Message{}, io.EOF
	}
	r.done = true
	return kafkago.Message{Topic: "t"}, nil
}

func (*oneMessageReader) CommitMessages(context.Context, ...kafkago.Message) error { return nil }
func (*oneMessageReader) Close() error                                             { return nil }
