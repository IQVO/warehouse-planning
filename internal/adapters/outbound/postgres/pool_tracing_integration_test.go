//go:build integration

package postgres_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	"github.com/claudioed/warehouse-planning/internal/adapters/outbound/postgres"
)

// The pool traces statements without their bound values or the database's
// error text, and reports its statistics.
func TestNewPool_IsInstrumented(t *testing.T) {
	url := startPostgres(t)
	rec := tracetest.NewSpanRecorder()
	reader := sdkmetric.NewManualReader()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() {
		otel.SetTracerProvider(tracenoop.NewTracerProvider())
		otel.SetMeterProvider(metricnoop.NewMeterProvider())
	})

	// otelpgx only adds child spans, so the queries run under a parent.
	ctx, parent := otel.Tracer("test").Start(context.Background(), "parent")
	defer parent.End()
	pool, err := postgres.NewPool(ctx, url)
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	t.Cleanup(pool.Close)

	const secret = "bound-value-must-not-leak"
	var got string
	if err := pool.QueryRow(ctx, "SELECT $1::text", secret).Scan(&got); err != nil {
		t.Fatalf("query: %v", err)
	}
	if _, err := pool.Exec(ctx, "SELECT $1::text::uuid", secret); err == nil {
		t.Fatal("the cast should fail")
	}

	var statement bool
	for _, s := range rec.Ended() {
		dump := s.Name() + s.Status().Description + fmt.Sprint(s.Events())
		for _, kv := range s.Attributes() {
			dump += " " + kv.Value.String()
		}
		statement = statement || strings.Contains(dump, "SELECT $1::text")
		if strings.Contains(dump, secret) {
			t.Errorf("span %q carries the value: %s", s.Name(), dump)
		}
	}
	if !statement {
		t.Error("no span carries the statement")
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &rm); err != nil {
		t.Fatalf("collect: %v", err)
	}
	var names []string
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			names = append(names, m.Name)
		}
	}
	if !strings.Contains(strings.Join(names, " "), "pgxpool.") {
		t.Errorf("no pgxpool.* statistics reported, got %v", names)
	}
}
