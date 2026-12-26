package mcp

import (
	"context"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace/noop"
)

func TestToolCalls_OneSpanEachWithBoundedNameAndFixedStatus(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(noop.NewTracerProvider()) })

	ctx := context.Background()
	serverT, clientT := mcp.NewInMemoryTransports()
	if _, err := NewServer(Deps{}).Connect(ctx, serverT, nil); err != nil {
		t.Fatalf("server connect: %v", err)
	}
	session, err := mcp.NewClient(&mcp.Implementation{Name: "t", Version: "1"}, nil).Connect(ctx, clientT, nil)
	if err != nil {
		t.Fatalf("client connect: %v", err)
	}
	t.Cleanup(func() { _ = session.Close() })

	// Refused by the SDK's schema check: no handler runs.
	_, _ = session.CallTool(ctx, &mcp.CallToolParams{Name: "get_capacity_plan", Arguments: map[string]any{"nope": "secret"}})
	_, _ = session.CallTool(ctx, &mcp.CallToolParams{Name: "client-chosen-name"})

	spans := rec.Ended()
	if len(spans) != 2 {
		t.Fatalf("spans = %d, want 2", len(spans))
	}
	for i, want := range []string{"mcp.tool get_capacity_plan", "mcp.tool unknown"} {
		s := spans[i]
		if s.Name() != want || s.Status().Code != codes.Error || s.Status().Description != "tool call failed" || len(s.Events()) != 0 {
			t.Errorf("span %d = %s %+v %v", i, s.Name(), s.Status(), s.Events())
		}
	}
}
