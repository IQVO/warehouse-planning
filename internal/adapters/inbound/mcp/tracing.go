package mcp

import (
	"context"
	"sync"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const tracerName = "github.com/claudioed/warehouse-planning/internal/adapters/inbound/mcp"

// toolNames is the set of registered tools. The name of a call is
// client-chosen, so only a registered one reaches a span.
var toolNames sync.Map

// traceToolCalls gives every tools/call a span, including calls the SDK
// refuses before a handler runs. Error text quotes the arguments, so the
// status is fixed.
func traceToolCalls(next mcp.MethodHandler) mcp.MethodHandler {
	return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
		params, ok := req.GetParams().(*mcp.CallToolParamsRaw)
		if !ok {
			return next(ctx, method, req)
		}
		name := "unknown"
		if _, known := toolNames.Load(params.Name); known {
			name = params.Name
		}
		ctx, span := otel.Tracer(tracerName).Start(ctx, "mcp.tool "+name,
			trace.WithAttributes(attribute.String("mcp.tool.name", name)))
		defer span.End()

		res, err := next(ctx, method, req)
		if call, ok := res.(*mcp.CallToolResult); err != nil || (ok && call != nil && call.IsError) {
			span.SetStatus(codes.Error, "tool call failed")
		}
		return res, err
	}
}
