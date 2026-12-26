---
description: "ADR 0030: this service meets the fleet observability standard v2: one HTTP chain, trace ids on log lines, spans for Kafka, Postgres, MCP and A2A, and error texts that cannot carry payload values."
---

# ADR 0030: Fleet observability standard v2

## Status

Accepted (2026-12-25). Observability only: no API, event, schema, migration or auth change. Extends
[ADR 0011](0011-standard-metrics-adoption.md), [ADR 0014](0014-trace-context-crosses-the-outbox.md) and
[ADR 0015](0015-projector-telemetry-and-chart-otel-env.md).

## Context

The service exported server spans and HTTP metrics, but log lines carried no trace ids, and Kafka, Postgres and
MCP calls were not traced. order-management is the fleet reference for the standard (its ADR 0059).

## Decision

1. Every binary logs through `telemetry.WithTraceContext`, so `*Context` log calls carry `trace_id`/`span_id`.
2. Every HTTP router uses `httpobs.UseObservability`. `/healthz` and `/readyz` produce no span, metric or log
   line. A request that matched no route is logged as `unmatched`, never by its raw path.
3. Every pgxpool uses the `pgtrace` tracer (otelpgx) and reports pool statistics. Bound values are not recorded
   and database error messages are replaced, keeping the SQLSTATE. `analyticsstore` may import `pgtrace`; that
   is the one addition to its dependency rule.
4. Each published message (relay and dead letter) has a producer span, each consumed message a consumer span.
   The relay sends the producer span's `traceparent` when the row stored one.
5. Decode, envelope and database error texts quote the payload. Log lines and span statuses describe them
   without values; a payload that does not decode is also described that way in `x-dlq-error`.
6. Each MCP tool call and A2A skill has a span. Client-chosen names outside the registered set read `unknown`,
   and no error text is recorded.
7. Each binary honours `OTEL_SERVICE_NAME`; the chart renders a distinct one per component.

## Consequences

- One trace follows a request through the outbox to the consumers of other contexts.
- Span volume grows with message and query volume. `OTEL_TRACES_SAMPLER` can reduce it.
- A consumer rebuilding from the earliest offset creates one span per replayed message.
